import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from backend.onprem.policy.policy import OfficialN5Adapter, PolicyBlocked, PolicyJournal


@pytest.fixture
def setup(tmp_path):
    journal = PolicyJournal(tmp_path / "actions.sqlite")
    binding = {"supi": "imsi-208930100000001", "ip": "10.101.0.1", "dnn": "internet", "sst": 1,
               "sd": "010203", "smContextRef": "urn:uuid:00000000-0000-0000-0000-000000000001",
               "podUid": "00000000-0000-0000-0000-000000000002", "tun": "uesimtun0", "generation": 1}
    profile = {"mediaType": "AUDIO", "uplinkMbps": 1, "downlinkMbps": 1, "receiverIp": "172.22.61.20", "receiverPort": 5201}
    snapshot = {"sequence": 1, "policyRevision": 0, "generation": 1, "observedAt": 100, "totalUes": 1}
    calls = []
    def transport(method, url, body, token):
        calls.append((method, url, body))
        if method == "POST" and url.endswith("app-sessions"):
            assert journal.get("a1")["state"] == "create_inflight"
            return 201, {"Location": "/npcf-policyauthorization/v1/app-sessions/owned-1"}, b"{}"
        return 204, {}, b""
    adapter = OfficialN5Adapter(journal, "http://pcf:8000/npcf-policyauthorization/v1", "http://af:8080/notifications",
                                transport=transport, capability_enabled=True, clock=lambda: 100,
                                callback_registrar=lambda action, fingerprint, uri: "/notifications/" + action + "/" + "f" * 64)
    args = ["a1", "r1", binding, profile, {"receiverMeasured": True}, snapshot, lambda record: True]
    return adapter, journal, args, calls


def test_intent_durable_before_post_uri_after_response(setup):
    adapter, journal, args, calls = setup
    record = adapter.create(*args)
    assert record["state"] == "accepted" and record["uri"].endswith("/owned-1")
    assert journal.get("a1") == record
    assert calls[0][2]["ascReqData"]["supi"] == args[2]["supi"]
    assert "smContextRef" not in calls[0][2]["ascReqData"]
    assert adapter.create(*args) == record and len(calls) == 1


def test_delete_finalization_requires_fresh_native_guard(setup):
    adapter, journal, args, _ = setup
    adapter.create(*args)
    with pytest.raises(PolicyBlocked): adapter.verify_deleted("a1", lambda *_: True)
    adapter.delete("a1", lambda _: True)
    adapter.transport = lambda *_: (404, {}, b'{"cause":"APPLICATION_SESSION_CONTEXT_NOT_FOUND"}')
    with pytest.raises(PolicyBlocked): adapter.verify_deleted("a1", lambda *_: False)
    assert journal.get("a1")["state"] == "delete_accepted"
    seen = []
    def native(record, started):
        seen.append((record["binding"], started))
        return True
    assert adapter.verify_deleted("a1", native)["state"] == "released"
    assert seen == [(args[2], 100)]


@pytest.mark.parametrize("code,body", [(204,b''),(404,b'{}'),(404,b'{"cause":"WRONG"}'),(200,b'{}')])
def test_delete_finalization_needs_exact_official_absence(setup,code,body):
    adapter, journal, args, _ = setup
    adapter.create(*args)
    adapter.delete("a1", lambda _: True)
    adapter.transport = lambda *_: (code, {}, body)
    with pytest.raises(PolicyBlocked): adapter.verify_deleted("a1", lambda *_: True)
    assert journal.get("a1")["state"] == "delete_accepted"


@pytest.mark.parametrize("status", [400, 401, 403, 409, 429, 500, 502, 200, 302])
def test_all_unproven_responses_unknown_no_retry(setup, status):
    adapter, journal, args, calls = setup
    adapter.transport = lambda *a: (status, {}, b"secret error must never persist")
    assert adapter.create(*args)["state"] == "outcome_unknown"
    with pytest.raises(PolicyBlocked):
        adapter.create("a2", *args[1:])
    assert "secret error" not in json.dumps(journal.get("a1"))


def test_timeout_restart_never_reposts(setup):
    adapter, journal, args, calls = setup
    def timeout(*a):
        raise TimeoutError("credential should not persist")
    adapter.transport = timeout
    assert adapter.create(*args)["state"] == "outcome_unknown"
    restarted = OfficialN5Adapter(PolicyJournal(journal.path), adapter.base, adapter.callback, transport=lambda *a: pytest.fail("retry"), capability_enabled=True, clock=lambda: 100)
    assert restarted.create(*args)["state"] == "outcome_unknown"
    assert "credential" not in json.dumps(journal.get("a1"))


@pytest.mark.parametrize("uri", ["", "https://evil/a", "/npcf-policyauthorization/v1/app-sessions/../x", "/npcf-policyauthorization/v1/app-sessions/a/delete", "/npcf-policyauthorization/v1/app-sessions/a?x=1", "/npcf-policyauthorization/v1/app-sessions/%2f"])
def test_malformed_or_cross_origin_location_unknown(setup, uri):
    adapter, _, args, _ = setup
    adapter.transport = lambda *a: (201, {"location": uri}, b"{}")
    assert adapter.create(*args)["state"] == "outcome_unknown"


def test_guard_and_disabled_block_before_remote(setup):
    adapter, journal, args, calls = setup
    adapter.enabled = False
    with pytest.raises(PolicyBlocked): adapter.create(*args)
    assert not journal.unresolved()
    adapter.enabled = True
    args[-1] = lambda record: False
    with pytest.raises(PolicyBlocked): adapter.create(*args)
    assert journal.get("a1")["state"] == "guard_rejected" and not calls


@pytest.mark.parametrize("field,value", [("totalUes", 51), ("totalUes", 0), ("totalUes", True), ("observedAt", 84), ("observedAt", 101), ("generation", 2), ("sequence", True)])
def test_snapshot_guards(setup, field, value):
    adapter, _, args, calls = setup
    args[5][field] = value
    with pytest.raises(PolicyBlocked): adapter.create(*args)
    assert not calls


@pytest.mark.parametrize("profile", [{"fiveQi": 79}, {"uplinkMbps": True}, {"uplinkMbps": 21}, {"mediaType": "DATA"}, {"receiverPort": 80}])
def test_unverified_fields_rejected(setup, profile):
    adapter, _, args, _ = setup
    args[3].update(profile)
    with pytest.raises(PolicyBlocked): adapter.create(*args)


def test_owned_delete_accepted_not_release(setup):
    adapter, journal, args, calls = setup
    adapter.create(*args)
    result = adapter.delete("a1", lambda record: True)
    assert result["state"] == "delete_accepted"
    assert journal.unresolved() and calls[-1][1].endswith("/owned-1/delete")
    adapter.delete("a1", lambda record: True)
    assert len(calls) == 2
    with pytest.raises(PolicyBlocked): adapter.create("a2", "r2", *args[2:])


def test_delete_timeout_blocks_repeat(setup):
    adapter, _, args, _ = setup
    adapter.create(*args)
    adapter.transport = lambda *a: (_ for _ in ()).throw(TimeoutError())
    assert adapter.delete("a1", lambda record: True)["state"] == "delete_unknown"
    with pytest.raises(PolicyBlocked): adapter.delete("a1", lambda record: True)


def test_conflicting_identity_no_overlap(setup):
    adapter, _, args, _ = setup
    adapter.create(*args)
    with pytest.raises(PolicyBlocked): adapter.create("a2", *args[1:])
    args[3]["uplinkMbps"] = 2
    with pytest.raises(PolicyBlocked): adapter.create(*args)


def test_crash_inflight_remains_reserved(setup):
    adapter, journal, args, calls = setup
    adapter.create(*args)
    journal.transition("a1", {"accepted"}, "create_inflight", uri=None)
    assert adapter.create(*args)["state"] == "create_inflight" and len(calls) == 1
    with pytest.raises(PolicyBlocked): adapter.create("a2", *args[1:])


def test_oauth_and_url_guards(tmp_path):
    journal = PolicyJournal(tmp_path / "j.sqlite")
    with pytest.raises(PolicyBlocked):
        OfficialN5Adapter(journal, "http://pcf/npcf-policyauthorization/v1", "http://af/cb", oauth_required=True)
    with pytest.raises(PolicyBlocked):
        OfficialN5Adapter(journal, "http://pcf/nsmf-oam/v1", "http://af/cb")


def test_callback_token_not_public_and_iso_freshness(setup):
    adapter, journal, args, _ = setup
    args[5]["observedAt"] = "1970-01-01T00:01:40+00:00"
    adapter.create(*args)
    assert "/notifications/" not in json.dumps(journal.public("a1"))


def test_late_guard_cannot_extend_freshness(setup):
    adapter, journal, args, calls = setup
    def slow_guard(_):
        adapter.clock = lambda: 120
        return True
    args[-1] = slow_guard
    with pytest.raises(PolicyBlocked): adapter.create(*args)
    assert not calls and journal.get("a1")["state"] == "guard_rejected"


def test_resource_origin_separate_from_local_forward(setup):
    adapter, journal, args, calls = setup
    adapter.base = "http://127.0.0.1:18082/npcf-policyauthorization/v1"
    adapter.create(*args)
    assert journal.get("a1")["uri"].startswith("http://pcf:8000/")
    adapter.delete("a1", lambda _: True)
    assert calls[-1][1].startswith("http://127.0.0.1:18082/")


def test_lost_create_recovery_requires_callback_get_and_native_release(setup):
    adapter, journal, args, _ = setup
    adapter.transport = lambda *a: (_ for _ in ()).throw(TimeoutError())
    record = adapter.create(*args)
    uri = adapter.resource_base + "/app-sessions/lost"
    receipt = {"actionId": "a1", "fingerprint": record["fingerprint"], "uri": uri,
               "receipts": [{"body": {"termCause": "PDU_SESSION_TERMINATION", "resUri": uri}, "observedAt": 100}]}
    adapter.transport = lambda *a: (404, {}, b'{"cause":"APPLICATION_SESSION_CONTEXT_NOT_FOUND"}')
    with pytest.raises(PolicyBlocked): adapter.reconcile_termination("a1", lambda _: receipt, lambda *a: False)
    assert journal.get("a1")["state"] == "termination_correlated"
    assert adapter.reconcile_termination("a1", lambda _: receipt, lambda *a: True)["state"] == "released"
