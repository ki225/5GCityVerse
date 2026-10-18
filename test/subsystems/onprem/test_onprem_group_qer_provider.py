import base64
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import sqlite3

import pytest

from backend.onprem.policy.group_qer import GroupQerBlocked
from backend.onprem.policy.group_qer_provider import OnpremGroupQerProvider, TOKEN_PATH
from backend.onprem.runtime.ue import SLICES


IMAGE = "registry.example/smf@sha256:" + "a" * 64
STAMP = datetime.fromtimestamp(1000, timezone.utc).isoformat()


class Response(io.BytesIO):
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class Opener:
    def __init__(self):
        self.requests = []
        self.error = None
        self.post_error = None

    def open(self, request, timeout):
        self.requests.append(request)
        if self.error:
            raise self.error
        if request.get_method() == "GET":
            return Response(b'{"status":"Service Available"}')
        if self.post_error:
            raise self.post_error
        body = json.loads(request.data)
        return Response(json.dumps({"matchedSessions": 1, "appliedSessions": 1,
            "uplinkMbrKbps": body["uplinkMbrKbps"], "downlinkMbrKbps": body["downlinkMbrKbps"],
            "results": [{"smContextRef": "ctx-1", "status": "applied", "sst": 2, "sd": "000002"}]}).encode())


def fixture():
    volume = {"name": "qer-actuator-token", "secret": {"secretName": "smf-qer-actuator-token",
              "items": [{"key": "token", "path": "token"}]}}
    container = {"name": "smf", "image": IMAGE,
                 "env": [{"name": "SMF_QER_ACTUATOR_TOKEN_FILE", "value": TOKEN_PATH},
                         {"name": "SMF_QER_ACTUATOR_SUPI_ONLY", "value": "true"}],
                 "volumeMounts": [{"name": "qer-actuator-token",
                                   "mountPath": TOKEN_PATH.rsplit("/", 1)[0], "readOnly": True}]}
    spec = {"containers": [container], "volumes": [volume]}
    deployment = {"spec": {"template": {"spec": spec}}}
    pod = {"metadata": {"namespace": "free5gc-onprem"}, "spec": spec,
           "status": {"phase": "Running", "containerStatuses": [
               {"name": "smf", "ready": True, "imageID": "registry.example/smf@sha256:" + "a" * 64}]}}
    secret = {"metadata": {"namespace": "free5gc-onprem"}, "data": {
              "token": base64.b64encode(b"private-token").decode()}}
    service = {"metadata": {"namespace": "free5gc-onprem"},
               "spec": {"ports": [{"port": 8000, "protocol": "TCP"}]}}
    upf = {"schemaVersion": "cityverse.upf/v1", "source": "gtp5g-netlink", "available": True,
           "upf": "upf-urllc", "errors": [], "residuals": [], "epoch": "epoch-1",
           "observedAt": STAMP, "sessions": [{"upf": "upf-urllc", "ip": "10.102.0.1",
                "pfcpSeid": "101", "evidence": "kernel-installed-pdr-far"}],
           "qers": [{"pfcpSeid": "101", "id": 7, "pdrIds": [10],
                     "mbrKbps": {"ul": 1000, "dl": 1000}}],
           "pdrs": [{"seid": 101, "id": 10, "qerIds": [7]}]}

    class Driver:
        namespace = "free5gc-onprem"

        def __init__(self):
            self.calls = []
            self.fail = False

        def kubectl(self, *args):
            self.calls.append(args)
            if self.fail:
                raise TimeoutError()
            if args[:3] == ("get", "deployment", "smf"):
                return deepcopy(deployment)
            if args[:2] == ("get", "pods"):
                return {"items": [deepcopy(pod)]}
            if args[:2] == ("get", "secret"):
                return deepcopy(secret)
            if args[:2] == ("get", "service"):
                assert args[2] == "smf"
                return deepcopy(service)
            if args[:2] == ("get", "--raw"):
                assert args[2].endswith("/v1/upf-state")
                return deepcopy(upf)
            raise AssertionError(args)

    driver, opener = Driver(), Opener()
    provider = OnpremGroupQerProvider(driver, smf_url="http://127.0.0.1:8080",
        patched_image=IMAGE, smf_service="smf",
        opener=opener, clock=lambda: 1000)
    row = {"supi": "imsi-208930100000001", "slice": "urllc", "ueIp": "10.102.0.1",
           "pfcpSeid": "101", "upfEpoch": "epoch-1", "upf": "upf-urllc",
           "sessionId": "1", "smContextRef": "ctx-1", "sst": SLICES["urllc"]["sst"],
           "sd": SLICES["urllc"]["sd"]}
    snapshot = {"roundId": "round-1", "generation": 1, "perUe": [row]}
    return provider, driver, opener, deployment, pod, secret, upf, None, None, snapshot


def test_configured_native_relays_bypass_unavailable_service_proxy_without_credentials():
    from types import SimpleNamespace
    original, driver, _, _, _, _, upf, _, _, snapshot = fixture()
    requests = []
    def open_native(request, timeout):
        requests.append(request)
        return Response(json.dumps(upf).encode())
    origins = {name: 'http://127.0.0.1:' + str(19081 + i) for i, name in enumerate(SLICES)}
    provider = OnpremGroupQerProvider(driver, smf_url=original.smf_url, patched_image=IMAGE,
        smf_service='smf', upf_urls=origins, opener=SimpleNamespace(open=open_native), clock=lambda: 1000)
    driver.fail = True  # Kubernetes Service proxy is unavailable, as observed live.
    proof = provider.native(snapshot)
    assert len(proof['sessions']) == 1 and proof['source'] == 'native-upf-qer'
    assert len(requests) == 1 and requests[0].full_url == origins['urllc'] + '/v1/upf-state'
    assert requests[0].get_header('Authorization') is None and driver.calls == []
    upf['epoch'] = 'another-epoch'
    with pytest.raises(GroupQerBlocked, match='epoch'):
        provider.native(snapshot)


def test_fixture_raw_sink_captures_same_validated_upf_dump_without_changing_legacy_proof():
    provider, _driver, _opener, _deployment, _pod, _secret, upf, _, _, snapshot = fixture()
    legacy = provider.native(snapshot)
    raw = {}
    captured = provider.native(snapshot, _fixture_raw_sink=raw)
    assert captured == legacy and raw == {"urllc": upf}
    with pytest.raises(GroupQerBlocked, match="empty"):
        provider.native(snapshot, _fixture_raw_sink={"foreign": upf})
    upf["epoch"] = "foreign"
    raw = {}
    with pytest.raises(GroupQerBlocked):
        provider.native(snapshot, _fixture_raw_sink=raw)
    assert raw == {}


@pytest.mark.parametrize('bad', ['https://example.com', 'http://127.0.0.1:19081/path',
    'http://user:password@127.0.0.1:19081', 'http://127.0.0.1:19081?target=other', 'http://127.0.0.1'])
def test_native_relay_configuration_rejects_unscoped_origins(bad):
    origins = {name: 'http://127.0.0.1:' + str(19081 + i) for i, name in enumerate(SLICES)}
    origins['embb'] = bad
    with pytest.raises(ValueError):
        OnpremGroupQerProvider(None, smf_url='http://127.0.0.1:18081', patched_image=IMAGE,
                              smf_service='smf', upf_urls=origins)


def authority(provider, snapshot, tmp_path):
    snapshot["perUe"][0]["scenario"] = "typhoon"
    other = deepcopy(snapshot["perUe"][0])
    other.update(supi="imsi-208930100000002", smContextRef="ctx-2", sessionId="2",
                 pfcpSeid="102", ueIp="10.102.0.2")
    snapshot["perUe"].append(other)
    snapshot.update(sequence=1, policyRevision=0, fleetLease=None)
    reader = lambda: snapshot
    profiles = {"event-2mbps": {"ul": 2000, "dl": 3000}}
    adapter = provider.adapter(tmp_path / "group.db", reader, profiles)
    record = {"id": "group-qer-owned", "roundId": "round-1", "eventId": "typhoon",
              "profileId": "event-2mbps", "treatmentSupis": ["imsi-208930100000001"],
              "holdoutSupis": ["imsi-208930100000002"], "state": "intent",
              "fence": adapter._fence(snapshot), "snapshot": deepcopy(snapshot),
              "baseline": {"imsi-208930100000001": {"qers": [
                  {"id": 7, "pdrIds": [10], "mbrKbps": {"ul": 1000, "dl": 1000}}]}}}
    adapter._put(record)
    return provider.begin(record, reader, profiles)


def test_transport_uses_only_supi_and_kubernetes_secret_in_memory(tmp_path):
    provider, driver, opener, _, _, _, _, _, _, snapshot = fixture()
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 2000, 3000)
    assert opener.requests == []
    grant = authority(provider, snapshot, tmp_path)
    status, body = provider.request("imsi-208930100000001", 2000, 3000,
                                    authority=grant, phase="apply")
    assert status == 200 and body["appliedSessions"] == 1
    request = opener.requests[-1]
    assert json.loads(request.data) == {"supi": "imsi-208930100000001",
                                        "uplinkMbrKbps": 2000, "downlinkMbrKbps": 3000}
    assert request.get_header("X-smf-qer-actuator-token") == "private-token"
    assert ("get", "secret", "smf-qer-actuator-token", "-o", "json") in driver.calls
    assert "private-token" not in str(body)
    provider.end(grant)
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 2000, 3000,
                         authority=grant, phase="apply")
    assert [r.get_method() for r in opener.requests] == ["GET", "GET", "POST"]


def test_restore_grant_survives_round_sequence_advance_but_not_owner_change(tmp_path):
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    apply_grant = authority(provider, snapshot, tmp_path)
    provider.end(apply_grant)
    with sqlite3.connect(provider._journal_path) as db:
        record = json.loads(db.execute("SELECT record FROM group_qer_actions").fetchone()[0])
        record["state"] = "rollback"
        db.execute("UPDATE group_qer_actions SET record=? WHERE id=?",
                   (json.dumps(record, sort_keys=True), record["id"]))
    snapshot["sequence"] += 5
    snapshot["policyRevision"] += 1
    restore_grant = provider.begin_restore(record, provider._round_reader)
    status, _ = provider.request("imsi-208930100000001", 1000, 1000,
                                 authority=restore_grant, phase="restore")
    assert status == 200 and opener.requests[-1].get_method() == "POST"
    snapshot["perUe"][0]["smContextRef"] = "changed"
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 1000, 1000,
                         authority=restore_grant, phase="restore")
    provider.end(restore_grant)


def test_native_reader_joins_independent_seid_qer_pdr_epoch():
    provider, _, _, _, _, _, _, _, _, snapshot = fixture()
    result = provider.native(snapshot)
    assert result["source"] == "native-upf-qer" and result["observedAt"] == STAMP
    assert result["sessions"] == [{"supi": "imsi-208930100000001", "slice": "urllc",
        "sessionId": "1", "smContextRef": "ctx-1", "pfcpSeid": "101",
        "upfEpoch": "epoch-1", "upf": "upf-urllc", "sst": 2, "sd": "000002",
        "qers": [{"id": 7, "pdrIds": [10], "mbrKbps": {"ul": 1000, "dl": 1000}}]}]


def test_native_reader_durably_records_exact_round_and_stable_cohort(tmp_path):
    provider, _, _, _, _, _, _, _, _, snapshot = fixture()
    provider._journal_path = tmp_path / "private-qer.db"
    snapshot.update(sequence=17, policyRevision=2)
    first = provider.native(snapshot)
    enriched = deepcopy(snapshot)
    enriched["perUe"][0]["receivedUplinkMbps"] = 1.2
    enriched["sequence"] = 18
    provider.native(enriched)
    with sqlite3.connect(provider._journal_path) as db:
        rows = [json.loads(row[0]) for row in db.execute(
            "SELECT receipt FROM native_qer_receipts ORDER BY id")]
    assert len(rows) == 2
    assert rows[0]["proof"] == first
    assert [(row["roundId"], row["generation"], row["sequence"], row["policyRevision"])
            for row in rows] == [("round-1", 1, 17, 2), ("round-1", 1, 18, 2)]
    assert rows[0]["cohortSha256"] == rows[1]["cohortSha256"]
    assert "private-token" not in str(rows)


def test_native_reader_persists_action_phase_and_capture_order(tmp_path):
    provider, _, _, _, _, _, _, _, _, snapshot = fixture()
    provider._journal_path = tmp_path / "private-qer.db"
    snapshot.update(sequence=17, policyRevision=2)
    provider.native(snapshot, action_id="group-qer-action-1", phase="baseline")
    provider.native(snapshot, action_id="group-qer-action-1", phase="installed")
    with sqlite3.connect(provider._journal_path) as db:
        rows = [(identifier, json.loads(receipt)) for identifier, receipt in db.execute(
            "SELECT id, receipt FROM native_qer_receipts ORDER BY id")]
    assert rows[0][0] < rows[1][0]
    assert [(row["actionId"], row["phase"]) for _, row in rows] == [
        ("group-qer-action-1", "baseline"), ("group-qer-action-1", "installed")]
    assert all(row["capturedAt"] == provider.clock() for _, row in rows)
    with pytest.raises(GroupQerBlocked, match="context"):
        provider.native(snapshot, action_id="group-qer-action-1", phase=None)


def test_native_reader_rejects_unfenced_durable_receipt(tmp_path):
    provider, _, _, _, _, _, _, _, _, snapshot = fixture()
    provider._journal_path = tmp_path / "private-qer.db"
    with pytest.raises(GroupQerBlocked, match="exact round fence"):
        provider.native(snapshot)


@pytest.mark.parametrize("change", ["epoch", "seid", "qer", "pdr", "stale", "residual"])
def test_native_reader_rejects_mismatched_or_incomplete_state(change):
    provider, _, _, _, _, _, _, _, _, snapshot = fixture()
    # Provider reads a copy from the driver's closure; intercept its response.
    original = provider.driver.kubectl
    def altered(*args):
        value = original(*args)
        if args[:2] == ("get", "--raw"):
            if change == "epoch": value["epoch"] = "changed"
            if change == "seid": value["sessions"][0]["pfcpSeid"] = "999"
            if change == "qer": value["qers"] = []
            if change == "pdr": value["pdrs"][0]["qerIds"] = [99]
            if change == "stale": value["observedAt"] = datetime.fromtimestamp(900, timezone.utc).isoformat()
            if change == "residual": value["residuals"] = [{"reason": "foreign"}]
        return value
    provider.driver.kubectl = altered
    with pytest.raises(GroupQerBlocked):
        provider.native(snapshot)


def test_capability_requires_deployed_patch_secret_and_endpoint():
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    result = provider.capability(snapshot, ["event-2mbps"])
    assert result == {"verified": True, "source": "onprem-smf-group-qer-commissioning",
        "scope": "supi-only", "imageDigest": IMAGE, "observedAt": STAMP,
        "profileIds": ["event-2mbps"],
        "proofId": hashlib.sha256(json.dumps(
            provider.commissioning_scope(snapshot, ["event-2mbps"]), sort_keys=True,
            separators=(",", ":")).encode()).hexdigest()}
    assert opener.requests[0].get_method() == "GET"


def test_wrong_image_fails_closed():
    provider, _, _, _, pod, _, _, _, _, snapshot = fixture()
    provider.driver.kubectl = (lambda original=provider.driver.kubectl:
        lambda *args: ({"items": [{**deepcopy(pod), "status": {"phase": "Running",
            "containerStatuses": [{"name": "smf", "ready": True, "imageID": "other@sha256:" + "b" * 64}]}}]}
            if args[:2] == ("get", "pods") else original(*args)))()
    assert provider.capability(snapshot, ["event-2mbps"]) is None


def test_wrong_smf_service_or_missing_supi_only_mode_fails_closed():
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    provider.smf_service = "wrong-service"
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    original = provider.driver.kubectl
    def without_mode(*args):
        value = original(*args)
        if args[:3] == ("get", "deployment", "smf"):
            value["spec"]["template"]["spec"]["containers"][0]["env"].pop()
        return value
    provider.driver.kubectl = without_mode
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    assert opener.requests == []


def test_smf_patch_opt_in_supi_only_preserves_default_selector_contract():
    patch = (Path(__file__).resolve().parents[3] / "infrastructure/cloud/k8s/images/smf/patches/qer-actuator.patch").read_text()
    assert 'SMF_QER_ACTUATOR_SUPI_ONLY' in patch
    assert 'request.SUPI == ""' in patch
    assert 'selectors != 1' in patch
    assert 'request.DNN != ""' in patch and 'request.SST != 0 || request.SD != ""' in patch


def test_missing_secret_and_http_timeout_fail_closed(tmp_path):
    provider, _, opener, _, _, secret, _, _, _, snapshot = fixture()
    secret["data"] = {}
    original = provider.driver.kubectl
    provider.driver.kubectl = lambda *args: ({"metadata": {"namespace": "free5gc-onprem"}, "data": {}}
        if args[:2] == ("get", "secret") else original(*args))
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 2000, 2000)
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    grant = authority(provider, snapshot, tmp_path)
    opener.error = TimeoutError("private remote details")
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    opener.error = None
    opener.post_error = TimeoutError("private remote details")
    with pytest.raises(GroupQerBlocked, match="outcome unknown") as exc:
        provider.request("imsi-208930100000001", 2000, 3000,
                         authority=grant, phase="apply")
    assert "private remote details" not in str(exc.value)


def test_lost_smf_health_after_grant_cannot_post(tmp_path):
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    grant = authority(provider, snapshot, tmp_path)
    provider._health = lambda: False
    with pytest.raises(GroupQerBlocked, match="expired before write"):
        provider.request("imsi-208930100000001", 2000, 3000,
                         authority=grant, phase="apply")
    assert all(req.get_method() != "POST" for req in opener.requests)


@pytest.mark.parametrize("supi,ul,dl,phase", [
    ("imsi-208930100000002", 2000, 3000, "apply"),  # holdout
    ("imsi-208930100000001", 2001, 3000, "apply"),  # uncommissioned rate
    ("imsi-208930100000001", 2000, 3000, "restore"),  # not pinned baseline
])
def test_grant_cannot_expand_supi_or_profile(tmp_path, supi, ul, dl, phase):
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    grant = authority(provider, snapshot, tmp_path)
    with pytest.raises(GroupQerBlocked):
        provider.request(supi, ul, dl, authority=grant, phase=phase)
    assert all(req.get_method() != "POST" for req in opener.requests)


def test_missing_smf_health_cannot_grant_or_post_even_with_valid_secret(tmp_path):
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    provider._health = lambda: False
    with pytest.raises(GroupQerBlocked):
        authority(provider, snapshot, tmp_path)
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 2000, 3000,
                         authority="forged", phase="apply")
    assert all(req.get_method() != "POST" for req in opener.requests)
