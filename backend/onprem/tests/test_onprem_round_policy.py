from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from backend.onprem.policy.policy import OfficialN5Adapter, PolicyBlocked, PolicyJournal
from backend.onprem.policy.round_policy import RoundPolicyBridge, owned_policy_join, COMMISSION_SCOPE


@pytest.fixture
def rig(tmp_path):
    clock = [100]
    binding = {"supi": "imsi-208930100000001", "ip": "10.101.0.2", "dnn": "internet", "sst": 1,
               "sd": "000001", "smContextRef": "urn:uuid:00000000-0000-0000-0000-000000000001",
               "podUid": "00000000-0000-0000-0000-000000000002", "tun": "uesimtun1", "generation": 1}
    control = {**binding, "supi": "imsi-208930100000002", "ip": "10.101.0.1", "tun": "uesimtun0"}
    def windows(identity, port, rate=4, start=90, end=100):
        return [{"direction": d, "binding": identity, "source": "native-iperf3-receiver",
                 "receiverPodUid": "n6-pod-uid",
                 "endpoint": "172.22.61.20", "port": port, "durationSeconds": 10, "offeredTargetMbps": 4,
                 "startedAt": start, "finishedAt": end, "receivedMbps": rate, "offeredObservedMbps": 4,
                 "packets": 1000, "lostPackets": 0} for d in ("ul", "dl")]
    upf = {"available": True, "observedAt": 100, "epoch": "epoch", "netns": 5, "interfaceIndex": 6,
           "moduleVersion": "0.10.1", "residuals": [], "pdrs": [], "qers": []}
    for seid, identity in ((1, control), (2, binding)):
        for offset in (0, 1):
            i = seid * 2 - 1 + offset
            upf["pdrs"].append({"id": i, "seid": seid, "ip": identity["ip"], "qerIds": [i], "ulTeid": i if offset == 0 else None})
            upf["qers"].append({"id": i, "seid": seid, "mbrKbps": {"ul": 100000, "dl": 100000}})
    native = {"binding": binding, "upf": upf, "sessionId": "1", "upfName": "upf-embb", "qosReadback": "QoS Enable: 1", "ueAmbrMbps": {"ul": 100, "dl": 100}}
    baseline = {"native": deepcopy(native), "receiverPodUid": "n6-pod-uid", "controlBinding": control, "controlSessionId": "1", "controlUpfName": "upf-embb", "target": windows(binding, 5201), "control": windows(control, 5202)}
    snapshot = {"roundId": "round1", "generation": 1, "policyRevision": 0, "sequence": 1, "observedAt": "1970-01-01T00:01:40+00:00",
                "allocation": {"total": 2}, "perUe": [{"supi": b["supi"], "ueIp": b["ip"], "podUid": b["podUid"], "tun": b["tun"], "slice": "embb", "sessionId": "1", "upf": "upf-embb"} for b in (binding, control)]}
    journal = PolicyJournal(tmp_path / "policy.sqlite")
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "journals": [str(journal.path.resolve())]}))
    calls = []
    def transport(method, url, body, token):
        calls.append((method, url))
        return (201, {"Location": "/npcf-policyauthorization/v1/app-sessions/owned"}, b"{}") if url.endswith("app-sessions") else (204, {}, b"")
    adapter = OfficialN5Adapter(journal, "http://pcf:8080/npcf-policyauthorization/v1", "http://af:9082/notifications",
        transport=transport, capability_enabled=True, clock=lambda: clock[0],
        callback_registrar=lambda action, *_: "/notifications/" + action + "/" + "f" * 64)
    resources = SimpleNamespace(baseline=lambda *_: deepcopy(baseline), native=lambda _: deepcopy(native), owns=lambda _: True)
    # Test-only independent registry stand-in; never a live acceptance claim.
    commissioned = {"schemaVersion": "cityverse.policy-commissioning/v1", "proofId": "test-only-accepted-1",
                    "scope": deepcopy(COMMISSION_SCOPE), "status": "independently_accepted",
                    "acceptedAt": 90, "expiresAt": 1000}
    def test_only_verifier(scope, source_snapshot):
        assert scope == COMMISSION_SCOPE and source_snapshot["roundId"] == "round1"
        return deepcopy(commissioned)
    bridge = RoundPolicyBridge(adapter, inventory, resources, lambda: snapshot, enabled=True, clock=lambda: clock[0],
                               commissioning_verifier=test_only_verifier)
    def apply():
        return bridge.apply(snapshot, bridge.static_proposal(snapshot, binding["supi"]), strategy="static")[0]["id"]
    def install(action_id):
        record = journal.get(action_id)
        clock[0] = 112
        native["upf"]["observedAt"] = 112
        for i in (5, 6):
            native["upf"]["pdrs"].append({"id": i, "seid": 2, "ip": binding["ip"], "qerIds": [5], "ulTeid": 6 if i == 5 else None})
        native["upf"]["qers"].append({"id": 5, "seid": 2, "mbrKbps": {"ul": 1024, "dl": 1024},
              "gbrKbps": {"ul": 1024, "dl": 1024}, "qfi": 2, "gate": 0, "pdrIds": [5, 6]})
        native["upf"]["residuals"] = [{"pfcpSeid": "2", "ip": binding["ip"], "reason": "incomplete_or_ambiguous_pdr_pair"}]
        receipt = {"actionId": action_id, "appSessionUri": record["uri"], "pcfContext": record["request"], "observedAt": 112,
            "pfcp": {"sequence": 9, "responseSequence": 9, "cause": 1, "operation": "SESSION_MODIFICATION",
                     "requestAt": 100, "responseAt": 101, "seid": "2", "newPdrIds": [5, 6], "newQerIds": [5],
                     "classifier": {"ueIp": binding["ip"], "receiverIp": "172.22.61.20", "receiverPort": 5201, "protocol": "UDP"}}}
        resources.policy_receipt = lambda _: deepcopy(receipt)
        effect = {"roundId": "round1", "generation": 1, "policyRevision": 1,
                  "target": windows(binding, 5201, 1.1, 102, 112), "control": windows(control, 5202, 4, 102, 112)}
        packets = []
        for identity, port, target in ((binding, 5201, True), (control, 5202, False)):
            for direction in ("ul", "dl"):
                for interface in ("n3", "n6"):
                    egress = (direction, interface) in (("ul", "n6"), ("dl", "n3"))
                    packets.extend([{"interface": interface, "direction": direction, "protocol": "UDP", "timestamp": 105,
                         "receiverIp": "172.22.61.20", "receiverPort": port, "ueIp": identity["ip"]}] * (30 if target and egress else 120))
        effect["trace"] = {"source": "native-pcap-decoded", "receiverPodUid": "n6-pod-uid", "kernelDrops": 0, "upfEpoch": "epoch", "pfcpSequence": 9,
                           "startedAt": 102, "finishedAt": 112, "packets": packets}
        resources.effect_windows = lambda _: deepcopy(effect)
        return receipt, effect
    return SimpleNamespace(**locals())


def test_requested_accepted_installed_effect_are_distinct(rig):
    aid = rig.apply()
    assert rig.bridge.view(aid)["accepted"] and not rig.bridge.view(aid)["installed"]
    rig.install(aid)
    assert rig.bridge.observe_installation(aid)["installed"]
    assert not rig.bridge.view(aid)["effectVerified"]
    assert rig.bridge.verify_effect(aid)["effectVerified"]
    assert rig.bridge.view(aid)["policyRevision"] == 1
    assert rig.bridge.view(aid)["sourcePolicyRevision"] == 0
    rig.bridge.delete_owned("round1")
    assert not rig.bridge.view(aid)["installed"] and rig.bridge.view(aid)["accepted"]


@pytest.mark.parametrize("mutation", ["extra", "control", "epoch", "classifier", "cause", "stale"])
def test_native_join_rejects_unowned_or_unproven_delta(rig, mutation):
    aid = rig.apply()
    receipt, _ = rig.install(aid)
    if mutation == "extra": rig.native["upf"]["pdrs"].append({"id": 7, "seid": 2})
    if mutation == "control": rig.native["upf"]["qers"][0]["mbrKbps"]["ul"] = 1
    if mutation == "epoch": rig.native["upf"]["epoch"] = "restarted"
    if mutation == "classifier": receipt["pfcp"]["classifier"]["receiverPort"] = 5202
    if mutation == "cause": receipt["pfcp"]["cause"] = True
    if mutation == "stale": receipt["observedAt"] = 90
    with pytest.raises(PolicyBlocked): rig.bridge.observe_installation(aid)


@pytest.mark.parametrize("mutation", ["rate", "control", "drops", "port", "revision", "qfi_only", "stale", "before", "capture_receiver"])
def test_effect_requires_receivers_and_complete_independent_trace(rig, mutation):
    aid = rig.apply()
    _, effect = rig.install(aid)
    if mutation == "rate": effect["target"][0]["receivedMbps"] = 4
    if mutation == "control": effect["control"][0]["receivedMbps"] = 1
    if mutation == "drops": effect["trace"]["kernelDrops"] = 1
    if mutation == "port": effect["target"][0]["port"] = 5202
    if mutation == "revision": effect["policyRevision"] = 0
    if mutation == "qfi_only": effect["trace"]["packets"] = []
    if mutation == "stale": effect["trace"]["finishedAt"] = 90
    if mutation == "before": effect["target"][0]["startedAt"] = 99
    if mutation == "capture_receiver": effect["trace"]["receiverPodUid"] = "replacement"
    with pytest.raises(PolicyBlocked): rig.bridge.verify_effect(aid)
    assert not rig.bridge.view(aid)["effectVerified"]


def test_duplicate_never_posts_and_conflicting_proposal_rejected(rig):
    rig.apply()
    rig.apply()
    assert len(rig.calls) == 1
    proposal = rig.bridge.static_proposal(rig.snapshot, rig.binding["supi"])
    proposal["rationale"] = "different intent"
    with pytest.raises(PolicyBlocked): rig.bridge.apply(rig.snapshot, proposal, strategy="static")


def test_missing_inventory_and_unknown_foreign_journal_block(rig):
    rig.inventory.unlink()
    with pytest.raises(PolicyBlocked): rig.apply()
    assert not rig.calls


def test_foreign_unknown_and_invalid_owned_states_remain_quarantined(rig, tmp_path):
    other = PolicyJournal(tmp_path / "foreign.sqlite")
    other.reserve({"id": "foreign", "roundId": "other", "state": "outcome_unknown", "fingerprint": "f", "binding": rig.binding})
    rig.inventory.write_text(json.dumps({"version": 1, "journals": [str(rig.journal.path.resolve()), str(other.path.resolve())]}))
    with pytest.raises(PolicyBlocked): rig.apply()
    assert not rig.calls
    other.transition("foreign", {"outcome_unknown"}, "released")
    aid = rig.apply()
    rig.journal.transition(aid, {"accepted"}, "invented")
    assert not rig.bridge.scope.check("round1", {aid})


def test_final_native_guard_detects_qos_loss(rig):
    rig.resources.native = lambda _: {**rig.native, "qosReadback": "QoS Enable: 0"}
    with pytest.raises(PolicyBlocked): rig.apply()
    assert not rig.calls


def test_evidence_expiration_removes_positive_claims(rig):
    aid = rig.apply()
    rig.install(aid)
    assert rig.bridge.verify_effect(aid)["effectVerified"]
    rig.clock[0] = 128
    assert not rig.bridge.view(aid)["effectVerified"]
    assert not rig.bridge.view(aid)["installed"]


def test_slow_effect_cannot_refresh_stale_installation(rig):
    aid = rig.apply()
    _, effect = rig.install(aid)
    original = rig.resources.effect_windows
    def slow(record):
        rig.clock[0] = 130
        for role in ("target", "control"):
            for w in effect[role]:
                w["startedAt"], w["finishedAt"] = 120, 130
        effect["trace"]["startedAt"], effect["trace"]["finishedAt"] = 120, 130
        for packet in effect["trace"]["packets"]: packet["timestamp"] = 125
        return original(record)
    rig.resources.effect_windows = slow
    with pytest.raises(PolicyBlocked): rig.bridge.verify_effect(aid)
    assert not rig.bridge.view(aid)["effectVerified"]
    assert not rig.bridge.view(aid)["installed"]


def test_effect_view_requires_fresh_installed_evidence(rig):
    aid = rig.apply()
    rig.install(aid)
    rig.bridge.verify_effect(aid)
    record = rig.journal.get(aid)
    record["effectEvidence"]["observedAt"] = 130
    rig.journal.transition(aid, {"effect_verified"}, "effect_verified", effectEvidence=record["effectEvidence"])
    rig.clock[0] = 130
    assert not rig.bridge.view(aid)["effectVerified"]


@pytest.mark.parametrize("change", ["epoch", "transaction", "slow_final_read"])
def test_effect_rechecks_native_identity_after_collection(rig, change):
    aid = rig.apply()
    receipt, _ = rig.install(aid)
    original = rig.resources.effect_windows
    def collect(record):
        if change == "epoch": rig.native["upf"]["epoch"] = "restarted"
        if change == "transaction":
            receipt["pfcp"]["sequence"] = receipt["pfcp"]["responseSequence"] = 10
        if change == "slow_final_read":
            def slow(_):
                rig.clock[0] = 130
                rig.native["upf"]["observedAt"] = 130
                receipt["observedAt"] = 130
                return deepcopy(rig.native)
            rig.resources.native = slow
        return original(record)
    rig.resources.effect_windows = collect
    with pytest.raises(PolicyBlocked): rig.bridge.verify_effect(aid)
    assert not rig.bridge.view(aid)["effectVerified"]


@pytest.mark.parametrize("stage", ["baseline", "effect"])
@pytest.mark.parametrize("uid", [None, "replacement-pod"])
def test_missing_or_replaced_receiver_uid_rejected(rig, stage, uid):
    if stage == "baseline":
        rig.baseline["target"][0]["receiverPodUid"] = uid
        with pytest.raises(PolicyBlocked): rig.apply()
        assert not rig.calls
    else:
        aid = rig.apply()
        _, effect = rig.install(aid)
        effect["control"][0]["receiverPodUid"] = uid
        with pytest.raises(PolicyBlocked): rig.bridge.verify_effect(aid)


@pytest.mark.parametrize("delete_first", [True, False])
def test_restart_delete_inflight_reconciles_get_only(rig, delete_first):
    aid = rig.apply()
    rig.journal.transition(aid, {"accepted"}, "delete_inflight", deleteRequestedAt=100)
    calls = []
    def transport(method, *_):
        calls.append(method)
        return 404, {}, b'{"cause":"APPLICATION_SESSION_CONTEXT_NOT_FOUND"}'
    rig.adapter.transport = transport
    rig.resources.restoration = lambda *_: True
    if delete_first:
        assert rig.bridge.delete_owned("round1")[0]["requiresPduTermination"]
    result = rig.bridge.reconcile_cleanup("round1")
    assert result[0]["cleanupState"] == "released" and calls == ["GET"]


def test_uncertain_delete_stays_owned_when_official_resource_remains(rig):
    aid = rig.apply()
    rig.journal.transition(aid, {"accepted"}, "delete_inflight", deleteRequestedAt=100)
    calls = []
    rig.adapter.transport = lambda method, *_: (calls.append(method) or (200, {}, b'{}'))
    rig.resources.restoration = lambda *_: True
    with pytest.raises(PolicyBlocked): rig.bridge.reconcile_cleanup("round1")
    assert rig.journal.get(aid)["state"] == "delete_unknown" and calls == ["GET"]


def test_unknown_lost_post_requires_pdu_termination_no_retry(rig):
    rig.adapter.transport = lambda *_: (_ for _ in ()).throw(TimeoutError())
    aid = rig.apply()
    assert rig.bridge.view(aid)["cleanupState"] == "outcome_unknown"
    assert rig.bridge.delete_owned("round1")[0]["requiresPduTermination"]
    assert rig.apply() == aid


def test_disabled_profile_and_ai_without_real_proposal_block(rig):
    proposal = rig.bridge.static_proposal(rig.snapshot, rig.binding["supi"])
    with pytest.raises(PolicyBlocked): rig.bridge.apply(rig.snapshot, proposal, strategy="ai")
    rig.bridge.enabled = False
    assert rig.bridge.candidates(rig.snapshot) == []
    with pytest.raises(PolicyBlocked): rig.bridge.apply(rig.snapshot, proposal, strategy="static")


@pytest.mark.parametrize("fault", ["missing", "unknown", "forged_snapshot", "exception", "boolean", "schema",
                                   "scope", "bool_scope", "profile", "stale", "future", "nan", "bool_time", "unaccepted", "empty_id"])
def test_commissioning_gate_fails_closed(rig, fault):
    if fault in {"missing", "forged_snapshot"}:
        rig.bridge.commissioning_verifier = None
        rig.snapshot["commissioningProof"] = deepcopy(rig.commissioned)
        rig.snapshot["capabilities"] = {"aiPolicy": True, "staticPolicy": True}
    elif fault == "unknown": rig.bridge.commissioning_verifier = lambda *_: None
    elif fault == "exception": rig.bridge.commissioning_verifier = lambda *_: (_ for _ in ()).throw(OSError())
    elif fault == "boolean": rig.bridge.commissioning_verifier = lambda *_: True
    elif fault == "schema": rig.commissioned["schemaVersion"] = "cityverse.policy-commissioning/v2"
    elif fault == "scope": rig.commissioned["scope"]["totalUes"] = 25
    elif fault == "bool_scope": rig.commissioned["scope"]["maxPolicies"] = True
    elif fault == "profile": rig.commissioned["scope"]["profileId"] = "unknown"
    elif fault == "stale": rig.commissioned["expiresAt"] = 100
    elif fault == "future": rig.commissioned["acceptedAt"] = 101
    elif fault == "nan": rig.commissioned["expiresAt"] = float("nan")
    elif fault == "bool_time": rig.commissioned["acceptedAt"] = True
    elif fault == "unaccepted": rig.commissioned["status"] = "accepted"
    elif fault == "empty_id": rig.commissioned["proofId"] = " "
    assert rig.bridge.candidates(rig.snapshot) == []
    with pytest.raises(PolicyBlocked): rig.bridge.static_proposal(rig.snapshot, rig.binding["supi"])
    assert rig.calls == []


def test_commissioning_revoked_after_baseline_prevents_post(rig):
    proposal = rig.bridge.static_proposal(rig.snapshot, rig.binding["supi"])
    def revoke(*_):
        rig.bridge.commissioning_verifier = lambda *_: None
        return deepcopy(rig.baseline)
    rig.resources.baseline = revoke
    with pytest.raises(PolicyBlocked): rig.bridge.apply(rig.snapshot, proposal, strategy="static")
    assert not rig.calls


def test_expired_commissioning_does_not_block_owned_cleanup(rig):
    aid = rig.apply()
    rig.bridge.commissioning_verifier = None
    assert rig.bridge.candidates(rig.snapshot) == []
    rig.bridge.delete_owned("round1")
    assert rig.calls[-1][0] == "POST" and rig.calls[-1][1].endswith("/delete")
    assert rig.journal.get(aid)["state"] == "delete_accepted"


def test_apply_rejects_swapped_lease_cohort_before_native_or_adapter_calls(rig):
    def leased(snapshot, digest):
        identities = []
        for row in snapshot["perUe"]:
            identities.append({"supi": row["supi"], "slice": row["slice"], "generation": 1,
                "podUid": row["podUid"], "ip": row["ueIp"], "sessionId": row["sessionId"],
                "interface": row["tun"], "upf": row["upf"], "smContextRef": "ctx-" + row["supi"],
                "pfcpSeid": "1", "dnn": "internet", "sst": 1, "sd": "000001", "upfEpoch": "epoch"})
        for row, identity in zip(snapshot["perUe"], identities):
            row.update({"smContextRef": identity["smContextRef"], "pfcpSeid": "1", "dnn": "internet",
                        "sst": 1, "sd": "000001", "upfEpoch": "epoch"})
        snapshot["fleetLease"] = {"generation": 1, "fleetDigest": digest,
            "counts": {"embb": 2, "urllc": 0, "mmtc": 0, "v2x": 0},
            "supis": sorted(row["supi"] for row in identities),
            "identities": sorted(identities, key=lambda row: row["supi"])}
    leased(rig.snapshot, "a" * 64)
    expected = deepcopy(rig.snapshot)
    proposal = rig.bridge.static_proposal(expected, rig.binding["supi"])
    rig.snapshot["fleetLease"]["fleetDigest"] = "b" * 64
    with pytest.raises(PolicyBlocked, match="cohort"):
        rig.bridge.apply(expected, proposal, strategy="static")
    assert rig.calls == []
