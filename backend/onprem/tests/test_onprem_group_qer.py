from copy import deepcopy
from datetime import datetime, timezone

import pytest

from backend.onprem.policy.group_qer import GroupQerAdapter, GroupQerBlocked
from backend.onprem.runtime.ue import SLICES


def fixture(tmp_path):
    now = 1000.0
    stamp = datetime.fromtimestamp(now, timezone.utc).isoformat()
    specs = [("imsi-1", "typhoon", "urllc"), ("imsi-2", "typhoon", "urllc"),
             ("imsi-3", "medical", "urllc"), ("imsi-4", "medical", "urllc"),
             ("imsi-5", "baseline", "embb")]
    rows = []
    for index, (supi, scenario, name) in enumerate(specs, 1):
        rows.append({"supi": supi, "scenario": scenario, "slice": name,
                     "sessionId": str(index), "smContextRef": "ctx-" + str(index),
                     "pfcpSeid": str(index + 100), "upfEpoch": "epoch-1",
                     "upf": "upf-" + name, "sst": SLICES[name]["sst"], "sd": SLICES[name]["sd"],
                     "podUid": "pod-" + str(index), "ueIp": "10.102.0." + str(index),
                     "tun": "uesimtun0", "dnn": "internet"})
    identities = [{"supi": r["supi"], "slice": r["slice"], "generation": 1,
                   "podUid": r["podUid"], "ip": r["ueIp"], "sessionId": r["sessionId"],
                   "interface": r["tun"], "upf": r["upf"], "smContextRef": r["smContextRef"],
                   "pfcpSeid": r["pfcpSeid"], "dnn": r["dnn"], "sst": r["sst"],
                   "sd": r["sd"], "upfEpoch": r["upfEpoch"]} for r in rows]
    lease = {"generation": 1, "fleetDigest": "a" * 64,
             "counts": {"embb": 1, "urllc": 4, "mmtc": 0, "v2x": 0},
             "supis": sorted(r["supi"] for r in rows), "identities": identities}
    snapshot = {"roundId": "round-1", "generation": 1, "sequence": 5,
                "policyRevision": 0, "fleetLease": lease, "perUe": rows}
    sessions = {r["supi"]: {k: r[k] for k in
                ("supi", "slice", "sessionId", "smContextRef", "pfcpSeid", "upfEpoch", "upf", "sst", "sd")}
                | {"qers": [{"id": i, "pdrIds": [i + 1000], "mbrKbps": {"ul": 1000, "dl": 1000}}]}
                for i, r in enumerate(rows, 1)}

    class Transport:
        calls = []
        fault = None
        rollback_fault = False
        fail_supi = None

        def begin(self, record, round_reader, profiles):
            return record["id"]

        def begin_restore(self, record, round_reader):
            return record["id"]

        def end(self, authority):
            pass

        def request(self, supi, uplink_kbps, downlink_kbps, *, authority, phase):
            assert authority.startswith("group-qer-") and phase in {"apply", "restore"}
            self.calls.append((supi, uplink_kbps, downlink_kbps))
            if self.rollback_fault and uplink_kbps == 1000:
                raise TimeoutError()
            if self.fail_supi == supi and uplink_kbps != 1000:
                return 502, {"matchedSessions": 1, "appliedSessions": 0, "results": []}
            if self.fault == "readback" and uplink_kbps != 1000:
                identity = sessions[supi]
                return 200, {"matchedSessions": 1, "appliedSessions": 1,
                             "uplinkMbrKbps": uplink_kbps, "downlinkMbrKbps": downlink_kbps,
                             "results": [{"status": "applied", "smContextRef": identity["smContextRef"],
                                          "sst": identity["sst"], "sd": identity["sd"]}]}
            if self.fault == "timeout" and uplink_kbps != 1000:
                sessions[supi]["qers"][0]["mbrKbps"] = {"ul": uplink_kbps, "dl": downlink_kbps}
                raise TimeoutError()
            if self.fault == "207" and uplink_kbps != 1000:
                return 207, {"matchedSessions": 2, "appliedSessions": 1, "results": []}
            sessions[supi]["qers"][0]["mbrKbps"] = {"ul": uplink_kbps, "dl": downlink_kbps}
            identity = sessions[supi]
            return 200, {"matchedSessions": 1, "appliedSessions": 1,
                         "uplinkMbrKbps": uplink_kbps, "downlinkMbrKbps": downlink_kbps,
                         "results": [{"status": "applied", "smContextRef": identity["smContextRef"],
                                      "sst": identity["sst"], "sd": identity["sd"]}]}

    transport = Transport()
    observed = {"source": "native-upf-qer", "observedAt": stamp,
                "sessions": list(sessions.values())}
    proof = {"verified": True, "source": "onprem-smf-group-qer-commissioning",
             "scope": "supi-only", "imageDigest": "registry/smf@sha256:" + "a" * 64, "observedAt": stamp,
             "profileIds": ["event-2mbps"]}
    adapter = GroupQerAdapter(tmp_path / "group.db", round_reader=lambda: snapshot,
                              native_reader=lambda _: deepcopy(observed), transport=transport,
                              capability_reader=lambda _: proof,
                              profiles={"event-2mbps": {"ul": 2000, "dl": 2000}}, clock=lambda: now)
    return adapter, snapshot, sessions, transport, proof, observed


def call(adapter, snapshot, *, event="typhoon", treatment=None, holdout=None):
    return adapter.execute(snapshot, event_id=event,
                           treatment_supis=treatment or ["imsi-1"],
                           holdout_supis=holdout or ["imsi-2"], profile_id="event-2mbps")


def test_exact_supi_installation_and_same_slice_isolation_with_cleanup(tmp_path):
    adapter, snapshot, sessions, transport, _, observed = fixture(tmp_path)
    first = call(adapter, snapshot)
    assert first["state"] == "installed" and first["effectVerified"] is False
    assert transport.calls == [("imsi-1", 2000, 2000)]
    assert all(sessions[s]["qers"][0]["mbrKbps"]["ul"] == 1000
               for s in ("imsi-2", "imsi-3", "imsi-4", "imsi-5"))
    second = call(adapter, snapshot, event="medical", treatment=["imsi-3"], holdout=["imsi-4"])
    assert second["state"] == "installed"
    result = adapter.cleanup("round-1")
    assert result["cleanupVerified"] is True
    assert all(s["qers"][0]["mbrKbps"] == {"ul": 1000, "dl": 1000} for s in sessions.values())


def test_new_cycle_can_act_after_verified_restore(tmp_path):
    adapter, snapshot, sessions, transport, _, _ = fixture(tmp_path)
    assert call(adapter, snapshot)["state"] == "installed"
    assert adapter.cleanup("round-1")["cleanupVerified"] is True
    snapshot["sequence"] += 1
    assert call(adapter, snapshot, event="medical", treatment=["imsi-3"],
                holdout=["imsi-4"])["state"] == "installed"
    assert adapter.cleanup("round-1")["cleanupVerified"] is True
    assert all(s["qers"][0]["mbrKbps"] == {"ul": 1000, "dl": 1000} for s in sessions.values())


def test_cleanup_after_result_sequence_advance_and_restart_reads_native_again(tmp_path):
    adapter, snapshot, sessions, transport, proof, observed = fixture(tmp_path)
    assert call(adapter, snapshot)["state"] == "installed"
    snapshot["sequence"] += 7
    snapshot["policyRevision"] += 1
    restarted = GroupQerAdapter(adapter.path, round_reader=lambda: snapshot,
        native_reader=lambda _: deepcopy(observed), transport=transport,
        capability_reader=lambda _: proof,
        profiles={"event-2mbps": {"ul": 2000, "dl": 2000}}, clock=lambda: 1000.0)
    assert restarted.cleanup("round-1")["cleanupVerified"] is True
    assert sessions["imsi-1"]["qers"][0]["mbrKbps"] == {"ul": 1000, "dl": 1000}
    sessions["imsi-1"]["qers"][0]["mbrKbps"] = {"ul": 2000, "dl": 2000}
    result = restarted.cleanup("round-1")
    assert result["cleanupVerified"] is False
    assert result["actions"][0]["state"] == "quarantined"


def test_cleanup_after_owner_change_never_restores_other_ue(tmp_path):
    adapter, snapshot, _, transport, _, _ = fixture(tmp_path)
    assert call(adapter, snapshot)["state"] == "installed"
    snapshot["perUe"][0]["smContextRef"] = "replacement-context"
    result = adapter.cleanup("round-1")
    assert result["cleanupVerified"] is False
    assert result["actions"][0]["state"] == "quarantined"
    assert transport.calls == [("imsi-1", 2000, 2000)]


@pytest.mark.parametrize("treatment,holdout", [(["imsi-1", "imsi-3"], ["imsi-2"]),
                                             (["imsi-1"], ["imsi-3"]),
                                             (["imsi-1"], ["imsi-2", "imsi-5"]),
                                             (["imsi-1"], ["imsi-1"])])
def test_wrong_or_duplicate_event_membership_writes_nothing(tmp_path, treatment, holdout):
    adapter, snapshot, _, transport, _, _ = fixture(tmp_path)
    with pytest.raises(GroupQerBlocked):
        call(adapter, snapshot, treatment=treatment, holdout=holdout)
    assert transport.calls == []


@pytest.mark.parametrize("change", ["sst", "sd", "sessionId", "pfcpSeid", "upfEpoch", "smContextRef", "extra", "missing", "qer"])
def test_native_identity_or_completeness_blocks_before_write(tmp_path, change):
    adapter, snapshot, _, transport, _, observed = fixture(tmp_path)
    if change == "extra":
        observed["sessions"].append({**deepcopy(observed["sessions"][0]), "supi": "imsi-extra"})
    elif change == "missing":
        observed["sessions"].pop()
    elif change == "qer":
        observed["sessions"][0]["qers"] = []
    else:
        observed["sessions"][0][change] = "wrong"
    with pytest.raises(GroupQerBlocked):
        call(adapter, snapshot)
    assert transport.calls == []


@pytest.mark.parametrize("fault", ["207", "timeout"])
def test_partial_or_unknown_apply_quarantines_even_after_restore(tmp_path, fault):
    adapter, snapshot, sessions, transport, _, _ = fixture(tmp_path)
    transport.fault = fault
    result = call(adapter, snapshot)
    assert result["state"] == "quarantined" and result["installed"] is False
    assert result["attempts"][0]["pfcpAccepted"] is False
    assert sessions["imsi-1"]["qers"][0]["mbrKbps"] == {"ul": 1000, "dl": 1000}
    assert adapter.cleanup("round-1")["cleanupVerified"] is False


def test_unknown_apply_and_unknown_restore_quarantine(tmp_path):
    adapter, snapshot, _, transport, _, _ = fixture(tmp_path)
    transport.fault = "timeout"
    transport.rollback_fault = True
    result = call(adapter, snapshot)
    assert result["state"] == "quarantined"
    assert adapter.available(snapshot) is False
    assert adapter.cleanup("round-1")["cleanupVerified"] is False
    assert len(transport.calls) == 2


def test_second_supi_failure_restores_first_and_holdout_untouched(tmp_path):
    adapter, snapshot, sessions, transport, _, observed = fixture(tmp_path)
    # Three typhoon UEs: two treatment, one fixed holdout.
    extra = deepcopy(snapshot["perUe"][1])
    extra["supi"] = "imsi-6"
    extra["smContextRef"] = "ctx-6"
    extra["pfcpSeid"] = "106"
    extra["sessionId"] = "6"
    extra["podUid"] = "pod-6"
    extra["ueIp"] = "10.102.0.6"
    snapshot["perUe"].append(extra)
    lease = snapshot["fleetLease"]
    lease["supis"].append("imsi-6")
    identity = deepcopy(lease["identities"][1])
    identity.update(supi="imsi-6", smContextRef="ctx-6", pfcpSeid="106",
                    sessionId="6", podUid="pod-6", ip="10.102.0.6")
    lease["identities"].append(identity)
    lease["counts"]["urllc"] = 5
    sessions["imsi-6"] = deepcopy(sessions["imsi-2"])
    sessions["imsi-6"].update(supi="imsi-6", smContextRef="ctx-6", pfcpSeid="106", sessionId="6")
    sessions["imsi-6"]["qers"][0]["id"] = 6
    observed["sessions"].append(sessions["imsi-6"])
    transport.fail_supi = "imsi-6"
    result = call(adapter, snapshot, treatment=["imsi-1", "imsi-6"], holdout=["imsi-2"])
    assert result["state"] == "restored"
    assert [c[0] for c in transport.calls] == ["imsi-1", "imsi-6", "imsi-6", "imsi-1"]
    assert all(s["qers"][0]["mbrKbps"]["ul"] == 1000 for s in sessions.values())


def test_http_200_without_native_readback_rolls_back(tmp_path):
    adapter, snapshot, _, transport, _, _ = fixture(tmp_path)
    transport.fault = "readback"
    result = call(adapter, snapshot)
    assert result["state"] == "restored" and result["installed"] is False
    assert result["attempts"][0]["pfcpAccepted"] is True


def test_swapped_lease_cohort_rejected_before_write(tmp_path):
    adapter, snapshot, _, transport, _, _ = fixture(tmp_path)
    snapshot["fleetLease"]["identities"][0]["pfcpSeid"] = "wrong"
    with pytest.raises(GroupQerBlocked):
        call(adapter, snapshot)
    assert transport.calls == []


def test_missing_live_capability_fails_closed(tmp_path):
    adapter, snapshot, _, transport, proof, _ = fixture(tmp_path)
    proof["verified"] = False
    with pytest.raises(GroupQerBlocked):
        call(adapter, snapshot)
    assert transport.calls == []


def test_round_revision_change_fails_before_write(tmp_path):
    adapter, snapshot, _, transport, _, _ = fixture(tmp_path)
    stale = deepcopy(snapshot)
    snapshot["sequence"] += 1
    with pytest.raises(GroupQerBlocked):
        call(adapter, stale)
    assert transport.calls == []


def test_intent_is_durable_before_transport_write(tmp_path):
    adapter, snapshot, _, transport, _, _ = fixture(tmp_path)
    original = transport.request

    def inspect(supi, ul, dl, *, authority, phase):
        rows = adapter._records("round-1")
        assert len(rows) == 1 and rows[0]["state"] == "applying"
        assert rows[0]["attemptedSupis"] == [supi]
        return original(supi, ul, dl, authority=authority, phase=phase)

    transport.request = inspect
    assert call(adapter, snapshot)["installed"] is True
