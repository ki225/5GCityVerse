"""Pure original QER/PDR/QoS replay; no UPF or SMF connection."""
from copy import deepcopy
from uuid import uuid4

import pytest

from backend.onprem.validation.native import FixtureNativeBlocked, original_snapshot, seal_native_receipt, validate_native_receipt


def _sources():
    epoch = "boot:netns:ifindex:collector"
    stamp = "2026-10-17T00:00:00+00:00"
    rows, sessions, native_sessions, qers, pdrs = [], [], [], [], []
    for index in range(100):
        seid, supi = str(index + 1), f"imsi-{index:015d}"
        rows.append({"supi": supi, "scenario": "concert", "slice": "embb",
                     "sessionId": "1", "smContextRef": f"sm-{index}", "pfcpSeid": seid,
                     "upfEpoch": epoch, "upf": "upf-embb", "sst": 1, "sd": "000001",
                     "ueIp": f"10.101.{index // 250}.{index % 250 + 1}", "tun": "tun0",
                     "podUid": str(uuid4()), "dnn": "internet"})
        qer = {"id": index + 1, "pfcpSeid": seid, "gate": 1, "qfi": 9,
               "mbrKbps": {"ul": 123_000 + index, "dl": 124_000 + index},
               "gbrKbps": {"ul": 0, "dl": 0}, "pdrIds": [index + 1]}
        pdr = {"id": index + 1, "seid": index + 1, "farId": index + 1,
               "qerIds": [index + 1], "ip": rows[-1]["ueIp"]}
        qers.append(qer); pdrs.append(pdr)
        sessions.append({"ip": rows[-1]["ueIp"], "pfcpSeid": seid,
                         "upf": "upf-embb", "evidence": "kernel-installed-pdr-far"})
        native_sessions.append({key: rows[-1][key] for key in
                                ("supi", "sessionId", "smContextRef", "pfcpSeid",
                                 "upfEpoch", "slice", "upf", "sst", "sd")}
                               | {"qers": [{key: qer[key] for key in ("id", "pdrIds", "mbrKbps")}]})
    snapshot = {"perUe": rows}
    proof = {"source": "native-upf-qer", "observedAt": stamp, "sessions": native_sessions}
    dump = {"available": True, "source": "gtp5g-netlink", "schemaVersion": "cityverse.upf/v1",
            "upf": "upf-embb", "epoch": epoch, "observedAt": stamp,
            "errors": [], "residuals": [], "sessions": sessions,
            "qers": qers, "pdrs": pdrs,
            "qosObservation": {"available": True, "errors": [], "epoch": epoch,
                               "enabled": True, "readback": "QoS Enable: 1",
                               "observedAt": stamp}}
    return snapshot, proof, {"embb": dump}


def test_original_snapshot_retains_actual_per_ue_rates_pdrs_and_qos():
    snapshot, proof, dumps = _sources()
    original = original_snapshot(snapshot, proof, dumps)
    assert len(original["perUe"]) == 100
    assert original["perUe"][0]["originalMbrKbps"] == {"ul": 123_000, "dl": 124_000}
    assert original["perUe"][99]["originalMbrKbps"] == {"ul": 123_099, "dl": 124_099}
    assert original["perUe"][0]["pdrs"][0]["qerIds"] == [1]
    assert original["qosBySlice"]["embb"]["enabled"] is True
    assert original == original_snapshot(snapshot, proof, dumps)


def test_sealed_native_receipt_replays_source_and_rejects_false_cap():
    snapshot, proof, dumps = _sources()
    snapshot.update(roundId=str(uuid4()), generation=96,
                    fleetLease={"generation": 96, "leaseId": str(uuid4())})
    from backend.onprem.validation.normal import cohort_digest
    claim = {"cohortSha256": cohort_digest(snapshot["perUe"]),
             "workloadContractDigest": "a" * 64, "fixtureCapKbps": 50}
    receipt = seal_native_receipt(snapshot, claim, proof, dumps, "original")
    assert validate_native_receipt(receipt, snapshot, claim, "original") == receipt
    for changed in (
        {**receipt, "roundId": str(uuid4())},
        {**receipt, "native": {**receipt["native"], "sourceSha256": "0" * 64}},
    ):
        with pytest.raises(FixtureNativeBlocked):
            validate_native_receipt(changed, snapshot, claim, "original")
    with pytest.raises(FixtureNativeBlocked):
        seal_native_receipt(snapshot, claim, proof, dumps, "fixture_installed")
    for qer in dumps["embb"]["qers"]:
        qer["mbrKbps"] = {"ul": 50, "dl": 50}
    for row in proof["sessions"]:
        row["qers"][0]["mbrKbps"] = {"ul": 50, "dl": 50}
    installed = seal_native_receipt(snapshot, claim, proof, dumps, "fixture_installed")
    assert validate_native_receipt(installed, snapshot, claim, "fixture_installed") == installed


@pytest.mark.parametrize("damage", ["qos_missing", "qos_false_source", "rate", "pdr", "pod",
                                     "epoch", "proof", "extra_slice", "pdr_link", "session"])
def test_original_snapshot_rejects_changed_or_incomplete_source(damage):
    snapshot, proof, dumps = _sources()
    snapshot, proof, dumps = deepcopy(snapshot), deepcopy(proof), deepcopy(dumps)
    dump = dumps["embb"]
    if damage == "qos_missing":
        dump.pop("qosObservation")
    elif damage == "qos_false_source":
        dump["qosObservation"]["readback"] = "QoS Enable: 0"
    elif damage == "rate":
        dump["qers"][0]["mbrKbps"]["ul"] = 50
    elif damage == "pdr":
        dump["pdrs"].pop()
    elif damage == "pod":
        snapshot["perUe"][0]["podUid"] = ""
    elif damage == "epoch":
        dump["epoch"] = "foreign"
    elif damage == "proof":
        proof["sessions"].pop()
    elif damage == "extra_slice":
        dumps["v2x"] = deepcopy(dump)
    elif damage == "pdr_link":
        dump["pdrs"][0]["qerIds"] = [999]
    elif damage == "session":
        dump["sessions"][0]["ip"] = "10.0.0.1"
    with pytest.raises(FixtureNativeBlocked):
        original_snapshot(snapshot, proof, dumps)
