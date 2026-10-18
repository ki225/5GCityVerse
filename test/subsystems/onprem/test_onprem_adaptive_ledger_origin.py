"""Synthetic source binding; no fixture here is a live capacity receipt."""
import hashlib
import json
import sqlite3

import pytest

from backend.onprem.agents.startup import AdaptiveStartupBlocked, _verify_ledger_receipts
from backend.onprem.storage.rounds import RoundLedger
from test.subsystems.onprem.test_onprem_capacity_100_shards import manifest_bundle


def completed_fixture(tmp_path):
    mixed = ["baseline", "concert", "typhoon", "accident", "medical", "iot_surge"]
    groups = [[name] * 100 for name in ("baseline", "typhoon", "accident", "iot_surge")]
    groups.append([mixed[index % 6] for index in range(100)])
    manifest, artifacts = manifest_bundle(groups)
    ledger = RoundLedger(tmp_path / "rounds.sqlite3")
    with sqlite3.connect(ledger.path) as db:
        for index, entry in enumerate(manifest["receipts"]):
            result = json.loads(artifacts[entry["result"]["ref"]])
            cleanup = json.loads(artifacts[entry["cleanup"]["ref"]])
            durable = {**result, "stage": "completed", "sequence": cleanup["sequence"],
                       "cleanupStatus": "verified", "releaseProof": cleanup["releaseProof"],
                       "actions": result["actions"] + [{"kind": "ue_stop", "accepted": True}]}
            cleanup["actions"] = durable["actions"]
            cleanup_raw = json.dumps(cleanup, sort_keys=True).encode()
            entry["cleanup"]["sha256"] = hashlib.sha256(cleanup_raw).hexdigest()
            artifacts[entry["cleanup"]["ref"]] = cleanup_raw
            db.execute("INSERT INTO rounds(round_id, request_id, fingerprint, snapshot, released) "
                       "VALUES (?, ?, ?, ?, 1)", (result["roundId"], f"request-{index}",
                                              "synthetic", json.dumps(durable)))
    return manifest, artifacts, ledger


def verify(manifest, artifacts, ledger):
    _verify_ledger_receipts(json.dumps(manifest).encode(), artifacts.__getitem__, ledger)


def rewrite_result(manifest, artifacts, index, mutate):
    descriptor = manifest["receipts"][index]["result"]
    value = json.loads(artifacts[descriptor["ref"]])
    mutate(value)
    raw = json.dumps(value, sort_keys=True).encode()
    descriptor["sha256"] = hashlib.sha256(raw).hexdigest()
    artifacts[descriptor["ref"]] = raw


def test_all_five_capacity_receipts_match_completed_local_ledger(tmp_path):
    manifest, artifacts, ledger = completed_fixture(tmp_path)
    verify(manifest, artifacts, ledger)
    assert ledger.completed_snapshot(json.loads(artifacts[manifest["receipts"][0]["result"]["ref"]])["roundId"])["stage"] == "completed"


@pytest.mark.parametrize("fault", ["forged_measurement", "cross_round_identity", "missing_round",
                                    "unreleased_round", "failed_round", "altered_action",
                                    "altered_cleanup"])
def test_capacity_origin_rejects_forged_or_unfinished_round(tmp_path, fault):
    manifest, artifacts, ledger = completed_fixture(tmp_path)
    first = manifest["receipts"][0]
    round_id = json.loads(artifacts[first["result"]["ref"]])["roundId"]
    if fault == "forged_measurement":
        rewrite_result(manifest, artifacts, 0,
                       lambda value: value["measurements"][0].update(receivedUplinkMbps=999))
    elif fault == "cross_round_identity":
        rewrite_result(manifest, artifacts, 0,
                       lambda value: value["perUe"][0].update(podUid="foreign-pod-epoch"))
    elif fault == "altered_action":
        rewrite_result(manifest, artifacts, 0,
                       lambda value: value["actions"][0].update(token="f" * 32))
    elif fault == "altered_cleanup":
        descriptor = first["cleanup"]
        value = json.loads(artifacts[descriptor["ref"]])
        value["releaseProof"]["trafficStopped"] = False
        raw = json.dumps(value).encode()
        descriptor["sha256"] = hashlib.sha256(raw).hexdigest()
        artifacts[descriptor["ref"]] = raw
    else:
        with sqlite3.connect(ledger.path) as db:
            if fault == "missing_round":
                db.execute("DELETE FROM rounds WHERE round_id=?", (round_id,))
            elif fault == "unreleased_round":
                db.execute("UPDATE rounds SET released=0 WHERE round_id=?", (round_id,))
            else:
                row = db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (round_id,)).fetchone()
                durable = json.loads(row[0])
                durable["executionOutcome"] = "failed"
                db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?",
                           (json.dumps(durable), round_id))
    with pytest.raises(AdaptiveStartupBlocked, match="completed local rounds"):
        verify(manifest, artifacts, ledger)
