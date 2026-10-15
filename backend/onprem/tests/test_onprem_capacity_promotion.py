"""Synthetic receipt verification tests; these are not live 100-UE evidence."""
import hashlib
import json

import pytest

from backend.onprem.scenarios.capacity_promotion import (
    CapacityPromotionRejected, PROMOTION_SCOPE, verify_capacity_promotion)
from backend.onprem.scenarios.calibration_manifest import inspect_manifest
from backend.onprem.policy.capacity_performance import criteria_metadata
from backend.onprem.scenarios.workload_plan import PROFILE_ID
from backend.onprem.tests.test_onprem_calibration_manifest import capacity_bundle, encode


def receipt_bundle():
    manifest, artifacts = capacity_bundle()
    raw = encode(manifest)
    fingerprint = hashlib.sha256(json.dumps(
        manifest["runtime"], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"manifest_bytes": raw, "read_receipt": artifacts.__getitem__,
            "expected_runtime_fingerprint": fingerprint}


def test_complete_receipts_produce_narrow_grant_without_key():
    grant = verify_capacity_promotion(**receipt_bundle())
    assert grant.verified_max_ues == 5
    assert grant.profile_id == PROFILE_ID and grant.scope == PROMOTION_SCOPE
    assert grant.evidence_id == hashlib.sha256(receipt_bundle()["manifest_bytes"]).hexdigest()


def test_rehashed_incomplete_receipt_set_fails_closed():
    args = receipt_bundle()
    manifest = json.loads(args["manifest_bytes"])
    manifest["receipts"] = manifest["receipts"][:1]
    args["manifest_bytes"] = encode(manifest)
    with pytest.raises(CapacityPromotionRejected, match="incomplete"):
        verify_capacity_promotion(**args)


def test_changed_receipt_fails_hash_verification():
    manifest, artifacts = capacity_bundle()
    ref = manifest["receipts"][0]["result"]["ref"]
    artifacts[ref] += b" "
    args = receipt_bundle()
    args["read_receipt"] = artifacts.__getitem__
    with pytest.raises(CapacityPromotionRejected, match="incomplete|invalid"):
        verify_capacity_promotion(**args)


def test_old_runtime_manifest_cannot_grant_on_different_live_runtime():
    args = receipt_bundle()
    args["expected_runtime_fingerprint"] = "e" * 64
    with pytest.raises(CapacityPromotionRejected, match="live runtime"):
        verify_capacity_promotion(**args)


@pytest.mark.parametrize("candidate,prior", [(100, 50), (250, 100), (500, 250)])
def test_future_high_ceiling_stage_chain_reaches_receipt_gate(candidate, prior):
    manifest = {"version": 2, "profileId": PROFILE_ID, "candidateCeiling": candidate,
        "priorCeiling": prior, "capacityCriteria": criteria_metadata(),
        "runtime": {"mode": "kubeadm", "context": "ctx", "namespace": "ns",
                    "images": {name: name + "@sha256:" + "a" * 64
                               for name in ("ue", "init", "traffic", "upf")}},
        "receipts": []}
    with pytest.raises(ValueError, match="bounded calibration trials"):
        inspect_manifest(encode(manifest), lambda _: b"")
