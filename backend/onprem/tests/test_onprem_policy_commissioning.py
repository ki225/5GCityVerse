import base64
import hashlib
import json

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from backend.onprem.policy.policy_commissioning import CommissioningRejected, load_commissioning_verifier
from backend.onprem.policy.round_policy import COMMISSION_SCOPE


def rig(tmp_path, *, revoked=False):
    tmp_path.mkdir(parents=True, exist_ok=True)
    key = Ed25519PrivateKey.generate()
    public = key.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo)
    fingerprint = "a" * 64
    manifest = {"schemaVersion": "cityverse.policy-commissioning/v1", "proofId": "external-proof-1",
        "issuer": "independent-lab", "status": "independently_accepted", "scope": COMMISSION_SCOPE,
        "acceptedAt": 90, "expiresAt": 200, "runtimeFingerprint": fingerprint,
        "receiptSha256": dict.fromkeys(("create", "effect", "delete", "cleanup"), "b" * 64)}
    revocations = {"schemaVersion": "cityverse.policy-revocations/v1",
        "revokedProofIds": ["external-proof-1"] if revoked else [], "issuedAt": 95, "expiresAt": 150}
    paths = {}
    for name, value in (("manifest", manifest), ("revocations", revocations)):
        raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        paths[name] = tmp_path / (name + ".json"); paths[name].write_bytes(raw)
        paths[name + "_signature"] = tmp_path / (name + ".sig")
        paths[name + "_signature"].write_bytes(base64.b64encode(key.sign(raw)))
    paths["public_key"] = tmp_path / "authority.pem"; paths["public_key"].write_bytes(public)
    return paths | {"manifest_sha256": hashlib.sha256(paths["manifest"].read_bytes()).hexdigest(),
        "public_key_sha256": hashlib.sha256(public).hexdigest(), "expected_runtime_fingerprint": fingerprint}


def test_external_signed_manifest_requires_runtime_match(tmp_path):
    verifier = load_commissioning_verifier(**rig(tmp_path), clock=lambda: 100)
    assert verifier(COMMISSION_SCOPE, {"commissioningRuntimeFingerprint": "a" * 64})["proofId"] == "external-proof-1"
    assert verifier(COMMISSION_SCOPE, {"commissioningRuntimeFingerprint": "c" * 64}) is None


def test_revoked_or_tampered_manifest_is_rejected(tmp_path):
    with pytest.raises(CommissioningRejected, match="revoked"):
        load_commissioning_verifier(**rig(tmp_path, revoked=True), clock=lambda: 100)
    args = rig(tmp_path / "tampered")
    args["manifest"].write_bytes(args["manifest"].read_bytes() + b" ")
    with pytest.raises(CommissioningRejected, match="pin mismatch"):
        load_commissioning_verifier(**args, clock=lambda: 100)
