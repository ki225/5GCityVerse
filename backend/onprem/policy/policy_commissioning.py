"""External commissioning authority verification; never signs or promotes capability."""
from __future__ import annotations

import base64
from copy import deepcopy
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import re
import time

from cryptography.hazmat.primitives.serialization import load_pem_public_key
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from backend.onprem.policy.round_policy import COMMISSION_SCOPE


class CommissioningRejected(ValueError):
    pass


def _read(path, limit):
    path = Path(path)
    if not path.is_absolute() or not path.is_file():
        raise CommissioningRejected("Pinned commissioning artifact is unavailable")
    raw = path.read_bytes()
    if not raw or len(raw) > limit:
        raise CommissioningRejected("Commissioning artifact size is invalid")
    return raw


def _json(raw):
    def pairs(rows):
        value = {}
        for key, item in rows:
            if key in value:
                raise CommissioningRejected("Duplicate commissioning field")
            value[key] = item
        return value
    try:
        return json.loads(raw, object_pairs_hook=pairs, parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        raise CommissioningRejected("Commissioning JSON is invalid") from None


def _verify(public_key, raw, signature):
    try:
        public_key.verify(base64.b64decode(signature, validate=True), raw)
    except Exception:
        raise CommissioningRejected("Commissioning signature is invalid") from None


def load_commissioning_verifier(*, manifest, manifest_sha256, manifest_signature, public_key,
                                public_key_sha256, revocations, revocations_signature,
                                expected_runtime_fingerprint, clock=time.time):
    """Return a read-only verifier backed by externally signed, pinned artifacts."""
    for value in (manifest_sha256, public_key_sha256, expected_runtime_fingerprint):
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
            raise CommissioningRejected("Pinned commissioning digest is invalid")
    manifest_raw, key_raw = _read(manifest, 65536), _read(public_key, 8192)
    if hashlib.sha256(manifest_raw).hexdigest() != manifest_sha256:
        raise CommissioningRejected("Commissioning manifest pin mismatch")
    if hashlib.sha256(key_raw).hexdigest() != public_key_sha256:
        raise CommissioningRejected("Commissioning trust-root pin mismatch")
    try:
        key = load_pem_public_key(key_raw)
    except Exception:
        raise CommissioningRejected("Commissioning trust root is invalid") from None
    if not isinstance(key, Ed25519PublicKey):
        raise CommissioningRejected("Commissioning trust root must be Ed25519")
    _verify(key, manifest_raw, _read(manifest_signature, 1024))
    revoked_raw = _read(revocations, 65536)
    _verify(key, revoked_raw, _read(revocations_signature, 1024))
    document, revoked = _json(manifest_raw), _json(revoked_raw)
    required = {"schemaVersion", "proofId", "issuer", "status", "scope", "acceptedAt", "expiresAt",
                "runtimeFingerprint", "receiptSha256"}
    if not isinstance(document, dict) or set(document) != required:
        raise CommissioningRejected("Commissioning manifest schema is invalid")
    if (document["schemaVersion"] != "cityverse.policy-commissioning/v1"
            or document["status"] != "independently_accepted"
            or document["scope"] != COMMISSION_SCOPE
            or not isinstance(document["proofId"], str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", document["proofId"])
            or not isinstance(document["issuer"], str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", document["issuer"])
            or document["runtimeFingerprint"] != expected_runtime_fingerprint):
        raise CommissioningRejected("Commissioning authority or scope is invalid")
    receipts = document["receiptSha256"]
    if (not isinstance(receipts, dict) or set(receipts) != {"create", "effect", "delete", "cleanup"}
            or any(not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value) for value in receipts.values())):
        raise CommissioningRejected("Complete commissioning receipt pins are required")
    if (not isinstance(revoked, dict) or set(revoked) != {"schemaVersion", "revokedProofIds", "issuedAt", "expiresAt"}
            or revoked["schemaVersion"] != "cityverse.policy-revocations/v1"
            or not isinstance(revoked["revokedProofIds"], list)
            or any(not isinstance(value, str) for value in revoked["revokedProofIds"])):
        raise CommissioningRejected("Signed revocation artifact is invalid")
    now = clock()
    times = (document["acceptedAt"], document["expiresAt"], revoked["issuedAt"], revoked["expiresAt"])
    if any(type(value) not in (int, float) or not math.isfinite(value) for value in times):
        raise CommissioningRejected("Commissioning time bounds are invalid")
    if not (document["acceptedAt"] <= now < document["expiresAt"] and revoked["issuedAt"] <= now < revoked["expiresAt"]):
        raise CommissioningRejected("Commissioning authority evidence is expired")
    if document["proofId"] in revoked["revokedProofIds"]:
        raise CommissioningRejected("Commissioning proof is revoked")

    def verify(scope, snapshot):
        if scope != COMMISSION_SCOPE or not isinstance(snapshot, dict):
            return None
        if snapshot.get("commissioningRuntimeFingerprint") != expected_runtime_fingerprint:
            return None
        if not (document["acceptedAt"] <= clock() < min(document["expiresAt"], revoked["expiresAt"])):
            return None
        return deepcopy(document)
    return verify
