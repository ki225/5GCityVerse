"""Canonical digest of immutable structured city values."""
import hashlib
import json
import msgspec


def digest(value: object) -> str:
    data = msgspec.to_builtins(value)
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()
