"""Define the requirements and policy for infrastructure commissioning."""
from __future__ import annotations
from dataclasses import fields, is_dataclass
from datetime import datetime
from hashlib import sha256
from typing import Mapping
import json
from backend.onprem.core.time_codec import utc


def wire(value):
    if isinstance(value, datetime):
        return utc(value).isoformat().replace("+00:00", "Z")
    if is_dataclass(value):
        return {field.name: wire(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Mapping):
        return {key: wire(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [wire(item) for item in value]
    return value


def digest(value):
    return "sha256:" + sha256(json.dumps(wire(value), sort_keys=True, separators=(",", ":"),
                                         allow_nan=False).encode()).hexdigest()
