"""Product functions grouped by responsibility; composed by orchestration.bootstrap."""
from __future__ import annotations
from datetime import datetime
from datetime import timezone
from typing import Any
import time


def timestamp(value: float | None = None) -> str:
    return datetime.fromtimestamp(time.time() if value is None else value, timezone.utc).isoformat()


def seconds(value: Any) -> float:
    if not isinstance(value, str):
        raise ValueError("observation timestamp must be ISO 8601")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("observation timestamp must include timezone")
    return dt.timestamp()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def epoch_millis() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)
