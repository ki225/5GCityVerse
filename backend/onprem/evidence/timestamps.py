"""Parse bounded observation timestamps for read-only evidence views."""

from datetime import datetime
import math


def seconds(value):
    if type(value) in (int, float) and math.isfinite(value):
        return float(value)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
            if parsed.tzinfo is not None:
                return parsed.timestamp()
        except ValueError:
            pass
    raise ValueError('Observation timestamp is invalid')
