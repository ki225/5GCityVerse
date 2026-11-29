"""Decode complete JSON with the original stdlib compatibility fallback."""
from __future__ import annotations

import json
import sys


try:
    import msgspec
except ImportError:
    msgspec = None


_DECODE_ERRORS = ((msgspec.DecodeError,) if msgspec is not None else ()) + (
    UnicodeEncodeError, RecursionError)


def parser_policy():
    return (sys.get_int_max_str_digits(), sys.getrecursionlimit())

def requires_legacy_decode(raw, policy):
    # SQLite snapshots are str. Other JSON encodings keep their original path.
    if type(raw) is not str:
        return True
    limit = policy[0]
    if limit == 0 or len(raw) <= limit:
        return False
    # Skipped integers must obey CPython's dynamic decimal conversion limit.
    # Quoted digits / floats may also match: only stdlib decides validity.
    return '0' * (limit + 1) in raw.translate(_DIGIT_TRANSLATION)


_DIGIT_TRANSLATION = str.maketrans('0123456789', '0000000000')

def decode_compatible(raw,accelerated,fallback,*,policy,current_policy,errors):
    """One fast/stdlib fallback mechanism; callers own schema and parser policy."""
    if accelerated is None or requires_legacy_decode(raw,policy):
        return fallback(raw)
    try:
        value=accelerated(raw)
    except errors:
        return fallback(raw)
    return fallback(raw) if current_policy()!=policy else value

class FullDecoder:
    """Complete, untyped trees; no projection, encoding, caching or coercion."""

    def __init__(self):
        # Match CPython's decimal-to-float conversion, including the last bits.
        self.generic = (msgspec.json.Decoder(float_hook=float).decode
                        if msgspec is not None else None)

    def loads(self,raw):
        policy=parser_policy()
        return decode_compatible(raw,self.generic,json.loads,policy=policy,
            current_policy=parser_policy,errors=_DECODE_ERRORS)



_DEFAULT_DECODER = FullDecoder()


def decode_full(raw):
    """Return the full decoded value, or the original stdlib result/error."""
    return _DEFAULT_DECODER.loads(raw)

def canonical_json(value, *, strict=True):
    """Canonical compact text; strictness is part of the persisted wire contract."""
    return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=not strict)

def text_sha256(text):
    import hashlib
    return hashlib.sha256(text.encode()).hexdigest()

def canonical_sha256(value, *, strict=True):
    return text_sha256(canonical_json(value,strict=strict))


def same_persisted(left, right):
    """True when both values have the same persisted (stored-JSON) form.

    The one comparison for a receipt/evidence/demand value that is checked against
    its stored copy: tuple equals list, key order is irrelevant, bool/int/float and
    str/number stay distinct (as they do once stored). A value that cannot be
    persisted (NaN/Infinity, non-JSON objects) is never equal to anything.
    """
    try:
        return canonical_json(left) == canonical_json(right)
    except (TypeError, ValueError):
        return False
