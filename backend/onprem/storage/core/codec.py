"""JSON text, digests and row decoding for persisted storage values.

Persisted JSON text and digests are byte-exact contracts: a flag change alters
stored rows and every digest derived from them. ``dumps`` therefore exposes each
``json.dumps`` flag as an explicit argument instead of picking one canonical
form, and call sites keep the flags they always used.
"""
import hashlib
import json


# Columns decoded by ``row_dict`` when the caller names none: the allocation
# journals store these two documents as JSON text next to their scalar fields.
DEFAULT_JSON_COLUMNS = {'payload_json': 'payload', 'scope_json': 'scope'}


def dumps(value, *, sort=True, compact=True, ascii=True, strict=True):
    """Equal to ``json.dumps`` with the matching flags.

    sort -> sort_keys; compact -> separators=(',', ':') (otherwise the stdlib
    default); ascii -> ensure_ascii; strict -> allow_nan=False. The defaults are
    the canonical form used by most digests.
    """
    return json.dumps(value, sort_keys=sort, separators=(',', ':') if compact else None,
                      ensure_ascii=ascii, allow_nan=not strict)


def loads(raw):
    return json.loads(raw)


def sha256_text(text):
    return hashlib.sha256(text.encode()).hexdigest()


def digest(value, **dumps_flags):
    """sha256 of ``dumps(value, **dumps_flags)``."""
    return sha256_text(dumps(value, **dumps_flags))


def key_digest(*parts, sep=':', n=None):
    """sha256 hex of the parts joined by ``sep``, truncated to ``n`` characters."""
    return hashlib.sha256(sep.join(parts).encode()).hexdigest()[:n]


def row_dict(row, json_columns=None):
    """Plain dict of a ``sqlite3.Row``; None stays None.

    ``json_columns`` maps stored column -> output key whose value is decoded
    JSON. None selects DEFAULT_JSON_COLUMNS; pass ``{}`` to decode nothing.
    Absent columns are skipped.
    """
    if row is None:
        return None
    value = dict(row)
    for column, key in (DEFAULT_JSON_COLUMNS if json_columns is None else json_columns).items():
        if column in value:
            value[key] = json.loads(value.pop(column))
    return value
