"""JSON text, digests and row decoding for persisted storage values.

Persisted JSON text and digests are byte-exact contracts: a flag change alters
stored rows and every digest derived from them. ``dumps`` therefore exposes each
``json.dumps`` flag as an explicit argument instead of picking one canonical
form, and call sites keep the flags they always used.
"""
import json


# Columns decoded by ``row_dict`` when the caller names none: the allocation
# journals store these two documents as JSON text next to their scalar fields.


def dumps(value, *, sort=True, compact=True, ascii=True, strict=True):
    """Equal to ``json.dumps`` with the matching flags.

    sort -> sort_keys; compact -> separators=(',', ':') (otherwise the stdlib
    default); ascii -> ensure_ascii; strict -> allow_nan=False. The defaults are
    the canonical form used by most digests.
    """
    return json.dumps(value, sort_keys=sort, separators=(',', ':') if compact else None,
                      ensure_ascii=ascii, allow_nan=not strict)
