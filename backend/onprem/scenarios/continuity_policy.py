"""T01 handoff authority: retaining a connection does not permit rebuilding it.

The nullable interruption budget means no transition budget has been approved;
it is not a promise of zero interruption. Historical policies remain readable
by their diagnostic projections, but are not executable admission authority.
"""
from __future__ import annotations


def public_continuity_policy():
    return {"allowSessionRebuild": False, "maximumInterruptionSeconds": None}


def require_continuity_policy(value, *, internal=False):
    expected = ({"allow_session_rebuild": False, "maximum_interruption_seconds": None}
                if internal else public_continuity_policy())
    flag = "allow_session_rebuild" if internal else "allowSessionRebuild"
    if (type(value) is not dict or set(value) != set(expected)
            or value.get(flag) is not False or value != expected):
        raise ValueError("session.rebuild_not_authorized")
    return dict(expected)


def internal_continuity_policy(value):
    require_continuity_policy(value)
    return {"allow_session_rebuild": False, "maximum_interruption_seconds": None}
