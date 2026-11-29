"""Decode only ownership metadata; native evidence uses its original decoder."""
from __future__ import annotations
import json
from typing import Any
from backend.onprem.core.json_codec import parser_policy
import math
from backend.onprem.core.json_codec import decode_compatible

try:
    import msgspec
except ImportError:
    msgspec = None


if msgspec is not None:
    class _Ue(msgspec.Struct):
        supi: Any = msgspec.UNSET
        scenario: Any = msgspec.UNSET
        slice: Any = msgspec.UNSET
        podUid: Any = msgspec.UNSET

    class _Action(msgspec.Struct):
        id: Any = msgspec.UNSET
        kind: Any = msgspec.UNSET
        mode: Any = msgspec.UNSET
        token: Any = msgspec.UNSET
        jobs: Any = msgspec.UNSET
        stage: Any = msgspec.UNSET
        cleanupVerified: Any = msgspec.UNSET
        shardIndex: Any = msgspec.UNSET
        shardCount: Any = msgspec.UNSET
        workload: Any = msgspec.UNSET
        offeredBySupi: Any = msgspec.UNSET
        aggregateKbps: Any = msgspec.UNSET
        bindings: Any = msgspec.UNSET
        executionMode: Any = msgspec.UNSET
        detachedReservation: Any = msgspec.UNSET
        workerDiagnostics: Any = msgspec.UNSET

    class _Snapshot(msgspec.Struct):
        roundId: Any = msgspec.UNSET
        generation: Any = msgspec.UNSET
        stage: Any = msgspec.UNSET
        executionOutcome: Any = msgspec.UNSET
        fleetLease: Any = msgspec.UNSET
        trafficMode: Any = msgspec.UNSET
        allocation: Any = msgspec.UNSET
        serviceRequirements: Any = msgspec.UNSET
        resolvedRequirements: Any = msgspec.UNSET
        populationRevision: Any = msgspec.UNSET
        populationPending: Any = msgspec.UNSET
        perUe: list[_Ue] = msgspec.UNSET
        actions: list[_Action] = msgspec.UNSET

    _CONTROL_DECODER = msgspec.json.Decoder(_Snapshot)
    _ROOT_FIELDS = frozenset(_Snapshot.__struct_fields__) - {'perUe', 'actions'}
    _ACTION_FIELDS = frozenset(_Action.__struct_fields__) - {'workerDiagnostics'}
else:
    _CONTROL_DECODER = None
    _ROOT_FIELDS = _ACTION_FIELDS = frozenset()


def decode_control(raw,*,root_fields,action_fields):
    policy=parser_policy()
    if (_CONTROL_DECODER is None or frozenset(root_fields)!=_ROOT_FIELDS or frozenset(action_fields)!=_ACTION_FIELDS):
        return json.loads(raw)
    decode=(lambda text:msgspec.to_builtins(_CONTROL_DECODER.decode(text))) if _CONTROL_DECODER is not None else None
    errors=(msgspec.DecodeError,) if msgspec is not None else ()
    return decode_compatible(raw,decode,json.loads,policy=policy,current_policy=parser_policy,errors=errors)

"""Full report JSON plus conservative non-finite tracking for strict writes."""

try:
    import msgspec
except ImportError:
    msgspec = None


def decode_checked_report(raw):
    """Full reports, original numeric semantics, and conservative nonfinite tracking."""
    policy=parser_policy()
    nonfinite=False
    finite,convert=math.isfinite,float
    original_constant=json.JSONDecoder().parse_constant
    def number(text):
        nonlocal nonfinite
        value=convert(text)
        nonfinite=nonfinite or not finite(value)
        return value
    def constant(text):
        nonlocal nonfinite
        nonfinite=True
        return original_constant(text)
    def legacy(text):return json.loads(text,parse_float=number,parse_constant=constant)
    decode=msgspec.json.Decoder(float_hook=number).decode if msgspec is not None else None
    errors=((msgspec.DecodeError,) if msgspec is not None else ())+(UnicodeEncodeError,RecursionError)
    value=decode_compatible(raw,decode,legacy,policy=policy,current_policy=parser_policy,errors=errors)
    return value,nonfinite


"""Narrow display scope; never native evidence or mutation authority."""

try:
    import msgspec
except ImportError:
    msgspec = None


if msgspec is not None:
    class _Scope(msgspec.Struct):
        roundId: Any = msgspec.UNSET
        generation: Any = msgspec.UNSET

    _SCOPE_DECODER = msgspec.json.Decoder(_Scope)
else:
    _SCOPE_DECODER = None


def decode_scope(raw):
    """Narrow display fields; full stdlib validation remains the compatibility fallback."""
    policy=parser_policy()
    def decode(text):
        scope=_SCOPE_DECODER.decode(text)
        return {name:getattr(scope,name) for name in ('roundId','generation')
                if getattr(scope,name) is not msgspec.UNSET}
    errors=((msgspec.DecodeError,) if msgspec is not None else ())+(RecursionError,)
    return decode_compatible(raw,decode if _SCOPE_DECODER is not None else None,json.loads,
        policy=policy,current_policy=parser_policy,errors=errors)
