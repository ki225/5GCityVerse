"""Shared fences for managed executors (same gate/intent checks as managed_resize)."""
from contextlib import contextmanager
from copy import deepcopy

from backend.onprem.domain.intents.action_contracts import ActionRequest
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.iteration import _need, action_key


class NativeNotDispatched(RoundConflict):
    """Refused before any native write of this action (retryable, not unknown)."""


# Raised by HostAdmissionGate.enter only before it yields: no write happened inside.
_GATE_REFUSALS = frozenset({'Host admission writer is busy', 'Host admission authority changed while waiting'})


def gate_refused(error):
    from backend.onprem.core.errors import EvidenceConflict, EvidenceUnavailable
    return isinstance(error, (EvidenceConflict, EvidenceUnavailable)) and str(error) in _GATE_REFUSALS


GATE_NOT_DISPATCHED = 'scenario.ai_host_gate_busy_not_dispatched'

READBACK_SECONDS = 30
COMPENSATION_MARGIN_SECONDS = 30


def action_budget_seconds(action, configured):
    """Whole-action wall budget: waiting actions need ready wait, readback and margin."""
    if action in {'scale_nf', 'deploy_gnb'}:
        from backend.onprem.orchestration.managed_rounds.nf_capacity_actions import READY_TIMEOUT_SECONDS
        return max(configured, READY_TIMEOUT_SECONDS + READBACK_SECONDS + COMPENSATION_MARGIN_SECONDS)
    return configured


def rollback_budget_seconds():
    """Compensation gets its own scope: a restore ready wait plus margin, never the spent action deadline."""
    from backend.onprem.orchestration.managed_rounds.nf_capacity_actions import READY_TIMEOUT_SECONDS
    return READY_TIMEOUT_SECONDS + COMPENSATION_MARGIN_SECONDS


@contextmanager
def host_gate(runner):
    """Commissioned host mutation gate; identical arguments to managed_resize."""
    commission = runner.context.bootstrap_commission
    with runner.context.city_deployment_host_gate.enter(mutation=True, commission_digest=commission.digest,
            context=commission.context, namespace=commission.namespace) as handle:
        yield handle


@contextmanager
def explicit_codes():
    """Keep provider refusals visible to the round receipt (RoundConflict)."""
    try:
        yield
    except ActuationBlocked as error:
        raise RoundConflict(str(error)) from None


def configured_provider(runner, kind, not_configured_code):
    adapter = runner.service.registry.get(kind)
    provider = adapter.provider
    _need(provider is not None and any(c.status == 'configured' for c in adapter.capabilities()),
          not_configured_code)
    return provider


def action_request(intent, formal_id, action):
    return ActionRequest(action.kind, action.target_id, intent.intent_id, action_key(formal_id, action.action_id),
                         action.expected_version, deepcopy(action.parameters), action.session_keys)


def dispatch_guard(runner, intent, *, request=None, run_id=None, owner=None):
    """Re-checked inside the native fence immediately before each write."""
    def guard():
        runner._current_managed_intent(intent)
        if request is not None:
            from backend.onprem.domain.scenarios.managed_plan import prepared_operation
            from backend.onprem.domain.intents.contracts import compact_json_digest
            control = runner.authority.read()
            receipt = control.get('controlReceipt') or {}
            rounds = receipt.get('rounds') or []
            current = rounds[-1] if rounds else {}
            op = current.get('operations',{}).get(request.operation_id,{})
            recorded = (op.get('dispatch') or {}).get('request')
            _need((control.get('roundId'),control.get('principalId'),receipt.get('phase')) == (run_id,owner,'applying')
                  and op.get('state') == 'in-flight' and prepared_operation(current,request.operation_id,recorded)
                  and compact_json_digest(recorded) == compact_json_digest(request.to_dict()),
                  'scenario.managed_plan_dispatch_changed')
        authority = getattr(runner.context, 'city_deployment_authority', None)
        if callable(authority):
            authority(ownership=False)
    return guard
