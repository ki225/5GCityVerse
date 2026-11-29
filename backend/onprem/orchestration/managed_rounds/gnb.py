"""Deploy a gNB at one authorized city facility through the resident native port."""
from backend.onprem.domain.intents.action_contracts import Capability
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.managed_actions import GNB_NOT_CONFIGURED
from backend.onprem.orchestration.managed_rounds.common import (
    action_request, configured_provider, dispatch_guard, explicit_codes, host_gate,
)
from backend.onprem.runtime.scenarios.engine import remaining_timeout


class GnbDeploymentProvider:
    def __init__(self, port_resolver):
        self.port_resolver = port_resolver

    def capabilities(self):
        status = 'configured' if callable(self.port_resolver()) else 'not_configured'
        return (Capability('deploy_gnb', status, 'Commissioned facility deployment port'),)

    def inspect(self, request):
        return {'version': request.expected_version, 'facility_id': request.target_id}

    def preflight(self, request, before):
        if request.parameters != {'facility_id': request.target_id} or request.session_keys:
            raise ActuationBlocked('deploy_gnb requires exactly the commissioned facility')
        if not callable(self.port_resolver()):
            raise ActuationBlocked(GNB_NOT_CONFIGURED)
        return {'facility_id': request.target_id}

    def mutate(self, request, before, *, guard=None):
        self.preflight(request, before)
        return dict(self.port_resolver()(facility_id=request.target_id, operation_id=request.operation_id,
                                         owner_id=request.owner_id, timeout_seconds=remaining_timeout(120), guard=guard))

    def observe(self, request, mutation):
        return dict(mutation)

    def confirmed(self, request, observed):
        return (observed.get('state') == 'ready' and observed.get('facility_id') == request.target_id
                and all(isinstance(observed.get(key), str) and observed[key]
                        for key in ('pod_uid', 'workload', 'evidence_ref')))

    def restore(self, request, before, installed):
        raise ActuationBlocked('Automatic gNB removal requires proof that all attached UEs have moved')


def prepare_gnb(runner, run_id, owner, intent, formal_id, action):
    runner._current_managed_intent(intent)
    provider = configured_provider(runner, 'deploy_gnb', GNB_NOT_CONFIGURED)
    request = action_request(intent, formal_id, action)
    with explicit_codes():
        before = provider.inspect(request)
        provider.preflight(request, before)
    return request, before, None


def apply_gnb(runner, run_id, owner, intent, request, before, admit):
    with host_gate(runner):
        return runner.service.registry.apply(request, dispatch_guard=dispatch_guard(runner,intent,request=request,
                                                                                    run_id=run_id,owner=owner))
