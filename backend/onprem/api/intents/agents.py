from starlette.responses import JSONResponse

from backend.onprem.api.common.http_boundary import command_body, query_id, required_id
from backend.onprem.orchestration.observations.network_state import decision_context
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.intents.application.execution import invoke


class AgentController:
    def __init__(self, context):
        self.context = context

    async def agents(self, request):
        registry = self.context.agent_registry
        if request.method == 'POST':
            body = await command_body(request)
            if set(body) != {'agentId', 'active'} or type(body['active']) is not bool:
                raise ApplicationError(400, 'agent.invalid_state', 'Expected agentId and a boolean active')
            agent_id = required_id(body['agentId'], 'agentId')
            coordinator = self.context.round_coordinator
            current = await invoke(coordinator.direct.store.current) if coordinator else None
            if current and 'managementReport' in current and not round_released(current):
                raise ApplicationError(409, 'agent.experiment_locked', '實驗進行中，無法變更代理啟用狀態；如需中止請結束實驗')
            authorization = self.context.intent_service.scenario_iteration_runner.authorization
            value = await authorization.set_active(agent_id, body['active'])
        else:
            params = request.query_params
            value = dict(agents=registry.discover(params.get('capability'), params.get('domain'),
                                                  include_disabled=params.get('includeDisabled') == 'true'))
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

    async def network_state(self, request):
        run = query_id(request, 'roundId')
        coordinator = self.context.round_coordinator
        if not coordinator or not self.context.agent_registry.discover('observe_network'):
            raise ApplicationError(503, 'agent.observation_unavailable', 'Network observer unavailable')
        store = coordinator.direct.store
        current = await invoke(store.current, run)
        # The live panel can poll after the round has left the running stage.
        # Keep strict reads and unknown round IDs on the original error path.
        if current and current['stage'] in ('cleaning', 'completed', 'failed') and request.query_params.get('poll') == 'true':
            return JSONResponse(dict(roundId=run, stage=current['stage'], live=False),
                                headers={'Cache-Control': 'no-store'})
        if not current or current['stage'] != 'running':
            raise ApplicationError(409, 'agent.not_running', 'Network state requires a running round')
        body, rtt = await invoke(store.decision_inputs, run)
        value = await decision_context(self.context, body, current, rtt)
        if 'managementReport' in current:
            value['managementReport'] = current['managementReport']
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

    async def control(self, request):
        body = await command_body(request)
        if set(body) != {'roundId', 'mode'}:
            raise ApplicationError(400, 'agent.invalid_control', 'Expected roundId and mode')
        if not self.context.round_coordinator:
            raise ApplicationError(503, 'agent.unavailable', 'Round controller unavailable')
        result = await self.context.round_coordinator.control(required_id(body['roundId'], 'roundId'), body['mode'])
        return JSONResponse(result, headers={'Cache-Control': 'no-store'})

    async def approval(self, request):
        authorization = self.context.intent_service.scenario_iteration_runner.authorization
        if request.method == 'POST':
            body = await command_body(request)
            if set(body) != {'decisionId', 'roundId', 'approved'}:
                raise ApplicationError(400, 'approval.invalid', 'Expected roundId, decisionId and approved')
            value = await authorization.respond(required_id(body['roundId'], 'roundId'),
                                                required_id(body['decisionId'], 'decisionId'), body['approved'])
        else:
            value = dict(pending=authorization.pending(request.query_params.get('roundId')))
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

    async def audit(self, request):
        run = request.query_params.get('roundId')
        if run is not None and (not run.strip() or len(run) > 256):
            raise ApplicationError(400, 'agent.invalid_round', 'Invalid roundId')
        from backend.onprem.api.observability import positive
        before = positive(request.query_params.get('before', str(2**63-1)), 2**63-1)
        limit = positive(request.query_params.get('limit', '50'), 500)
        events = await invoke(self.context.agent_journal.events, limit=limit + 1, run=run, before=before)
        cursor = events[limit - 1]['id'] if len(events) > limit else None
        return JSONResponse(dict(events=events[:limit], next=cursor), headers={'Cache-Control': 'no-store'})
