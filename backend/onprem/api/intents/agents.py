from starlette.responses import JSONResponse

from backend.onprem.api.common.http_boundary import command_body, required_id
from backend.onprem.core.errors import ApplicationError
from backend.onprem.intents.application.execution import invoke


class AgentController:
    def __init__(self, context):
        self.context = context

    async def agents(self, request):
        registry = self.context.agent_registry
        journal = self.context.agent_journal
        if request.method == 'POST':
            body = await command_body(request)
            if set(body) != {'agentId', 'active'} or type(body['active']) is not bool:
                raise ApplicationError(400, 'agent.invalid_state', 'Expected agentId and a boolean active')
            agent_id = required_id(body['agentId'], 'agentId')
            if agent_id not in {a['id'] for a in registry.discover(include_disabled=True)}:
                raise ApplicationError(404, 'agent.not_found', 'Unknown agent')
            async with self.context.resource_locks.hold('agent-registry'):
                await invoke(journal.set_active, agent_id, body['active'])
                value = registry.set_active(agent_id, body['active'])
        else:
            params = request.query_params
            value = dict(agents=registry.discover(params.get('capability'), params.get('domain'),
                                                  include_disabled=params.get('includeDisabled') == 'true'))
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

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
        events = await invoke(self.context.agent_journal.events, run=run)
        return JSONResponse(dict(events=events), headers={'Cache-Control': 'no-store'})
