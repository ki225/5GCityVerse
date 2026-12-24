"""Serve scenario commands and their city demand workspace."""
from __future__ import annotations
from backend.onprem.api.common.http_boundary import command_body, query_id, required_id
from backend.onprem.api.scenarios.direct_views import current_view
import asyncio
from starlette.responses import JSONResponse
from backend.onprem.api.projections.scenarios import project_submission

class ScenarioController:
    def __init__(self, context, *, service, queries):
        self.context = context
        self.service, self.queries = service, queries

    async def current(self, request):
        value = await self.queries.current(request.query_params.get("view", "full"))
        from backend.onprem.api.projections.scenarios import with_runtime_discussion
        value = await with_runtime_discussion(self.context, value)
        return await asyncio.to_thread(JSONResponse, value)

    async def queue(self, request):
        from backend.onprem.api.projections.scenarios import with_runtime_discussion
        value = project_submission(await self.queries.queue(request.query_params.get('requestId')))
        if isinstance(value.get('entries'), list):
            value = dict(value, entries=[await with_runtime_discussion(self.context, row) for row in value['entries']])
        value = await with_runtime_discussion(self.context, value)
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

    async def readiness(self, request):
        round_id = query_id(request, 'roundId')
        value = await self.queries.readiness(round_id)
        return JSONResponse(await self._discussion(request, value, round_id), headers={'Cache-Control': 'no-store'})

    async def _discussion(self, request, value, round_id):
        from backend.onprem.api.projections.scenarios import with_runtime_discussion
        return await with_runtime_discussion(self.context, value,
                                             run_id=round_id)

    async def connection_progress(self, request):
        round_id = query_id(request, 'roundId')
        value = await self.queries.connection_progress(round_id,
            after=request.query_params.get('after', '0'), limit=request.query_params.get('limit', '200'))
        return JSONResponse(await self._discussion(request, value, round_id), headers={'Cache-Control': 'no-store'})

    async def cancel_queued(self, request):
        body = await command_body(request)
        return JSONResponse(project_submission(await self.service.cancel_queued(required_id(body.get('queueId'), 'queueId'))), status_code=202)

    async def traffic_query(self, request):
        value = await self.queries.traffic_query(await command_body(request, max_bytes=2048))
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

    async def observation_view(self, request):
        round_id = query_id(request, 'roundId')
        value = await self.queries.observation_view(round_id,
            after=request.query_params.get('after', '0'), limit=request.query_params.get('limit', '100'),
            scenario=request.query_params.get('scenario'), view=request.query_params.get('view', 'current'))
        value = await self._discussion(request, value, round_id)
        return await asyncio.to_thread(JSONResponse, value, headers={'Cache-Control': 'no-store'})

    async def decision_history(self, request):
        cursor = query_id(request, 'callsAfter') if 'callsAfter' in request.query_params else None
        value = await self.queries.decision_history(query_id(request, 'roundId'), query_id(request, 'decisionId'), cursor)
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

    async def round_events(self, request):
        """The round's structured event journal in `seq` order; a reload restores the full list with afterSeq=0."""
        round_id = request.query_params.get('roundId')
        value = await self.queries.round_events(round_id, after=request.query_params.get('afterSeq', '0'),
                                                limit=request.query_params.get('limit', '1000'))
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

    async def round_event_rounds(self, request):
        """Recent rounds that have an event journal, newest first."""
        value = await self.queries.round_event_rounds(limit=request.query_params.get('limit', '30'))
        return JSONResponse(value, headers={'Cache-Control': 'no-store'})

    async def observation_events(self, request):
        round_id = query_id(request, 'roundId')
        view = await self._discussion(request, dict(roundId=round_id), round_id)
        value = await self.queries.observation_events(round_id,
            after=request.query_params.get("after", "0"), limit=request.query_params.get("limit", "100"),
            cycle=request.query_params.get("cycle"), action_id=request.query_params.get("actionId"), call_id=request.query_params.get("callId"), role=request.query_params.get("role"))
        return JSONResponse({**view, **value, 'historicalOnly': False})

    async def action_logs(self, request):
        round_id = query_id(request, 'roundId')
        view = await self._discussion(request, dict(roundId=round_id), round_id)
        if 'orchestration' in view:
            if (view['orchestration'].get('managedPlan')
                    or view['orchestration'].get('systemAuthorization', {}).get('state') in {'allowed', 'denied'}):
                return JSONResponse(dict(schemaVersion='cityverse.execution-logs/v1',
                    roundId=round_id, status='not_collected',
                    reason='execution_native_logs_not_collected', lines=[], orchestration=view['orchestration']))
            return JSONResponse(dict(error='discussion.native_action_logs_not_applicable',
                detail='B4 has read-only evidence tools, not action logs',
                orchestration=view['orchestration']), status_code=410)
        value = await self.queries.action_logs(round_id,
            cycle=request.query_params.get("cycle"), action_id=request.query_params.get("actionId"),
            call_id=request.query_params.get("callId"), role=request.query_params.get("role"),
            after=request.query_params.get("after", "0"), limit=request.query_params.get("limit", "100"))
        return JSONResponse(dict(value, historicalOnly=True, evidenceScope='legacy-operation-history'))

    async def action_evidence(self, request):
        round_id = query_id(request, 'roundId')
        view = await self._discussion(request, dict(roundId=round_id), round_id)
        if 'orchestration' in view:
            if (view['orchestration'].get('managedPlan')
                    or view['orchestration'].get('systemAuthorization', {}).get('state') in {'allowed', 'denied'}):
                return JSONResponse(dict(schemaVersion='cityverse.execution-evidence/v1',
                    roundId=round_id, operations=view['orchestration'].get('operations', []),
                    operationApplied=view['orchestration'].get('operationApplied'),
                    observedFulfilment=view['orchestration']['observedFulfilment'], orchestration=view['orchestration']))
            return JSONResponse(dict(error='discussion.native_action_evidence_not_applicable',
                detail='B4 has no executed action; see the discussion guards and tool trace',
                orchestration=view['orchestration']), status_code=410)
        value = await self.queries.action_evidence(round_id,
            cycle=request.query_params.get("cycle"), action_id=request.query_params.get("actionId"), call_id=request.query_params.get("callId"))
        return JSONResponse(dict(value, historicalOnly=True, evidenceScope='legacy-operation-history'))

    async def service_capabilities(self, request):
        return JSONResponse(await self.queries.service_capabilities())

    async def cancel(self, request):
        # Consume the body before changing network state, including chunked bodies.
        body = await command_body(request)
        round_id = required_id(body.pop('roundId', None), 'roundId')
        result = await self.service.cancel(round_id)
        result = await self._discussion(request, result, round_id)
        result.pop('initialInterfaces', None)
        if isinstance(result, dict) and (result.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                                         or result.get('phase') == 'complete'):
            return JSONResponse(result, status_code=202, headers={'Cache-Control': 'no-store'})
        return JSONResponse(current_view(result, self.context, False), status_code=202)

    async def reconcile_startup(self, request):
        from backend.onprem.core.errors import ApplicationError
        body = await command_body(request)
        round_id = required_id(body.pop('roundId', None), 'roundId')
        recover = body.get('recoverWorkload') is True and set(body) == {'recoverWorkload'}
        if body and not recover:
            raise ApplicationError(422, 'scenario.reconcile_body_forbidden',
                                   'Expected {} or an explicit recoverWorkload request')
        result = await self.service.reconcile_startup(round_id)
        result = await self._discussion(request, result, round_id)
        return JSONResponse(result, headers={'Cache-Control': 'no-store'})

    async def iteration_control(self, request):
        from backend.onprem.api.scenarios.iteration_access import require_operator
        require_operator(request, getattr(getattr(self.context, 'settings', None), 'cors_origins', ()))
        result = await self.service.iteration_control(await command_body(request, max_bytes=1024))
        return JSONResponse(result, headers={'Cache-Control': 'no-store'})

    async def retry_iterations(self, request):
        from backend.onprem.core.errors import ApplicationError
        body = await command_body(request)
        round_id = required_id(body.pop('roundId', None), 'roundId')
        if body:
            raise ApplicationError(422, 'scenario.retry_body_forbidden', 'Retry takes only roundId')
        # A manual AI run is only offered in EDITING of a live round, and it takes the lock itself.
        await self.context.system_state.ensure_editing(need_round=True)
        result = await self.service.retry_iterations(round_id)
        return JSONResponse(result, status_code=202, headers={'Cache-Control': 'no-store'})

from backend.onprem.api.intents.intents import IntentController
from backend.onprem.intents.application.execution import invoke


class CityDemandController(IntentController):
    # Writes that must wait for the system to be in EDITING (design B.8). start with retryProbe is a read-back
    # of the running round, not an edit, so it stays open.
    GUARDED = {'create', 'update', 'freeze', 'start'}

    async def _call(self, request, method, *, body=False, status=200):
        async def action():
            payload = await command_body(request, max_bytes=1024 * 1024,
                                         workspace_demands=method in {'create', 'update', 'intent_draft'}) if body else None
            identifiers = ('cityId',) if method in {'create', 'catalog', 'intent_draft'} else ('cityId', 'runId')
            args = [required_id(payload.pop(name, None), name) if body else query_id(request, name)
                    for name in identifiers]
            if body:
                args.append(payload)
            if method in self.GUARDED and not (method == 'start' and 'retryProbe' in payload):
                await self.context.system_state.ensure_editing()
            return await invoke(getattr(self.context.city_demand_workspace, method), *args)
        return await self.dispatch(request, action, status=status)

    async def catalog(self, request):
        return await self._call(request, 'catalog')

    async def intent_draft(self, request):
        return await self._call(request, 'intent_draft', body=True)

    async def create(self, request):
        return await self._call(request, 'create', body=True, status=201)

    async def get(self, request):
        return await self._call(request, 'get')

    async def update(self, request):
        return await self._call(request, 'update', body=True)

    async def freeze(self, request):
        return await self._call(request, 'freeze', body=True)

    async def start(self, request):
        return await self._call(request, 'start', body=True, status=202)

    async def submit(self, request):
        return await self._call(request, 'submit', body=True, status=202)

    async def draft_from_round(self, request):
        async def action():
            payload = await command_body(request)
            city_id = required_id(payload.pop('cityId', None), 'cityId')
            round_id = required_id(payload.pop('roundId', None), 'roundId')
            return await self.context.city_demand_workspace.draft_from_round(city_id, round_id, payload)
        return await self.dispatch(request, action, status=201)

    async def draft_diff(self, request):
        async def action():
            return await invoke(self.context.city_demand_workspace.draft_diff, query_id(request, 'cityId'),
                                query_id(request, 'runId'), query_id(request, 'baseRoundId'))
        return await self.dispatch(request, action)
