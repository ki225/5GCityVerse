"""Serve scenario commands and their city demand workspace."""
from __future__ import annotations
from backend.onprem.api.common.http_boundary import command_body, query_id, required_id
from backend.onprem.api.scenarios.direct_views import current_view, public_receipt
import asyncio
from starlette.responses import JSONResponse
from backend.onprem.api.projections.scenarios import project_submission
from backend.onprem.core.errors import ApplicationError


def _authenticated(request):
    return 'user' in request.scope or 'auth' in request.scope


def _require_preauthorization(request, goals):
    if (_authenticated(request) and goals
            and (goals.get('allowScaling') or goals.get('qosPolicy') or goals.get('initialUpfSelection'))
            and not {'cityverse:operate', 'cityverse:approve'}
            <= set(getattr(request.scope.get('auth'), 'scopes', ()))):
        raise ApplicationError(403, 'scenario.preauthorization_required',
                               '此實驗會選擇 UPF、調整 NF 副本或套用 QoS 政策，啟動者需同時具備操作與核准權限')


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
        if isinstance(result, dict) and result.get('startupReceipt'):
            result['startupReceipt'] = public_receipt(result['startupReceipt'])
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
        coordinator = getattr(self.context, 'round_coordinator', None)
        if coordinator and _authenticated(request):
            try:
                submitted, _ = await asyncio.to_thread(coordinator.direct.store.decision_inputs, round_id)
            except KeyError:
                submitted = {}
            _require_preauthorization(request, submitted.get('managementGoals'))
        result = await self.service.reconcile_startup(round_id)
        result = await self._discussion(request, result, round_id)
        if result.get('result'):
            result['result'] = public_receipt(result['result'])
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
from backend.onprem.domain.intents.understanding import MAX_TEXT_LENGTH


class CityDemandController(IntentController):
    # Operations requiring edit access.
    GUARDED = {'create', 'update', 'freeze', 'start'}

    async def _call(self, request, method, *, body=False, status=200):
        async def action():
            # understand() owns the prose bound; other commands keep the default string limit.
            limits = {'max_text_length': MAX_TEXT_LENGTH} if method == 'understand' else {}
            payload = await command_body(request, max_bytes=1024 * 1024,
                                         workspace_demands=method in {'create', 'update', 'intent_draft'}, **limits) if body else None
            identifiers = ('cityId',) if method in {'create', 'catalog', 'understand', 'intent_draft'} else ('cityId', 'runId')
            args = [required_id(payload.pop(name, None), name) if body else query_id(request, name)
                    for name in identifiers]
            if body:
                args.append(payload)
            if method in self.GUARDED and not (method == 'start' and 'retryProbe' in payload):
                await self.context.system_state.ensure_editing()
            if method == 'start':
                return await self._start(request, *args)
            return await invoke(getattr(self.context.city_demand_workspace, method), *args)
        return await self.dispatch(request, action, status=status)

    async def _start(self, request, city_id, run_id, payload):
        workspace = self.context.city_demand_workspace
        async with self.context.resource_locks.hold('intent-run:' + run_id, timeout=None):
            draft = await invoke(workspace.get, city_id, run_id, payload.get('expectedRevision'))
            _require_preauthorization(request, draft.get('managementGoals'))
            if 'managementGoals' not in draft:
                return await invoke(workspace.start, city_id, run_id, payload)
            intent_id = payload.pop('intentId', None)
            await self._require_admission(intent_id, draft)
            return await invoke(workspace.start, city_id, run_id, payload, intent_id)

    async def _require_admission(self, intent_id, draft):
        if type(intent_id) is not str or not intent_id:
            raise ApplicationError(409, 'intent.admission_required', '受管實驗必須先受理意圖，再以該意圖啟動')
        service = self.city_service()
        intent = await invoke(service.repository.get, intent_id)
        canonical = intent['canonicalIntent']
        if intent['status'] != 'accepted' or any(canonical.get(key) != draft[key] for key in (
                'cityDefinitionRef', 'scenarioDemandRef', 'managementGoals')):
            raise ApplicationError(409, 'intent.admission_mismatch',
                                   '意圖已解除、尚未受理，或與目前的實驗版本及管理目標不符，請重新受理')
        submission, _ = await invoke(service.source.execution, canonical)
        if (submission and submission['state'] != 'cancelled'
                and submission['intentId'] not in (None, intent_id)):
            raise ApplicationError(409, 'intent.run_owned', '此回合已由另一個意圖啟動，請建立新的實驗')

    async def assistant(self, request):
        async def action():
            from backend.onprem.agents.experiment_assistant import reply
            return await reply(self.context, await command_body(request))
        return await self.dispatch(request, action)

    async def evaluate(self, request):
        return await self._call(request, 'evaluate', body=True)

    async def negotiate(self, request):
        return await self._call(request, 'negotiate', body=True, status=201)

    async def negotiations(self, request):
        return await self._call(request, 'negotiations')

    async def settle(self, request):
        return await self._call(request, 'settle', body=True)

    async def understand(self, request):
        return await self._call(request, 'understand', body=True)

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
