"""Serve intent operations and render their public responses."""
from backend.onprem.api.common.http_boundary import command_body, query_id, required_id
from backend.onprem.api.common.http_boundary import bounded_request_body
from backend.onprem.domain.intents.contracts import AttachmentDefinitionError
from starlette.responses import JSONResponse
from backend.onprem.api.common.http_boundary import json_error
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import IntentConflict
from backend.onprem.core.errors import IntentNotFound
from backend.onprem.intents.application.execution import invoke
from backend.onprem.core.errors import ApplicationError


def pagination(request):
    offset = int(request.query_params.get('offset', '0'))
    limit = int(request.query_params.get('limit', '50'))
    if offset < 0 or not 1 <= limit <= 100:
        raise ContractError('Invalid pagination')
    return offset, limit


class IntentController:
    def __init__(self, context):
        self.context = context

    @property
    def service(self):
        return self.context.intent_service

    async def dispatch(self, request, action, *, status=200):
        try:
            result = await action()
            return JSONResponse(result, status_code=status, headers={'Cache-Control':'no-store'})
        except IntentNotFound:
            return json_error(404,'INTENT_NOT_FOUND','Intent or operation not found')
        except AttachmentDefinitionError as error:
            return json_error(400,error.code,error.detail)
        except IntentConflict as error:
            return json_error(409,'INTENT_CONFLICT',str(error))
        except ApplicationError as error:
            if error.body:
                return JSONResponse({**error.body,'error':error.code,'detail':error.detail}, status_code=error.status)
            return json_error(error.status,error.code,error.detail)
        except (ContractError,ValueError,TypeError,UnicodeDecodeError):
            return json_error(400,'INVALID_INTENT_REQUEST','Invalid intent contract, revision, pagination, or JSON')

    async def create(self, request):
        async def action():
            from backend.onprem.domain.intents.city_resolution import decode_city_demand_json
            payload = decode_city_demand_json(await bounded_request_body(request))
            result = await self.city_service().submit(payload)
            coordinator = getattr(self.context, 'round_coordinator', None)
            if coordinator:
                import asyncio
                run = result['canonicalIntent']['scenarioDemandRef']['scenarioRunId']
                current = await asyncio.to_thread(coordinator.direct.store.current, run)
                if (current and current['stage'] == 'running' and current.get('agentMode') != 'manual'
                        and current['startupReceipt']['scenarioRevision'] ==
                        result['canonicalIntent']['scenarioDemandRef']['revision']):
                    await coordinator.start_city_iterations_retry(run, trigger='admission')
            return result
        return await self.dispatch(request, action, status=202)

    def city_service(self):
        service = getattr(self.service, 'city_intents', None)
        if service is None:
            raise ApplicationError(503, 'intent.structured_resolver_not_configured',
                                   'Structured city intent service is not configured')
        return service

    async def list(self, request):
        async def action():
            offset, limit = pagination(request)
            schema = request.query_params.get('schemaVersion', 'cityverse.city-demand/v1')
            if schema == 'cityverse.city-demand/v1':
                return {'items': await self.city_service().list(offset, limit),
                        'offset': offset, 'limit': limit}
            if schema != 'cityverse.legacy-native/v1':
                raise ContractError('Unsupported intent schema version')
            return {'items': [], 'offset': offset, 'limit': limit}
        return await self.dispatch(request,action)

    async def get(self, request):
        async def action():
            intent_id = query_id(request, 'intentId')
            return await self.city_service().get(intent_id)
        return await self.dispatch(request,action)

    async def operation(self, request):
        async def action():
            operation_id = query_id(request, 'operationId')
            if operation_id.startswith('dai-'):
                import asyncio
                from backend.onprem.storage.scenario.direct_rounds import DirectRounds
                return await asyncio.to_thread(DirectRounds(self.context.scenario_schedule).operation, operation_id)
            return await self.city_service().operation(operation_id)
        return await self.dispatch(request,action)

    async def release(self, request):
        async def action():
            body = await command_body(request)
            intent_id = required_id(body.pop('intentId', None), 'intentId')
            if set(body) - {'control_options'} or body.get('control_options') is not None:
                raise ContractError('Release cannot carry control options')
            service = self.city_service()
            intent = await invoke(service.repository.get, intent_id)
            run = intent['canonicalIntent']['scenarioDemandRef']['scenarioRunId']
            async with self.context.resource_locks.hold('intent-run:' + run, timeout=None):
                return await service.release(intent_id)
        return await self.dispatch(request, action, status=202)

    async def members(self, request):
        async def action():
            intent_id = query_id(request, 'intentId')
            value = await self.city_service().get(intent_id)
            offset, limit = pagination(request)
            membership = value.get('membership',{})
            members = membership.get('members',[])
            page=members[offset:offset+limit]
            pending=membership.get('pending_members',[])
            return dict(items=page,total=len(members),offset=offset,limit=limit,
                        rejected=membership.get('rejected',[]),
                        pending_members=[m for m in page if m in pending],
                        desired_count=membership.get('desired_count',len(members)),
                        pending_count=membership.get('pending_count',len(pending)),
                        installed_count=membership.get('installed_count'),
                        effect_invalidated=membership.get('effect_invalidated',False))
        return await self.dispatch(request,action)

    async def capabilities(self, request):
        async def action():
            value = await self.service.capabilities()
            city = getattr(self.service, 'city_intents', None)
            value['write_configured'] = city is not None and city.source is not None
            value['structuredDemand'] = {'schemaVersion': 'cityverse.city-demand/v1',
                'authenticationRequired': False, 'admissionConfigured': value['write_configured'],
                'executionConfigured': bool(value['actions']), 'reason': None if value['actions'] else 'runtime_unavailable'}
            value['write_token_required']=False
            value.setdefault('population',dict(fleet_join=False,fleet_leave=False,configured=False,
                reason='native_v2_population_not_commissioned'))
            return value
        return await self.dispatch(request,action)
