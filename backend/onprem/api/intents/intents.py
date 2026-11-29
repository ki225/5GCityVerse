"""Serve intent operations and render their public responses."""
def public_bootstrap_operation(value):
    """Never publish original-operation held allocations or native nonces."""
    if not isinstance(value,dict) or not value.get('pretraffic_infrastructure'):
        return value
    fields={'operation_id','intent_id','revision','kind','status','stage','created_at','updated_at'}
    result={k:v for k,v in value.items() if k in fields}
    record=value['pretraffic_infrastructure']
    result['bootstrap']={'phase':record.get('phase'),'pending':record.get('phase') not in {'ready','compensated'},
                         'service_effect_verified':False}
    return result

def public_control_operation(value, repository_path=None):
    """Separate installation, receiver effect and recovery in operation output."""
    result = public_bootstrap_operation(value)
    if not isinstance(result, dict):
        return result
    from backend.onprem.api.projections.intents import project_operation
    result = project_operation(result, value)
    if repository_path is not None and value.get('operation_id') and 'orchestration' not in result:
        from backend.onprem.api.projections.intents import public_execution
        from backend.onprem.storage.journals.audit import operation_audit_events
        result['execution'] = public_execution(operation_audit_events(repository_path, value['operation_id']), value)
    for name in ('installation_verdict', 'routing_verdict', 'sla_verdict'):
        result.setdefault(name, 'unknown')
    result.setdefault('restore_status', 'not_required' if not value.get('receipts') else 'unknown')
    result['pending'] = value.get('status') in {'queued', 'running', 'recovery_required'} or value.get('pending') is True
    result['recovery_required'] = value.get('status') == 'recovery_required'
    return result

def public_population_operation(value):
    """Keep native admission nonces and the immutable private lease in journals."""
    fields={'operation_id','intent_id','revision','kind','status','stage','phase',
            'created_at','updated_at','pending','generation','population_revision','idempotent_replay'}
    result={k:v for k,v in value.items() if k in fields and type(v) in (str,int,float,bool,type(None))}
    progress=value.get('population')
    if isinstance(progress,dict):
        result['population']={k:v for k,v in progress.items()
            if k in {'phase','pending','generation','population_revision','added_count','removed_count'}
            and type(v) in (str,int,float,bool,type(None))}
    if value.get('error'):
        result['error']={'code':'population_change_failed'}
    return result

from backend.onprem.api.common.http_boundary import command_body, query_id, required_id
from backend.onprem.api.common.http_boundary import bounded_request_body
from backend.onprem.domain.intents.contracts import AttachmentDefinitionError
from starlette.responses import JSONResponse
from backend.onprem.api.common.http_boundary import json_error
from backend.onprem.api.common.http_boundary import LOCAL_OPERATOR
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

    def owner(self, request):
        return LOCAL_OPERATOR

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
            return json_error(error.status,error.code,error.detail)
        except (ContractError,ValueError,TypeError,UnicodeDecodeError):
            return json_error(400,'INVALID_INTENT_REQUEST','Invalid intent contract, revision, pagination, or JSON')

    async def create(self, request):
        async def action():
            from backend.onprem.domain.intents.city_resolution import decode_city_demand_json
            owner = self.city_owner(request)
            payload = decode_city_demand_json(await bounded_request_body(request))
            return await self.service.submit(payload, owner, request.headers.get('idempotency-key',''))
        return await self.dispatch(request, action, status=202)

    def city_owner(self, request):
        return LOCAL_OPERATOR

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
                owner = self.city_owner(request)
                return {'items': await self.city_service().list(owner, offset, limit),
                        'offset': offset, 'limit': limit}
            if schema != 'cityverse.legacy-native/v1':
                raise ContractError('Unsupported intent schema version')
            return {'items':await invoke(self.service.repository.list,self.owner(request),offset,limit),'offset':offset,'limit':limit}
        return await self.dispatch(request,action)

    async def get(self, request):
        async def action():
            intent_id = query_id(request, 'intentId')
            if intent_id.startswith('cdi-'):
                owner = self.city_owner(request)
                return await self.city_service().get(intent_id, owner)
            value=await self.service.get(intent_id,self.owner(request))
            latest=value.get('latest_operation')
            if isinstance(latest,dict) and latest.get('kind')=='population_change':
                value=dict(value,latest_operation=public_population_operation(latest))
            if isinstance(value.get('latest_operation'),dict):
                value=dict(value,latest_operation=public_control_operation(value['latest_operation'], self.service.repository.path))
            attachment=getattr(self.service.repository,'intent_scenario_attachment',None)
            if callable(attachment):
                from backend.onprem.api.projections.intents import scenario_summary
                value=dict(value,scenario_binding=scenario_summary(await invoke(attachment,intent_id,self.owner(request))))
            return value
        return await self.dispatch(request,action)

    async def operation(self, request):
        async def action():
            operation_id = query_id(request, 'operationId')
            if operation_id.startswith('cdo-'):
                owner = self.city_owner(request)
                return await self.city_service().operation(operation_id, owner)
            value=await invoke(self.service.repository.operation,operation_id,self.owner(request))
            return public_population_operation(value) if value.get('kind')=='population_change' else public_control_operation(value, self.service.repository.path)
        return await self.dispatch(request,action)

    async def release(self, request):
        async def action():
            body = await command_body(request)
            intent_id = required_id(body.pop('intentId', None), 'intentId')
            if set(body) - {'control_options'} or body.get('control_options') is not None:
                raise ContractError('Release cannot carry control options')
            return await self.service.reconcile(intent_id, self.owner(request),
                request.headers.get('idempotency-key', ''), release=True, control_options=None)
        return await self.dispatch(request, action, status=202)

    async def members(self, request):
        async def action():
            intent_id = query_id(request, 'intentId')
            value = await self.service.get(intent_id,self.owner(request))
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
            # City requests use the session owner partition. Native permission
            # remains with server policy/actuator guards, never an HTTP token.
            city = getattr(self.service, 'city_intents', None)
            value['write_configured'] = city is not None and city.source is not None
            value['structuredDemand'] = {'schemaVersion': 'cityverse.city-demand/v1',
                'authenticationRequired': False, 'admissionConfigured': value['write_configured'],
                'executionConfigured': False, 'reason': 'execution_pipeline_not_commissioned'}
            value['write_token_required']=False
            value.setdefault('population',dict(fleet_join=False,fleet_leave=False,configured=False,
                reason='native_v2_population_not_commissioned'))
            return value
        return await self.dispatch(request,action)
