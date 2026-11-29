"""Run or recover the population delta journal workflow."""
from backend.onprem.storage.intents.population import FORWARD_STATUSES, PopulationForwardStopped
from backend.onprem.domain.intents.device_contracts import ExactSessionReplacement
from backend.onprem.domain.intents.contracts import spaced_json_digest, ServiceIntent, IntentConflict
import asyncio
from backend.onprem.core.errors import ContractError




def assert_population_not_attached(service, intent_id, owner):
    """An intent borrowing a scenario may change policy, never fleet ownership."""
    if service.repository.intent_scenario_attachment(intent_id, owner) is not None:
        raise ContractError('scenario_bound_population_change_forbidden')


def commissioned(adapter,request):
    capabilities=getattr(adapter,'capabilities',{})
    return (getattr(adapter,'commissioned',False) is True and isinstance(capabilities,dict)
        and capabilities.get('configured') is True
        and (not any(request['add_counts'].values()) or capabilities.get('fleet_join') is True)
        and (not request['remove_device_ids'] or capabilities.get('fleet_leave') is True))


async def queue_population(service,intent_id,body,owner,key,expected_revision,*,route_constraint=None,parent_authority=None,replacement_constraint=None):
    from backend.onprem.intents.application.execution import invoke
    from backend.onprem.domain.city.population import validate_population_delta as validate_request
    if service.closed:
        raise IntentConflict('Runtime is draining')
    await invoke(assert_population_not_attached, service, intent_id, owner)
    if service.population_coordinator is None or not getattr(service.population_coordinator,'configured',False):
        raise ContractError('population_change_not_configured')
    if type(expected_revision) is not int or expected_revision<1:
        raise IntentConflict('If-Match intent revision is required')
    if not isinstance(key,str) or not 1<=len(key)<=256:
        raise ContractError('Idempotency-Key is required (1..256 characters)')
    try:
        request=validate_request(body)
    except (ValueError,TypeError) as error:
        raise ContractError('invalid_population_change') from error
    if not commissioned(service.population_coordinator,request) and any(request['add_counts'].values()):
        raise ContractError('population_change_not_commissioned')
    current=await invoke(service.repository.get,intent_id,owner)
    if current['revision']!=expected_revision:
        raise IntentConflict('Intent revision changed before population command')
    intent=ServiceIntent.from_dict({k:v for k,v in current.items() if k in ServiceIntent.__dataclass_fields__})
    if current.get('status')=='expired' or not intent.is_active(service.clock()):
        raise IntentConflict('Population command requires an active intent')
    delegated_scopes=[]
    if parent_authority is not None:
        from backend.onprem.domain.intents.admission_contracts import PopulationParentAuthority
        if type(parent_authority) is not PopulationParentAuthority:
            raise ContractError('typed_population_parent_authority_required')
        if parent_authority.intent_id!=intent_id or parent_authority.intent_revision!=intent.revision:
            raise ContractError('population_parent_intent_changed')
        delegated_scopes=service.repository.delegated_population_scopes(parent_authority,owner,intent_id)
    if route_constraint is not None:
        from backend.onprem.domain.intents.admission_contracts import NewSessionRouteConstraint
        if type(route_constraint) is not NewSessionRouteConstraint:
            raise ContractError('typed_server_route_constraint_required')
        if (route_constraint.intent_id!=intent_id or route_constraint.intent_revision!=intent.revision
                or not any(request['add_counts'].values()) or request['remove_device_ids']):
            raise ContractError('route_constraint_population_scope_changed')
        parent=service.repository.population_route_parent(route_constraint.parent_operation_id)
        if (not parent or parent['owner']!=owner or parent['intent_id']!=intent_id or parent['status'] not in {'running','recovery_required'}):
            raise ContractError('route_constraint_parent_authority_changed')
    if replacement_constraint is not None:
        if (type(replacement_constraint) is not ExactSessionReplacement or parent_authority is None or route_constraint is None
                or replacement_constraint.parent!=parent_authority.to_dict()
                or sum(request['add_counts'].values())!=1 or request['remove_device_ids']):
            raise ContractError('typed_parent_exact_replacement_required')
    traffic=await invoke(service.repository.current_intent_traffic,intent_id,owner)
    if not traffic:
        raise ContractError('population_change_requires_owned_traffic')
    guard=getattr(service.population_coordinator,'validate_population',None)
    if not callable(guard):raise ContractError('population_receipt_authority_not_configured')
    # Resolve only the exact idempotency row, not operation history. A resumed
    # delta may already have added its devices to the current allocation.
    previous=service.repository.population_operation_by_key(owner,key)
    await invoke(guard,intent,owner,request,previous[0] if previous else None)
    # The current If-Match fence authorizes this call; an existing key owns its
    # original immutable revision across trusted traffic-lease renewal.
    fingerprint=spaced_json_digest(dict(intent_id=intent_id,
        kind='population_change',request=request,**({'route_constraint':route_constraint.to_dict()} if route_constraint else {}),
        **({'parent_authority':parent_authority.to_dict()} if parent_authority else {}),
        **({'replacement_constraint':replacement_constraint.to_dict()} if replacement_constraint else {})))
    operation=await invoke(service.repository.submit,intent.to_dict(),owner,key,fingerprint,
        kind='population_change',metadata={'population_request':request,'population_intent':intent.to_dict(),
            'population_idempotency_key':key,
            **({'population_route_constraint':route_constraint.to_dict()} if route_constraint else {}),
            **({'population_replacement_constraint':replacement_constraint.to_dict()} if replacement_constraint else {}),
            **({'population_parent_authority':parent_authority.to_dict(),'population_delegated_scopes':delegated_scopes} if parent_authority else {})})
    if operation['status']=='recovery_required':
        await invoke(service.repository.record_population,operation['operation_id'],owner,status='queued',stage='population_recovering',error=None)
        operation=await invoke(service.repository.operation,operation['operation_id'],owner)
    service._schedule(operation,owner,recover=operation['status']=='running')
    return dict(intent_id=intent_id,operation_id=operation['operation_id'],status=operation['status'])


async def run_population(service,operation,owner,*,recover=False):
    from backend.onprem.intents.application.execution import invoke
    op_id=operation['operation_id']
    async def record(**fields):
        if not await invoke(service.repository.record_population,op_id,owner,**fields):
            raise PopulationForwardStopped('population_forward_authority_closed')
    try:
        operation=await invoke(service.repository.operation,op_id,owner)
        if operation['status'] not in FORWARD_STATUSES:return
        await invoke(assert_population_not_attached, service, operation['intent_id'], owner)
        await invoke(service.repository.assert_population_open,operation['intent_id'],op_id,owner)
        adapter=service.population_coordinator
        if adapter is None or not getattr(adapter,'configured',False):
            raise ContractError('population_change_not_configured')
        if not commissioned(adapter,operation['population_request']) and any(operation['population_request']['add_counts'].values()):
            raise ContractError('population_change_not_commissioned')
        # The original contract and request are immutable. Adapter current_authority
        # resolves renewal lineage without issuing a new delta after a crash.
        intent=ServiceIntent.from_dict(operation['population_intent'])
        await record(status='running',stage='population_changing')
        while not service.stop.is_set():
            await invoke(assert_population_not_attached, service, intent.intent_id, owner)
            await invoke(service.repository.assert_population_open,intent.intent_id,op_id,owner)
            guard=getattr(adapter,'validate_population',None)
            if not callable(guard):raise ContractError('population_receipt_authority_not_configured')
            await invoke(guard,intent,owner,operation['population_request'],op_id)
            operation=await invoke(service.repository.operation,op_id,owner)
            if operation.get('population_topology_complete') is True and operation.get('population_parent_authority'):
                verify=getattr(adapter,'verify_parent_population_installation',None)
                if not callable(verify):raise ContractError('parent_population_installation_verifier_unavailable')
                proof=await invoke(verify,service,operation,owner)
                if not isinstance(proof,dict) or proof.get('installation_confirmed') is not True or proof.get('service_effect_verified') is not False:
                    raise ContractError('parent_population_installation_unconfirmed')
                await record(status='completed',stage='population_installed_for_parent_verification',
                    installation_confirmed=True,service_effect_verified=False,parent_installation=proof,
                    requires_parent_verification=proof['parent_operation_id'],
                    population={'pending':False,'phase':'installation_only'})
                return
            if operation.get('population_topology_complete') is True:
                verify=getattr(adapter,'verify_population',None)
                if not callable(verify):raise ContractError('population_post_topology_verifier_not_configured')
                verified=await invoke(verify,service,operation,owner)
                if verified is True:
                    await record(status='completed',stage='population_completed',
                        population={'pending':False,'phase':'verified'})
                    return
                await record(status='running',stage='population_verifying',population={'pending':True,'phase':'verifying'})
                try:await asyncio.wait_for(service.stop.wait(),timeout=service.readback_poll_seconds)
                except asyncio.TimeoutError:pass
                continue
            proof=await invoke(adapter.change,intent,owner,op_id,operation['population_request'],
                idempotency_key=operation['population_idempotency_key'])
            if (not isinstance(proof,dict) or proof.get('operation_id')!=op_id
                    or type(proof.get('pending')) is not bool or not isinstance(proof.get('phase'),str)):
                raise ContractError('population_change_readback_unconfirmed')
            # Never copy private leases, admission handles, devices or policy
            # receipts out of the authoritative adapter's journal.
            await record(status='running',
                stage='population_pending' if proof['pending'] else 'population_needs_measurement',
                population_topology_complete=not proof['pending'],
                population={'phase':proof['phase'],'pending':True})
            if not proof['pending']:
                continue
            try:
                await asyncio.wait_for(service.stop.wait(),timeout=service.readback_poll_seconds)
            except asyncio.TimeoutError:
                pass
    except PopulationForwardStopped:
        return
    except Exception as error:
        # The delta may already be installed or retired. Only adapter readback /
        # forward recovery can decide; whole-fleet release is never compensation.
        await invoke(service.repository.record_population,op_id,owner,status='recovery_required',stage='population_recovery_required',
            error={'code':'population_change_recovery_required','category':type(error).__name__},
            population={'pending':True,'recovery_required':True})

from backend.onprem.domain.intents.action_contracts import ActionRequest, ActionReceipt
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.scenarios.lifecycle import current_reader
from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease, lease_renewal_follows
from backend.onprem.storage.scenario.population import read




def authority(callbacks,intent,owner,release_id,pop_id,lease,delta,*,finish=False):
    """Freeze/finish only the exact current command; foreign operations stay busy."""
    record=delta_request(callbacks,pop_id,owner)
    return callbacks.repository.fence_population_release(intent,owner,release_id,pop_id,lease,delta,record,finish=finish)


def delta_request(callbacks,pop_id,owner):
    record=read(callbacks.ledger,pop_id,owner)
    if not record:raise ContractError('population_quiescence_delta_missing')
    return record


def quiesce_unreserved(callbacks,intent,owner,release_id,pop_id,lease,record):
    """A durable False marker proves the runtime reservation port never ran."""
    if (record.get('delta') is not None or record.get('reservation_dispatch_started') is not False
            or record.get('phase')!='reserved' or record.get('receipts')
            or delta_request(callbacks,pop_id,owner)!=record):
        raise ContractError('population_runtime_reservation_dispatch_unknown')
    callbacks.repository.record_unreserved_quiescence(intent,owner,release_id,pop_id,lease,record)
    return {'source':'owned-population-forward-cleanup/v1','quiesced':True,'operation_id':pop_id,
        'release_operation_id':release_id,'runtime_dispatched':False}


async def quiesce(callbacks,intent,owner,release):
    """Called before fleet closing, under the sole population dispatch lock."""
    release_id=release['operation_id'] if isinstance(release,dict) else release
    current=await invoke(current_reader(callbacks.ledger))
    entry=await invoke(callbacks.ledger.leases.intent_traffic_lease)
    lease=ServiceIntentTrafficLease.from_dict(entry['lease']) if entry else None
    if lease is None or (lease.intent_id,lease.owner_id)!=(intent.intent_id,owner):
        raise ContractError('population_quiescence_lease_owner_changed')
    pop_id=current.get('populationPending',{}).get('operationId')
    if not pop_id:
        # Only presently retained write leases are inspected, never history.
        ids=await invoke(callbacks.repository.retained_population_ids,intent,lease)
        if not ids:return None
        if len(ids)!=1:raise ContractError('population_quiescence_current_operation_ambiguous')
        pop_id=ids[0]
    record=await invoke(read,callbacks.ledger,pop_id,owner)
    if not record:raise ContractError('population_quiescence_delta_missing')
    from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
    original=ServiceIntentTrafficLease.from_dict(record['lease'])
    watermark=ServiceIntentTrafficLease.from_dict(record.get('authority_lease',record['lease']))
    if (not lease_renewal_follows(original,lease) or not lease_renewal_follows(watermark,lease)
            or record['round_id']!=current.get('roundId') or current.get('generation')!=record['generation']
            or record['operation_id']!=pop_id):
        raise ContractError('population_quiescence_delta_lineage_changed')
    if record.get('delta') is None:
        return await invoke(quiesce_unreserved,callbacks,intent,owner,release_id,pop_id,lease,record)
    delta=HeldPopulationDelta.from_dict(record['delta'])
    if current.get('generation')!=delta.generation or delta.operation_id!=pop_id:
        raise ContractError('population_quiescence_delta_lineage_changed')
    state=await invoke(authority,callbacks,intent,owner,release_id,pop_id,lease,delta)
    async def guard():
        return await invoke(authority,callbacks,intent,owner,release_id,pop_id,lease,delta)
    if not state.get('quiesced_for_release'):
        # The sole runtime writer freezes its full old+added allocation; these
        # devices remain owned and MUST be included in the later whole drain.
        await invoke(callbacks.coordinator.resources.controller.quiesce_population,lease)
        await guard()
        restorations=dict(state.get('quiescence_commands',{}))
        for key,command in state['commands'].items():
            if not key.startswith('qos:'):continue
            request=ActionRequest.from_dict(command['request'])
            session=request.session_keys[0]
            _,effective=await invoke(callbacks.repository.qos_state,[session])
            committed=effective.get(session,{}).get('receipt',{}).get('request',{}).get('operation_id')==pop_id
            if committed:continue  # Normal shared-policy release owns restoration.
            previous=restorations.get(key)
            if previous:
                receipt=await invoke(callbacks.registry.compensation_readback,ActionReceipt.from_dict(previous))
                if receipt.state not in {'compensated','released'}:
                    # A fresh positive installation proof authorizes an exact
                    # owner/version CAS retry, not replay from a timer or error.
                    receipt=await invoke(callbacks.registry.readback,receipt)
                    if receipt.state not in {'installation_confirmed','effect_verified'}:
                        raise ContractError('population_quiescence_unknown_restoration')
                    await guard()
                    receipt=await invoke(callbacks.registry.compensate,receipt)
            else:
                native=await invoke(callbacks.registry.get('update_qos').provider.inspect,request)
                if native['version']==command['before']['version']:
                    if command.get('dispatched') is False:
                        continue  # Exact durable pre-dispatch failure, no external write.
                    # A baseline GET cannot exclude a request still in transit.
                    # Never guess absence for a dispatched/legacy unknown write.
                    raise ContractError('population_quiescence_unknown_native_dispatch')
                receipt=ActionReceipt.from_dict(command['receipt']) if command.get('receipt') else ActionReceipt(
                    request,'recovery_required',before=command['before'],started_at=callbacks.service.clock())
                receipt=await invoke(callbacks.registry.readback,receipt)
                if receipt.state not in {'installation_confirmed','effect_verified'}:
                    raise ContractError('population_quiescence_unknown_native_write')
                # Journal the compensation BEFORE dispatch; retries only read back.
                restorations[key]=receipt.to_dict()
                await invoke(callbacks.journal.save,pop_id,quiescence_commands=restorations)
                await guard()
                receipt=await invoke(callbacks.registry.compensate,receipt)
            restorations[key]=receipt.to_dict()
            await invoke(callbacks.journal.save,pop_id,quiescence_commands=restorations)
            if receipt.state not in {'compensated','released'}:
                raise ContractError('population_quiescence_native_restoration_pending')
        await invoke(callbacks.journal.drain_journal,lease,release_id)
        # A POST may have reached SMF before its installation handle was saved.
        # Recover that exact nonce by native readback; absence/foreign lineage
        # stays uncertain and blocks transfer. Never repeat registration.
        from backend.onprem.domain.intents.admission_contracts import PendingAdmission
        known={h['admission']['identity']['nonce']:h for h in state['installations']}
        for command_id,command in state['commands'].items():
            if not command_id.startswith('admission:'):continue
            pending=PendingAdmission.from_dict(command['pending'])
            expected=known.get(pending.identity.nonce,{}).get('native_boot_epoch')
            handle=await invoke(callbacks.coordinator.recover_for_release,pending,pop_id,expected)
            await invoke(callbacks.journal.retain_handle,lease,handle)
        for handle,_ in await callbacks._all_handles(lease):
            await guard()
            await callbacks._cancel(handle,release_id,guard=guard)
        await invoke(authority,callbacks,intent,owner,release_id,pop_id,lease,delta,finish=True)
    return {'source':'owned-population-forward-cleanup/v1','quiesced':True,
        'operation_id':pop_id,'release_operation_id':release_id,'delta_id':delta.delta_id,'delta_version':delta.version}
