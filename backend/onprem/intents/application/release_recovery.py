"""ReleaseRecoveryWorkflow with explicit shared operation ports."""
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent
import asyncio
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.intents.contracts import IntentConflict
from backend.onprem.intents.application.workflow_rules import FleetDependencyBlocked, SharedQoSRuntime, assert_independent_fleet_lifetime, close_owned_fleet, document

class ReleaseRecoveryWorkflow:
    def __init__(self, *, _cancel_session_admissions, _cleanup_bootstrap, _record, _schedule, admission_coordinator, cleanup_timeout_seconds, clock, population_coordinator, pre_traffic_admission, qos_claim_authorizer, readback_poll_seconds, registry, repository, traffic_drainer, traffic_releaser):
        self._cancel_session_admissions = _cancel_session_admissions
        self._cleanup_bootstrap = _cleanup_bootstrap
        self._record = _record
        self._schedule = _schedule
        self.admission_coordinator = admission_coordinator
        self.cleanup_timeout_seconds = cleanup_timeout_seconds
        self.clock = clock
        self.population_coordinator = population_coordinator
        self.pre_traffic_admission = pre_traffic_admission
        self.qos_claim_authorizer = qos_claim_authorizer
        self.readback_poll_seconds = readback_poll_seconds
        self.registry = registry
        self.repository = repository
        self.traffic_drainer = traffic_drainer
        self.traffic_releaser = traffic_releaser

    async def _cleanup_failed_plan(self,intent,owner,op_id,receipts):
        await self._record(op_id,failure_cleanup=True,failure_receipts=receipts,
                           release_expire=False,release_purpose='full_release')
        operation=await invoke(self.repository.operation,op_id,owner)
        shared=[r for r in receipts if r['request']['action']=='update_qos' and r['request']['owner_id'].startswith('policy:')]
        if shared and not operation.get('failed_shared_qos_restored'):
            await self._restore_batch(op_id,owner,list(reversed(shared)),phase='failure_shared_qos')
            await self._record(op_id,failed_shared_qos_restored=True,pending_restoration=None)
        native=[r for r in receipts if r not in shared]
        await self._release(intent,owner,op_id,expire=False,receipts_override=native)

    @staticmethod
    def _coalesce_upf_restoration(receipts):
        """A single owned lifecycle restores its original baseline, not each stage."""
        upf={'add_upf','place_nf','assign_sessions','drain_and_remove'}
        result=[]
        by_target={}
        for receipt in receipts:
            request=receipt['request']
            if request['action'] not in upf:
                result.append(receipt)
                continue
            target=request['target_id']
            previous=by_target.get(target)
            if previous is None:
                previous=dict(receipt)
                by_target[target]=previous
                result.append(previous)
            else:
                if any(previous['request'][k]!=request[k] for k in ('owner_id','operation_id')):
                    raise ContractError('cross_operation_upf_restoration_requires_recovery')
                # Keep the oldest absent baseline and native creation owner/op;
                # the latest installed state supplies current readback identity.
                previous['installed']=receipt['installed']
                previous.setdefault('evidence',{}).setdefault('coalesced_stages',[]).append(receipt)
        return result

    async def _close_population_admissions(self,intent,owner,op_id):
        operation=await invoke(self.repository.operation,op_id,owner)
        if self.population_coordinator is not None and not operation.get('population_admissions_closed'):
            # Policy restoration can predate incremental population admission.
            # Keep its recovery marker, but revoke the UE-drain permit until all
            # current population selection handles have been closed as well.
            await self._record(op_id,admissions_closed=False,
                pending_population_admission_quiescence=True,stage='closing_population_admissions')
            closer=getattr(self.population_coordinator,'prepare_drain',None)
            if closer is None:
                raise ContractError('population_admission_quiescence_not_configured')
            proof=await invoke(closer,intent,owner,operation)
            if (not isinstance(proof,dict) or proof.get('admissions_closed') is not True
                    or proof.get('source')!='native-population-admission-closure/v1'):
                raise ContractError('population_admission_quiescence_unconfirmed')
            await self._record(op_id,population_admission_quiescence=proof,
                population_admissions_closed=True,pending_population_admission_quiescence=None,
                admissions_closed=True,stage='policy_restored')

    async def _drain_owned_traffic(self,intent,owner,op_id):
        # Legacy restoration recovery can reach this port without _release.
        # Every native drain must hold the current whole-fleet lifetime barrier.
        await close_owned_fleet(self,intent,owner,op_id)
        await self._close_population_admissions(intent,owner,op_id)
        current=await invoke(self.repository.current_intent_traffic,intent.intent_id,owner)
        bridge=getattr(getattr(self.pre_traffic_admission,'planner',None),'bootstrap',None)
        if current and bridge and bridge.current(current['start_operation_id'],owner):
            deadline=asyncio.get_running_loop().time()+self.cleanup_timeout_seconds
            while True:
                proof=await bridge.executor.quiesce(current['start_operation_id'],owner)
                if proof.get('admissions_closed') is True:
                    await self._record(op_id,bootstrap_admissions_closed=True)
                    break
                if asyncio.get_running_loop().time()>=deadline:
                    raise ContractError('bootstrap_quiescence_pending')
                await asyncio.sleep(self.readback_poll_seconds)
        if self.traffic_drainer is None:
            raise ContractError('owned_traffic_drainer_not_configured')
        await self._record(op_id,release_phase='draining_traffic',stage='draining_traffic')
        proof=await invoke(self.traffic_drainer,intent,owner,op_id)
        if (not isinstance(proof,dict) or proof.get('drained') is not True
                or proof.get('native_ues_gone') is not True):
            raise ContractError('owned_native_ue_drain_unconfirmed')
        await self._record(op_id,traffic_drained=True,native_ues_gone=True,
            traffic_drain_protocol='owned-native-ue-gone/v1',traffic_drain_receipt=proof)

    async def _continue_release(self,intent,owner,op_id,deferred,*,expire=True):
        operation=await invoke(self.repository.operation,op_id,owner)
        if operation.get('scenario_binding') and operation.get('release_purpose')!='membership_withdrawal':
            if any(row['request']['owner_id']!=intent.intent_id for row in deferred):
                raise IntentConflict('Receipt ownership mismatch')
            restored=(operation.get('infrastructure_released',[]) if operation.get('infrastructure_restoration_complete') else
                await self._restore_batch(op_id,owner,list(reversed(deferred)),release=True,phase='infrastructure'))
            await self._record(op_id,infrastructure_restoration_complete=True,infrastructure_released=restored)
            await invoke(self.repository.release_policy,intent.intent_id)
            failed=operation.get('failure_cleanup') is True
            await invoke(self.repository.update_intent,intent.intent_id,intent.revision,
                'degraded' if failed else 'expired' if expire else 'active')
            await self._record(op_id,status='completed',stage='completed',release_phase='completed',
                pending_release=None,pending_restoration=None,scenario_detached=True,
                released=list(operation.get('policy_released',()))+restored)
            if expire and not failed:
                await invoke(self.repository.retire_qos_definition,intent.intent_id,owner,op_id)
            await invoke(self.repository.detach_scenario,intent.intent_id,owner)
            await invoke(self.repository.release_leases,op_id)
            return
        if operation.get('release_purpose')=='membership_withdrawal':
            # A selector change retires this intent's QoS membership, not the
            # creator's traffic generation or shared infrastructure. Full release
            # retains its separate mandatory native drain protocol below.
            await self._record(op_id,status='completed',stage='completed',
                membership_withdrawal_complete=True,pending_release=None,pending_restoration=None)
            await invoke(self.repository.update_intent,intent.intent_id,intent.revision,'active')
            await invoke(self.repository.release_leases,op_id)
            return
        await close_owned_fleet(self,intent,owner,op_id)
        if not operation.get('policy_restoration_complete'):
            reader=getattr(self.registry,'prepare_drain',None)
            proofs=[]
            for value in deferred:
                if value['request']['action'] not in {'add_upf','place_nf','assign_sessions','drain_and_remove'}:
                    continue
                if reader is None:
                    raise ContractError('native_admission_quiescence_not_configured')
                from backend.onprem.domain.intents.action_contracts import ActionReceipt
                receipt=ActionReceipt.from_dict({k:v for k,v in value.items() if k!='action_id'})
                await self._record(op_id,pending_admission_quiescence=document(receipt))
                proof=await invoke(reader,receipt)
                if not isinstance(proof,dict) or proof.get('admissions_closed') is not True:
                    raise ContractError('native_admission_quiescence_unconfirmed')
                proofs.append(proof)
                await self._record(op_id,admission_quiescence=proofs,pending_admission_quiescence=None)
            await self._record(op_id,policy_restoration_complete=True,admissions_closed=True,
                               release_phase='policy_restored',pending_restoration=None)
        current=await invoke(self.repository.current_intent_traffic,intent.intent_id,owner)
        operation=await invoke(self.repository.operation,op_id,owner)
        if current and not operation.get('bootstrap_start_operation_id'):
            await self._record(op_id,bootstrap_start_operation_id=current['start_operation_id'])
        if current and (operation.get('traffic_drain_protocol')!='owned-native-ue-gone/v1'
                        or operation.get('native_ues_gone') is not True):
            await self._drain_owned_traffic(intent,owner,op_id)
        await self._record(op_id,release_phase='restoring_infrastructure',stage='restoring_infrastructure')
        operation=await invoke(self.repository.operation,op_id,owner)
        if operation.get('bootstrap_start_operation_id'):
            if (operation.get('traffic_drain_protocol')!='owned-native-ue-gone/v1'
                    or operation.get('native_ues_gone') is not True):
                raise ContractError('bootstrap_native_ue_drain_unconfirmed')
            await self._cleanup_bootstrap(operation['bootstrap_start_operation_id'],owner,native_gone=True)
        if operation.get('infrastructure_restoration_complete'):
            restored=operation.get('infrastructure_released',[])
        else:
            restored=await self._restore_batch(op_id,owner,list(reversed(deferred)),release=True,phase='infrastructure')
            await self._record(op_id,infrastructure_restoration_complete=True,infrastructure_released=restored)
        operation=await invoke(self.repository.operation,op_id,owner)
        await self._record(op_id,released=list(operation.get('policy_released',()))+restored)
        await invoke(self.repository.release_policy,intent.intent_id)
        await self._finish_restored_traffic(intent,owner,op_id)
        failed=operation.get('failure_cleanup') is True
        await self._record(op_id,status='degraded' if failed else 'completed',stage='degraded' if failed else 'completed',pending_release=None,pending_restoration=None,
                           release_phase='completed',**({} if failed else {'error':None}))
        await invoke(self.repository.update_intent,intent.intent_id,intent.revision,'degraded' if failed else 'expired' if expire else 'active')
        retire=getattr(self.repository,'retire_qos_definition',None)
        if expire and not failed and retire is not None:
            await invoke(retire,intent.intent_id,owner,op_id)
        await invoke(self.repository.finish_fleet_closing,intent.intent_id,owner,op_id)
        await invoke(self.repository.release_leases,op_id)

    async def _release(self, intent, owner, op_id, *, expire=True,receipts_override=None,purpose='full_release'):
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        deadline=self.clock()+self.cleanup_timeout_seconds
        with deadline_scope(NativeDeadline.at(deadline,clock=self.clock),independent=True):
            return await self._release_impl(intent,owner,op_id,expire=expire,
                receipts_override=receipts_override,purpose=purpose)

    async def _release_impl(self, intent, owner, op_id, *, expire=True,receipts_override=None,purpose='full_release'):
        if purpose not in {'full_release','membership_withdrawal'}:
            raise ContractError('unknown_release_purpose')
        operation=await invoke(self.repository.operation,op_id,owner)
        if operation.get('detached_scenario_release'):
            if purpose!='full_release' or not expire or receipts_override is not None:
                raise IntentConflict('Detached release cannot replace owned restoration')
            await invoke(self.repository.complete_detached_release,op_id,owner)
            return
        attached=await invoke(self.repository.intent_scenario_attachment,intent.intent_id,owner)
        if purpose=='full_release' and not attached:
            await close_owned_fleet(self,intent,owner,op_id)
        receipts = receipts_override if receipts_override is not None else await invoke(self.repository.owned_receipts,intent.intent_id,owner)
        receipts = [r for r in receipts if not (r['request']['action'] == 'update_qos' and r['request']['owner_id'].startswith('policy:'))]
        if purpose=='membership_withdrawal':
            receipts=[r for r in receipts if r['request']['action']=='update_qos']
        receipts=self._coalesce_upf_restoration(receipts)
        infrastructure={'add_upf','place_nf','assign_sessions','drain_and_remove','provision_node',
                        'place_application','remove_application'}
        deferred=[r for r in receipts if r['request']['action'] in infrastructure]
        policy_receipts=[r for r in receipts if r['request']['action'] not in infrastructure]
        shared = SharedQoSRuntime(self.repository,self.registry,self.qos_claim_authorizer)
        prepared = await invoke(shared.release_plan,intent.intent_id)
        qos_scopes = shared.scopes(prepared)
        if receipts and self.registry is None:
            raise ContractError('actuators_not_configured_for_release')
        scopes = [f'intent:{intent.intent_id}'] + qos_scopes
        for value in receipts:
            scopes.append('resource:'+value['request']['target_id'])
            scopes.extend('session:'+key for key in value['request']['session_keys'])
        await invoke(self.repository.acquire,op_id,scopes,intent_id=intent.intent_id,shared_scopes=qos_scopes)
        await self._record(op_id,deferred_restoration_receipts=deferred,release_phase='restoring_policy',release_purpose=purpose)
        result = []
        try:
            selection=await invoke(self.repository.session_admissions,intent.intent_id,owner)
            if selection:
                if self.admission_coordinator is None:
                    raise ContractError('admission_coordinator_required_for_selection_release')
                from backend.onprem.runtime.policy.pending_admission import PreparedSessionAdmissions
                await self._cancel_session_admissions(PreparedSessionAdmissions.from_dict(selection),op_id)
            prepared = await invoke(shared.release_plan,intent.intent_id)
            if prepared['previous'] and self.registry is None:
                raise ContractError('actuators_not_configured_for_shared_release')
            for key,record in prepared['previous'].items():
                if key in prepared['effective']:
                    policy = prepared['effective'][key]
                    from backend.onprem.domain.intents.action_contracts import ActionRequest
                    request = ActionRequest('update_qos',record['target_id'],policy.owner_id,op_id,'inspect',{'rates_kbps':policy.rates_kbps},(key,))
                    current = await invoke(self.registry.get('update_qos').provider.inspect,request)
                    from dataclasses import replace
                    request = replace(request,expected_version=current['version'])
                    checked = await invoke(self.registry.preflight,request)
                    await self._record(op_id,pending_action=document(request),pending_before=checked['before'])
                    receipt = await invoke(self.registry.apply,request)
                    receipt = await invoke(self.registry.readback,receipt)
                    if receipt.state != 'installation_confirmed':
                        raise ContractError('remaining_shared_policy_installation_unconfirmed')
                    shared.installed(prepared,receipt)
                    result.append(document(receipt))
                    await self._record(op_id,pending_action=None,released=result)
                else:
                    receipt = shared.final_release_receipt(record)
                    await self._record(op_id,pending_release=document(receipt))
                    released = await invoke(self.registry.release,receipt)
                    result.append(document(released))
                    if released.state != 'released':
                        raise ContractError('shared_policy_final_restore_unconfirmed')
                    prepared['updates'][key] = None
                    await self._record(op_id,pending_release=None,released=result)
            if prepared['previous']:
                await invoke(shared.commit,intent.intent_id,op_id,prepared,qos_scopes)
            for value in receipts:
                if value['request']['owner_id'] != intent.intent_id:
                    raise IntentConflict('Receipt ownership mismatch')
            await self._record(op_id,policy_release_prefix=result)
            result += await self._restore_batch(op_id,owner,list(reversed(policy_receipts)),release=True,phase='policy')
            await self._record(op_id,policy_released=result,released=result)
            await self._continue_release(intent,owner,op_id,deferred,expire=expire)
        except Exception:
            await self._record(op_id,status='recovery_required',stage='recovery_required',released=result)
            raise
        else:
            await invoke(self.repository.release_leases,op_id)

    async def _resume_blocked_release(self,operation,owner,current):
        """A read-only dependency check resumes the same durable command."""
        if operation['revision']!=current['revision']:
            return
        intent=ServiceIntent.from_dict({k:v for k,v in current.items() if k in ServiceIntent.__dataclass_fields__})
        try:
            await assert_independent_fleet_lifetime(self,intent,owner)
        except FleetDependencyBlocked:
            return
        await self._record(operation['operation_id'],status='queued',stage='queued',error=None)
        resumed=await invoke(self.repository.operation,operation['operation_id'],owner)
        self._schedule(resumed,owner,recover=operation.get('policy_restoration_complete') is True)

    async def _restore_batch(self,operation_id,owner,items=(),*,release=False,resume=None,phase='final'):
        """Dispatch restoration once; durable restart recovery only reads native state."""
        from backend.onprem.domain.intents.action_contracts import ActionReceipt
        state=resume or {'release':release,'items':list(items),'index':0,'results':[],
                         'dispatched':False,'deadline':None,'phase':phase}
        operation=await invoke(self.repository.operation,operation_id,owner)
        timeouts={a['action_id']:a['timeout_seconds'] for a in (operation.get('plan') or {}).get('actions',())}
        terminal='released' if state['release'] else 'compensated'
        while state['index']<len(state['items']):
            cleanup_budget=None
            value={k:v for k,v in state['items'][state['index']].items() if k!='action_id'}
            receipt=ActionReceipt.from_dict(value)
            if not state['dispatched']:
                action_id=state['items'][state['index']].get('action_id')
                timeout=min(self.cleanup_timeout_seconds,timeouts.get(action_id,self.cleanup_timeout_seconds))
                state['deadline']=self.clock()+timeout
                # Commit the dispatch fence before native I/O. A crash here may
                # require recovery, but can never cause an unowned write replay.
                state['dispatched']=True
                receipt.state='compensating'
                receipt.evidence.setdefault('compensation_started_at',self.clock())
                state['items'][state['index']]=document(receipt)
                await self._record(operation_id,pending_restoration=state,stage='compensating')
                from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
                cleanup_budget=NativeDeadline.at(state['deadline'],clock=self.clock)
                with deadline_scope(cleanup_budget,independent=True):
                    receipt=await invoke(self.registry.release if state['release'] else self.registry.compensate,receipt)
                state['items'][state['index']]=document(receipt)
                await self._record(operation_id,pending_restoration=state)
            deadline=state['deadline']
            from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
            if cleanup_budget is None:
                cleanup_budget=NativeDeadline.at(deadline,clock=self.clock)
            while receipt.state!=terminal:
                if state['release'] and receipt.state=='compensated':
                    receipt.state='released'
                    break
                if receipt.state not in {'compensating','recovery_required','installation_confirmed','effect_verified'}:
                    raise ContractError('native_restoration_unconfirmed')
                reader=getattr(self.registry,'compensation_readback',None)
                if reader is None:
                    raise ContractError('native_restoration_readback_not_configured')
                remaining=cleanup_budget.remaining()
                if remaining<=0:
                    raise ContractError('native_restoration_timeout')
                try:
                    with deadline_scope(cleanup_budget,independent=True):
                        receipt=await invoke(reader,receipt)
                except Exception:
                    # Preserve the last ownership-fenced receipt and retry reads.
                    receipt.evidence['restoration_readback_status']='unavailable'
                if state['release'] and receipt.state=='compensated':
                    receipt.state='released'
                state['items'][state['index']]=document(receipt)
                await self._record(operation_id,pending_restoration=state)
                if receipt.state==terminal:
                    break
                remaining=cleanup_budget.remaining()
                if remaining<=0:
                    raise ContractError('native_restoration_timeout')
                await asyncio.sleep(min(self.readback_poll_seconds,remaining))
            state['results'].append(document(receipt))
            state['index']+=1
            state['dispatched']=False
            await self._record(operation_id,pending_restoration=state)
        result=state['results']
        # Keep the completed cursor until the caller atomically records its final
        # operation outcome. A restart in this gap finalizes without native I/O.
        await self._record(operation_id,pending_restoration=state,
                           **{'released' if state['release'] else 'compensation':result})
        return result

    async def _finish_restored_traffic(self,intent,owner,operation_id):
        current=await invoke(self.repository.current_intent_traffic,intent.intent_id,owner)
        if current:
            operation=await invoke(self.repository.operation,operation_id,owner)
            if (operation.get('traffic_drain_protocol')!='owned-native-ue-gone/v1'
                    or operation.get('native_ues_gone') is not True):
                await self._record(operation_id,policy_restoration_complete=True,admissions_closed=True)
                await self._drain_owned_traffic(intent,owner,operation_id)
            operation=await invoke(self.repository.operation,operation_id,owner)
            if (operation.get('traffic_drain_protocol')!='owned-native-ue-gone/v1'
                    or operation.get('native_ues_gone') is not True):
                raise ContractError('bootstrap_native_ue_drain_unconfirmed')
            await self._cleanup_bootstrap(current['start_operation_id'],owner,native_gone=True)
        await self._record(operation_id,native_restoration_complete=True,stage='releasing_traffic')
        if current is None:
            return
        await invoke(self.repository.mark_traffic_restored,intent.intent_id,owner,operation_id)
        await self._record(operation_id,pending_traffic_release=True)
        if self.traffic_releaser is None:
            await self._record(operation_id,status='recovery_required')
            raise ContractError('intent_traffic_releaser_not_configured')
        try:
            result=await invoke(self.traffic_releaser,intent,owner,operation_id)
            if not isinstance(result,dict) or result.get('released') is not True:
                raise ContractError('intent_traffic_cleanup_unconfirmed')
        except Exception:
            await self._record(operation_id,status='recovery_required')
            raise
        await self._record(operation_id,traffic_release_receipt=document(result),traffic_released=True,pending_traffic_release=False)
        await invoke(self.repository.clear_intent_traffic,intent.intent_id,owner,current['start_operation_id'])
        prior_cleanup=current.get('restoration_operation_id')
        if prior_cleanup and prior_cleanup!=operation_id:
            await invoke(self.repository.release_leases,prior_cleanup)
