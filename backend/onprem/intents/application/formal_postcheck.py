from backend.onprem.domain.intents.contracts import IntentConflict
import inspect
from backend.onprem.core.errors import ContractError
from copy import deepcopy
from backend.onprem.intents.application.execution import invoke
from backend.onprem.intents.application.workflow_rules import document


class _FormalPostcheckMixin:
    async def _formal_postcheck(self, context):
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope, remaining_timeout
        intent,plan=context['intent'],context['plan']
        budget=context.get('plan_execution_deadline') or NativeDeadline.at(min(intent.valid_until,plan.expires_at),clock=self.clock)
        with deadline_scope(budget):
            remaining_timeout(30)
            await self._formal_postcheck_impl(context)

    async def _formal_postcheck_impl(self, context):
        owner = context['owner']
        a = context.get('a')
        action_effect = context.get('action_effect')
        action_id = context.get('action_id')
        actual_keys = context.get('actual_keys')
        additions = context.get('additions')
        admitted_keys = context.get('admitted_keys')
        affected = context.get('affected')
        after = context.get('after')
        after_cohorts = context.get('after_cohorts')
        after_members = context.get('after_members')
        after_membership = context.get('after_membership')
        before_cohorts = context.get('before_cohorts')
        before_members = context.get('before_members')
        bound_effect_keys = context.get('bound_effect_keys')
        deadline = context.get('deadline')
        definition = context.get('definition')
        effect = context.get('effect')
        evaluator_parameters = context.get('evaluator_parameters')
        expected_owner = context.get('expected_owner')
        expected_request_id = context.get('expected_request_id')
        initial_selection_changed = context.get('initial_selection_changed')
        intent = context.get('intent')
        intent_id = context.get('intent_id')
        inventory = context.get('inventory')
        key = context.get('key')
        m = context.get('m')
        measure_after = context.get('measure_after')
        member = context.get('member')
        members = context.get('members')
        membership = context.get('membership')
        native_receipt = context.get('native_receipt')
        observation_shared = context.get('observation_shared')
        op_id = context.get('op_id')
        persisted = context.get('persisted')
        plan = context.get('plan')
        prepared = context.get('prepared')
        qos_scopes = context.get('qos_scopes')
        reader = context.get('reader')
        receipt = context.get('receipt')
        receipts = context.get('receipts')
        s = context.get('s')
        scope = context.get('scope')
        scopes = context.get('scopes')
        shared = context.get('shared')
        snapshot = context.get('snapshot')
        target = context.get('target')
        value = context.get('value')
        verification_args = context.get('verification_args')
        verification_not_before = context.get('verification_not_before')
        verified = context.get('verified')
        try:
            # Pending selections have no established keys at plan time. Resolve only
            # actual native creation bindings; an empty target is never a proof.
            from backend.onprem.domain.intents.action_contracts import ActionReceipt
            bound_effect_keys = {}
            admitted_keys = set()
            replaced_keys = set()
            for value in receipts:
                request_data = value['request']
                rebuilding = request_data['action'] == 'reestablish_sessions'
                if not rebuilding and (request_data['action'] != 'assign_sessions' or request_data['parameters'].get('mode','new_sessions') != 'new_sessions'):
                    continue
                native_receipt = ActionReceipt.from_dict({k:v for k,v in value.items() if k != 'action_id'})
                adapter = self.registry.get(request_data['action'])
                resolver = getattr(getattr(adapter,'provider',None),'resolve_effect_session_keys',None)
                if resolver is None:
                    raise ContractError('native_bound_session_resolver_missing')
                keys = await invoke(resolver,native_receipt)
                expected = (len(request_data['session_keys']) if rebuilding
                            else len(request_data['parameters'].get('pending_admissions',())))
                if not keys or not expected or len(keys) != expected or len(set(keys)) != expected:
                    raise ContractError('native_bound_session_cohort_incomplete')
                if set(keys) & ({m.session_token for m in membership.members} | admitted_keys):
                    raise ContractError('new_admission_reused_existing_session')
                if rebuilding:
                    execution = native_receipt.installed.get('execution', {})
                    old = set(execution.get('old_session_keys', ()))
                    if (old != set(request_data['session_keys']) or old & replaced_keys
                            or set(execution.get('new_session_keys', ())) != set(keys)):
                        raise ContractError('session_rebuild_native_lineage_incomplete')
                    replaced_keys.update(old)
                bound_effect_keys[value.get('action_id')] = tuple(keys)
                admitted_keys.update(keys)
            await self._record(op_id,stage='verifying')
            measure_after = getattr(self.observer,'after_change',None)
            measure_windows=getattr(self.observer,'measure_effect_windows',None)
            evaluation_windows=()
            measurement_protocol=None
            if callable(measure_windows):
                deadline=min(intent.valid_until,plan.expires_at)
                phase_open=await invoke(self._effect_phase_witness,op_id)
                async def acquire_windows():
                    value = await invoke(measure_windows,intent,verification_not_before,deadline)
                    if not value.get('windows'):
                        raise ContractError('effect_evaluation_windows_missing')
                    return value
                measured=await self._wait_for_evidence(context,acquire_windows,phase='postcheck',deadline=deadline)
                phase_close=await invoke(self._effect_phase_witness,op_id)
                evaluation_windows=tuple(measured['windows'])
                measurement_protocol=measured['measurement_protocol']
                if measurement_protocol.get('native_trace') is not None:
                    measurement_protocol['native_trace']['journal_witness']={
                        'opening':phase_open,'closing':phase_close,
                        'verified':phase_open.get('verified') is True and phase_close==phase_open}
                    if context.get('baseline_effect_trace') is not None:
                        measurement_protocol['baseline_trace']=deepcopy(context['baseline_effect_trace'])
                if not evaluation_windows:
                    raise ContractError('effect_evaluation_windows_missing')
                after=measured.get('after',evaluation_windows[-1])
                from backend.onprem.domain.evidence.observations import ObservationSnapshot
                if not isinstance(after,ObservationSnapshot):
                    raise ContractError('continuous_receiver_current_snapshot_invalid')
                if self.clock()>=deadline:
                    raise ContractError('effect_measurement_deadline_exceeded')
                await self._record(op_id,evaluation_windows=[w.to_dict() for w in evaluation_windows],
                    measurement_protocol=document(measurement_protocol),effect_measurement_deadline=deadline)
            elif (plan.actions or initial_selection_changed) and measure_after:
                deadline = min(intent.valid_until,plan.expires_at,self.clock()+max((a.timeout_seconds for a in plan.actions),default=60))
                after = await invoke(measure_after,intent,verification_not_before,deadline)
            elif context.get('validation_lineage') and not plan.actions:
                if self._formal_zero_action_hold(context,plan):
                    # Complete expensive native ownership/capability reads
                    # before selecting the new receiver evidence, not after it.
                    await self._attachment_snapshot(op_id,owner)
                    latest=await self.get(intent_id,owner)
                    if (latest['revision']!=intent.revision or not intent.is_active(self.clock())
                            or context['proposal_authority']!=await invoke(self._formal_validation_authority,context['operation'])):
                        raise IntentConflict('Hold authority changed during verification')
                after = await self._formal_validation_snapshot(context,intent,(plan,),phase='postcheck')
            else:
                after = await self._snapshot(intent)
            if context.get('validation_lineage') and not plan.actions:
                from backend.onprem.intents.planning.proposals import (
                    bind_validation_candidates,
                    require_hold_attainment,
                )
                if self._formal_zero_action_hold(context,plan):
                    await self._formal_hold_closing_guard(context,intent,plan)
                else:
                    await self._attachment_snapshot(op_id,owner)
                    latest = await self.get(intent_id,owner)
                    if (latest['revision'] != intent.revision or not intent.is_active(self.clock())
                            or context['proposal_authority'] != await invoke(self._formal_validation_authority,context['operation'])):
                        raise IntentConflict('Hold authority changed during verification')
                hold_members = self.membership.resolve(intent,after.sessions)
                # Preserve the actual closing operands before a rejection can
                # leave only the earlier, successful precheck in the journal.
                await self._record(op_id,validation_after=after.to_dict(),
                    validation_after_membership=document(hold_members))
                bind_validation_candidates((plan,),intent,snapshot,after,membership,hold_members,now=self.clock())
                if after.observation_id == snapshot.observation_id or after.observed_at <= snapshot.observed_at:
                    raise ContractError('hold_verification_observation_not_new')
                require_hold_attainment(intent,after,hold_members,now=self.clock())
            if expected_request_id and after.traffic_request_id != expected_request_id:
                raise IntentConflict('Traffic request changed during effect measurement')
            if any(a.kind=='update_qos' for a in plan.actions):
                affected={s.upf_id for s in snapshot.sessions if s.key.token in
                          {key for a in plan.actions if a.kind=='update_qos' for key in a.session_keys}}
                before_cohorts=dict(snapshot.native_target_session_keys)
                after_cohorts=dict(after.native_target_session_keys)
                for target in affected:
                    old, new = before_cohorts.get(target), after_cohorts.get(target)
                    if old == new:
                        continue
                    planned_new = {s.key.token for s in after.sessions
                        if s.upf_id == target and s.key.token in admitted_keys}
                    if old is None or new is None or set(new) != (set(old) - replaced_keys) | planned_new:
                        raise IntentConflict('Native protected cohort changed during QoS execution')
            if plan.actions and (after.observation_id == snapshot.observation_id or after.observed_at <= snapshot.observed_at):
                raise ContractError('effect_observation_not_new')
            after_membership = self.membership.resolve(intent,after.sessions)
            if after_membership.rejected:
                raise IntentConflict('Unresolved session membership during execution')
            if after_membership != membership:
                before_members = set(membership.members)
                after_members = set(after_membership.members)
                additions = after_members - before_members
                removals = before_members - after_members
                if (not admitted_keys
                        or {m.session_token for m in removals} != replaced_keys
                        or any(member.session_token not in admitted_keys for member in additions)):
                    raise IntentConflict('Session membership changed during execution')
            if not admitted_keys <= {m.session_token for m in after_membership.members}:
                raise ContractError('native_bound_sessions_missing_from_effect_membership')
            membership = after_membership
            members = document(membership)
            path_actions = {'assign_sessions', 'reestablish_sessions', 'bind_application_endpoint', 'start_service_flows'}
            route_keys = set()
            for value in receipts:
                if value['request']['action'] in path_actions:
                    keys = bound_effect_keys.get(value.get('action_id'), value['request'].get('session_keys', ()))
                    if not keys:
                        raise ContractError('planned_path_has_no_exact_native_session_cohort')
                    route_keys.update(keys)
            if route_keys:
                proved = {r.get('session_key') for r in after.path_evidence if r.get('native_path_verified') is True}
                if not route_keys <= proved:
                    raise ContractError('planned_native_path_readback_incomplete')
            from backend.onprem.domain.intents.effect_evidence import PathEvidence, EffectVerdict
            receiver_paths = []
            receiver_directions = set()
            for route in after.path_evidence:
                for raw_proof in route.get('receiver_path_evidence', ()):
                    proof = PathEvidence.from_dict(raw_proof)
                    if proof.intent_id != intent_id or proof.session_key not in {m.session_token for m in membership.members}:
                        raise ContractError('foreign_receiver_path_evidence')
                    if route_keys:
                        bindings = [r.get('installed', {}).get('binding') for r in receipts
                            if r['request']['action'] == 'bind_application_endpoint'
                            and r['request']['operation_id'] == op_id and r.get('installed', {}).get('binding')]
                        bound = next((b for b in bindings if b.get('session_key') == proof.session_key), None)
                        flow_lineage = [w.get('pathEvidence') for r in receipts if r['request']['action'] == 'start_service_flows'
                            and r['request']['operation_id'] == op_id
                            for w in r.get('installed', {}).get('execution', {}).get('windows', ())]
                        from backend.onprem.domain.intents.contracts import compact_json_digest as _digest
                        canonical = {_digest(PathEvidence.from_dict(p).to_dict()) for p in flow_lineage if p}
                        expected_flow = any(r['request']['action'] == 'start_service_flows'
                            and proof.session_key in r['request'].get('session_keys', ()) for r in receipts)
                        if proof.operation_id != op_id or ((bound is None or expected_flow)
                                and _digest(proof.to_dict()) not in canonical):
                            raise ContractError('receiver_path_operation_lineage_missing')
                        if bound is not None and any(getattr(proof, k) != bound.get(k) for k in
                                ('application_instance_id', 'application_pod_uid', 'endpoint_revision', 'upf_target_id', 'upf_epoch', 'round_id', 'generation')):
                            raise ContractError('receiver_path_binding_receipt_changed')
                        for r in receipts:
                            if r['request']['action'] == 'place_application' and r['request']['target_id'] == proof.application_instance_id:
                                installed = r.get('installed', {})
                                if (proof.application_pod_uid != installed.get('pod_uid')
                                        or proof.endpoint_revision != installed.get('endpoint_revision')):
                                    raise ContractError('receiver_path_application_creation_changed')
                    matching = [m for m in after.metrics if m.resource_id == proof.session_key
                        and m.name in {'ul_throughput', 'dl_throughput'} and m.source == 'native-iperf3-receiver'
                        and abs(m.observed_at-proof.observed_at) < .001
                        and abs(m.observed_at-m.window_seconds-proof.window_started_at) < .001]
                    if matching and proof.window_started_at >= verification_not_before:
                        receiver_paths.append(proof)
                        receiver_directions.update((proof.session_key, m.name[:2]) for m in matching)
            placed = {a.target_id for a in plan.actions if a.kind in {'place_nf', 'add_upf', 'place_application'}}
            routed = {p.application_instance_id for p in receiver_paths} | {p.upf_target_id for p in receiver_paths}
            app_route_keys = {k for r in receipts if r['request']['action'] in {'bind_application_endpoint', 'start_service_flows'}
                              for k in r['request'].get('session_keys', ())}
            directions = {o.metric[:2] for o in intent.objectives if o.metric in {'ul_throughput', 'dl_throughput'}} or {'ul', 'dl'}
            missing_windows = {(key, direction) for key in app_route_keys for direction in directions} - receiver_directions
            if placed - routed or missing_windows:
                verdict = EffectVerdict('passed', 'unknown', 'unknown', 'unknown', 'unknown')
                await self._record(op_id, effect_verdict=verdict.to_dict(), installation_verdict='passed',
                    routing_verdict='unknown', sla_verdict='unknown', restore_status='pending',
                    service_effect_verified=False, pending=True, recovery_required=False)
                raise ContractError('missing_route_effect_evidence')
            if plan.expected_path_bindings_ref and plan.expected_path_bindings_ref != after.path_bindings_ref:
                raise IntentConflict('planned_path_binding_revision_mismatch')
            if self.evaluator is None:
                raise ContractError('effect_evaluator_not_configured')
            # Rebuild cross-job authority from durable validated execution and
            # actual native transition receipts on every postcheck/replay.
            effect_bridges=[]
            transition_adapter=self.transition_adapter
            bridge_factory=getattr(transition_adapter,'effect_bridge',None)
            if callable(bridge_factory) and measurement_protocol and measurement_protocol.get('native_trace'):
                from backend.onprem.domain.intents.action_contracts import ActionReceipt
                from backend.onprem.domain.intents.action_contracts import EffectTransitionBridge
                for transition_receipt in receipts:
                    if transition_receipt.get('request',{}).get('action')!='bind_application_endpoint':continue
                    actual=ActionReceipt.from_dict({k:v for k,v in transition_receipt.items() if k!='action_id'})
                    rebuilt_bridge=await invoke(bridge_factory,actual.request,actual,repository=self.repository,
                        browser_owner=owner,receipt_action_id=transition_receipt.get('action_id'),
                        baseline_trace=measurement_protocol.get('baseline_trace'),
                        after_trace=measurement_protocol['native_trace'],closing_snapshot=after)
                    if type(rebuilt_bridge) is EffectTransitionBridge:
                        effect_bridges.append(rebuilt_bridge)
            evaluator_parameters = inspect.signature(self.evaluator).parameters
            verification_args = {'verification_not_before':verification_not_before} if 'verification_not_before' in evaluator_parameters else {}
            if 'changed' in evaluator_parameters:
                verification_args['changed'] = bool(plan.actions) or initial_selection_changed
            if 'replaced_session_keys' in evaluator_parameters:
                verification_args['replaced_session_keys'] = tuple(sorted(replaced_keys))
            if 'evaluation_windows' in evaluator_parameters:
                verification_args['evaluation_windows']=evaluation_windows
            if 'measurement_protocol' in evaluator_parameters:
                verification_args['measurement_protocol']=measurement_protocol
            if 'effect_bridges' in evaluator_parameters:
                verification_args['effect_bridges']=tuple(effect_bridges)
            try:
                effect = await invoke(self.evaluator,intent,snapshot,after,membership,op_id,**verification_args)
            finally:
                # A sealed in-process bridge is never a checkpoint authorization.
                verification_args.pop('effect_bridges',None)
                effect_bridges=[]
                rebuilt_bridge=None
            effect = dict(effect, receiver_path_evidence=[p.to_dict() for p in receiver_paths])
            verdict = EffectVerdict(
                'passed' if all(r.get('state') == 'installation_confirmed' for r in receipts) else 'unknown',
                'passed' if not placed or placed <= routed else 'unknown',
                'unknown' if callable(measure_windows) and effect.get('evaluation_protocol_verified') is not True else
                'passed' if effect.get('met') is True else 'failed' if effect.get('met') is False else 'unknown',
                'passed' if effect.get('protected_services_met') is True else 'failed' if effect.get('protected_services_met') is False else 'unknown',
                'passed' if effect.get('comparison_eligible') is True else 'failed' if effect.get('comparison_eligible') is False else 'unknown')
            await self._record(op_id,after=after.to_dict(),effect=document(effect), effect_verdict=verdict.to_dict(),
                installation_verdict=verdict.installation, routing_verdict=verdict.routing,
                sla_verdict=verdict.sla, restore_status='not_applicable', pending=False, recovery_required=False,
                service_effect_verified=verdict.service_effect_verified and effect.get('evaluation_protocol_verified') is True,
                evaluation_protocol_verified=effect.get('evaluation_protocol_verified') is True,
                steady_state_verified=effect.get('steady_state_verified') is True,
                steady_state_status=effect.get('steady_state_status','unknown'))
            if effect.get('met') is not True or effect.get('protected_services_met') is not True:
                raise ContractError('service_objectives_not_met')
            if callable(measure_windows) and effect.get('evaluation_protocol_verified') is not True:
                raise ContractError('effect_evaluation_protocol_unverified')
            from backend.onprem.runtime.scenarios.engine import remaining_timeout
            remaining_timeout(30)
            verified = []
            for value in receipts:
                action_id = value.pop('action_id',None)
                native_receipt = ActionReceipt.from_dict(value)
                actual_keys = bound_effect_keys.get(action_id,native_receipt.request.session_keys)
                action_effect = dict(effect,session_keys=list(actual_keys))
                if native_receipt.request.owner_id != intent_id:
                    if not shared or native_receipt.request.session_keys[0] not in prepared['effective']:
                        raise ContractError('effective_policy_owner_proof_missing')
                    expected_owner = prepared['effective'][native_receipt.request.session_keys[0]].owner_id
                    if native_receipt.request.owner_id != expected_owner or effect.get('owner_id') != intent_id:
                        raise ContractError('effective_policy_owner_proof_mismatch')
                    action_effect.update(owner_id=expected_owner,intent_id=intent_id,policy_revision=prepared['effective'][native_receipt.request.session_keys[0]].desired_revision)
                receipt = await invoke(self.registry.verify,native_receipt,action_effect)
                if receipt.state != 'effect_verified':
                    raise ContractError('native_effect_verification_failed')
                verified.append(dict(document(receipt),action_id=action_id))
                if shared and native_receipt.request.action == 'update_qos':
                    shared.installed(prepared,receipt)
            if shared:
                await invoke(shared.commit,intent_id,op_id,prepared,qos_scopes)
                await self._record(op_id,qos_removals=[],qos_claims_committed=True)
            if not plan.actions:
                try:
                    from backend.onprem.domain.intents.policy import from_verified_hold
                    reader=getattr(getattr(self.registry.get('update_qos'),'provider',None),'current_policy',None)
                    if not callable(reader):raise ContractError('native_policy_reader_not_configured')
                    inventory=await invoke(reader,tuple(sorted(m.session_token for m in membership.members)))
                    definition=from_verified_hold(intent,plan,effect,snapshot,after,membership,inventory,self.clock(),observation_shared)
                    persisted=await invoke(self.repository.persist_observe_definition,intent_id,op_id,definition)
                    await self._record(op_id,service_policy_definition_status='observe_native' if persisted else 'existing_native_qos_retained')
                except Exception as definition_error:
                    # Hold attainment remains valid; unproven inheritance stays
                    # unavailable rather than creating a fictional rate policy.
                    await self._record(op_id,service_policy_definition_status='unavailable',
                        service_policy_definition_error=type(definition_error).__name__)
            remaining_timeout(30)
            await self._record(op_id,status='completed',stage='completed',receipts=verified)
            if plan.actions:
                await invoke(self.repository.claim_policy,intent_id,op_id,[scope for scope in scopes if scope not in qos_scopes and not scope.startswith('capacity:')])
            await invoke(self.repository.update_intent,intent_id,intent.revision,'satisfied',membership=members)
        finally:
            values = locals().copy()
            context.update({k: v for k, v in values.items() if k not in {"self", "context", "values"}})
