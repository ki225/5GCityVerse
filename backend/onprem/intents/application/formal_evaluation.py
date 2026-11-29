"""Compare observed service effects with the formal evaluation criteria."""
from backend.onprem.storage.core import sql_intent as sql_records
from backend.onprem.storage.core.sql import execute as execute_statement
from backend.onprem.domain.intents.contracts import spaced_json_digest, IntentConflict
import json
from backend.onprem.core.errors import ContractError
from backend.onprem.intents.application.execution import invoke
from backend.onprem.intents.application.workflow_rules import FleetDependencyBlocked, document, model_failure
from backend.onprem.intents.application.formal_postcheck import _FormalPostcheckMixin


class FormalEvaluationWorkflow(
    _FormalPostcheckMixin,
):
    def __init__(self, *, _apply_attached, _assert_traffic_admitted, _attachment_snapshot, _await_installation, _cancel_session_admissions, _cleanup_bootstrap, _cleanup_failed_plan, _formal_hold_closing_guard, _formal_validation_authority, _formal_validation_snapshot, _formal_zero_action_hold, _installation_deadline, _materialize_bound_cohort, _materialize_deferred_admission, _materialize_native_parameters, _record, _require_verification_budget, _restore_batch, _retain_for_reobserve, _snapshot, _wait_for_evidence, cleanup_timeout_seconds, clock, evaluator, get, membership, observer, pre_traffic_admission, registry, repository, transition_adapter=None):
        self.transition_adapter = transition_adapter
        self._apply_attached = _apply_attached
        self._assert_traffic_admitted = _assert_traffic_admitted
        self._attachment_snapshot = _attachment_snapshot
        self._await_installation = _await_installation
        self._cancel_session_admissions = _cancel_session_admissions
        self._cleanup_bootstrap = _cleanup_bootstrap
        self._cleanup_failed_plan = _cleanup_failed_plan
        self._formal_hold_closing_guard = _formal_hold_closing_guard
        self._formal_validation_authority = _formal_validation_authority
        self._formal_validation_snapshot = _formal_validation_snapshot
        self._formal_zero_action_hold = _formal_zero_action_hold
        self._installation_deadline = _installation_deadline
        self._materialize_bound_cohort = _materialize_bound_cohort
        self._materialize_deferred_admission = _materialize_deferred_admission
        self._materialize_native_parameters = _materialize_native_parameters
        self._record = _record
        self._require_verification_budget = _require_verification_budget
        self._restore_batch = _restore_batch
        self._retain_for_reobserve = _retain_for_reobserve
        self._snapshot = _snapshot
        self._wait_for_evidence = _wait_for_evidence
        self.cleanup_timeout_seconds = cleanup_timeout_seconds
        self.clock = clock
        self.evaluator = evaluator
        self.get = get
        self.membership = membership
        self.observer = observer
        self.pre_traffic_admission = pre_traffic_admission
        self.registry = registry
        self.repository = repository

    async def _formal_failure(self, context):
        code = context.get('code')
        current = context.get('current')
        current_traffic = context.get('current_traffic')
        durable = context.get('durable')
        error = context.get('error')
        failure = context.get('failure')
        has_bootstrap = context.get('has_bootstrap')
        intent = context.get('intent')
        intent_id = context.get('intent_id')
        members = context.get('members')
        native_dispatch_started = context.get('native_dispatch_started')
        op_id = context.get('op_id')
        operation = context.get('operation')
        owner = context.get('owner')
        pending = context.get('pending')
        prepared_sessions = context.get('prepared_sessions')
        r = context.get('r')
        receipts = context.get('receipts')
        requests = context.get('requests')
        restoration = context.get('restoration')
        restoration_pending = context.get('restoration_pending')
        snapshot = context.get('snapshot')
        stage = context.get('stage')
        state = context.get('state')
        uncertain = context.get('uncertain')
        unverified = context.get('unverified')
        try:
            if error is not None:
                import logging
                from backend.onprem.domain.intents.effect_evidence import capture_native_failure
                capture_native_failure(lambda event: logging.getLogger(__name__).warning(
                    'formal_operation_failure %s',json.dumps(event,sort_keys=True,allow_nan=False)),
                    'formal_operation',error)
            compiler_evidence = getattr(error, 'compiler_evidence', None)
            if compiler_evidence is not None:
                await self._record(op_id, model_provenance=compiler_evidence)
            from backend.onprem.domain.intents.planning_window import PlanningObservationUnavailable
            pending_native=any(operation.get(key) for key in ('pending_action','pending_release',
                'pending_traffic_start','pending_traffic_release','pending_restoration','pending_qos_removal',
                'qos_removals','pending_session_preparation','prepared_session_admissions'))
            if (isinstance(error,PlanningObservationUnavailable) and not native_dispatch_started and not receipts
                    and not uncertain and not prepared_sessions and not pending_native):
                await self._record(op_id,status='blocked',stage='waiting_observation',replan_required=True,
                    operationProgress={'status':'waiting_evidence','phase':'waiting_observation',
                        'waitingFor':'current_native_evidence_pending','retryAfterSeconds':None},
                    receipts=[],
                    error={'code':str(error),'category':'current_native_evidence_unavailable'},
                    effect_invalidated=True,configuration_validity='unverified',retained_valid_configuration=False)
                await invoke(self.repository.update_intent,intent_id,intent.revision,'degraded',
                    issues=['current_native_evidence_unavailable'])
                return
            from backend.onprem.domain.intents.proposal_policy import MeasurementRequired
            if isinstance(error,MeasurementRequired) and not native_dispatch_started and not receipts:
                # running -> waiting_evidence (resumable read-only evaluation).
                # This is an explicit request for measurements, not a rejected
                # intent or successful hold. No model or native write is replayed.
                requests=[r.to_dict() for r in error.requests]
                await self._record(op_id,status='blocked',stage='needs_measurement',
                    operationProgress={'status':'waiting_evidence','phase':'needs_measurement',
                        'waitingFor':'requested_native_measurements_pending','retryAfterSeconds':None},
                    measurement_requests=requests,error={'code':'needs_measurement','category':'current_native_evidence_missing'},
                    measurement_provenance={'source':'model_request' if error.model_response_id else 'capacity_validator',
                        'model_response_id':error.model_response_id},
                    effect_invalidated=True,configuration_validity='unverified',retained_valid_configuration=False)
                current=await invoke(self.repository.get,intent_id,owner)
                pending=dict(current.get('membership') or {})
                pending.setdefault('pending_members',[])
                pending.setdefault('desired_count',len(pending.get('members',())))
                pending.setdefault('pending_count',len(pending['pending_members']))
                pending.setdefault('installed_count',None)
                pending.update(effect_invalidated=True,configuration_validity='unverified')
                await invoke(self.repository.update_intent,intent_id,intent.revision,'degraded',
                    issues=['needs_measurement'],membership=pending)
                return
            if isinstance(error,FleetDependencyBlocked):
                await self._record(op_id,status='blocked',stage='waiting_dependencies',
                    retained_valid_configuration=True,error={'code':str(error)})
                return
            from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
            if isinstance(error,ReobserveBeforeWrite) and not native_dispatch_started:
                # Initial admission and previously valid policies remain owned;
                # expected pre-write staleness cannot trigger their compensation.
                await self._retain_for_reobserve(intent,owner,op_id,snapshot,members,str(error))
                return
            # Provider exceptions can contain endpoints or tokens; persist category only.
            failure=model_failure(error)
            code = failure['code'] if failure else str(error)[:500] if isinstance(error,(ContractError,IntentConflict)) else type(error).__name__
            if code=='continuous_receiver_measurement_not_configured':
                # A missing observation dependency cannot establish whether a
                # previously dispatched, unreceipted mutation committed.
                uncertain=uncertain or bool(native_dispatch_started and not receipts)
                await self._record(op_id,service_effect_verified=False,evaluation_protocol_verified=False,
                    pending=bool(receipts or native_dispatch_started or uncertain),
                    observation_pending=True,dependency_status='unconfirmed',sla_verdict='unknown',
                    effect_invalidated=True,configuration_validity='unverified')
            state = 'stale' if isinstance(error,IntentConflict) else 'needs_definition' if not receipts else 'degraded'
            if prepared_sessions:
                try:
                    await self._cancel_session_admissions(prepared_sessions,op_id)
                except Exception:
                    uncertain=True
                    state='recovery_required'
            # An expired writer can have committed despite a lost response. Read
            # independently before restoring; neither replan nor a blind restore
            # is allowed to turn that unknown outcome into another mutation.
            ambiguous=[r for r in receipts if r.get('state') not in {'installation_confirmed','effect_verified'}]
            if ambiguous:
                from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
                from backend.onprem.domain.intents.action_contracts import ActionReceipt
                read_budget=NativeDeadline.at(self.clock()+self.cleanup_timeout_seconds,clock=self.clock)
                for index,value in enumerate(receipts):
                    if value not in ambiguous:
                        continue
                    try:
                        with deadline_scope(read_budget,independent=True):
                            checked=await invoke(self.registry.readback,ActionReceipt.from_dict(
                                {k:v for k,v in value.items() if k!='action_id'}))
                        receipts[index]=dict(document(checked),action_id=value.get('action_id'))
                    except Exception:
                        uncertain=True
                uncertain=uncertain or any(r.get('state') not in {'installation_confirmed','effect_verified'} for r in receipts)
                await self._record(op_id,receipts=receipts,ambiguous_native_outcome=uncertain)
            if receipts and not uncertain and not operation.get('pending_restoration'):
                await self._record(op_id,stage='compensating')
                try:
                    current_traffic=await invoke(self.repository.current_intent_traffic,intent_id,owner)
                    if current_traffic and any(r['request']['action'] in {'add_upf','place_nf','assign_sessions','drain_and_remove','provision_node'} for r in receipts):
                        await self._record(op_id,failure_cleanup=True,failure_original_error={'code':code})
                        await self._cleanup_failed_plan(intent,owner,op_id,receipts)
                    else:
                        await self._restore_batch(op_id,owner,list(reversed(receipts)))
                except Exception:
                    uncertain = True
                    state = 'recovery_required'
            durable = await invoke(self.repository.operation,op_id,owner)
            from backend.onprem.intents.application.admission import BootstrapPreparationRecovery
            has_bootstrap=getattr(self.pre_traffic_admission,'has_bootstrap',lambda *_:False)(op_id,owner)
            if (has_bootstrap and not isinstance(error,BootstrapPreparationRecovery)
                    and not durable.get('pending_traffic_start') and not durable.get('traffic_started')):
                try:
                    await self._cleanup_bootstrap(op_id,owner)
                    await self._record(op_id,pending_session_preparation=None)
                    durable=await invoke(self.repository.operation,op_id,owner)
                except Exception:
                    uncertain=True
                    state='recovery_required'
            if (durable.get('kind')=='release' and durable.get('policy_restoration_complete') is True
                    and durable.get('release_phase') in {'policy_restored','draining_traffic','restoring_infrastructure'}):
                # Policy restoration is committed, but the owned fleet may still
                # exist. Keep the exact operation's fence for forward recovery.
                uncertain=True
                state='recovery_required'
            if durable.get('traffic_admission_failed') and not receipts:
                state = 'traffic_admission_failed'
            restoration=durable.get('pending_restoration')
            restoration_pending=restoration and restoration['index']<len(restoration['items'])
            if durable.get('pending_action') or durable.get('pending_release') or durable.get('pending_traffic_start') or durable.get('pending_traffic_release') or restoration_pending or durable.get('pending_qos_removal') or durable.get('qos_removals') or durable.get('pending_session_preparation') or durable['status']=='recovery_required':
                uncertain = True
            if uncertain:
                state = 'recovery_required'
            stage=('waiting_session_reservation' if code=='session_reservation_not_configured' else
                   'needs_measurement' if code.startswith('needs_measurement:') else state)
            if failure:
                # Only THIS operation's uncertain work can require recovery.
                # Prior policy claims/receipts stay untouched and are not loaded
                # as evidence that this revision or its SLA has been verified.
                state='recovery_required' if uncertain else 'failed'
                stage='recovery_required' if uncertain else 'model_unavailable'
                await self._record(op_id,status=state,stage=stage,receipts=receipts,error=failure,
                    effect_invalidated=True,configuration_validity='unverified',
                    retained_valid_configuration=False,
                    pending_restoration=restoration if restoration_pending else None)
                current=await invoke(self.repository.get,intent_id,owner)
                unverified=dict(current.get('membership') or {})
                # The existing membership invalidation contract retains these
                # fields until a successful whole-cohort receiver verification.
                unverified.setdefault('pending_members',[])
                unverified.setdefault('desired_count',len(unverified.get('members',())))
                unverified.setdefault('pending_count',len(unverified['pending_members']))
                unverified.setdefault('installed_count',None)
                unverified.update(effect_invalidated=True,configuration_validity='unverified')
                await invoke(self.repository.update_intent,intent_id,operation['revision'],
                    'recovery_required' if uncertain else 'degraded',issues=[code],membership=unverified)
            else:
                from backend.onprem.intents.application.admission import project_reservation_failure as reservation_diagnostic
                diagnostic=reservation_diagnostic(error)
                await self._record(op_id,status=state,stage=stage,receipts=receipts,
                                   error={'code':code,**({'reservation':diagnostic} if diagnostic else {})},
                                   pending_restoration=restoration if restoration_pending else None)
                # A failed observation is not a new definition requirement for
                # an already accepted, still-owned traffic lease. Keep this
                # valid intent monitorable so its blocked release can resume
                # after THIS operation is terminal. Foreign busy guards remain.
                intent_state=state
                if state=='needs_definition' and operation['kind']!='release':
                    traffic=await invoke(self.repository.current_intent_traffic,intent_id,owner)
                    if traffic:intent_state='degraded'
                await invoke(self.repository.update_intent,intent_id,operation['revision'],intent_state,issues=[code])
            if operation.get('scenario_binding') and not uncertain and not receipts and not native_dispatch_started:
                owned=await invoke(self.repository.owned_receipts,intent_id,owner)
                definition=await invoke(self.repository.current_qos_definition,intent_id)
                if not owned and definition is None:
                    await invoke(self.repository.detach_scenario,intent_id,owner)
                    await self._record(op_id,scenario_detached=True)
        finally:
            values = locals().copy()
            context.update({k: v for k, v in values.items() if k not in {"self", "context", "values"}})

    async def _formal_restore_check(self, context):
        """Validator-only independent readback after Executor compensation."""
        from backend.onprem.domain.intents.action_contracts import ActionReceipt
        operation = await invoke(self.repository.operation, context['op_id'], context['owner'])
        results = operation.get('compensation') or operation.get('released') or ()
        reader = getattr(self.registry, 'compensation_readback', None)
        verified = bool(results) and callable(reader)
        observations = []
        if callable(reader):
            from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
            restore_budget=NativeDeadline.at(self.clock()+self.cleanup_timeout_seconds,clock=self.clock)
            for value in results:
                receipt = ActionReceipt.from_dict({k:v for k,v in value.items() if k != 'action_id'})
                with deadline_scope(restore_budget,independent=True):
                    current = await invoke(reader, receipt)
                observations.append(document(current))
                verified = verified and current.state in {'compensated', 'released'}
        if operation.get('status') == 'recovery_required' or operation.get('pending_action'):
            verified = False
        context['restoration_verified'] = verified
        from backend.onprem.domain.intents.effect_evidence import EffectVerdict
        previous = operation.get('effect_verdict', {})
        verdict = EffectVerdict(**{name: previous.get(name, 'unknown') for name in
            ('installation', 'routing', 'sla', 'protected_services', 'comparability')},
            restoration='passed' if verified else 'unknown' if context.get('receipts') else 'not_applicable')
        await self._record(context['op_id'], restoration_verified=verified,
            restoration_readback=observations,
            effect_verdict=verdict.to_dict(), installation_verdict=verdict.installation,
            routing_verdict=verdict.routing, sla_verdict=verdict.sla,
            restore_status='restored' if verified else 'not_required' if not context.get('receipts') else 'unverified',
            pending=operation.get('status') == 'recovery_required' or bool(operation.get('pending_action')),
            recovery_required=operation.get('status') == 'recovery_required',
            service_effect_verified=False,
            restoration_status='verified' if verified else 'not_required' if not context.get('receipts') else 'unverified')
        if results and callable(reader) and not verified:
            context['uncertain'] = True
            await self._record(context['op_id'], status='recovery_required', stage='recovery_required')

    def _effect_phase_witness(self,operation_id):
        """Cross-check immutable policy phase against all controller operations."""
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.SERVICE_2092)
            rows=execute_statement(db, sql_records.Query.SERVICE_2093).fetchall()
            leases=execute_statement(db, sql_records.Query.SERVICE_2094).fetchall()
        if len(rows)>4096 or len(leases)>4096:
            return {'verified':False,'reason':'operation_journal_limit'}
        terminal={'completed','failed','degraded','stale','needs_definition','cancelled'}
        pending_fields=('ambiguous_native_outcome','recovery_required','pending_action','pending_native_write',
            'pending_release','pending_traffic_start','pending_traffic_release','pending_qos_removal',
            'qos_removals','pending_session_preparation')
        def unresolved(row):
            if row[1] not in terminal:return True
            try:value=json.loads(row[3])
            except (ValueError,TypeError):return True
            if any(value.get(key) for key in pending_fields):return True
            cursor=value.get('pending_restoration')
            if cursor:
                # Completed cursors are deliberately retained by _restore_batch.
                # Only its independent confirmed restoration can resolve one.
                if not isinstance(cursor,dict) or value.get('restoration_verified') is not True:return True
                items,results=cursor.get('items'),cursor.get('results')
                if (not isinstance(items,list) or not isinstance(results,list)
                        or type(cursor.get('index')) is not int or cursor['index']!=len(items)
                        or cursor.get('dispatched') is not False or len(results)!=len(items)
                        or any(not isinstance(r,dict) or r.get('state') not in {'compensated','released'} for r in results)):
                    return True
            return False
        # Expired execution leases remain exclusive until native recovery clears
        # them; wall-clock expiry cannot establish a safe policy phase.
        foreign_leases=[tuple(row) for row in leases if row[1]!=operation_id]
        other_active=bool(foreign_leases) or any(row[0]!=operation_id and unresolved(row) for row in rows)
        digest=spaced_json_digest([[tuple(row) for row in rows],[tuple(row) for row in leases]], allow_nan=True)
        other_digest=spaced_json_digest([[tuple(row) for row in rows if row[0]!=operation_id],foreign_leases], allow_nan=True)
        return {'verified':not other_active,'digest':digest,'operation_count':len(rows),
                'other_operations_digest':other_digest,'operation_id':operation_id,
                'reason':'other_operation_unresolved_or_leased' if other_active else 'stable_controller_journal'}

    async def _formal_execute(self, context):
        """validated -> dispatching -> receipts -> verifying, never blind replay.

        A persisted receipt or uncertain pending write belongs to recovery. It
        must be read back there before another dispatch can be considered.
        """
        durable = await invoke(self.repository.operation,context['op_id'],context['owner'])
        if durable.get('pending_action') or durable.get('receipts') or context.get('native_dispatch_started'):
            raise ContractError('execution_requires_receipt_recovery')
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope, remaining_timeout
        intent,plan=context['intent'],context['plan']
        budget=context.get('plan_installation_deadline') or NativeDeadline.at(self._installation_deadline(intent,plan),clock=self.clock)
        with deadline_scope(budget):
            remaining_timeout(30)
            await self._formal_execute_impl(context)

    async def _formal_execute_impl(self, context):
        action = context.get('action')
        action_started_at = context.get('action_started_at')
        actions_and_requests = context.get('actions_and_requests')
        adapter = context.get('adapter')
        admitted_keys = context.get('admitted_keys')
        b = context.get('b')
        bound_effect_keys = context.get('bound_effect_keys')
        bound_sessions = context.get('bound_sessions')
        checked = context.get('checked')
        child_requests = context.get('child_requests')
        current_intent = context.get('current_intent')
        dependency = context.get('dependency')
        expected = context.get('expected')
        initial_selection_changed = context.get('initial_selection_changed')
        installed_node = context.get('installed_node')
        intent = context.get('intent')
        intent_id = context.get('intent_id')
        k = context.get('k')
        key = context.get('key')
        keys = context.get('keys')
        m = context.get('m')
        membership = context.get('membership')
        native_dispatch_started = context.get('native_dispatch_started')
        native_receipt = context.get('native_receipt')
        node_source = context.get('node_source')
        op_id = context.get('op_id')
        owner = context.get('owner')
        plan = context.get('plan')
        prepared = context.get('prepared')
        prior = context.get('prior')
        qos_actions = context.get('qos_actions')
        r = context.get('r')
        receipt = context.get('receipt')
        receipts = context.get('receipts')
        removals = context.get('removals')
        removed = context.get('removed')
        request = context.get('request')
        request_data = context.get('request_data')
        resolver = context.get('resolver')
        shared = context.get('shared')
        snapshot = context.get('snapshot')
        source = context.get('source')
        traffic = context.get('traffic')
        v = context.get('v')
        value = context.get('value')
        verification_not_before = context.get('verification_not_before')
        version = context.get('version')
        version_source = context.get('version_source')
        try:
            await self._record(op_id,stage='applying')
            from backend.onprem.domain.intents.action_contracts import ActionRequest
            actions_and_requests = []
            children = await invoke(shared.requests,intent,op_id,prepared) if shared else ()
            child_parents = {}
            for child in children:
                matches = [a for a in qos_actions if set(child.session_keys) <= set(a.session_keys)
                           and child.target_id == a.target_id]
                if len(matches) != 1:
                    raise ContractError('shared_qos_parent_action_ambiguous')
                child_parents.setdefault(matches[0].action_id, []).append(child)
            for action in plan.actions:
                if action in qos_actions:
                    actions_and_requests.extend((action, child) for child in child_parents.get(action.action_id, ()))
                    continue
                request = ActionRequest(action=action.kind,target_id=action.target_id,owner_id=intent_id,
                    operation_id=op_id,expected_version=action.expected_version,parameters=action.parameters,
                    session_keys=action.session_keys)
                actions_and_requests.append((action,request))
            initial_selection_changed=bool(bound_sessions)
            verification_not_before = max((b.created_at for b in bound_sessions.bindings),default=snapshot.observed_at) if bound_sessions else snapshot.observed_at
            for action,request in actions_and_requests:
                self._require_verification_budget(intent,plan)
                if action.depends_on and not set(action.depends_on).issubset({r.get('action_id') for r in receipts}):
                    raise ContractError('Action dependency not satisfied')
                from backend.onprem.intents.planning.bounded_planner import staged_precondition
                version_source,node_source = staged_precondition(plan,action)
                if version_source or node_source:
                    from dataclasses import replace
                    prior = {r.get('action_id'):r for r in receipts}
                    for dependency in action.depends_on:
                        if prior[dependency].get('state') != 'installation_confirmed':
                            raise ContractError('dependency_installation_not_confirmed')
                    if version_source:
                        source = prior[version_source]
                        version = source.get('installed',{}).get('version')
                        if source['request']['target_id'] != request.target_id or not version:
                            raise ContractError('dependency_native_version_proof_missing')
                        request = replace(request,expected_version=str(version))
                    if node_source:
                        installed_node = prior[node_source].get('installed',{})
                        if installed_node.get('target_id') != request.parameters.get('node_id') or not all(installed_node.get(k) is True for k in ('ready','network_verified','allocatable_verified','additional_physical_capacity')):
                            raise ContractError('dependency_node_capacity_proof_missing')
                request=await self._materialize_deferred_admission(request,action,receipts,owner)
                request=await self._materialize_bound_cohort(request,action,receipts,owner)
                request = await self._materialize_native_parameters(request, owner=owner, action=action, receipts=receipts)
                checked = await invoke(self.registry.preflight,request)
                await invoke(self.repository.assert_fleet_open,intent_id,op_id)
                if not intent.is_active(self.clock()):
                    raise ContractError('intent_expired_before_apply')
                if self.clock() >= plan.expires_at:
                    from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
                    raise ReobserveBeforeWrite('plan_expired_before_apply')
                self._require_verification_budget(intent,plan)
                current_intent = await self.get(intent_id,owner)
                if current_intent['revision'] != intent.revision or current_intent['status'] == 'expired':
                    from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
                    raise ReobserveBeforeWrite('intent_changed_before_apply')
                await self._record(op_id,pending_action=document(request),pending_before=(checked or {}).get('before',{}))
                try:
                    await self._assert_traffic_admitted(op_id,owner)
                except ContractError:
                    await self._record(op_id,pending_action=None)
                    raise
                if not intent.is_active(self.clock()):
                    await self._record(op_id,pending_action=None)
                    raise ContractError('intent_expired_before_apply')
                if self.clock() >= plan.expires_at:
                    await self._record(op_id,pending_action=None)
                    from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
                    raise ReobserveBeforeWrite('plan_expired_before_apply')
                try:
                    self._require_verification_budget(intent,plan)
                except Exception:
                    await self._record(op_id,pending_action=None)
                    raise
                # Thread work is awaited through completion; timeouts are provider bounds.
                action_started_at=self.clock()
                from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope, remaining_timeout
                action_budget=NativeDeadline.at(min(self._installation_deadline(intent,plan),
                    action_started_at+action.timeout_seconds),clock=self.clock)
                native_dispatch_started=True
                with deadline_scope(action_budget):
                    remaining_timeout(action.timeout_seconds)
                    receipt = await self._apply_attached(request,owner)
                value = document(receipt)
                value['action_id'] = action.action_id
                receipts.append(value)
                await self._record(op_id,receipts=receipts,pending_action=None)
                receipt=await self._await_installation(intent,plan,action,receipt,op_id,owner,receipts,len(receipts)-1,action_started_at,action_budget)
                if request.action not in {'start_service_flows', 'stop_service_flows'}:
                    verification_not_before = max(verification_not_before,getattr(receipt,'installation_confirmed_at',None) or self.clock())
                if shared and request.action == 'update_qos':
                    shared.installed(prepared,receipt)
            if shared:
                removals = []
                for key,receipt in shared.retirements(prepared):
                    await self._record(op_id,pending_qos_removal=document(receipt))
                    removed = await invoke(self.registry.release,receipt)
                    if removed.state != 'released':
                        raise ContractError('departed_member_restore_unconfirmed')
                    prepared['updates'][key] = None
                    removals.append(document(removed))
                    await self._record(op_id,pending_qos_removal=None,qos_removals=removals)
        finally:
            values = locals().copy()
            context.update({k: v for k, v in values.items() if k not in {"self", "context", "values"}})

from backend.onprem.core.time_codec import clamp_max_age
from backend.onprem.domain.intents.contracts import objective_targets
from dataclasses import asdict
import time
from backend.onprem.domain.evidence.observations import evaluate_objective
from backend.onprem.domain.intents.scope import MembershipResolver


class ServiceEffectEvaluator:
    def __init__(self, *, protected_intents=None, maximum_regression_percent=5, clock=time.time):
        self.protected_intents = protected_intents or (lambda: ())
        self.maximum_regression = float(maximum_regression_percent)
        if not 0 <= self.maximum_regression <= 100:
            raise ContractError('invalid_protected_regression_limit')
        self.clock = clock

    def __call__(self, intent, before, after, membership, operation_id, *, changed=True, verification_not_before=None, replaced_session_keys=(), evaluation_windows=(), measurement_protocol=None,effect_bridges=(),handoff_keys=()):
        now = self.clock()
        tokens = tuple(sorted({m.session_token for m in membership.members}))
        flows = tuple(sorted({m.session_token + ':' + m.flow_id for m in membership.members if m.flow_id}))
        current = MembershipResolver().resolve(intent, after.sessions)
        same_members = current == membership and not membership.rejected
        verdicts = [evaluate_objective(o, after, objective_targets(o, intent.intent_id, tokens, flows), now)
                    for o in intent.objectives]
        verdicts_met = bool(verdicts) and all(v.status == 'passed' for v in verdicts)
        # Non-target sessions are protected in both directions, including absent data.
        protected = {s.key.token for s in before.sessions} - set(tokens) - set(replaced_session_keys)
        comparisons = []
        for token in sorted(protected):
            for name in ('ul_throughput', 'dl_throughput'):
                old = [m for m in before.metrics if m.name == name and m.resource_id == token and m.validity == 'valid']
                new = [m for m in after.fresh_metrics(now) if m.name == name and m.resource_id == token and m.unit == 'bps' and m.statistic == 'mean' and m.scope == 'per_session']
                passed = len(old) == len(new) == 1 and old[0].unit == 'bps' and new[0].observed_at > old[0].observed_at
                if passed:
                    passed = new[0].value >= old[0].value * (1 - self.maximum_regression / 100)
                comparisons.append({'session_key': token, 'metric': name, 'passed': passed})
        # Includes protected services' latency/loss windows, not just target throughput.
        used_metrics = after.fresh_metrics(now)
        window_started_at = min((m.observed_at - m.window_seconds for m in used_metrics), default=0)
        cutoff = before.observed_at if verification_not_before is None else verification_not_before
        fresh_window = (not changed or after.observation_id != before.observation_id
                        and after.observed_at > before.observed_at and window_started_at >= cutoff)
        same_demand = bool(before.demand_revision) and before.demand_revision == after.demand_revision
        same_cohort = bool(before.cohort_digest) and before.cohort_digest == after.cohort_digest
        def offered_load(metrics):
            names={'ul_offered_bps','dl_offered_bps'}
            rows=[m for m in metrics if m.resource_id in tokens and m.name in names|{'offered_bps'}]
            # Preserve duplex directions; their sum cannot detect a UL/DL swap.
            # A partial typed pair must not fall back to a generic alias.
            typed=any(m.name in names for m in rows)
            selected=[m for m in rows if m.name in names] if typed else rows
            expected={(key,name) for key in tokens for name in (names if typed else {'offered_bps'})}
            values={(m.resource_id,m.name):m.value for m in selected}
            return values if (values.keys()==expected and len(selected)==len(expected)
                and all(m.unit=='bps' and m.validity=='valid' and m.statistic=='mean'
                        and m.scope=='per_session' and m.value is not None for m in selected)) else {}
        old_load = offered_load(before.metrics)
        new_load = offered_load(after.fresh_metrics(now))
        comparable_load = (old_load.keys() == new_load.keys() and bool(old_load)
            and all(abs(new_load[k] - v) <= max(1, abs(v) * .05) for k, v in old_load.items()))
        from backend.onprem.domain.evidence.intent_observations import measurement_plan
        from backend.onprem.domain.evidence.intent_observations import normalize_protocol, series_evidence
        from backend.onprem.domain.intents.quality_targets import PROBE_OBJECTIVE_METRICS
        protocol = normalize_protocol(measurement_protocol) if measurement_protocol is not None else measurement_plan()
        native_trace=(measurement_protocol or {}).get('native_trace')
        if native_trace is not None:
            from backend.onprem.domain.evidence.intent_observations import trace_evidence
            if native_trace.get('phase_started_at',0)<cutoff:
                raise ContractError('continuous_trace_predates_action')
            series=trace_evidence(intent,before,after,tokens,native_trace,
                native_trace['phase_started_at'],protocol,now,self.maximum_regression,
                baseline_trace=(measurement_protocol or {}).get('baseline_trace'),action_cutoff=cutoff,
                effect_bridges=effect_bridges)
            series_met=series.pop('historical_objectives_met')
            rate_series_met=series.pop('historical_rate_objectives_met')
            historical_protected=series.pop('historical_protected_services_met')
            comparison_eligible=series.pop('comparison_eligible')
            protocol_verified=bool(series['continuous_windows_verified'] and same_members and fresh_window
                and 0<=now-after.observed_at<=clamp_max_age(after.maximum_age_seconds))
        else:
            historical_protected=True
            series = series_evidence(before, tuple(evaluation_windows), tokens, cutoff, protocol, handoff_keys=handoff_keys)
            series_met = bool(evaluation_windows) and all(all(evaluate_objective(o, window,
                objective_targets(o, intent.intent_id, tokens, flows),
                max((m.observed_at for m in window.metrics),default=window.observed_at)).status=='passed'
                for o in intent.objectives) for window in evaluation_windows)
            protocol_verified = bool(series['continuous_windows_verified'] and same_members and fresh_window
                and evaluation_windows[-1].observation_id==after.observation_id)
            rate_objectives = [(o, v) for o, v in zip(intent.objectives, verdicts) if o.metric not in PROBE_OBJECTIVE_METRICS]
            rate_series_met = bool(evaluation_windows) and all(v.status == 'passed' for _, v in rate_objectives) and all(
                all(evaluate_objective(o, window, objective_targets(o, intent.intent_id, tokens, flows),
                    max((m.observed_at for m in window.metrics), default=window.observed_at)).status == 'passed'
                    for o, _ in rate_objectives) for window in evaluation_windows)
            comparison_eligible=same_demand and same_cohort and comparable_load and (protocol_verified if evaluation_windows else True)
        from backend.onprem.domain.evidence.intent_observations import historical_throughput_verdict
        traced = {(f['identity']['session_key'], f['identity']['direction']): f
                  for f in native_trace['streams']} if native_trace is not None and protocol_verified else {}
        protected_contracts = []
        for other in self.protected_intents():
            if other.intent_id == intent.intent_id or not other.is_active(now):
                continue
            resolver = MembershipResolver()
            selected = resolver.resolve(other, after.sessions)
            selected_tokens = tuple(sorted({m.session_token for m in selected.members}))
            use_trace = (traced and other.is_active(native_trace['phase_started_at'])
                         and not selected.rejected and selected == resolver.resolve(other, before.sessions)
                         and set(selected_tokens) <= set(tokens))
            for objective in other.objectives:
                ids = objective_targets(objective, other.intent_id, selected_tokens,
                    tuple(sorted({m.session_token + ':' + m.flow_id for m in selected.members if m.flow_id})))
                verdict = evaluate_objective(objective, after, ids, now)
                if verdict.status == 'unknown' and use_trace:
                    verdict = historical_throughput_verdict(objective, ids, traced, series['common_coverage_seconds'])
                protected_contracts.append(asdict(verdict))
        protected_met = historical_protected and all(x['passed'] for x in comparisons) and all(x['status'] == 'passed' for x in protected_contracts)
        series['improved'] = bool(series['improved'] and protocol_verified and comparable_load)
        # A requested 30s SLA is evaluated by the preserved continuous trace,
        # not by falsely relabeling the current 5s closing frame as a 30s frame.
        attainment=(series_met if native_trace is not None else verdicts_met and (series_met if evaluation_windows else True))
        # Only an intent with echo-probe objectives gets the throughput-only series verdict;
        # every other intent's effect is unchanged.
        if any(o.metric in PROBE_OBJECTIVE_METRICS for o in intent.objectives):
            series['rate_series_met'] = bool(rate_series_met)
        return dict(series, **{'met': same_members and fresh_window and attainment,
                'objectives_met':same_members and fresh_window and attainment,
                'evaluation_protocol_verified':protocol_verified,
                'service_effect_verified':bool(protocol_verified and series_met and protected_met),
                'protected_services_met': protected_met,
                'owner_id': intent.intent_id, 'operation_id': operation_id, 'session_keys': list(tokens),
                'source': 'current-native-receiver', 'observation_id': after.observation_id,
                'observed_at': after.observed_at, 'window_started_at': window_started_at,
                'same_membership': same_members,
                'comparison_eligible':comparison_eligible,
                'comparison_basis':series.get('comparison_basis','same_native_job' if comparison_eligible is True else 'unknown'),
                'path_changed': before.path_bindings_ref != after.path_bindings_ref,
                'receiver_path_evidence': [p for route in after.path_evidence
                    for p in route.get('receiver_path_evidence', ())],
                'fresh_window': fresh_window, 'objectives': [asdict(v) for v in verdicts],
                'protected_sessions': comparisons, 'protected_contracts': protected_contracts})
