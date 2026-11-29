"""Execute a managed plan and verify its measured effects."""
from copy import deepcopy
from backend.onprem.core.errors import RoundConflict, ContractError
from backend.onprem.domain.scenarios.iteration import _need, _instant
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import (
    _ManagedDecisionRound,
    _check_evidence,
    _managed_executor,
    _prediction_basis,
    _qos_trial,
    _receiver_samples,
)


class _ManagedPlanExecutionMixin:
    async def _finish_managed_decision(self, run_id, owner, intent, op_id, allowed, *, decision_round=None):
        from dataclasses import asdict
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.evidence.observations import ObservationSnapshot
        from backend.onprem.domain.intents.contracts import compact_json_digest
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        from backend.onprem.orchestration.managed_rounds.nf_capacity_actions import prepare_resize
        receipt = self.authority.read_control(run_id)
        current = receipt['rounds'][-1]
        if decision_round is None:
            snapshot = ObservationSnapshot.from_dict(current['executionContext']['nativeInput'])
            decision_round = _ManagedDecisionRound(current['decisionRoundId'],op_id,
                current['input']['snapshotRevision'],snapshot,
                self.service.membership.resolve(intent,snapshot.sessions))
        snapshot = decision_round.snapshot
        canonical = deepcopy(current['executionContext']['canonicalIntent'])
        canonical.update(nativeIntentRef=dict(id=intent.intent_id,revision=intent.revision),
            nativeObservationId=snapshot.observation_id)
        membership = decision_round.membership
        authorize = getattr(self.service.planner,'authorize_discussion',None)
        assessment = current.get('assessment') or {}
        candidates = assessment.get('candidates') or []
        if not candidates:
            return receipt
        from backend.onprem.domain.scenarios.managed_plan import direct_placement
        selection = assessment.get('placementSelection') or {}
        selected = next((raw for raw in candidates if compact_json_digest(raw) == selection.get('candidateDigest')), None)
        direct = direct_placement(assessment)
        if not direct and not callable(authorize):
            return receipt
        decision_id = current['decisionRoundId']
        prepared = decision_round.prepared
        # Action keys, native operation ids and the plan's leases use the round namespace.
        from backend.onprem.domain.scenarios.iteration import action_namespace
        ns = action_namespace(dict(current, decision=dict(formalOperationId=op_id)))
        try:
            self._current_managed_intent(intent)
            if direct:
                _need(selected and selection.get('modelResponseId'), 'scenario.placement_model_selection_unavailable')
                choice = dict(decisionRoundId=decision_id,formalOperationId=op_id,proposalId=selected['plan_id'],
                    selectedCandidateDigest=selection['candidateDigest'],selectedModelResponseId=selection['modelResponseId'],
                    checkedAt=self._proof(run_id,op_id)['observedAt'],evidenceRefs=[op_id])
                if selected['decision_kind'] == 'no-op':
                    receipt = self._event(run_id,owner,'managed-plan-hold',choice)
                    await self.service._record(op_id,status='completed',stage='managed_plan_hold',
                        managed_plan_hold=choice,execution_state='not_started',scenario_control_receipt=receipt)
                    return receipt
            if not direct and 'update_qos' in allowed:
                await self._managed_qos_baseline(run_id,owner,intent,current['assessment'],decision_round)
            deadline = self.service.clock()+self.policy['actionTimeoutSeconds']
            with deadline_scope(NativeDeadline.at(deadline,clock=self.service.clock)):
                evidence = decision_round.effect_snapshot
                from backend.onprem.intents.planning.proposals import ValidatedResourcePlanner
                admission_receipts = {}
                source_options = (dict(admission_context=current['executionContext']['cityDecisionContext'],
                    admission_receipts=admission_receipts) if isinstance(self.service.planner,ValidatedResourcePlanner)
                    and evidence is not None else {})
                if direct:
                    binding = self.authority.read_native_intent_binding(run_id,owner,intent=intent)
                    windows = await self.service.observer.refresh_city_workload(
                        intent,deadline=deadline,with_routes=True)
                    _, producer = self.authority.iteration_context(run_id,owner)
                    evidence = await self._managed_recovery_source(intent,binding,producer,snapshot,closed_windows=windows)
                    plan = await invoke(self.service.planner.prepare_selected_placement,selected,intent,snapshot,membership,
                        canonical=canonical,city_context=current['executionContext']['cityDecisionContext'],
                        round_id=decision_id,control_options={'allowed_actions':allowed},current_snapshot=evidence)
                else:
                    if selected:
                        assessment = dict(assessment,candidates=[selected])
                    plan = await invoke(authorize,assessment,intent,snapshot,membership,
                        canonical=canonical,control_options={'allowed_actions':allowed},
                        **({'effect_snapshot': evidence} if evidence is not None else {}),**source_options)
                if evidence is not None:
                    decision_round.snapshot = evidence
                decision_round.proposal = plan
                approval = dict(schema='cityverse.validated-execution/v1',validator='capacity-policy/v1',
                    operation_id=op_id,intent_id=intent.intent_id,intent_revision=intent.revision,
                    plan_id=plan.plan_id,plan_sha256=compact_json_digest(plan.to_dict()),
                    observation_id=plan.observation_id,expires_at=plan.expires_at,
                    actions_sha256={a.action_id:compact_json_digest(asdict(a)) for a in plan.actions},
                    # The plan's action keys use this round's namespace (iteration.round_namespace).
                    decisionRoundIndex=current['index'])
                # The operation record mirrors ONE round: its plan, approval and native receipts.
                # An earlier round's receipts stay in that round's control receipt operations.
                await self.service._record(op_id,status='running',stage='validating',
                    plan=plan.to_dict(),validated_execution=approval,receipts=[],
                    **({'admission_qos_evaluation':admission_receipts[plan.plan_id]}
                       if plan.plan_id in admission_receipts else {}))
                # Deterministic schedule first: an unschedulable plan (undeclared kind,
                # one session in two actions, dependency cycle) is refused before any claim.
                from backend.onprem.domain.intents.resource_plan import build_schedule
                decision_round.schedule = build_schedule(plan.actions)
                qos_actions = [a for a in plan.actions if a.kind == 'update_qos']
                qos_items = {}
                if qos_actions:
                    # Every QoS action of the plan is ONE shared claim (joint capacity check).
                    from backend.onprem.orchestration.managed_rounds.managed_qos import prepare_qos
                    items, decision_round.qos_claim = await invoke(prepare_qos,self,intent,ns,qos_actions,
                        decision_round.snapshot)
                    qos_items = {a.action_id:item for a,item in zip(qos_actions,items)}
                for action in plan.actions:
                    if action.kind == 'update_qos':
                        prepared.append(qos_items[action.action_id])
                    elif action.kind == 'resize_nf':
                        prepared.append(await invoke(prepare_resize,self,run_id,owner,intent,ns,action))
                    else:
                        prepare, _ = _managed_executor(action.kind)
                        prepared.append(await invoke(prepare,self,run_id,owner,intent,ns,action))
        except Exception as error:
            if decision_round.qos_claim is not None:
                # A later prepare of the same plan failed: the joint QoS leases are unused.
                await invoke(self.service.repository.release_leases,ns)
            if direct:
                rejection = dict(decisionRoundId=decision_id,formalOperationId=op_id,
                    checkedAt=self._proof(run_id,op_id)['observedAt'],evidenceRefs=[op_id],
                    reasonCodes=[str(error) if isinstance(error,(ContractError,RoundConflict)) else 'native_preflight_unavailable'])
                receipt = self._event(run_id,owner,'managed-plan-rejected',rejection)
                await self.service._record(op_id,status='completed',stage='managed_plan_rejected',
                    managed_plan_rejection=rejection,execution_state='not_started',scenario_control_receipt=receipt)
                return receipt
            cancelled = []
            authorization = dict(decisionRoundId=decision_id,formalOperationId=op_id,state='denied',
                proposalId=None,proposalDigest=None,operationIds=[],reasonCodes=[
                    str(error) if isinstance(error,(ContractError,RoundConflict)) else 'native_admission_unavailable'],
                evidenceRefs=[op_id],checkedAt=self._proof(run_id,op_id)['observedAt'],cancelledClaims=cancelled)
            receipt = self._event(run_id,owner,'system-authorization',authorization)
            await self.service._record(op_id,status='completed',stage='authorization_denied',
                system_authorization=authorization,execution_state='not_started',scenario_control_receipt=receipt)
            return receipt
        preparation = dict(decisionRoundId=decision_id,formalOperationId=op_id,
            proposalId=plan.plan_id,proposalDigest=compact_json_digest(plan.to_dict()),plan=plan.to_dict(),
            operationIds=[request.operation_id for request,_,_ in prepared],
            evidenceRefs=[op_id],
            checkEvidence=['qos-trial/v1','native-preflight:effective-session-ambr',
                'shared-qos:session-claim'] if decision_round.qos_claim and _qos_trial(plan.actions)
                else _check_evidence(plan)+(['native-preflight:effective-session-ambr','shared-qos:session-claim']
                    if decision_round.qos_claim else [])+(['plan-schedule/v1'] if len(plan.actions) > 1 else []),
            checkedAt=self._proof(run_id,op_id)['observedAt'],
            **({'schedule':decision_round.schedule.to_dict()} if len(plan.actions) > 1 else {}))
        async def cancel_unsent():
            for request,_,_ in prepared:
                if request.action == 'update_qos':
                    await invoke(self.service.repository.release_leases,ns)
                    continue
                if request.action != 'resize_nf':
                    continue
                held = self.context.city_allocation_repository.resize_claim(request.operation_id)
                if held is not None and held['status'] == 'held':
                    await invoke(self.context.city_allocation_repository.cancel_held_resize,held['id'],
                        principal_id=owner,expected_revision=held['revision'])
        try:
            if direct:
                prepared_plan = dict(preparation)
                prepared_plan.update(choice, predictionBasis='measured-after-placement',
                    preparedRequests=[request.to_dict() for request,_,_ in prepared],
                    preflightDigests=[compact_json_digest(dict(request=r.to_dict(),before=b)) for r,b,_ in prepared],
                    checkEvidence=[*preparation['checkEvidence'],'native:affected-service-census'])
                receipt = self._event(run_id,owner,'managed-plan-prepared',prepared_plan)
                await self.service._record(op_id,status='running',stage='validating',
                    managed_plan_preparation=prepared_plan,scenario_control_receipt=receipt)
            else:
                basis, basis_codes = _prediction_basis(current['assessment'], plan)
                authorization = dict(preparation,state='allowed',reasonCodes=basis_codes,**basis)
                receipt = self._event(run_id,owner,'system-authorization',authorization)
                await self.service._record(op_id,status='running',stage='validating',system_authorization=authorization,
                    scenario_control_receipt=receipt)
            receipt = self._event(run_id,owner,'execution-started',dict(operationIds=preparation['operationIds']))
            await self.service._record(op_id,scenario_control_receipt=receipt,execution_state='applying')
        except Exception:
            await cancel_unsent()
            raise
        receipt, verify = await self._execute_managed_plan(run_id,owner,intent,op_id,plan,prepared,decision_round,
            cancel_unsent,receipt,namespace=ns)
        if not verify:
            return receipt
        try:
            await self._verify(run_id,owner,intent,receipt,decision_round=decision_round)
        except Exception:
            # Installation remains a separate established fact when an effect
            # window is unavailable. No retry or invented QoS success follows.
            receipt = self._event(run_id,owner,'verification',self._proof(run_id,'verify:'+op_id,
                passed=False,operationApplied=True,observedFulfilment='unknown',
                reasonCodes=['effect_measurement_unavailable']))
            await self.service._record(op_id,status='completed',stage='completed',execution_state='succeeded',
                observed_fulfilment='unknown',scenario_control_receipt=receipt)
        receipt = self.authority.read_control(run_id)
        if receipt['phase'] == 'awaiting-observation':
            return await self._observe_managed_completion(run_id, owner, intent, receipt)
        return receipt

    async def _execute_managed_plan(self, run_id, owner, intent, op_id, plan, prepared, decision_round,
                                    cancel_unsent, receipt, *, namespace):
        """Run the validated schedule: one batch at a time, its actions concurrently.

        Every dispatch of a batch is recorded before its first native write and
        every result after all of the batch finished. A non-succeeded action
        stops later batches (recorded not-executed); a multi-action plan then
        settles explicitly: verify the applied subset, or stay paused with an
        explicit recovery reason (manual retry/abort can always end it).
        """
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        from backend.onprem.intents.planning.bounded_planner import execute_schedule, plan_result
        from backend.onprem.orchestration.managed_rounds.common import action_budget_seconds
        from backend.onprem.orchestration.managed_rounds.nf_capacity_actions import scale_failure_code
        schedule = decision_round.schedule
        items = {request.operation_id:(request,before,admit) for request,before,admit in prepared}
        from backend.onprem.domain.scenarios.iteration import action_key
        operation = lambda action_id: action_key(namespace, action_id)   # namespace: iteration.action_namespace
        multi = len(plan.actions) > 1
        natives, completed, early = [], {}, {}
        last = dict(receipt=receipt)

        async def dispatch(batch):
            for action_id in batch:
                request, before, _ = items[operation(action_id)]
                try:
                    self._current_managed_intent(intent)
                    last['receipt'] = self._event(run_id,owner,'action-dispatched',self._proof(run_id,
                        request.operation_id,operationId=request.operation_id,request=request.to_dict(),before=before,
                        **({'claimId':request.operation_id} if request.action=='resize_nf' else {}),
                        **({'scheduleBatch':schedule.batch_of(action_id)} if multi else {})))
                    await self.service._record(op_id,scenario_control_receipt=last['receipt'])
                except Exception as error:
                    early[action_id] = error

        async def apply(action_id):
            if action_id in early:
                raise early[action_id]
            request, before, admit = items[operation(action_id)]
            with deadline_scope(NativeDeadline.at(
                    self.service.clock()+action_budget_seconds(request.action,self.policy['actionTimeoutSeconds']),
                    clock=self.service.clock)):
                if request.action == 'update_qos':
                    from backend.onprem.orchestration.managed_rounds.managed_qos import apply_qos_action
                    return await invoke(apply_qos_action,self,intent,request,before,admit,decision_round.snapshot)
                if request.action == 'resize_nf':
                    from backend.onprem.orchestration.managed_rounds.nf_capacity_actions import apply_resize
                    return await invoke(apply_resize,self,run_id,owner,intent,request,before,admit)
                _, apply_native = _managed_executor(request.action)
                extra = {'completed': dict(completed)} if request.action in {'add_upf','assign_sessions'} else {}
                if request.action == 'assign_sessions' and request.parameters.get('mode') == 'reestablish':
                    extra['dependency_receipts'] = dict(decision_round.native_receipts)
                return await invoke(apply_native,self,run_id,owner,intent,request,before,admit,**extra)

        def failed_or_unknown(request):
            if request.action != 'resize_nf':
                return 'unknown'
            held = self.context.city_allocation_repository.resize_claim(request.operation_id)
            return 'failed' if held is None or held['status'] == 'held' else 'unknown'

        def classify(request, outcome):
            from backend.onprem.orchestration.managed_rounds.common import (
                GATE_NOT_DISPATCHED, NativeNotDispatched, gate_refused)
            if isinstance(outcome, NativeNotDispatched) or (
                    request.action not in {'update_qos','resize_nf'} and gate_refused(outcome)):
                # The host gate refused entry before the first write: retryable, not unknown.
                return 'failed', {'reasonCodes': [GATE_NOT_DISPATCHED]}
            if isinstance(outcome, BaseException):
                if request.action not in {'update_qos','resize_nf'} and isinstance(outcome,RoundConflict):
                    # Refused before any native write (explicit managed code).
                    return 'failed', {'reasonCodes': [str(outcome)]}
                return failed_or_unknown(request), {}
            if request.action == 'update_qos':
                receipts = list(outcome)
                keys = request.session_keys
                confirmed = len(receipts) == len(keys) and all(r.state == 'installation_confirmed' for r in receipts)
                completed[request.operation_id] = 'installation_confirmed' if confirmed else receipts[-1].state
                natives.extend(r.to_dict() for r in receipts)
                if len(keys) == 1:
                    decision_round.native_receipts[request.operation_id] = receipts[0]
                    return ('succeeded' if confirmed else 'unknown'), dict(nativeReceipt=receipts[0].to_dict())
                for r in receipts:
                    decision_round.native_receipts[request.operation_id+'|'+r.request.session_keys[0]] = r
                return ('succeeded' if confirmed else 'unknown'), dict(nativeReceipts={
                    r.request.session_keys[0]:r.to_dict() for r in receipts})
            native = outcome
            completed[request.operation_id] = native.state
            state = 'succeeded' if native.state == 'installation_confirmed' else failed_or_unknown(request)
            result = dict(nativeReceipt=native.to_dict())
            if scale_failure_code(native):
                result['reasonCodes'] = [scale_failure_code(native)]
            natives.append(native.to_dict())
            decision_round.native_receipts[request.operation_id] = native
            return state, result

        async def settle(batch, outcomes):
            states = {}
            for action_id in batch:
                request = items[operation(action_id)][0]
                try:
                    state, result = classify(request, outcomes[action_id])
                except Exception as error:
                    state, result = classify(request, error)
                try:
                    last['receipt'] = self._event(run_id,owner,'execution-result',self._proof(run_id,
                        request.operation_id,operationId=request.operation_id,state=state,**result))
                    await self.service._record(op_id,status='running',stage='validating',receipts=natives,
                        execution_state=state,scenario_control_receipt=last['receipt'])
                except Exception:
                    await cancel_unsent()
                    raise
                states[action_id] = state
            return states

        states = await execute_schedule(schedule, dispatch=dispatch, apply=apply, settle=settle)
        receipt = last['receipt']
        if all(state == 'succeeded' for state in states.values()):
            return receipt, True
        not_executed = []
        for action_id, state in states.items():
            if state in {'unknown','succeeded'}:
                continue  # dispatched: its native outcome stays the established fact
            held = self.context.city_allocation_repository.resize_claim(operation(action_id))
            if held is not None and held['status'] == 'held':
                await invoke(self.context.city_allocation_repository.cancel_held_resize,held['id'],
                    principal_id=owner,expected_revision=held['revision'])
            if state == 'not-executed':
                not_executed.append(operation(action_id))
        if not_executed:
            receipt = self._event(run_id,owner,'execution-not-dispatched',dict(operationIds=not_executed))
            await self.service._record(op_id,scenario_control_receipt=receipt)
        if multi:
            result = plan_result(schedule, states)
            receipt = self._event(run_id,owner,'plan-settled',dict(planResult=result,
                operationStates={operation(a):s for a,s in states.items()}))
            await self.service._record(op_id,scenario_control_receipt=receipt,plan_result=result)
            return receipt, receipt['phase'] == 'verifying'
        return receipt, False

    async def _observe_managed_completion(self, run_id, owner, intent, receipt):
        """Reobserve verified effects; a retry here may only read the current native workload."""
        from backend.onprem.intents.application.execution import invoke
        verified = receipt['rounds'][-1]['verification']
        self._current_managed_intent(intent)
        revision = await self._capture(run_id, owner)
        _, _, proof = await self._inputs(run_id, owner, revision, require_traffic=False)
        observer = self.service.observer
        windows = await observer.refresh_city_workload(intent,
            deadline=self.service.clock()+self.policy['observationTimeoutSeconds'],
            not_before=_instant(verified['observedAt']).timestamp(), with_routes=True)
        _, producer = self.authority.iteration_context(run_id, owner)
        _, rows = await invoke(observer._city_workload_rows, producer, intent=intent, closed_windows=windows)
        samples = _receiver_samples(producer, rows)
        probe_samples = []
        if any(o.metric in {'rtt', 'loss'} for o in intent.objectives):
            probe_samples = list((await self._managed_probe_samples(run_id, owner,
                [(d.demand_id, key.token, report['nativeJobId']) for d, _, report, key, _ in rows],
                _instant(verified['observedAt']).timestamp())).values())
        self._current_managed_intent(intent)
        return self._event(run_id, owner, 'post-action-observation',
            dict(proof, managedReceiverSamples=samples, managedProbeSamples=probe_samples))

    async def _managed_probe_samples(self, run_id, owner, entries, cutoff):
        """Per demand: the echo-probe windows of this round's job since the action, pooled into one sample.

        entries: (demand_id, session token, native job id). Anything unavailable yields no sample (fail closed).
        """
        from backend.onprem.intents.application.execution import invoke
        capture = getattr(getattr(getattr(getattr(self.context, 'round_coordinator', None), 'resources', None),
            'traffic_execution', None), 'capture_application_probes', None)
        if not callable(capture):
            return {}
        try:
            binding = self._probe_binding(run_id, owner)
            raw = await invoke(self.context.round_ledger.queries.live_snapshot, run_id)
            bundle = await invoke(capture, raw, deadline=None, demand_ids=[e[0] for e in entries], binding=binding)
        except Exception:
            return {}
        return self._bound_probes(bundle, entries, binding, cutoff)

    @staticmethod
    def _bound_probes(bundle, entries, binding, cutoff):
        from backend.onprem.domain.intents.quality_targets import ECHO_DEFINITION, aggregate_probe_rows
        result = {}
        for demand_id, token, job in entries:
            # Identity fields are the probe's own: the native job it ran under and the
            # binding the manager echoed back from this round's probe request.
            rows = [r for r in (bundle or {}).get('rows', ()) if r.get('demandId') == demand_id
                    and r.get('nativeJobId') == job and r.get('probeBinding') == binding
                    and r.get('measurementDefinitionRef') == ECHO_DEFINITION]
            pooled = aggregate_probe_rows(rows, cutoff=cutoff)
            if pooled is not None:
                result[demand_id] = dict(pooled, sessionKey=token)
        return result

from backend.onprem.domain.scenarios.managed_handoff import (
    comparison_snapshot,
    current_jobs,
    map_keys,
)
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import _qos_prior


class _ManagedEffectVerificationMixin:
    @staticmethod
    def _native_receipt(row, key):
        from backend.onprem.domain.intents.action_contracts import ActionReceipt
        for proof in reversed(row['receipts']):
            value = proof.get('nativeReceipt') or proof.get('nativeReceipts',{}).get(key)
            if value:
                return ActionReceipt.from_dict(value)
        raise RoundConflict('scenario.ai_native_receipt_missing')

    @staticmethod
    def _pre_dispatch_baseline(decision_round, operations):
        if decision_round is None or decision_round.baseline_trace is None:
            return None
        trace = decision_round.baseline_trace
        try:
            first_dispatch = min(_instant(row['dispatch']['observedAt']).timestamp() for row in operations.values())
            return trace if trace['phase_closed_at'] <= first_dispatch else None
        except (KeyError, ValueError, TypeError, RoundConflict):
            return None

    async def _probe_effect(self, run_id, owner, intent, current, effect, cutoff):
        """RTT/loss verdicts from the measured echo probe (the formal evaluator reports them unknown)."""
        from backend.onprem.domain.intents.contracts import session_supi
        from backend.onprem.domain.scenarios.managed_completion import apply_probe_effect
        context = current['executionContext']
        demands = context['canonicalIntent']['serviceDemands']
        jobs = current_jobs(context['nativeInput']['spatial_context']['startupReceipt']['demands'],
                            current.get('managedHandoffBindings', ()))
        by_supi = {session_supi(t): t for t in effect.get('session_keys', ())}
        entries, wanted = [], {}
        for demand in demands:
            supis = {s for o in intent.objectives if o.demand_id == demand['demandId'] for s in o.supis}
            tokens = [by_supi[s] for s in supis if s in by_supi]
            if len(tokens) == 1 and demand['demandId'] in jobs:
                entries.append((demand['demandId'], tokens[0], jobs[demand['demandId']]))
        samples = await self._managed_probe_samples(run_id, owner, entries, cutoff) if entries else {}
        binding = self._probe_binding(run_id, owner)
        for demand_id, token, job in entries:
            wanted[demand_id] = dict(demandId=demand_id, sessionKey=token, nativeJobId=job, probeBinding=binding)
        return apply_probe_effect(effect, intent, demands, samples, wanted, cutoff=cutoff, now=self.service.clock())

    async def _verify(self,run_id,owner,intent,receipt,*,decision_round=None):
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.evidence.observations import ObservationSnapshot
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        current = receipt['rounds'][-1]
        op_id = current['decision']['formalOperationId']
        from backend.onprem.domain.scenarios.iteration import action_namespace
        ns = action_namespace(current)
        if decision_round is None:
            before = ObservationSnapshot.from_dict(current['executionContext']['nativeInput'])
            membership = self.service.membership.resolve(intent,before.sessions)
            natives = {key:self._native_receipt(row,key) for key,row in current['operations'].items()
                       if row['state'] == 'succeeded'}
        else:
            before = decision_round.snapshot
            membership = decision_round.membership
            # A settled partial plan verifies only its applied actions (key: op or op|session).
            natives = {key:native for key,native in decision_round.native_receipts.items()
                       if current['operations'].get(key.split('|')[0],{}).get('state')
                       not in {'failed','unknown','not-executed'}}
        cutoff = max(_instant(row['receipts'][-1]['observedAt']).timestamp()
                     for row in current['operations'].values() if row['receipts'])
        deadline = self.service.clock()+self.policy['verificationTimeoutSeconds']
        if intent.valid_until is not None:
            deadline = min(intent.valid_until,deadline)
        else:
            self._current_managed_intent(intent)
        measure = getattr(self.service.observer,'measure_effect_windows',None)
        _need(callable(measure), 'scenario.ai_effect_measurement_not_configured')
        with deadline_scope(NativeDeadline.at(deadline,clock=self.service.clock)):
            baseline = self._pre_dispatch_baseline(decision_round,{key:row for key,row in
                current['operations'].items() if row.get('dispatch')})
            if baseline is None:
                measured = await invoke(measure,intent,cutoff,deadline)
            else:
                measured = await self._capture_managed_effect_phase(op_id,measure,intent,cutoff,deadline)
            protocol = measured['measurement_protocol']
            if baseline is not None and protocol.get('native_trace') is not None:
                protocol = dict(protocol, baseline_trace=baseline)
            _need(all(protocol.get(k) == v for k,v in self.policy['measurementProtocol'].items()),
                  'scenario.ai_verification_policy_mismatch')
            after = measured['after']
            _need(type(after) is ObservationSnapshot and after.observed_at > cutoff
                  and after.observation_id != before.observation_id
                  and after.traffic_request_id == before.traffic_request_id,
                  'scenario.ai_effect_observation_not_new')
            links = current.get('managedHandoffBindings', ())
            baseline_for_comparison = before
            if links:
                baseline_for_comparison = comparison_snapshot(before, after, links, measured['windows'], protocol.get('native_trace'))
                membership = self.service.membership.resolve(intent, baseline_for_comparison.sessions)
            effect = await invoke(self.service.evaluator,intent,baseline_for_comparison,after,membership,op_id,
                changed=True,verification_not_before=cutoff,evaluation_windows=tuple(measured['windows']),
                measurement_protocol=protocol,
                **({'handoff_keys':tuple({link[k] for link in links for k in ('oldSessionKey','newSessionKey')})}
                   if links else {}))
            if links:
                effect = dict(effect, handoffBindings=list(links), disrupted_flow=True)
            probe_only_failure = False
            if intent.validity_mode == 'scenario-managed':
                from backend.onprem.domain.scenarios.managed_completion import has_probe_objectives
                if has_probe_objectives(intent):
                    effect, probe_only_failure = await self._probe_effect(run_id, owner, intent, current, effect, cutoff)
            budget_failed = False
            if links:
                from backend.onprem.domain.scenarios.managed_handoff import interruption_verdicts
                budgets = interruption_verdicts(natives, links, intent.continuity_policy.maximum_interruption_seconds)
                budget_failed = not all(budgets.values())
                effect = dict(effect, interruptionBudgetByOperation=budgets)
                if budget_failed:
                    effect.update(met=False,objectives_met=False,service_effect_verified=False)
            passed = all(effect.get(k) is True for k in ('service_effect_verified',
                'evaluation_protocol_verified','protected_services_met','same_membership'))
            if intent.validity_mode == 'scenario-managed' and all(n.request.action == 'resize_nf' for n in natives.values()):
                from backend.onprem.orchestration.managed_rounds.nf_capacity_actions import resize_effect_continuity
                continuity = all(resize_effect_continuity(before,after,native) for native in natives.values())
                effect = dict(effect,resize_continuity_verified=continuity)
                passed = passed and continuity
            verified = {}
            qos_installed = False
            qos_settlement = None
            qos_natives = any(n.request.action == 'update_qos' for n in natives.values())
            if passed:
                for key,native in natives.items():
                    _need(set(map_keys(native.request.session_keys, links)) <= set(effect.get('session_keys',())),
                        'scenario.ai_effect_membership_changed')
                    action_effect = dict(effect,operation_id=native.request.operation_id,
                        evaluation_session_keys=effect.get('session_keys',()),session_keys=list(native.request.session_keys))
                    if native.request.action == 'update_qos':
                        _need(decision_round and decision_round.qos_claim, 'scenario.ai_qos_claim_recovery_required')
                        shared, claim, scopes = decision_round.qos_claim
                        policy = claim['effective'][native.request.session_keys[0]]
                        _need(effect.get('owner_id') == intent.intent_id and policy.owner_id == native.request.owner_id,
                              'scenario.ai_qos_owner_changed')
                        action_effect.update(owner_id=policy.owner_id,intent_id=intent.intent_id,
                            policy_revision=policy.desired_revision)
                    if any(link['operationId'] == native.request.operation_id for link in links):
                        from backend.onprem.domain.scenarios.managed_handoff import verify_handoff_effect
                        record = self.authority.read_completed_managed_handoff(run_id, owner, native.request.operation_id)
                        actual = verify_handoff_effect(native, record, after, action_effect, self.service.clock())
                    else:
                        actual = await invoke(self.service.registry.verify,native,action_effect)
                    verified[key] = actual.to_dict()
                    passed = passed and actual.state == 'effect_verified'
                    if passed and native.request.action == 'update_qos':
                        shared.installed(claim,actual)
                        qos_installed = True
                if passed and qos_installed:
                    # One commit for the joint claim: only sessions installed and verified.
                    await invoke(shared.commit_verified,intent.intent_id,ns,claim,scopes)
            elif qos_natives and decision_round is not None and decision_round.qos_claim:
                # No QER of this plan stays written without a claim: verified sessions are
                # kept and claimed, the rest restored (managed_qos.settle_unverified_qos).
                from backend.onprem.orchestration.managed_rounds.managed_qos import settle_unverified_qos
                qos_settlement = await invoke(settle_unverified_qos,self,intent,ns,effect,natives,
                    decision_round.qos_claim)
                verified.update(qos_settlement['verified'])
            if intent.validity_mode == 'scenario-managed':
                self._current_managed_intent(intent)
            protocol_verified = effect.get('evaluation_protocol_verified') is True
            objectives = effect.get('objectives', [])
            measured_failure = (bool(objectives) and all(o.get('status') in {'passed','failed'} for o in objectives)
                and any(o.get('status') == 'failed' for o in objectives))
            fulfilment = ('met' if passed else 'not_met' if protocol_verified
                and (measured_failure or budget_failed) else 'unknown')
            # Verify-after-execute: a measured no-improvement/worse result is
            # compensated through the same registry/CAS path, and recorded.
            from backend.onprem.orchestration.managed_rounds.revert import effect_outcome, rollback_ineffective
            outcome, rollback = effect_outcome(effect, passed), {}
            if budget_failed:
                # The restored traffic is live. Another outage cannot compensate the elapsed one.
                outcome = 'handoff_interruption_budget_failed'
            if outcome == 'ineffective' and probe_only_failure:
                # RTT/loss simply not met yet: keep the action and let the next round decide again.
                from backend.onprem.domain.intents import managed_actions as action_catalog
                outcome = action_catalog.OUTCOME_IMPROVED_NOT_MET
            others = {key:n for key,n in natives.items() if n.request.action != 'update_qos'}
            if outcome == 'ineffective':
                if qos_settlement is not None:
                    outcome = 'ineffective_qos_settled'
                    if others:
                        outcome, rollback = await invoke(rollback_ineffective, self, intent, others)
                elif qos_natives:
                    outcome = 'ineffective_kept_shared_qos_claim'
                else:
                    outcome, rollback = await invoke(rollback_ineffective, self, intent, natives)
            from backend.onprem.domain.intents.managed_actions import OUTCOME_ROLLBACK_FAILED
            # Managed "execute, then measure": a measured shortfall whose native effects are
            # all settled (kept, restored or claimed) goes on to per-UE observation and the
            # next decision round instead of pausing.
            continue_decision = (intent.validity_mode == 'scenario-managed' and not passed
                and fulfilment == 'not_met' and not budget_failed and outcome != OUTCOME_ROLLBACK_FAILED
                and (qos_settlement is not None and not qos_settlement['failed'] or not qos_natives))
            done = self._event(run_id,owner,'verification',self._proof(run_id,'verify:'+op_id,
                passed=passed,effect=effect,nativeReceipts=verified,measurementProtocol=protocol,
                verificationObservationId=after.observation_id,operationApplied=True,observedFulfilment=fulfilment,
                effectOutcome=outcome,rollback=rollback,
                **({'qosSettlement':qos_settlement['sessions']} if qos_settlement is not None else {}),
                **({'qosPrior':_qos_prior(decision_round)} if decision_round is not None
                   and decision_round.qos_claim else {}),
                **({'continueDecision':True} if continue_decision else {})))
            await self.service._record(op_id,status='completed',stage='completed',effect=effect,
                execution_state='succeeded',observed_fulfilment=fulfilment,scenario_control_receipt=done,
                effect_outcome=outcome,rollback=rollback)
            if passed or not qos_natives or qos_settlement is not None and not qos_settlement['failed']:
                await invoke(self.service.repository.release_leases,ns)
