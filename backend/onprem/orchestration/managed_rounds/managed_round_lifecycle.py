"""Apply the managed round lifecycle and its policy gates."""
from copy import deepcopy
from backend.onprem.domain.scenarios.managed_handoff import effective_cohort
from backend.onprem.domain.scenarios.iteration import (
    _need,
    _id,
    initial_receipt,
)
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import _ManagedDecisionRound


class _ManagedRoundLifecycleMixin:
    async def _run_managed(self, run_id, owner, manual_request, *, expected_intent_id=None):
        from uuid import uuid4
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.intents.contracts import ServiceIntent,compact_json_digest
        from backend.onprem.domain.evidence.observations import ObservationSnapshot
        _need(type(manual_request) is dict and set(manual_request)=={'actor','requestRef'}
            and manual_request['actor']==owner and _id(manual_request['requestRef']),
            'scenario.ai_explicit_retry_required')
        policy_digest,policies,allowed=self._managed_policy()
        current,producer=self.authority.iteration_context(run_id,owner)
        receipt=current.get('controlReceipt') or initial_receipt(run_id)
        _need(not receipt.get('abort') and not receipt.get('handoff')
            and receipt['phase']!='waiting-user','scenario.ai_managed_run_not_current')
        binding=receipt.get('nativeIntentBinding')
        first_proof = None
        closed_windows = None
        if binding is None:
            _need(expected_intent_id is None and not receipt['rounds']
                and receipt['phase'] in {'awaiting-traffic','ready-for-decision'},'scenario.ai_native_binding_required')
            observer=self.service.observer
            _need(observer.ports.intent_observation_source() is None
                and observer.ports.city_scenario_context() is self.context,
                'scenario.ai_actual_receiver_source_required')
            self._managed_preflight(run_id,owner)
            decision_id=str(uuid4())
            revision, startup, workload_rows, closed_windows = await self._capture(run_id, owner,
                startup_policy_digest=policy_digest, decision_round_id=decision_id)
            _,producer,proof=await self._inputs(run_id,owner,revision,require_traffic=True,
                decision_round_id=decision_id,current_startup=startup)
            definition,rows=workload_rows
            receipt = self.authority.read_control(run_id)
            _need(receipt['trafficEvidence']['policyDigest']==policy_digest,'scenario.ai_iteration_authority_changed')
            intent,cohort=self._managed_native_intent(run_id,owner,producer,proof,definition,rows,policy_digest,policies)
            metadata=dict(scenario_iteration=dict(scenarioRunId=run_id,decisionRoundId=decision_id,index=1,
                policyDigest=policy_digest),control_options=dict(allowed_actions=allowed),
                expected_traffic_request_id=producer['requestId'],traffic_admission_state='accepted')
            binding=dict(schemaVersion='cityverse.scenario-native-intent-binding/v1',state='pending',
                principalId=owner,scenarioRunId=run_id,manualRequest=deepcopy(manual_request),decisionRoundId=decision_id,
                nativeIntent=intent.to_dict(),nativeIntentDigest=compact_json_digest(intent.to_dict()),
                m01EvidenceRef=receipt['trafficEvidence']['evidenceRef'],
                m01SnapshotRevision=receipt['trafficEvidence']['snapshotRevision'],
                canonicalDigest=intent.managed_run.canonical_digest,policyDigest=policy_digest,
                cohort=cohort,cohortDigest=intent.managed_run.cohort_digest,submissionMetadata=metadata,
                submissionFingerprint=compact_json_digest(metadata),operationId=None)
            binding['bindingDigest']=compact_json_digest(binding)
            self._event(run_id,owner,'native-intent-reserved',dict(binding=binding))
            first_proof = dict(proof, validUntil=None, managedIntentBindingDigest=binding['bindingDigest'])
        intent=ServiceIntent.from_dict(binding['nativeIntent'])
        _need(binding['policyDigest']==policy_digest and (expected_intent_id is None
            or expected_intent_id==intent.intent_id),'scenario.ai_iteration_authority_changed')
        receipt=self.authority.read_control(run_id)
        if binding['state']=='bound':
            self.authority.read_native_intent_binding(run_id,owner,intent=intent)
            if receipt['phase'] == 'awaiting-observation':
                receipt = await self._observe_managed_completion(run_id, owner, intent, receipt)
                return await self._continue_managed(run_id,owner,intent,binding,policy_digest,allowed,receipt)
            if receipt['phase'] == 'ready-for-decision' and receipt['rounds']:
                return await self._continue_managed(run_id,owner,intent,binding,policy_digest,allowed,receipt)
            if (receipt['phase'] == 'paused' and receipt.get('blockReason') == 'revert-failed'
                    and manual_request != binding['manualRequest']):
                # An explicit retry re-runs the failed revert, then the loop continues.
                previous = receipt['rounds'][-1]
                if not any(r.get('request') == manual_request for r in previous.get('revertRetries', [])):
                    receipt = self._event(run_id,owner,'manual-retry',self._proof(run_id,
                        manual_request['requestRef'],**manual_request))
                return await self._continue_managed(run_id,owner,intent,binding,policy_digest,allowed,receipt)
            if receipt['rounds']:
                last = receipt['rounds'][-1]
                authorization = last.get('authorization') or {}
                # Only an explicit new read-only discussion may follow denial.
                # An authorized or already dispatched round is never replayed.
                if authorization.get('state') == 'allowed' or last.get('operations'):
                    return receipt
            if receipt['phase'] in {'proposal-ready','decision-paused'}:
                if manual_request==binding['manualRequest']:
                    return receipt
                from backend.onprem.storage.scenario.recovery import paused_discussion
                if paused_discussion(self.authority.read()):
                    previous=receipt['rounds'][-1]
                    if previous['attempt']!=1 or any(a.get('request')==manual_request for a in previous['attempts']):
                        return receipt
                    decision_id=previous['decisionRoundId']
                    revision,startup,_,closed=await self._capture(run_id,owner,startup_policy_digest=policy_digest,
                        decision_round_id=decision_id,discussion_intent=intent)
                    _,producer,proof=await self._inputs(run_id,owner,revision,require_traffic=False,
                        decision_round_id=decision_id,current_startup=startup,discussion_windows=closed)
                    proof=dict(proof,validUntil=None,managedIntentBindingDigest=binding['bindingDigest'])
                    snapshot=await invoke(self.service.observer.from_city_workload,producer,intent,closed_windows=closed)
                    membership=self.service.membership.resolve(intent,snapshot.sessions)
                    _need(not membership.rejected and sorted(m.session_token for m in membership.members)==effective_cohort(binding, producer.get('managedHandoffBindings', ())),
                          'scenario.ai_native_membership_unavailable')
                    snapshot=self._iteration_snapshot(snapshot,proof)
                    attempt=_ManagedDecisionRound(decision_id,binding['operationId'],revision,snapshot,membership)
                    await self._retry_discussion(run_id,owner,intent,receipt,manual_request,proof,policy_digest,
                                                 decision_round=attempt)
                    receipt=await self._finish_managed_decision(run_id,owner,intent,binding['operationId'],allowed,
                                                              decision_round=attempt)
                    return await self._continue_managed(run_id,owner,intent,binding,policy_digest,allowed,receipt)
                revision=await self._capture(run_id,owner)
                _,_,proof=await self._inputs(run_id,owner,revision,require_traffic=False)
                proof=dict(proof,validUntil=None,managedIntentBindingDigest=binding['bindingDigest'])
                await self._retry_discussion(run_id,owner,intent,receipt,manual_request,proof,policy_digest)
                return self.authority.read_control(run_id)
        decision_id=binding['decisionRoundId']
        if not receipt['rounds']:
            if first_proof is None:
                _need(binding['state']=='pending', 'scenario.ai_native_submission_reconciliation_required')
                revision,startup,_,closed_windows=await self._capture(run_id,owner,
                    startup_policy_digest=policy_digest,decision_round_id=decision_id,reserved_intent=intent)
                _,producer,proof=await self._inputs(run_id,owner,revision,
                    require_traffic=True,decision_round_id=decision_id,current_startup=startup)
            else:
                _, producer = self.authority.iteration_context(run_id, owner)
                proof = first_proof
            self.authority.read_reserved_native_intent_binding(run_id,owner,intent=intent)
            snapshot=await invoke(self.service.observer.reserved_city_workload_snapshot,producer,intent,
                **({'closed_windows':closed_windows} if closed_windows is not None else {}))
            membership=self.service.membership.resolve(intent,snapshot.sessions)
            _need(not membership.rejected and sorted(m.session_token for m in membership.members)==effective_cohort(binding, producer.get('managedHandoffBindings', ())),
                'scenario.ai_native_membership_unavailable')
            snapshot=self._iteration_snapshot(snapshot,proof)
            self._event(run_id,owner,'begin-decision',dict(decisionRoundId=decision_id,
                inputSnapshotRevision=proof['snapshotRevision'],executionContext=dict(intent=intent.to_dict(),
                    nativeInput=snapshot.to_dict(),policyDigest=policy_digest,
                    cityDecisionContext=proof['cityDecisionContext'],canonicalIntent=proof['canonicalIntent'])))
        else:
            _need(len(receipt['rounds'])==1 and receipt['rounds'][0]['decisionRoundId']==decision_id
                and receipt['phase'] in {'deciding','paused'} and receipt['rounds'][0].get('assessment') is None,
                'scenario.ai_native_submission_reconciliation_required')
            saved=receipt['rounds'][0]['executionContext']
            _need(compact_json_digest(saved['intent'])==compact_json_digest(intent.to_dict())
                and saved['policyDigest']==policy_digest,
                'scenario.ai_native_submission_changed')
            snapshot=ObservationSnapshot.from_dict(saved['nativeInput'])
            await self._managed_recovery_source(intent,binding,producer,snapshot)
            retained=snapshot.spatial_context['scenarioIterationInput']
            for field in ('cityDecisionContext','canonicalIntent'):
                value=saved[field]
                _need(retained[field] in (value,{'$ref':'#/'+field,'digest':compact_json_digest(value)}),
                      'scenario.ai_native_submission_changed')
            proof=dict(retained,cityDecisionContext=saved['cityDecisionContext'],canonicalIntent=saved['canonicalIntent'])
            membership=self.service.membership.resolve(intent,snapshot.sessions)
        if binding['state']=='pending':
            binding=await self._managed_submission(run_id,owner,binding)
        decision_round = _ManagedDecisionRound(decision_id,binding['operationId'],
            proof['snapshotRevision'],snapshot,membership)
        await self.service._record(binding['operationId'],status='running',stage='planning',before=snapshot.to_dict())
        await self._deliberate(run_id,owner,intent,snapshot,membership,proof,decision_id,
            binding['operationId'],{'allowed_actions':allowed}, decision_round=decision_round)
        receipt = await self._finish_managed_decision(run_id,owner,intent,binding['operationId'],allowed,
            decision_round=decision_round)
        return await self._continue_managed(run_id,owner,intent,binding,policy_digest,allowed,receipt)

    async def _continue_managed(self, run_id, owner, intent, binding, policy_digest, allowed, receipt):
        """Open the next decision round until a stop condition holds.

        Stop conditions live in the receipt transitions (verified-objectives-met,
        no-progress, max-rounds, explicit-no-op, emergency abort, pauses); each
        step is a durable control event, so a restart resumes from its phase.
        """
        while (type(receipt) is dict and receipt.get('phase') == 'ready-for-decision'
               and receipt.get('rounds') and not receipt.get('abort')):
            before = len(receipt['rounds'])
            receipt = await self._next_managed_round(run_id,owner,intent,binding,policy_digest,allowed)
            current = self.authority.read_control(run_id)
            if len(current['rounds']) == before and current['phase'] == 'ready-for-decision':
                return current
        return receipt

    async def _next_managed_round(self, run_id, owner, intent, binding, policy_digest, allowed):
        """Round N+1 of a bound managed run: revert a harmful round first, then decide on fresh input.

        The new round's city decision context carries previousRounds (plan, schedule,
        plan result, per-UE progress, revert result) and noProgressRounds.
        """
        from uuid import uuid4
        from backend.onprem.intents.application.execution import invoke
        receipt = self.authority.read_control(run_id)
        op_id = binding['operationId']
        self._current_managed_intent(intent)
        if receipt.get('revertPending'):
            from backend.onprem.orchestration.managed_rounds.revert import revert_round
            previous = receipt['rounds'][-1]
            await self.service._record(op_id,status='running',stage='reverting')
            result = await invoke(revert_round,self,intent,op_id,previous,receipt['revertPending']['reasons'])
            receipt = self._event(run_id,owner,'round-reverted',self._proof(run_id,
                'revert:'+previous['decisionRoundId'],decisionRoundId=previous['decisionRoundId'],revert=result))
            if receipt['phase'] != 'ready-for-decision':
                paused = receipt['phase'] == 'paused'
                await self.service._record(op_id,status='running' if paused else 'completed',
                    stage='revert_failed' if paused else 'completed',revert=result,
                    scenario_control_receipt=receipt)
                return receipt
        decision_id = str(uuid4())
        await self.service._record(op_id,status='running',stage='planning')
        # The capture records this round's decision input (with per-UE receiver samples).
        revision,startup,_,closed = await self._capture(run_id,owner,startup_policy_digest=policy_digest,
            decision_round_id=decision_id,next_round_intent=intent)
        _,producer,proof = await self._inputs(run_id,owner,revision,require_traffic=False,
            decision_round_id=decision_id,current_startup=startup)
        snapshot = await invoke(self.service.observer.from_city_workload,producer,intent,closed_windows=closed)
        membership = self.service.membership.resolve(intent,snapshot.sessions)
        _need(not membership.rejected and sorted(m.session_token for m in membership.members)==effective_cohort(binding, producer.get('managedHandoffBindings', ())),
              'scenario.ai_native_membership_unavailable')
        snapshot = self._iteration_snapshot(snapshot,proof)
        self._event(run_id,owner,'begin-decision',dict(decisionRoundId=decision_id,
            inputSnapshotRevision=proof['snapshotRevision'],executionContext=dict(intent=intent.to_dict(),
                nativeInput=snapshot.to_dict(),policyDigest=policy_digest,
                cityDecisionContext=proof['cityDecisionContext'],canonicalIntent=proof['canonicalIntent'])))
        decision_round = _ManagedDecisionRound(decision_id,op_id,proof['snapshotRevision'],snapshot,membership)
        await self._deliberate(run_id,owner,intent,snapshot,membership,proof,decision_id,op_id,
            {'allowed_actions':allowed},decision_round=decision_round)
        return await self._finish_managed_decision(run_id,owner,intent,op_id,allowed,decision_round=decision_round)

from datetime import datetime, timezone
from backend.onprem.core.errors import RoundConflict, ContractError
from backend.onprem.intents.interfaces.configuration import load_configuration
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import (
    _model_selectable,
    continuity_demand_ids,
)


class _ManagedPolicyMixin:
    def _discussion_budget(self):
        """The discussion budget, consistent with decisionTimeoutSeconds (checked, not assumed)."""
        from backend.onprem.intents.planning.discussion_contracts import DiscussionBudget, check_decision_budget
        decision_timeout = self.policy['decisionTimeoutSeconds']
        profile = load_configuration().get('city_discussion')
        try:
            budget = (DiscussionBudget.from_dict(profile) if profile is not None
                      else DiscussionBudget(wall_seconds=decision_timeout))
            check_decision_budget(budget, decision_timeout)
        except ContractError as error:
            raise RoundConflict('scenario.ai_decision_budget_inconsistent') from error
        return budget

    def _policy(self):
        from backend.onprem.domain.intents.contracts import finite, compact_json_digest
        p = self.policy
        required = {'revision', 'decisionTimeoutSeconds', 'observationTimeoutSeconds',
                    'actionTimeoutSeconds', 'verificationTimeoutSeconds', 'receiptValiditySeconds',
                    'measurementProtocol', 'allowedActions'}
        _need(type(p) is dict and set(p) == required and _id(p['revision']),
              'scenario.ai_iteration_policy_required')
        for k in required - {'revision','measurementProtocol','allowedActions'}:
            finite(p[k], k, .001)
        self._discussion_budget()
        # Only kinds with a managed executor (action_catalog.MANAGED_KINDS).
        # Each still needs its own provider, budget and target policy.
        from backend.onprem.domain.intents.managed_actions import MANAGED_ACTION_KINDS as MANAGED_KINDS
        _need(type(p['allowedActions']) is list and len(p['allowedActions']) == len(set(p['allowedActions']))
              and set(p['allowedActions']) <= MANAGED_KINDS, 'scenario.ai_action_scope_not_commissioned')
        protocol = p['measurementProtocol']
        _need(type(protocol) is dict and set(protocol) == {'minimum_window_seconds','consecutive_windows',
              'minimum_evaluation_seconds','warmup_seconds','warmup_source_ref','closing_native_budget_seconds'},
              'scenario.ai_verification_policy_required')
        from backend.onprem.domain.evidence.intent_observations import normalize_protocol
        normalize_protocol(protocol)
        from backend.onprem.orchestration.managed_rounds.common import action_budget_seconds
        _need(all(p['actionTimeoutSeconds'] >= action_budget_seconds(kind, 0) for kind in p['allowedActions']),
              'scenario.ai_action_budget_inconsistent')
        return compact_json_digest(p)

    def _proof(self, run_id, ref, **fields):
        now = self.service.clock()
        return dict(scenarioRunId=run_id, source='scenario-intent-runner/v1', evidenceRef=ref,
            observedAt=datetime.fromtimestamp(now, timezone.utc).isoformat(),
            validUntil=datetime.fromtimestamp(now+self.policy['receiptValiditySeconds'], timezone.utc).isoformat(),
            **fields)

    def _event(self, run_id, owner, event, payload):
        from uuid import uuid4
        current, _ = self.authority.iteration_context(run_id, owner)
        # A fresh command key and expected revision elect ONE dispatcher. A
        # duplicate caller must never interpret idempotent replay as a grant.
        return self.authority.record_iteration_event(run_id, principal_id=owner,
            expected_revision=current['revision'], command_key=str(uuid4()), event=event, payload=payload)

    def _managed_policy(self):
        """Select only unambiguous active server policy, never client IDs."""
        from dataclasses import asdict
        from backend.onprem.intents.planning.capacity_policy_validator import CapacityPolicyValidator
        from backend.onprem.domain.intents.contracts import compact_json_digest
        validator=getattr(self.service.planner,'validator',None)
        _need(type(validator) is CapacityPolicyValidator and validator.authority==self.service.authority,
            'scenario.ai_managed_policy_not_configured')
        authority=self.service.authority
        budgets=set(validator.budgets)&set(authority.resource_budget_ids)
        _need(len(budgets)==len(authority.priority_policy_ids)==len(authority.degradation_policy_ids)==1,
            'scenario.ai_managed_policy_ambiguous')
        ids=dict(priority_policy_id=next(iter(authority.priority_policy_ids)),
            degradation_policy_id=next(iter(authority.degradation_policy_ids)),resource_budget_id=next(iter(budgets)))
        budget=validator.budgets[ids['resource_budget_id']]
        allowed=sorted(set(self.policy['allowedActions'])&budget.allowed_actions&{p.action for p in validator.targets.values()})
        allowed=_model_selectable(self.service,allowed)
        scope=dict(control=self._policy(),policies=ids,budget=dict(maximum_cost=budget.maximum_cost,
            allowed_actions=sorted(budget.allowed_actions),allow_session_migration=budget.allow_session_migration),
            targets=[asdict(p) for _,p in sorted(validator.targets.items())])
        seconds = (getattr(self.service, 'resource_configuration', None) or {}).get('managed_workload_interruption_seconds', 0)
        if seconds:
            from math import isfinite
            _need(type(seconds) in (int,float) and isfinite(seconds) and seconds > 0,
                  'scenario.invalid_managed_interruption_budget')
            scope['managedWorkloadInterruptionSeconds'] = seconds
        return compact_json_digest(scope),ids,allowed

    @staticmethod
    def _check_receiver_target(declared):
        """Definition-only target support. No workload report is needed, so it can run before any write."""
        targets=(declared.get('resolvedQualityProfile') or {}).get('targets',[])
        _need(len(targets)>=1,'scenario.ai_receiver_target_unsupported')
        from backend.onprem.domain.intents.quality_targets import is_supported_target
        for target in targets:
            _need(is_supported_target(target) and target.get('windowMs')
                and (declared.get('resolvedTraffic') or {}).get('protocol')=='udp',
                'scenario.ai_receiver_target_unsupported')
        return list(targets)

    @classmethod
    def _check_managed_definition(cls, canonical):
        """At least one demand and target support, decidable from the frozen definition alone.

        The demand upper bound is the commissioned slot count, enforced at submission."""
        from backend.onprem.domain.scenarios.spatial import AI_DEMAND_CODE
        demands=canonical.get('serviceDemands',[])
        _need(canonical.get('resolutionStatus')=='ready' and len(demands)>=1,AI_DEMAND_CODE)
        return [(declared,cls._check_receiver_target(declared)) for declared in demands]

    def _managed_preflight(self, run_id, owner):
        """Refuse an unsupported AI run before census, ledger events or any control-state change."""
        current,producer=self.authority.iteration_context(run_id,owner)
        city=self.context.bootstrap_commission.city
        canonical=self._frozen_decision_intent(city,run_id,owner,producer['startupReceipt']['scenarioRevision'],producer)
        # Fail closed: without the frozen definition nothing can vouch for the run.
        _need(canonical is not None,'scenario.ai_definition_pin_changed')
        self._check_managed_definition(canonical)

    def _managed_native_intent(self, run_id, owner, producer, proof, definition, rows, policy_digest, policies):
        """Narrow receiver-rate translation; unsupported quality fails closed."""
        from uuid import uuid4
        from backend.onprem.domain.intents.contracts import (ServiceIntent,ScenarioManagedRun,Selector,
            compact_json_digest)
        canonical=proof['canonicalIntent']
        from backend.onprem.domain.intents.quality_targets import target_objective
        from backend.onprem.domain.scenarios.spatial import AI_DEMAND_CODE
        _need(len(rows)>=1,AI_DEMAND_CODE)
        definitions=self._check_managed_definition(canonical)
        _need(len(definitions)==len(rows),AI_DEMAND_CODE)
        cohort=[];supis=[];objectives=[]
        for (declared,targets),(demand,_,report,key,_) in zip(definitions,rows):
            _need(declared['demandId']==demand.demand_id
                and declared['ueId']==demand.ue_id and declared['serviceId']==demand.service_id,
                'scenario.ai_receiver_target_unsupported')
            _need(report['direction']=='ul' and all(t.get('windowMs')==report['durationSeconds']*1000 for t in targets),
                'scenario.ai_receiver_target_unsupported')
            _need(key.token not in cohort,'scenario.ai_receiver_target_unsupported')
            cohort.append(key.token)
            if key.supi not in supis:supis.append(key.supi)
            objectives.extend(target_objective(t,demand_id=declared['demandId'],supi=key.supi) for t in targets)
        identity=ScenarioManagedRun(owner,canonical['cityDefinitionRef']['cityId'],definition.config_revision,
            run_id,definition.scenario_revision,canonical['canonicalDigest'],producer['cityScenarioDefinitionDigest'],
            producer['requestId'],producer['generation'],compact_json_digest(cohort),policy_digest)
        from backend.onprem.domain.intents.contracts import ContinuityPolicy
        seconds = (getattr(self.service, 'resource_configuration', None) or {}).get('managed_workload_interruption_seconds', 0)
        continuity = ContinuityPolicy()
        if seconds and not continuity_demand_ids(canonical):
            continuity = ContinuityPolicy(True, seconds)
        intent=ServiceIntent(str(uuid4()),1,producer['requestId'],Selector(supis=tuple(supis)),None,None,
            tuple(objectives),provenance=canonical['canonicalDigest'],
            validity_mode='scenario-managed',managed_run=identity,continuity_policy=continuity,**policies)
        _need(not intent.definition_issues(self.service.authority),'scenario.ai_native_policy_rejected')
        return intent,cohort

    async def _managed_submission(self, run_id, owner, binding):
        """Reconcile the exact reserved key before submit, including lost ACKs."""
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.intents.contracts import ServiceIntent,compact_json_digest
        intent=ServiceIntent.from_dict(binding['nativeIntent'])
        self.authority.read_reserved_native_intent_binding(run_id,owner,intent=intent)
        operation=await invoke(self.service.repository.idempotent_operation,owner,binding['decisionRoundId'],
            binding['submissionFingerprint'])
        if operation is None:
            operation=await invoke(self.service.repository.submit,intent.to_dict(),owner,binding['decisionRoundId'],
                binding['submissionFingerprint'],metadata=binding['submissionMetadata'])
        confirmed=dict(binding,state='bound',operationId=operation['operation_id'])
        confirmed['bindingDigest']=compact_json_digest({k:v for k,v in confirmed.items() if k!='bindingDigest'})
        from uuid import uuid4
        self.authority.record_native_intent_submitted(run_id,owner,expected_revision=self.authority.read()['revision'],
            command_key=str(uuid4()),binding=confirmed,repository=self.service.repository)
        return self.authority.read_native_intent_binding(run_id,owner,intent=intent)

    async def _managed_recovery_source(self, intent, binding, producer, saved, *, closed_windows=None):
        """Re-read identities/resources; never relabel saved metrics as fresh."""
        from backend.onprem.intents.application.execution import invoke
        observer=self.service.observer
        reader=(observer.reserved_city_workload_snapshot if binding['state']=='pending' else observer.from_city_workload)
        fresh=await invoke(reader,producer,intent,
            **({'closed_windows': closed_windows} if closed_windows is not None else {}))
        self._check_managed_source(binding, saved, fresh, producer.get('managedHandoffBindings', ()))
        return fresh

    @staticmethod
    def _check_managed_source(binding, saved, fresh, history=()):
        from backend.onprem.domain.intents.contracts import compact_json_digest
        from backend.onprem.domain.evidence.observations import ObservationSnapshot
        _need(type(fresh) is ObservationSnapshot,'scenario.ai_recovery_native_source_unavailable')
        old_bindings=saved.spatial_context.get('nativeTargetBindings')
        new_bindings=fresh.spatial_context.get('nativeTargetBindings')
        qos_only=(binding.get('submissionMetadata',{}).get('control_options',{}).get('allowed_actions')==['update_qos'])
        def available(snapshot, packet):
            if type(packet) is not dict or not snapshot.target_versions:
                return False
            if not qos_only:
                return bool(packet.get('targets') and snapshot.available_resources)
            # QoS owns an exact SMF session and an installed UPF path; its CAS
            # version is independent of a Kubernetes resource resize version.
            from backend.onprem.domain.intents.managed_actions import QOS_VERSION_UNAVAILABLE
            versions=dict(snapshot.target_versions)
            targets=snapshot.spatial_context.get('nativeSessionTargetIds') or {}
            cohorts=dict(snapshot.native_target_session_keys)
            if not snapshot.sessions or len(snapshot.sessions)!=len(snapshot.path_evidence):
                return False
            for session in snapshot.sessions:
                key=session.key.token
                target=session.upf_id
                matches=[path for path in snapshot.path_evidence if path.get('session_key')==key]
                if (not targets.get(target) or key not in cohorts.get(target,())
                        or not versions.get('update_qos:'+target)
                        or versions['update_qos:'+target]==QOS_VERSION_UNAVAILABLE or not versions.get(key)
                        or len(matches)!=1 or matches[0].get('native_path_verified') is not True
                        or not matches[0].get('pdr_ids') or not matches[0].get('far_ids')
                        or matches[0].get('upf_target_id')!=target
                        or matches[0].get('path_revision')!=session.path_revision):
                    return False
            return True
        _need(available(saved,old_bindings) and available(fresh,new_bindings),
              'scenario.ai_recovery_native_source_unavailable')
        from dataclasses import asdict
        def source(snapshot,bindings):
            return dict(sessions=[asdict(s) for s in sorted(snapshot.sessions,key=lambda s:s.key.token)],
                configuration_revision=snapshot.configuration_revision,
                target_versions=snapshot.target_versions,available_resources=snapshot.available_resources,
                native_target_session_keys=snapshot.native_target_session_keys,
                cohort_digest=snapshot.cohort_digest,path_bindings_ref=snapshot.path_bindings_ref,
                traffic_request_id=snapshot.traffic_request_id,nativeTargetBindings=bindings,
                sessionTargets=snapshot.spatial_context.get('nativeSessionTargetIds'),path_evidence=snapshot.path_evidence)
        _need(compact_json_digest(source(saved,old_bindings))==compact_json_digest(source(fresh,new_bindings))
            and sorted(s.key.token for s in fresh.sessions)==effective_cohort(binding, history),
            'scenario.ai_recovery_native_source_changed')

    async def _capture_managed_effect_phase(self, operation_id, reader, *args):
        """Attach a stable controller journal witness to an actual receiver phase."""
        from backend.onprem.intents.application.execution import invoke

        opening = await invoke(self.service._effect_phase_witness, operation_id)
        result = await invoke(reader, *args)
        if result is None:
            return None
        protocol = result['measurement_protocol']
        trace = protocol.get('native_trace')
        if trace is None:
            return result
        closing = await invoke(self.service._effect_phase_witness, operation_id)
        witnessed = dict(trace, journal_witness=dict(opening=opening, closing=closing,
            verified=opening.get('verified') is True and closing == opening))
        return dict(result, measurement_protocol=dict(protocol, native_trace=witnessed))

    async def _managed_qos_baseline(self, run_id, owner, intent, assessment, decision_round):
        """Collect the matching baseline before QoS admission can dispatch."""
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope

        capture = getattr(self.service.observer, 'capture_effect_baseline', None)
        possible_qos = any(action.get('kind') == 'update_qos'
            for candidate in assessment.get('candidates', ()) for action in candidate.get('actions', ()))
        if not possible_qos or not callable(capture):
            return
        before = decision_round.effect_snapshot or decision_round.snapshot
        deadline = self.service.clock() + self.policy['verificationTimeoutSeconds']
        with deadline_scope(NativeDeadline.at(deadline, clock=self.service.clock)):
            baseline = await self._capture_managed_effect_phase(
                decision_round.formal_operation_id, capture, intent, before, deadline)
        if baseline is None:
            return
        binding = self.authority.read_native_intent_binding(run_id, owner, intent=intent)
        _, producer = self.authority.iteration_context(run_id, owner)
        self._check_managed_source(binding, before, baseline['after'], producer.get('managedHandoffBindings', ()))
        decision_round.effect_snapshot = baseline['after']
        trace = baseline['measurement_protocol'].get('native_trace')
        if trace and trace['journal_witness']['verified'] is True:
            decision_round.baseline_trace = trace
