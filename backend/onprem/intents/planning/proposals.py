"""Validate model proposals against refreshed resource candidates."""
from copy import deepcopy
import time
import asyncio
from backend.onprem.domain.intents.quality_targets import MEASURED_AFTER_REASON
from backend.onprem.core.errors import ContractError
from dataclasses import replace
from backend.onprem.domain.intents.managed_actions import LATE_BOUND_KINDS, POST_VERIFIED_KINDS, scale_rejection
from backend.onprem.domain.intents.managed_actions import (
    LATE_BOUND_VERSION,
    MANAGED_ACTION_KINDS as MANAGED_KINDS,
)
from backend.onprem.domain.intents import managed_actions as catalog_limits
from backend.onprem.domain.intents.managed_actions import TOPOLOGY_ACTION_KINDS
from backend.onprem.intents.planning.capacity_policy_validator import (
    CapacityPolicyValidator,
    _authorizable_kind_targets,
    _qos_trial_plan,
    _unknown_only_measured_after,
    _unknown_prediction_limited,
)
from backend.onprem.intents.planning.bounded_planner import (
    ConstrainedPlanner,
    PlanContext,
    _require_managed_current,
    staged_precondition,
)
from backend.onprem.domain.intents.proposal_policy import MeasurementRequired, TargetPolicy, _flatten
from backend.onprem.domain.intents.planning_window import PlanningError, phase
from backend.onprem.domain.intents.resource_plan import ResourcePlan
from backend.onprem.domain.intents.proposal_policy import (
    proposal_fingerprint,
    qos_planning_context,
    rejection_feedback,
)


class ValidatedResourcePlanner:
    def __init__(self, model, validator: 'CapacityPolicyValidator', *, policy_view=None):
        self.model, self.validator = model, validator
        self.policy_view = deepcopy(policy_view or {})
        self.last_rejections = ()

    def _proposal_scope(self, intent, snapshot, *, canonical, context, round_id, control_options):
        """Intersect server policy with this exact read-only city/native cut.

        No public demand, client field or model capability claim grants scope.
        This projection is not execution authority or preservation evidence.
        """
        from dataclasses import asdict
        from backend.onprem.domain.intents.managed_actions import action_version_key, QOS_VERSION_UNAVAILABLE
        from backend.onprem.domain.evidence.observations import digest
        from backend.onprem.intents.planning.feasibility import bind_proposal, _native_rows
        identity=context.get('identityAndVersion',{})
        metadata=dict(canonicalDigest=digest(canonical), identityAndVersion=deepcopy(identity),
            nativeIntentRef=dict(id=intent.intent_id,revision=intent.revision),
            nativeObservationId=snapshot.observation_id,targetVersions={},targetBindings=())
        native=canonical.get('nativeIntentRef',{})
        managed_kwargs=(dict(managed_intent=intent,managed_intent_guard=self.validator.managed_intent_guard)
            if getattr(intent,'validity_mode','time-window')=='scenario-managed' else {})
        probe=dict(intent_id=intent.intent_id,intent_revision=intent.revision,
            observation_id=snapshot.observation_id,expires_at=None if managed_kwargs else identity.get('validUntil'))
        checks=bind_proposal(probe,canonical=canonical,context=context,now=self.validator.clock(),**managed_kwargs)
        budget=self.validator.budgets.get(intent.resource_budget_id)
        actions=(control_options or {}).get('allowed_actions',())
        if (identity.get('decisionRoundId')!=round_id or not round_id or budget is None
                or native!=metadata['nativeIntentRef']
                or canonical.get('nativeObservationId')!=snapshot.observation_id
                or any(row['result']!='pass' for row in checks)
                or not isinstance(actions,(list,tuple,frozenset,set))
                or not MANAGED_KINDS.intersection(actions, budget.allowed_actions)):
            return (),metadata
        versions=dict(snapshot.target_versions)
        packet=snapshot.spatial_context.get('nativeTargetBindings',{})
        if (type(packet) is not dict or any(packet.get(key)!=identity.get(key) for key in (
                'cityId','configRevision','scenarioRunId','scenarioRevision'))
                or not snapshot.traffic_request_id or packet.get('trafficRequestId')!=snapshot.traffic_request_id
                or type(packet.get('targets')) is not dict):
            return (),metadata
        mappings=packet['targets']
        candidates=[]
        for pod,entry in mappings.items():
            if type(entry) is not dict or entry.get('pod')!=pod:
                continue
            logical=entry.get('logicalNfId')
            if (mappings.get(logical)!=entry
                    or len({row.get('logicalNfId') for row in mappings.values()
                        if type(row) is dict and row.get('pod')==pod})!=1
                    or entry.get('resourceVersion')!=versions.get(pod)
                    or versions.get(logical)!=versions.get(pod)):
                continue
            row=(pod,logical,entry.get('podUid'),entry.get('incarnation'),entry.get('container'),entry.get('resourceVersion'))
            if all(type(value) is str and value for value in row):
                candidates.append(row)
        try:
            aliases=_native_rows(context,tuple(candidates))
        except ContractError:
            return (),metadata
        policies=[]
        bindings=[]
        from backend.onprem.intents.planning.placement import context_check
        for policy in self.validator.targets.values():
            if type(policy) is not TargetPolicy:
                continue
            if policy.action not in actions or policy.action not in budget.allowed_actions:
                continue
            # One location gate: the same catalog and deployed-gNB set that placementOptions shows.
            if policy.action == 'deploy_gnb' and not context_check(context, 'gnb', policy.target_id).ok:
                continue
            if (policy.action == 'add_upf' and (policy.fixed_parameters or {}).get('facility_id')
                    and not context_check(context, 'upf', policy.fixed_parameters['facility_id']).ok):
                continue
            if (policy.action == 'reattach_ue' and managed_kwargs
                    and (policy.fixed_parameters or {}).get('supi') not in intent.selector.supis):
                continue
            if policy.action == 'update_qos':
                key = action_version_key(policy.action, policy.target_id)
                version = versions.get(key)
                if policy.fixed_cost <= budget.maximum_cost and version and version != QOS_VERSION_UNAVAILABLE:
                    policies.append(policy)
                    metadata['targetVersions'][key] = version
                continue
            binding=next((row for row in candidates if row[0]==policy.target_id),None)
            if (policy.action=='resize_nf'
                    and policy.fixed_cost<=budget.maximum_cost and versions.get(policy.target_id)
                    and policy.target_id in aliases and binding is not None
                    and binding[4]==policy.fixed_parameters.get('container')):
                policies.append(policy)
                bindings.append(binding)
                metadata['targetVersions'][policy.target_id]=versions[policy.target_id]
            elif (policy.action in LATE_BOUND_KINDS and policy.fixed_cost<=budget.maximum_cost
                    and not (policy.action=='scale_nf' and scale_rejection(policy.fixed_parameters.get('nf_type')))):
                # No native read here: the executor binds the current version.
                policies.append(policy)
                metadata['targetVersions'][action_version_key(policy.action,policy.target_id)]=(
                    versions.get(policy.target_id) or LATE_BOUND_VERSION)
        if managed_kwargs:
            from backend.onprem.intents.observability.placement_view import upf_placement_inventory
            inventory = upf_placement_inventory(context.get('cityDefinition', {}), self.validator.targets.values(),
                [asdict(policy) for policy in policies], context=context)
            metadata['upfPlacementInventory'] = inventory
            blocked = {(kind, target['targetId']) for site in inventory.get('facilities', ())
                       for target in site['configuredTargets'] for kind in target.get('actionBlockers', {})}
            unlocated = set(inventory.get('unlocatedTargets', ()))
            blocked.update((p.action, p.target_id) for p in policies
                           if p.action in ('add_upf', 'assign_sessions') and p.target_id in unlocated)
            policies = [policy for policy in policies if (policy.action, policy.target_id) not in blocked]
            for kind, target in blocked:
                metadata['targetVersions'].pop(action_version_key(kind, target), None)
        metadata['targets']=[asdict(policy) for policy in policies]
        metadata['targetBindings']=tuple(bindings)
        return tuple(policies),metadata

    async def deliberate_candidates(self, intent, snapshot, membership, *, city_context,
                                    canonical, round_id, control_options=None,
                                    discussion_profile=None, baseline=False, prior_response_ids=(),
                                    refresh_effect_snapshot=None, native_assessment_seconds=None):
        """City demand read-only discussion; never preflight, reserve or dispatch here.

        The original native validator includes provider preflights. Those belong
        to execution admission, not this proposal-only discussion boundary.
        Pure legacy policy checks may reject a candidate but cannot manufacture
        native capability, service prediction or state-preservation evidence.
        """
        from copy import deepcopy
        from datetime import datetime, timezone, timedelta
        from backend.onprem.agents.discussion.coordinator import DiscussionCoordinator
        from backend.onprem.intents.planning.feasibility import assess_proposal, produce_service_evaluation
        from backend.onprem.domain.evidence.observations import digest

        bound = deepcopy(canonical)
        bound['nativeIntentRef'] = dict(id=intent.intent_id, revision=intent.revision)
        bound['nativeObservationId'] = snapshot.observation_id
        managed_kwargs=(dict(managed_intent=intent,managed_intent_guard=self.validator.managed_intent_guard)
            if intent.validity_mode=='scenario-managed' else {})
        if city_context.get('identityAndVersion', {}).get('decisionRoundId') != round_id:
            raise PlanningError('discussion_round_binding_changed')
        proposal_policies,scope=self._proposal_scope(intent,snapshot,canonical=bound,
            context=city_context,round_id=round_id,control_options=control_options)

        def parse_candidate(raw):
            candidate = ResourcePlan.from_dict(raw)
            if ((candidate.intent_id, candidate.intent_revision, candidate.observation_id)
                    != (intent.intent_id, intent.revision, snapshot.observation_id)):
                raise PlanningError('discussion_candidate_binding_changed')
            deadline=self.validator.proposal_deadline(intent,snapshot)
            valid_window=(candidate.expires_at is None if managed_kwargs else
                candidate.expires_at is not None and self.validator.clock()<candidate.expires_at<=deadline)
            if not valid_window:
                raise PlanningError('discussion_candidate_expired')
            return candidate

        effect_snapshot_task = None

        def check_candidate(raw, *, canonical, context, now, fresh_snapshot=None):
            candidate = parse_candidate(raw)
            budget = self.validator.budgets.get(intent.resource_budget_id)
            failures = ('resource_budget_not_configured',)
            if budget is not None:
                policy_context = PlanContext(intent, snapshot, membership, self.validator.authority,
                    budget.allowed_actions, frozenset(p.target_id for p in self.validator.targets.values()),
                    budget.maximum_cost, self.validator.clock(),
                    allow_session_migration=budget.allow_session_migration,
                    managed_intent_guard=self.validator.managed_intent_guard)
                failures = ConstrainedPlanner().rejection_reasons(candidate, policy_context)
                # Not native-validated is an uncertainty, never a positive proof.
                failures = tuple(x for x in failures if x != 'resource_policy_validation_missing')
            # The schema and checker consume the same immutable typed scope.
            # Pure policy validation must not call provider preflight/reserve.
            authorized={(p.action,p.target_id):p for p in proposal_policies}
            policy_cost=0
            for action in candidate.actions:
                policy=authorized.get((action.kind,action.target_id))
                if policy is None:
                    failures+=('unauthorized_target:'+action.target_id,)
                    continue
                from backend.onprem.domain.intents.managed_actions import action_version_key
                dependent=(action.kind=='assign_sessions' and action.expected_version.startswith('dependency:')
                    and action.expected_version.removeprefix('dependency:') in action.depends_on)
                if not dependent and action.expected_version!=scope['targetVersions'].get(action_version_key(action.kind,action.target_id)):
                    failures+=('stale_plan',)
                parameters,fixed=_flatten(action.parameters),_flatten(policy.fixed_parameters)
                if set(parameters)!=set(fixed)|set(policy.numeric_bounds):
                    failures+=('action_parameter_allowlist_mismatch',)
                elif any(parameters[k]!=value for k,value in fixed.items()):
                    failures+=('fixed_policy_parameter_changed',)
                else:
                    policy_cost+=policy.fixed_cost
                    for key,(lower,upper) in policy.numeric_bounds.items():
                        value=parameters[key]
                        if type(value) not in (int,float) or not lower<=value<=upper:
                            failures+=('parameter_outside_authorized_range',)
                        else:
                            policy_cost+=policy.unit_prices.get(key,0)*value
            if budget is not None and policy_cost>budget.maximum_cost:
                failures+=('budget_exceeded',)
            from backend.onprem.intents.planning.placement import (
                LOCATION_REFUSAL_PREFIX,
                plan_location_refusals,
            )
            failures+=tuple(plan_location_refusals(candidate.actions,self.validator.targets,context))
            hard = {'budget_exceeded', 'guarantees_violated', 'continuity_violated',
                'session_rebuild_forbidden', 'foreign_session', 'migration_unsupported',
                'partial_group_qos_coverage', 'unsupported_qos_flow_granularity',
                'stale_plan','action_parameter_allowlist_mismatch','fixed_policy_parameter_changed',
                'parameter_outside_authorized_range'}
            rejected = any(x in hard or x.startswith(('unauthorized_target:',LOCATION_REFUSAL_PREFIX)) for x in failures)
            checked_at = datetime.fromtimestamp(self.validator.clock(), timezone.utc)
            managed=(_require_managed_current(intent,self.validator.managed_intent_guard) if managed_kwargs else None)
            trusted = dict(proposalDigest=digest(raw), contextDigest=digest(context),
                checkedAt=checked_at.isoformat(),
                validUntil=None if managed else (checked_at + timedelta(seconds=1)).isoformat(),
                nativeValidation=dict(status='fail' if rejected else 'unknown',
                    reasonCodes=list(failures) + ([] if rejected else ['native_validation_not_performed']),
                    evidenceRefs=['native-observation:' + snapshot.observation_id]),
                actions=[], servicePredictions=[], protectedServices=[], knowledgeSources=[], findingChecks=[])
            from backend.onprem.intents.application.calibration import NativeCalibrationSourceGuard
            source_guard=self.validator.measurement_source_guard
            effect_snapshot = fresh_snapshot if fresh_snapshot is not None else snapshot
            sources = (source_guard.service_effect_sources(candidate, effect_snapshot)
                if type(source_guard) is NativeCalibrationSourceGuard else [])
            # Read time belongs to the current evaluation, not the pre-read
            # clock supplied before a potentially slow native source capture.
            now=self.validator.clock()
            checked_at=datetime.fromtimestamp(now,timezone.utc)
            trusted.update(checkedAt=checked_at.isoformat(),
                validUntil=None if managed else (checked_at+timedelta(seconds=1)).isoformat())
            if managed:
                trusted['managedIntentBindingDigest']=managed['bindingDigest']
            evaluation=produce_service_evaluation(raw,canonical=canonical,context=context,
                native_snapshot=effect_snapshot,sources=sources,now=now,**managed_kwargs)
            trusted.update(servicePredictions=evaluation['servicePredictions'],
                protectedServices=evaluation['protectedServices'],evaluationEvidence=evaluation)
            return assess_proposal(raw, canonical=canonical, context=context,
                trusted_checks=trusted, now=now,proposal_policies=proposal_policies,
                proposal_target_bindings=scope['targetBindings'],**managed_kwargs)

        async def check_current_candidate(raw, *, canonical, context, now):
            from backend.onprem.intents.application.execution import invoke
            nonlocal effect_snapshot_task
            current = None
            if (type(self.validator.measurement_source_guard) is NativeCalibrationSourceGuard
                    and parse_candidate(raw).actions):
                if effect_snapshot_task is None:
                    effect_snapshot_task = asyncio.create_task(refresh_effect_snapshot())
                current = await effect_snapshot_task
            return await invoke(check_candidate, raw, canonical=canonical, context=context,
                now=now, fresh_snapshot=current)

        policy_view = deepcopy(self.policy_view)
        from backend.onprem.intents.application.calibration import NativeCalibrationSourceGuard
        policy_view['targets']=deepcopy(scope.get('targets',[]))
        policy_view['proposal_scope']=scope
        if managed_kwargs:
            policy_view['managed_proposal']=True
            from backend.onprem.intents.observability.placement_view import upf_placement_inventory
            policy_view['upfPlacementInventory'] = scope.pop('upfPlacementInventory', None) or upf_placement_inventory(
                city_context.get('cityDefinition', {}), self.validator.targets.values(), policy_view['targets'],
                context=city_context)
            policy_view['session_qos_constraints']=qos_planning_context(intent,snapshot,now=self.validator.clock())
        policy_view['proposal_window'] = dict(requested_at=self.validator.clock(),
            proposal_deadline=self.validator.proposal_deadline(intent, snapshot))
        coordinator = DiscussionCoordinator(self.model,
            budget=discussion_profile, clock=self.validator.clock,
            checker=check_current_candidate if refresh_effect_snapshot is not None else check_candidate,
            native_assessment_seconds=(native_assessment_seconds if managed_kwargs
                and refresh_effect_snapshot is not None
                and type(self.validator.measurement_source_guard) is NativeCalibrationSourceGuard else None),
            canonical=bound, policy_view=policy_view,
            candidate_parser=parse_candidate, prior_response_ids=prior_response_ids,
            managed_intent_guard=self.validator.managed_intent_guard)
        return await coordinator.deliberate(intent=intent, snapshot=snapshot, membership=membership,
            city_context=city_context, control_options=control_options, baseline=baseline)

    async def prepare_selected_placement(self, raw, intent, snapshot, membership, *, canonical, city_context,
                                         round_id, control_options, current_snapshot):
        """Check the selected placement against the live run, grants, census and native preflight."""
        from backend.onprem.intents.application.calibration import NativeCalibrationSourceGuard
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
        from backend.onprem.domain.intents.managed_actions import action_version_key
        from backend.onprem.intents.planning.feasibility import produce_service_evaluation
        from backend.onprem.domain.intents.resource_plan import build_schedule
        candidate = ResourcePlan.from_dict(raw)
        actions = candidate.actions
        if (intent.validity_mode != 'scenario-managed' or not actions
                or not all(a.kind in TOPOLOGY_ACTION_KINDS for a in actions)
                or candidate.observation_id != snapshot.observation_id or not _authorizable_kind_targets(actions)):
            raise PlanningError('scenario.placement_selection_scope_changed')
        build_schedule(actions)
        demands = canonical.get('serviceDemands', ())
        if not demands or not (canonical.get('hardConstraints', {}).get('continuityRequirement') == OBSERVE_CONTINUITY
                and all(d.get('continuityRequirement') == OBSERVE_CONTINUITY and
                        (d.get('resolvedContinuityProfile') or {}).get('mode') == 'observe-only' for d in demands)):
            raise PlanningError('continuity_calibration_unavailable')
        policies, scope = self._proposal_scope(intent,snapshot,canonical=canonical,context=city_context,
                                                round_id=round_id,control_options=control_options)
        granted = {(p.action,p.target_id) for p in policies}
        for a in actions:
            if (a.kind,a.target_id) not in granted:
                raise PlanningError('unauthorized_target:'+a.target_id)
            dependency = staged_precondition(candidate, a)[0]
            if not dependency and a.expected_version != scope['targetVersions'].get(action_version_key(a.kind,a.target_id)):
                raise PlanningError('native_version_changed')
        from backend.onprem.intents.planning.placement import plan_location_refusals
        if refused := plan_location_refusals(actions, self.validator.targets, city_context):
            raise PlanningError(refused[0])
        source = self.validator.measurement_source_guard
        if type(source) is not NativeCalibrationSourceGuard:
            raise PlanningError('native_affected_service_census_unavailable')
        observations = await invoke(source.service_effect_sources, candidate, current_snapshot)
        census = produce_service_evaluation(raw,canonical=canonical,context=city_context,
            native_snapshot=current_snapshot,sources=observations,now=self.validator.clock(),managed_intent=intent,
            managed_intent_guard=self.validator.managed_intent_guard)
        if not census['coverage']['complete']:
            raise PlanningError('affected_universe_incomplete_or_stale')
        protected = census['protectedServices']
        if (not all(row.get('sessionRef') for row in protected) or
                {row['demandId'] for row in protected} != {d['demandId'] for d in demands}):
            raise PlanningError('external_or_unclassified_shared_service')
        selected = replace(candidate,observation_id=current_snapshot.observation_id)
        checked = await invoke(self.validator.validate,selected,intent,current_snapshot,membership)
        # Store the model's own claim, including uncertainty, in both the selected and prepared receipts.
        return replace(checked,guarantees_preserved=candidate.guarantees_preserved)

    async def authorize_discussion(self, assessment, intent, snapshot, membership, *, canonical,
                                   control_options=None, effect_snapshot=None, admission_context=None,
                                   admission_receipts=None):
        """Select native-validated discussion candidates without promoting AI authority.

        Only the native checks deliberately absent from the read-only discussion
        can be supplied by execution admission. Service evidence and objections
        must already have passed for this exact candidate.
        """
        from backend.onprem.domain.evidence.observations import digest, validate_evaluation_evidence
        from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
        if (assessment.get('authorization') != 'deny-mutation' or assessment.get('executionAllowed') is not False
                or assessment.get('mode') != 'multi_domain'):
            raise PlanningError('discussion_authority_changed')
        binding = (_require_managed_current(intent, self.validator.managed_intent_guard)
            if intent.validity_mode == 'scenario-managed' else None)
        eligible = []
        guards = assessment.get('guards', [])
        demands = canonical.get('serviceDemands', [])
        observe_only = (bool(demands) and canonical.get('hardConstraints', {}).get('continuityRequirement') == OBSERVE_CONTINUITY
            and all(d.get('continuityRequirement') == OBSERVE_CONTINUITY
                and (d.get('resolvedContinuityProfile') or {}).get('mode') == 'observe-only' for d in demands))
        demand_ids = {d['demandId'] for d in demands}
        limited = unschedulable = location_refused = False
        for raw in assessment.get('candidates', []):
            candidate = ResourcePlan.from_dict(raw)
            try:
                # The deterministic schedule refuses undeclared kinds, one session
                # in two actions and dependency cycles before any authorization.
                from backend.onprem.domain.intents.resource_plan import build_schedule
                build_schedule(candidate.actions)
            except ContractError as error:
                unschedulable = str(error)
                continue
            if admission_context is not None:
                from backend.onprem.intents.planning.placement import plan_location_refusals
                refused = plan_location_refusals(candidate.actions, self.validator.targets, admission_context)
                if refused:
                    location_refused = refused[0]
                    continue
            matching = [g for g in guards if g.get('proposalId') == candidate.plan_id
                and g.get('proposalDigest') == digest(raw)]
            if len(matching) != 1 or not candidate.actions:
                continue
            guard = matching[0]
            if guard.get('evaluationEvidenceValid') is not True:
                continue
            evaluation = guard.get('evaluationEvidence') or {}
            post_verified = all(a.kind in POST_VERIFIED_KINDS for a in candidate.actions)
            if _qos_trial_plan(candidate.actions):
                if (evaluation.get('evaluatorVersion') != 'qos-trial/v1'
                        or not any(c.get('id') == 'qos-trial' and c.get('result') == 'pass'
                                   for c in guard.get('checks', []))):
                    continue
            elif guard.get('predictedServiceFeasibility') != 'feasible' and not (
                    (post_verified or _unknown_only_measured_after(guard))
                    and guard.get('predictedServiceFeasibility') == 'unknown'):
                # No calibrated predictor exists for post-verified kinds; their
                # effect is measured by the verification window instead.
                continue
            elif _unknown_prediction_limited(guard, candidate.actions):
                # At most one post-verified unknown-prediction action per round.
                # An unknown that is only RTT/loss without an effect model (every
                # calibrated rate prediction passed) may cover several actions:
                # each is judged on the measured echo probe after execution and
                # keeps its own receipt/rollback (catalog.MAX_UNKNOWN_PREDICTION_ACTIONS).
                limited = True
                continue
            # receiver-domain/v1 explicitly lacks measured mutation continuity.
            # Only an explicitly selected observation-only requirement can use
            # the native no-restart admission below. Strict is never relaxed.
            if not observe_only:
                raise PlanningError('continuity_calibration_unavailable')
            protected = evaluation.get('protectedServices', [])
            if (evaluation.get('coverage', {}).get('complete') is not True or not protected
                    or {p.get('demandId') for p in protected} != demand_ids):
                continue  # External/unclassified shared services retain their veto.
            # These exact gaps are closed by native preflight and the existing
            # full-city capacity admission. Every other check retains its veto.
            def native_gap(check):
                key = check.get('id', '')
                return (key in {'native-policy-validation', 'resource-census'}
                    or key.startswith(('resource-delta:', 'resources:'))
                    or key.startswith('protected:') and key[len('protected:'):] in demand_ids
                    or key.startswith('action:') and key.endswith((':capability', ':preservation'))
                    or post_verified and key.startswith('action:') and key.endswith(':continuity')
                    or post_verified and (key.startswith('prediction:') or key == 'prediction-targets')
                        and check.get('result') == 'unknown'
                    or key.startswith('prediction:') and check.get('result') == 'unknown'
                        and check.get('reasonCodes') == [MEASURED_AFTER_REASON])
            checks = guard.get('checks', [])
            if not checks or any(c.get('result') != 'pass' for c in checks if not native_gap(c)):
                continue
            if any(c.get('result') == 'fail' for c in checks):
                continue
            try:
                renew_qos = (binding is not None and effect_snapshot is not None and admission_context is not None
                    and evaluation.get('evaluatorVersion') == 'qos-trial/v1')
                if renew_qos:
                    from backend.onprem.domain.evidence.observations import instant
                    if instant(evaluation['evaluatedAt']).timestamp() > self.validator.clock():
                        continue
                validate_evaluation_evidence(guard['evaluationEvidence'],
                    now=evaluation['evaluatedAt'] if renew_qos else self.validator.clock(),
                    proposal_digest=digest(raw), context_digest=guard['contextDigest'], canonical=canonical,managed_binding=binding)
                if renew_qos:
                    from backend.onprem.intents.application.calibration import NativeCalibrationSourceGuard
                    from backend.onprem.intents.application.execution import invoke
                    from backend.onprem.intents.planning.feasibility import produce_service_evaluation
                    reader=self.validator.measurement_source_guard
                    if type(reader) is not NativeCalibrationSourceGuard:
                        continue
                    ref='proposal:'+proposal_fingerprint(candidate)
                    messages=assessment['messages']
                    objections=[obj for message in messages for obj in message['content']['objections']
                        if not obj['proposalRef'] or obj['proposalRef']==ref]
                    context=dict(admission_context,discussion=dict(messages=messages,proposalRef=ref,
                        unresolvedObjections=objections))
                    if digest(context)!=guard['contextDigest']:
                        continue
                    sources=await invoke(reader.service_effect_sources,candidate,effect_snapshot)
                    now=self.validator.clock()
                    action,=candidate.actions
                    if (len(sources)!=1 or sources[0].get('status')!='trial_supported'
                            or sources[0].get('actionId')!=action.action_id
                            or sources[0].get('targetId')!=action.target_id):
                        continue
                    renewed=produce_service_evaluation(raw,canonical=canonical,context=context,
                        native_snapshot=effect_snapshot,sources=sources,now=now,managed_intent=intent,
                        managed_intent_guard=self.validator.managed_intent_guard)
                    if (renewed['coverage'].get('complete') is not True
                            or renewed['protectedServices']!=evaluation['protectedServices']):
                        continue
                    validate_evaluation_evidence(renewed,now=self.validator.clock(),proposal_digest=digest(raw),
                        context_digest=guard['contextDigest'],canonical=canonical,managed_binding=binding)
                    if admission_receipts is not None:
                        admission_receipts[candidate.plan_id]=renewed
            except (KeyError, TypeError, ValueError, ContractError):
                continue
            if not _authorizable_kind_targets(candidate.actions):
                continue
            eligible.append(candidate)
        if not eligible:
            raise PlanningError(catalog_limits.UNKNOWN_PREDICTION_LIMIT if limited
                                else location_refused if location_refused
                                else unschedulable if unschedulable
                                else 'discussion_service_or_constraints_not_verified')
        if effect_snapshot is not None:
            # The runner has independently rechecked the exact managed scope.
            # Bind native validation to that read without changing candidate actions.
            eligible = [replace(candidate, observation_id=effect_snapshot.observation_id)
                        for candidate in eligible]
            snapshot = effect_snapshot
        return await self.validate_candidates(tuple(eligible), intent, snapshot, membership,
            control_options=control_options)

    async def validate_candidates(self, candidates, intent, snapshot, membership, *, control_options=None):
        candidates = tuple(candidates)
        require_action_capabilities = any(candidate.actions for candidate in candidates)
        valid, failures, feedback = [], [], []
        for candidate in candidates:
            try:
                options = control_options or {}
                allowed = options.get('allowed_actions')
                rebuilding_keys = {k for a in candidate.actions if a.kind == 'reestablish_sessions' for k in a.session_keys}
                qos_keys = {k for a in candidate.actions if a.kind == 'update_qos' for k in a.session_keys}
                if rebuilding_keys & qos_keys:
                    raise PlanningError('qos_requires_post_rebuild_native_session_keys')
                if allowed is not None and any(a.kind not in allowed for a in candidate.actions):
                    raise PlanningError('operation_action_scope_exceeded')
                if options.get('constraints') or any(a.kind in {'place_nf', 'place_application', 'remove_application', 'drain_and_remove'} for a in candidate.actions):
                    from backend.onprem.intents.planning.placement import validate_resource_plan_placement
                    violations = validate_resource_plan_placement(candidate, snapshot.spatial_context,
                        options.get('constraints', {}), self.validator.clock())
                    if violations:
                        raise PlanningError('placement_constraints:' + ','.join(violations))
                with phase('native_validation_seconds'):
                    valid.append(await asyncio.to_thread(self.validator.validate, candidate, intent, snapshot, membership,
                        native_anchor=options.get('_native_operation_anchor'),
                        require_action_capabilities=require_action_capabilities))
            except MeasurementRequired:
                raise
            except PlanningError as error:
                failures.append(str(error))
                feedback.append(rejection_feedback(candidate, error, intent, snapshot, now=self.validator.clock()))
            except Exception as error:
                failures.append(str(error) if str(error).startswith('scenario.ai_') else type(error).__name__)
        self.last_rejections = tuple(failures)
        if not valid:
            error = PlanningError("no_feasible_validated_plan:" + ','.join(sorted(set(failures)))[:350])
            error.validator_feedback = tuple(feedback[:8])
            raise error
        context = self.validator.context(intent, snapshot, membership, frozenset(p.plan_id for p in valid),
            require_action_capabilities=require_action_capabilities)
        return ConstrainedPlanner().select(tuple(valid), context)


def build_resource_planner(*, client, authority, registry, budgets, targets, profiles=(), clock=time.time, measurement_source_guard=None):
    from backend.onprem.agents.model.model_tools import ResponsesToolModel
    from dataclasses import asdict
    policy_view = {"targets": [asdict(t) for t in targets], "budgets": {key: asdict(b) | {"allowed_actions": sorted(b.allowed_actions)} for key, b in budgets.items()}}
    model = ResponsesToolModel(client)
    validator = CapacityPolicyValidator(authority=authority, registry=registry, budgets=budgets, targets=tuple(targets), profiles=profiles, clock=clock,measurement_source_guard=measurement_source_guard)
    return ValidatedResourcePlanner(model, validator, policy_view=policy_view)

from backend.onprem.domain.intents.contracts import compact_json_digest, objective_targets
import hashlib
from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite




def require_hold_attainment(intent, snapshot, membership, *, now):
    from backend.onprem.domain.evidence.observations import evaluate_objective
    if not 0 <= now - snapshot.observed_at <= snapshot.maximum_age_seconds:
        raise ReobserveBeforeWrite('validation_hold_observation_expired')
    keys = {m.session_token for m in membership.members}
    for objective in intent.objectives:
        targets = tuple(sorted(objective_targets(objective, intent.intent_id, tuple(sorted(keys)),
            tuple(m.session_token+':'+m.flow_id for m in membership.members if m.flow_id))))
        if evaluate_objective(objective,snapshot,targets,now).status != 'passed':
            raise ReobserveBeforeWrite('validation_hold_attainment_changed')


def bind_validation_candidates(candidates, intent, before, current, membership, current_members, *, now):
    if current.maximum_age_seconds > before.maximum_age_seconds:
        raise ReobserveBeforeWrite('validation_freshness_policy_changed')
    if (before.traffic_request_id != current.traffic_request_id
            or before.configuration_revision != current.configuration_revision
            or membership != current_members
            or sorted(before.sessions, key=lambda s: s.key.token) != sorted(current.sessions, key=lambda s: s.key.token)):
        raise ReobserveBeforeWrite('validation_session_or_configuration_changed')
    for name in ('target_versions', 'native_target_session_keys', 'spatial_context_ref',
                 'topology_revision', 'demand_revision', 'cohort_digest', 'path_bindings_ref', 'offered_load_ref'):
        if getattr(before, name) != getattr(current, name):
            raise ReobserveBeforeWrite('validation_scope_changed:' + name)
    if not 0 <= now - current.observed_at <= current.maximum_age_seconds:
        raise ReobserveBeforeWrite('validation_observation_expired')
    rebound, lineage = [], []
    for candidate in candidates:
        if (candidate.intent_id != intent.intent_id or candidate.intent_revision != intent.revision
                or candidate.observation_id != before.observation_id):
            raise ReobserveBeforeWrite('validation_proposal_binding_changed')
        if candidate.expires_at is None or candidate.expires_at <= now:
            raise ReobserveBeforeWrite('validation_proposal_expired')
        for name in ('spatial_context_ref', 'topology_revision', 'demand_revision',
                     'cohort_digest', 'path_bindings_ref', 'offered_load_ref'):
            if getattr(before, name) not in ('', None) and getattr(candidate, name) != getattr(before, name):
                raise ReobserveBeforeWrite('validation_proposal_scope_changed:' + name)
        digest = compact_json_digest(candidate.to_dict(), allow_nan=True)
        plan_id = 'validation-' + hashlib.sha256((digest + current.observation_id).encode()).hexdigest()
        rebound.append(replace(candidate, plan_id=plan_id, observation_id=current.observation_id))
        lineage.append(dict(proposal_plan_id=candidate.plan_id, proposal_digest=digest,
            proposal_observation_id=before.observation_id, proposal_observed_at=before.observed_at,
            model_response_id=candidate.model_response_id, validation_plan_id=plan_id,
            validation_observation_id=current.observation_id, validation_observed_at=current.observed_at,
            original_expires_at=candidate.expires_at))
    return tuple(rebound), lineage

from backend.onprem.domain.intents.proposal_schema import SchemaMismatch


class ModelProposalUnavailable(PlanningError):
    """A safe typed failure: the public legacy code stays stable."""
    def __init__(self,evidence):
        super().__init__('model_proposal_unavailable')
        self.safe_evidence=dict(evidence)


class ModelProposalTransportUnavailable(ModelProposalUnavailable):pass


class ModelProposalTimeoutUnavailable(ModelProposalUnavailable):pass


class ModelProposalIncompleteUnavailable(ModelProposalUnavailable):pass


class ModelProposalRefusalUnavailable(ModelProposalUnavailable):pass


class ModelProposalToolUnavailable(ModelProposalUnavailable):pass


class ModelProposalSchemaUnavailable(ModelProposalUnavailable):pass


class ModelProposalValidationUnavailable(ModelProposalUnavailable):pass


def proposal_schema_diagnostic(error, response_id, candidate, index):
    """Only fixed schema names and type labels; never exception messages or values."""
    from dataclasses import MISSING
    import re
    if not isinstance(response_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', response_id):
        return None
    fields = ResourcePlan.__dataclass_fields__
    values = candidate if type(candidate) is dict else {}
    labels = {str: 'str', int: 'int', float: 'float', bool: 'bool', list: 'list',
              dict: 'dict', tuple: 'tuple', type(None): 'null'}
    missing = [name for name, field in fields.items()
               if field.default is MISSING and field.default_factory is MISSING and name not in values]
    kind = type(error).__name__ if type(error) in (ContractError, TypeError, ValueError, AttributeError) else 'Other'
    diagnostic = {'schema': 'cityverse.proposal-schema-diagnostic/v1', 'response_id': response_id,
            'error_code': 'resource_plan_schema_rejected', 'exception_kind': kind,
            'candidate_index': index, 'root_type': labels.get(type(candidate), 'other'),
            'field_types': {name: labels.get(type(values[name]), 'other') for name in fields if name in values},
            'missing_fields': missing}
    path = error.path if type(error) is SchemaMismatch else getattr(error,'safe_evidence',{}).get('field_path')
    if isinstance(path,str) and len(path)<=256 and re.fullmatch(r'root(?:\.(?:field|item)\[[0-9]{1,5}\]){0,16}',path):
        diagnostic['field_path']=path
        diagnostic['failure_reason']=(error.reason if type(error) is SchemaMismatch else
            getattr(error,'safe_evidence',{}).get('schema_failure_reason','wire_schema'))
        match=re.match(r'root\.field\[0\]\.item\[([0-9]+)\]',path)
        if index is None and match and int(match[1])<8:
            diagnostic['candidate_index']=int(match[1])
    return diagnostic


def safe_proposal_schema_diagnostic(error):
    """Revalidate metadata at the public boundary, including hostile exception doubles."""
    import re
    value = getattr(error, 'safe_evidence', {}).get('proposal_schema_diagnostic')
    keys = {'schema', 'response_id', 'error_code', 'exception_kind', 'candidate_index',
            'root_type', 'field_types', 'missing_fields'}
    labels = {'str', 'int', 'float', 'bool', 'list', 'dict', 'tuple', 'null', 'other'}
    fields = set(ResourcePlan.__dataclass_fields__)
    optional={'field_path','failure_reason'}
    if (type(value) is not dict or not keys<=set(value) or set(value)-keys-optional
            or value['schema'] != 'cityverse.proposal-schema-diagnostic/v1'
            or value['error_code'] != 'resource_plan_schema_rejected'
            or type(value['exception_kind']) is not str
            or value['exception_kind'] not in {'ContractError', 'TypeError', 'ValueError', 'AttributeError', 'Other'}
            or not (value['candidate_index'] is None or type(value['candidate_index']) is int and 0 <= value['candidate_index'] < 8)
            or type(value['response_id']) is not str or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', value['response_id'])
            or type(value['root_type']) is not str or value['root_type'] not in labels or type(value['field_types']) is not dict
            or not set(value['field_types']) <= fields
            or any(type(v) is not str or v not in labels for v in value['field_types'].values())
            or type(value['missing_fields']) is not list or len(value['missing_fields']) > len(fields)
            or any(type(v) is not str or v not in fields for v in value['missing_fields'])):
        return None
    if set(value)&optional:
        if (set(value)&optional!=optional or type(value['field_path']) is not str
                or len(value['field_path'])>256
                or not re.fullmatch(r'root(?:\.(?:field|item)\[[0-9]{1,5}\]){0,16}',value['field_path'])
                or type(value['failure_reason']) is not str
                or value['failure_reason'] not in {'schema_union','type','enum','object_fields','array_size',
                    'numeric_range','string_length','wire_schema'}):
            return None
    return dict(value, field_types=dict(value['field_types']), missing_fields=list(value['missing_fields']))
