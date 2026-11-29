"""Plan service policy against current evidence and bound observation retries."""
from __future__ import annotations
import asyncio
from backend.onprem.domain.intents.contracts import compact_json_digest
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent
import inspect
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.intents.contracts import IntentConflict
from backend.onprem.intents.application.workflow_rules import SharedQoSRuntime, document

class PolicyPlanningWorkflow:
    def __init__(self, *, _assert_traffic_admitted, _attachment_snapshot, _effect_phase_witness, _installation_deadline, _native_operation_anchor, _record, _require_verification_budget, _retain_for_reobserve, _snapshot, _wait_current, _wait_for_evidence, admission, clock, get, membership, observer, planner, planning_retry_attempts, qos_claim_authorizer, registry, repository, scenario_adapter):
        self._assert_traffic_admitted = _assert_traffic_admitted
        self._attachment_snapshot = _attachment_snapshot
        self._effect_phase_witness = _effect_phase_witness
        self._installation_deadline = _installation_deadline
        self._native_operation_anchor = _native_operation_anchor
        self._record = _record
        self._require_verification_budget = _require_verification_budget
        self._retain_for_reobserve = _retain_for_reobserve
        self._snapshot = _snapshot
        self._wait_current = _wait_current
        self._wait_for_evidence = _wait_for_evidence
        self.admission = admission
        self.clock = clock
        self.get = get
        self.membership = membership
        self.observer = observer
        self.planner = planner
        self.planning_retry_attempts = planning_retry_attempts
        self.qos_claim_authorizer = qos_claim_authorizer
        self.registry = registry
        self.repository = repository
        self.scenario_adapter = scenario_adapter

    def _formal_validation_authority(self, operation, *, include_capabilities=True):
        validator = getattr(self.planner, 'validator', None)
        options=operation.get('control_options', {})
        if operation.get('scenario_binding'):
            from backend.onprem.domain.intents.attachment_contracts import attachment_control_options
            options=attachment_control_options(options)
        value = dict(control_options=options)
        if validator is not None:
            value.update(authority=validator.authority, budgets=validator.budgets,
                targets=validator.targets, profiles=validator.profiles)
            adapters=getattr(validator.registry,'_adapters',None)
            if isinstance(adapters,dict):
                # Request-local binding fence, not a native capability cache or
                # an authorization to dispatch any action.
                value['registry_bindings']=sorted((str(k),id(v),id(getattr(v,'provider',None)))
                    for k,v in adapters.items())
            if include_capabilities:
                value['capabilities']=validator.registry.capabilities()
        return document(value)

    @staticmethod
    def _formal_zero_action_hold(context, plan):
        from backend.onprem.domain.intents.resource_plan import ResourcePlan
        candidates=context.get('candidates')
        return (type(plan) is ResourcePlan and not plan.actions and bool(candidates)
            and all(type(p) is ResourcePlan and not p.actions for p in candidates))

    async def _formal_hold_closing_guard(self, context, intent, plan):
        """Cheap exact ownership/grant fence after independently fresh evidence.

        Native attachment and live capabilities must already have been checked
        BEFORE the final acquisition. This port never authorizes a write.
        """
        from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
        if not self._formal_zero_action_hold(context,plan):
            raise ContractError('zero_action_hold_required')
        owner,op_id=context['owner'],context['op_id']
        operation=await invoke(self.repository.operation,op_id,owner)
        latest=await self.get(intent.intent_id,owner)
        current_intent=ServiceIntent.from_dict({k:latest[k] for k in ServiceIntent.__dataclass_fields__ if k in latest})
        authority=dict(context['proposal_authority']);authority.pop('capabilities',None)
        if (current_intent!=intent or not intent.is_active(self.clock())
                or operation.get('scenario_binding')!=context['operation'].get('scenario_binding')
                or operation.get('revision')!=intent.revision
                or authority!=self._formal_validation_authority(operation,include_capabilities=False)):
            raise ReobserveBeforeWrite('validation_hold_authority_changed')
        if (any(operation.get(k) for k in ('receipts','pending_action','pending_release','pending_traffic_start',
                'pending_traffic_release','pending_restoration','pending_qos_removal','qos_removals',
                'pending_session_preparation','prepared_session_admissions'))
                or (operation.get('plan') or {}).get('actions')):
            raise ContractError('validation_hold_pending_native_work')
        binding=operation.get('scenario_binding')
        if binding:
            guard = getattr(self.scenario_adapter, "assert_hold_binding", None)
            if not callable(guard):
                raise ReobserveBeforeWrite("validation_hold_attachment_unavailable")
            await invoke(guard, binding, owner, intent.intent_id)

    async def _formal_validation_snapshot(self, context, intent, candidates=None, *, phase='precheck'):
        """running -> waiting_evidence -> retrying; stop on deadline/authority change.

        Retry only the native acquisition, preserving the proposal, model budget
        and original lifetime. Validation and native writes remain outside it.
        """
        from backend.onprem.domain.intents.planning_window import (
            PlanningObservationUnavailable,
            ReobserveBeforeWrite,
        )
        expiry = min((p.expires_at for p in candidates), default=intent.valid_until) if candidates is not None else intent.valid_until
        if self.clock() >= expiry:
            raise ReobserveBeforeWrite('validation_proposal_expired')
        deadline = min(expiry, intent.valid_until, self.clock()+getattr(self.observer,'initial_observation_timeout_seconds',120))
        function = getattr(self.observer,'wait_for_current',None)
        if not callable(function):
            # Explicit offline/custom sources use the same bounded acquisition
            # policy without constructing another app or native controller.
            from types import SimpleNamespace
            source = SimpleNamespace(clock=self.clock,initial_observation_timeout_seconds=120,
                snapshot=self.observer.snapshot)
            function = wait_for_current_observation.__get__(source)
        parameters = inspect.signature(function).parameters
        attempts = []
        options = {}
        if 'expected_request_id' in parameters:
            options['expected_request_id'] = context.get('expected_request_id')
        if 'maximum_attempts' in parameters:
            options['maximum_attempts'] = 2
        if 'on_attempt' in parameters:
            options['on_attempt'] = attempts.append
        if phase == 'postcheck':
            if 'observed_after' in parameters:
                options['observed_after'] = context['snapshot'].observed_at
            if 'excluded_observation_id' in parameters:
                options['excluded_observation_id'] = context['snapshot'].observation_id
        try:
            async def acquire():
                value = await self._wait_current(function,intent,deadline,context['op_id'],options)
                if not 0 <= self.clock()-value.observed_at <= value.maximum_age_seconds:
                    raise ContractError('observation_stale')
                return value
            wait_options = {}
            proposal_call = context.get('proposal_calls')
            if (candidates is not None and type(proposal_call) is int
                    and 1 <= proposal_call <= self.planning_retry_attempts):
                # New proposals have distinct original lifetimes. Re-reading
                # the same proposal retains its durable, unrenewable deadline.
                wait_options['deadline_key'] = f'{phase}.proposal.{proposal_call}'
            current = await self._wait_for_evidence(context,acquire,phase=phase,deadline=deadline,**wait_options)
            if not 0 <= self.clock()-current.observed_at <= current.maximum_age_seconds:
                raise ContractError('observation_stale')
            if self.clock() >= expiry:
                raise ReobserveBeforeWrite('validation_proposal_expired')
            return current
        except ContractError as error:
            if type(error) is ContractError and str(error) in {'observation_stale','initial_observation_deadline_exceeded','evidence_wait_deadline_exceeded'}:
                if self.clock() >= expiry:
                    raise ReobserveBeforeWrite('validation_proposal_expired') from None
                raise PlanningObservationUnavailable('current_validation_observation_unavailable') from None
            raise
        finally:
            history = context.setdefault('validation_acquisitions',[])
            history.extend(dict(row,phase=phase) for row in attempts)
            await self._record(context['op_id'],validation_acquisitions=history,
                validation_acquisition_deadline=deadline)

    async def _formal_precheck_retry(self, context, error):
        """A bounded pre-dispatch continuation; no cleanup or policy mutation."""
        from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite, retryable
        from backend.onprem.domain.intents.planning_window import PlanningError
        from backend.onprem.domain.intents.proposal_policy import revisable_feedback
        feedback=revisable_feedback(error)
        hold_changed = isinstance(error, PlanningError) and 'hold_without_verified_attainment' in str(error)
        if (context.get('candidates') is None
                or not isinstance(error, ReobserveBeforeWrite) and not retryable(error) and not hold_changed and not feedback
                or context.get('native_dispatch_started') or context.get('receipts')
                or context.get('leased') or context.get('prepared_sessions') or context.get('uncertain')):
            return False
        durable = await invoke(self.repository.operation, context['op_id'], context['owner'])
        if any(durable.get(key) for key in ('receipts','pending_action','pending_release',
                'pending_traffic_start','pending_traffic_release','pending_restoration','pending_qos_removal',
                'qos_removals','pending_session_preparation','prepared_session_admissions')):
            return False
        latest = await self.get(context['intent'].intent_id, context['owner'])
        if latest['revision'] != context['intent'].revision or not context['intent'].is_active(self.clock()):
            return False
        retries = max(context.get('precheck_retries', 0),durable.get('precheck_retries',0))
        calls=max(context.get('proposal_calls',0),durable.get('proposal_calls',0))
        context.update(precheck_retries=retries,proposal_calls=calls)
        if retries >= self.planning_retry_attempts - 1 or calls >= self.planning_retry_attempts:
            await self._record(context['op_id'], status='blocked', stage='waiting_observation',
                operationProgress={'status':'waiting_evidence','phase':'waiting_observation',
                    'waitingFor':'validation_inputs_require_replan','retryAfterSeconds':None},
                replan_required=True, error={'code':'validation_inputs_require_replan',
                    'category':'current_validation_evidence_unavailable'},
                effect_invalidated=True, configuration_validity='unverified',
                retained_valid_configuration=False, precheck_retries=retries, receipts=[])
            context['precheck_waiting'] = True
            return True
        await self._attachment_snapshot(context['op_id'], context['owner'])
        current = await self._formal_validation_snapshot(context,context['intent'],phase='replan')
        if context.get('expected_request_id') and current.traffic_request_id != context['expected_request_id']:
            raise IntentConflict('Traffic request changed during validation retry')
        members = self.membership.resolve(context['intent'], current.sessions)
        if members.rejected or not members.members:
            raise ReobserveBeforeWrite('validation_retry_membership_unavailable')
        context.update(snapshot=current, membership=members, members=document(members),
            precheck_retries=retries+1, plan=None)
        if feedback:
            context['validator_feedback']=feedback
        context.pop('candidates', None)
        context.pop('error', None)
        await self._record(context['op_id'], stage='reobserving', before=current.to_dict(),
            membership=document(members), precheck_retries=retries+1,
            validator_feedback=document(context.get('validator_feedback',())))
        return True

    async def _formal_refresh_planner_input(self, context, intent, reason):
        """Fresh source acquisition has a budget separate from model requests."""
        from backend.onprem.domain.intents.planning_window import (
            PlanningObservationUnavailable,
            ReobserveBeforeWrite,
        )
        if context.get('native_dispatch_started') or context.get('receipts') or context.get('uncertain'):
            raise ReobserveBeforeWrite('planner_refresh_after_dispatch_forbidden')
        durable = await invoke(self.repository.operation,context['op_id'],context['owner'])
        if any(durable.get(key) for key in ('receipts','pending_action','pending_release',
                'pending_traffic_start','pending_traffic_release','pending_restoration','pending_qos_removal',
                'qos_removals','pending_session_preparation','prepared_session_admissions')):
            raise ReobserveBeforeWrite('planner_refresh_pending_native_work')
        count = context.get('planner_input_refreshes',0)
        if count >= 2:
            raise PlanningObservationUnavailable('planner_input_observation_unavailable')
        context['planner_input_refreshes'] = count+1
        await self._attachment_snapshot(context['op_id'],context['owner'])
        latest = await self.get(intent.intent_id,context['owner'])
        if latest['revision'] != intent.revision or not intent.is_active(self.clock()):
            raise ReobserveBeforeWrite('planner_refresh_intent_changed')
        current = await self._formal_validation_snapshot(context,intent,phase='planner')
        if context.get('expected_request_id') and current.traffic_request_id != context['expected_request_id']:
            raise IntentConflict('Traffic request changed before planning')
        membership = self.membership.resolve(intent,current.sessions)
        if membership.rejected or not membership.members:
            raise ReobserveBeforeWrite('planner_refresh_membership_unavailable')
        context.update(snapshot=current,membership=membership,members=document(membership))
        await self._record(context['op_id'],stage='planning',before=current.to_dict(),
            membership=document(membership),planner_input_refreshes=count+1,
            planner_input_refresh_reason=reason)
        return current,membership,document(membership)

    async def _formal_precheck(self, context):
        # A failed acquisition must not label a prior attempt's cached object
        # as this attempt's rejected native evidence.
        context['validation_current_observation'] = None
        a = context.get('a')
        action = context.get('action')
        current = context.get('current')
        current_members = context.get('current_members')
        expected_request_id = context.get('expected_request_id')
        intent = context.get('intent')
        intent_id = context.get('intent_id')
        latest = context.get('latest')
        leased = context.get('leased')
        m = context.get('m')
        membership = context.get('membership')
        native = context.get('native')
        observation_scopes = context.get('observation_scopes')
        observation_shared = context.get('observation_shared')
        op_id = context.get('op_id')
        owner = context.get('owner')
        plan = context.get('plan')
        prepared = context.get('prepared')
        probe = context.get('probe')
        qos_actions = context.get('qos_actions')
        qos_scopes = context.get('qos_scopes')
        scopes = context.get('scopes')
        shared = context.get('shared')
        snapshot = context.get('snapshot')
        try:
            await self._attachment_snapshot(op_id,owner)
            if context.get('operation',{}).get('scenario_binding'):
                from backend.onprem.domain.intents.attachment_contracts import attachment_control_options
                context['operation']=dict(context['operation'],control_options=attachment_control_options(
                    context['operation'].get('control_options')))
            if context.get("candidates") is not None:
                from backend.onprem.intents.planning.proposals import bind_validation_candidates
                from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
                latest = await self.get(intent_id, owner)
                if latest['revision'] != intent.revision or not intent.is_active(self.clock()):
                    raise ReobserveBeforeWrite('validation_intent_changed')
                if context.get('proposal_authority') != await invoke(self._formal_validation_authority,context['operation']):
                    raise ReobserveBeforeWrite('validation_authority_changed')
                current = await self._formal_validation_snapshot(context,intent,context['candidates'])
                context['validation_current_observation'] = current
                current_members = self.membership.resolve(intent, current.sessions)
                bound_candidates, lineage = bind_validation_candidates(context['candidates'], intent,
                    snapshot, current, membership, current_members, now=self.clock())
                # Preserve original candidates and clocks. Journal a separate
                # validation derivation BEFORE the trusted policy validator.
                context['validation_lineage'] = lineage
                context['proposal_snapshot'] = snapshot
                await self._record(op_id, validation_lineage=lineage,
                    validation_before=current.to_dict())
                snapshot, membership = current, current_members
                context.update(snapshot=snapshot, membership=membership, members=document(membership))
                native_anchor = await self._native_operation_anchor(op_id, owner,
                    tuple(a for p in bound_candidates for a in p.actions))
                options = dict(context['operation'].get('control_options', {}))
                if native_anchor is not None:
                    options['_native_operation_anchor'] = native_anchor
                plan = await invoke(self.planner.validate_candidates, bound_candidates, intent, snapshot, membership,
                                    control_options=options)
                from backend.onprem.intents.planning.proposals import ValidatedResourcePlanner
                from backend.onprem.intents.planning.capacity_policy_validator import CapacityPolicyValidator
                policy_validator_approved=(type(self.planner) is ValidatedResourcePlanner and
                                           type(self.planner.validator) is CapacityPolicyValidator)
            elif plan is not None:
                await self._native_operation_anchor(op_id, owner, plan.actions)
            rebuilding = {k for a in plan.actions if a.kind == 'reestablish_sessions' for k in a.session_keys}
            if context.get('operation',{}).get('scenario_binding'):
                from backend.onprem.domain.intents.attachment_contracts import TRAFFIC_LIFECYCLE_ACTIONS
                if any(a.kind in TRAFFIC_LIFECYCLE_ACTIONS for a in plan.actions):
                    raise ContractError('scenario_traffic_lifecycle_action_forbidden')
            changing_qos = {k for a in plan.actions if a.kind == 'update_qos' for k in a.session_keys}
            if rebuilding & changing_qos:
                raise ContractError('qos_requires_post_rebuild_native_session_keys')
            await self._assert_traffic_admitted(op_id,owner)
            if plan.intent_id != intent_id or plan.intent_revision != intent.revision or plan.observation_id != snapshot.observation_id:
                raise IntentConflict('Plan provenance does not match current intent and observation')
            await self._record(op_id,stage='validating',plan=document(plan))
            if plan.expires_at <= self.clock():
                from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
                raise ReobserveBeforeWrite('plan_expired_before_apply')
            from backend.onprem.runtime.scenarios.engine import NativeDeadline
            context['plan_execution_deadline']=NativeDeadline.at(min(intent.valid_until,plan.expires_at),clock=self.clock)
            context['plan_installation_deadline']=NativeDeadline.at(self._installation_deadline(intent,plan),clock=self.clock)
            self._require_verification_budget(intent,plan)
            if self.registry is None and plan.actions:
                raise ContractError('actuators_not_configured')
            jit_hold = self._formal_zero_action_hold(context,plan)
            current = snapshot if jit_hold else await self._snapshot(intent)
            context['validation_current_observation'] = current
            if expected_request_id and current.traffic_request_id != expected_request_id:
                raise IntentConflict('Traffic request changed before apply')
            current_members = self.membership.resolve(intent,current.sessions)
            if current.configuration_revision != snapshot.configuration_revision or current_members != membership:
                from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
                raise ReobserveBeforeWrite('session_membership_or_configuration_changed_before_apply')
            for name in ('spatial_context_ref', 'topology_revision', 'demand_revision',
                         'cohort_digest', 'path_bindings_ref', 'offered_load_ref'):
                expected = getattr(snapshot, name, None)
                if expected not in ('', None) and expected != getattr(current, name, None):
                    from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
                    raise ReobserveBeforeWrite('scope_changed_before_apply:' + name)
            if self.admission:
                await invoke(self.admission)
            await self._assert_traffic_admitted(op_id,owner)
            latest = await self.get(intent_id,owner)
            if latest['revision'] != intent.revision:
                from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
                raise ReobserveBeforeWrite('intent_revision_changed_before_apply')
            scopes = [f'intent:{intent_id}']+[f'resource:{a.target_id}' for a in plan.actions]
            scopes += [f'session:{m.session_token}' for m in membership.members]
            # Capacity reservations serialize different NF targets sharing a node/pool.
            for action in plan.actions:
                if action.kind in {'add_upf','place_nf','place_application'} and action.parameters.get('node_id'):
                    scopes.append('capacity:node:'+action.parameters['node_id'])
                elif action.kind == 'provision_node' and action.parameters.get('pool_id'):
                    scopes.append('capacity:pool:'+action.parameters['pool_id'])
                elif action.kind == 'resize_nf':
                    from backend.onprem.domain.intents.action_contracts import ActionRequest
                    probe = ActionRequest(action.kind,action.target_id,intent_id,op_id,action.expected_version,action.parameters,action.session_keys)
                    native = await invoke(self.registry.get(action.kind).provider.inspect,probe)
                    if not native.get('node'):
                        raise ContractError('resize_capacity_node_unknown')
                    scopes.append('capacity:node:'+native['node'])
            # Only explicit validated native-rate actions enter shared QoS ownership.
            qos_actions = tuple(a for a in plan.actions if a.kind == 'update_qos' and ('rates_kbps' in a.parameters or 'rates_by_session' in a.parameters))
            shared = prepared = None
            qos_scopes = []
            if qos_actions:
                shared = SharedQoSRuntime(self.repository,self.registry,self.qos_claim_authorizer)
                prepared = await invoke(shared.prepare,intent,qos_actions,snapshot=current)
                qos_scopes = shared.scopes(prepared)
                scopes += qos_scopes
            observation_shared=None
            observation_scopes=[]
            if not plan.actions:
                from backend.onprem.intents.application.policy import shared_observation
                observation_shared=await invoke(shared_observation,self,intent,snapshot,membership)
                observation_scopes=observation_shared['scopes']
                scopes+=observation_scopes
            if jit_hold:
                from backend.onprem.intents.planning.proposals import require_hold_attainment
                await self._formal_hold_closing_guard(context,intent,plan)
                require_hold_attainment(intent,snapshot,membership,now=self.clock())
            await invoke(self.repository.acquire,op_id,scopes,intent_id=intent_id,shared_scopes=qos_scopes+observation_scopes)
            leased = True
            if observation_shared and observation_scopes:
                observation_shared=await invoke(shared_observation,self,intent,snapshot,membership)
            if shared:
                prepared = await invoke(shared.prepare,intent,qos_actions,snapshot=current)
            if locals().get('policy_validator_approved') is True:
                def canonical_sha(value):
                    return compact_json_digest(document(value))
                durable=await invoke(self.repository.operation,op_id,owner)
                contract_binding=durable.get('scenario_binding')
                approval=dict(schema='cityverse.validated-execution/v1',validator='capacity-policy/v1',
                    operation_id=op_id,intent_id=intent_id,intent_revision=intent.revision,
                    plan_id=plan.plan_id,plan_sha256=canonical_sha(plan),observation_id=plan.observation_id,
                    expires_at=plan.expires_at,actions_sha256={a.action_id:canonical_sha(a) for a in plan.actions},
                    contract_binding=contract_binding,
                    generation=contract_binding.get('generation') if isinstance(contract_binding,dict) else None)
                if durable.get('validated_execution') not in (None,approval):
                    raise ContractError('validated_execution_approval_changed')
                await self._record(op_id,validated_execution=approval)
                persisted_approval=await invoke(self.repository.operation,op_id,owner)
                if persisted_approval.get('validated_execution')!=approval:
                    raise ContractError('validated_execution_approval_not_persisted')
        finally:
            values = locals().copy()
            context.update({k: v for k, v in values.items() if k not in {"self", "context", "values"}})


async def wait_for_current_observation(observer, intent, deadline, *, expected_request_id=None, maximum_attempts=None, on_attempt=None, observed_after=None, excluded_observation_id=None):
    """Read through public snapshot/clock/initial_observation_timeout_seconds ports; retain the original deadline and bounded retry policy."""
    if maximum_attempts is not None and (type(maximum_attempts) is not int or not 1 <= maximum_attempts <= 2):
        raise ContractError('invalid_current_observation_attempt_limit')
    transient = {'no_active_city_observation', 'current_receiver_measurements_missing', 'receiver_session_missing', 'current_application_receiver_measurements_missing', 'observation_stale'}
    deadline = min(deadline, intent.valid_until, observer.clock() + observer.initial_observation_timeout_seconds)
    attempts = 0
    while observer.clock() < deadline and (maximum_attempts is None or attempts < maximum_attempts):
        from backend.onprem.intents.application.execution import invoke
        attempts += 1
        started = observer.clock()
        try:
            from backend.onprem.intents.observations.native_collection import collection_deadline
            with collection_deadline(deadline):
                value = await invoke(observer.snapshot, intent)
            fresh = 0 <= observer.clock() - value.observed_at <= value.maximum_age_seconds and (not value.sessions or bool(value.fresh_metrics(observer.clock())))
            newer = (observed_after is None or value.observed_at > observed_after) and (excluded_observation_id is None or value.observation_id != excluded_observation_id)
            if on_attempt is not None:
                on_attempt(dict(attempt=attempts, started_at=started, finished_at=observer.clock(), observation_id=value.observation_id, observed_at=value.observed_at, maximum_age_seconds=value.maximum_age_seconds, fresh=fresh, newer=newer))
            if observer.clock() < deadline and (not expected_request_id or value.traffic_request_id == expected_request_id) and fresh and newer:
                return value
        except ContractError as error:
            if str(error) not in transient:
                raise
            if on_attempt is not None:
                on_attempt(dict(attempt=attempts, started_at=started, finished_at=observer.clock(), unavailable_code=str(error)))
        if maximum_attempts is not None and attempts >= maximum_attempts:
            break
        await asyncio.sleep(min(1, max(0, deadline - observer.clock())))
    raise ContractError('initial_observation_deadline_exceeded')

async def wait_for_evidence(service, context, reader, *, phase, deadline, deadline_key=None):
    """State machine: running -> waiting_evidence -> retrying -> running.

    Only an unavailable read may take the retry edge. Cancellation, changed
    authority, invalid schemas and the original deadline take the failure edge.
    The caller supplies a READ ONLY reader: no model turns, apply, compensation,
    receipts or lessons are replayed here. Persisted deadlines survive retries.
    """
    from backend.onprem.intents.application.execution import invoke
    from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
    from backend.onprem.core.errors import ContractError
    from backend.onprem.domain.intents.planning_window import PlanningObservationUnavailable

    operation_id, owner, intent = context['op_id'], context['owner'], context['intent']
    durable = await invoke(service.repository.operation, operation_id, owner)
    deadlines = dict(durable.get('evidence_wait_deadlines') or {})
    key = phase if deadline_key is None else deadline_key
    fixed = min(deadline, intent.valid_until, deadlines.get(key, deadline))
    deadlines[key] = fixed
    await service._record(operation_id, evidence_wait_deadlines=deadlines)
    budget = NativeDeadline.at(fixed, clock=service.clock)
    attempts = 0

    async def progress(status, waiting=None, retry=None):
        await service._record(operation_id, operationProgress={
            'status': status, 'phase': phase, 'waitingFor': waiting,
            'retryAfterSeconds': retry})

    async def require_current():
        event = service.abort_events.get(operation_id)
        if event is not None and event.is_set():
            raise ContractError('traffic_admission_failed')
        latest = await service.get(intent.intent_id, owner)
        if event is not None and event.is_set():
            raise ContractError('traffic_admission_failed')
        if latest['revision'] != intent.revision or latest.get('status') == 'expired':
            raise ContractError('intent_changed_during_evidence_wait')
        if budget.remaining() <= 0:
            await progress('failed')
            raise ContractError('evidence_wait_deadline_exceeded')
        return event

    while True:
        event = await require_current()
        await progress('retrying' if attempts else 'running')
        try:
            with deadline_scope(budget):
                result = await reader()
            # A port may return successfully after its own timeout/cancellation.
            # Closing evidence must still belong to this live original operation.
            await require_current()
            await progress('running')
            return result
        except Exception as error:
            temporary = (isinstance(error, PlanningObservationUnavailable)
                or type(error) is ContractError and str(error) in {
                    'observation_stale', 'initial_observation_deadline_exceeded',
                    'effect_evaluation_windows_missing'})
            if not temporary:
                raise
            if budget.remaining() <= 0:
                await progress('failed')
                raise ContractError('evidence_wait_deadline_exceeded') from None
            attempts += 1
            delay = min(max(.001, service.readback_poll_seconds), budget.remaining())
            await progress('waiting_evidence', 'current_native_evidence_pending', delay)
            if event is None:
                await asyncio.sleep(delay)
            else:
                try:
                    await asyncio.wait_for(event.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
