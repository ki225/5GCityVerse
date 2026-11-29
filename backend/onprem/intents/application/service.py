"""Coordinate intent execution and its operation-level audit spans."""
from backend.onprem.intents.interfaces.traffic import ScenarioTrafficPort, ScenarioAttachmentPort
from backend.onprem.core.errors import ApplicationError
from backend.onprem.intents.application.workflow_rules import document
import json
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent


"""Durable shared QoS ownership; claims commit after effect verification."""
"""Asynchronous intent application service with durable action receipts."""
import asyncio
import inspect
import time
from backend.onprem.domain.intents.contracts import PolicyAuthority
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.intents.scope import MembershipResolver
from backend.onprem.domain.intents.contracts import IntentConflict
from backend.onprem.intents.application.intent_submission import _IntentSubmissionMixin
from backend.onprem.intents.application.intent_submission import _IntentAdmissionMonitorMixin


class IntentService(
    _IntentSubmissionMixin,
    _IntentAdmissionMonitorMixin,
):
    def __init__(self, repository, *, authority=None, observer=None, planner=None,
                 registry=None, city_intents=None, evaluator=None, admission=None, qos_claim_authorizer=None, traffic_starter=None,
                 pre_traffic_admission=None, requires_pre_traffic_admission=False, admission_coordinator=None,
                 readback_poll_seconds=1, cleanup_timeout_seconds=60, traffic_releaser=None,
                 traffic_start_readback=None,traffic_drainer=None,
                 planning_retry_attempts=3, population_coordinator=None, preparation_recovery_reader=None,
                  deferred_admission_materializer=None,scenario_adapter: ScenarioAttachmentPort | None = None,
                  post_installation_reserve_seconds=30,clock=time.time, audit_sink_factory=None,
                  traffic_port: ScenarioTrafficPort | None = None):
        self.audit_sink_factory = audit_sink_factory
        if traffic_port is not None:
            if not all(callable(getattr(traffic_port, name, None)) for name in ("start", "readback", "release", "drain")):
                raise ContractError("intent_traffic_ports_incomplete")
            traffic_starter, traffic_start_readback = traffic_port.start, traffic_port.readback
            traffic_releaser, traffic_drainer = traffic_port.release, traffic_port.drain
        self.repository = repository
        self.authority = authority or PolicyAuthority(frozenset(),frozenset(),frozenset())
        self.observer, self.planner, self.registry = observer, planner, registry
        self.city_intents = city_intents
        self.evaluator, self.admission, self.clock = evaluator, admission, clock
        self.membership = MembershipResolver()
        self.tasks = {}
        self.closed = False
        self.monitor_task = None
        self.stop = asyncio.Event()
        validator = getattr(planner,'validator',None)
        self.qos_claim_authorizer = qos_claim_authorizer or getattr(validator,'qos_claim',None)
        self.monitor_cursor = ''
        self.abort_events = {}
        self.admission_events = {}
        self.traffic_starter = traffic_starter
        self.traffic_releaser = traffic_releaser
        self.traffic_start_readback = traffic_start_readback
        self.traffic_drainer = traffic_drainer
        self.pre_traffic_admission = pre_traffic_admission
        self.requires_pre_traffic_admission = requires_pre_traffic_admission
        self.admission_coordinator = admission_coordinator
        self.population_coordinator = population_coordinator
        self.preparation_recovery_reader=preparation_recovery_reader
        self.deferred_admission_materializer=deferred_admission_materializer
        self.scenario_adapter=scenario_adapter
        if type(planning_retry_attempts) is not int or not 1<=planning_retry_attempts<=5:
            raise ContractError('planning_retry_attempts_must_be_1_to_5')
        self.planning_retry_attempts=planning_retry_attempts
        from backend.onprem.domain.intents.contracts import finite
        self.readback_poll_seconds=finite(readback_poll_seconds,'readback poll interval',.001)
        self.cleanup_timeout_seconds=finite(cleanup_timeout_seconds,'cleanup timeout',.001)
        self.post_installation_reserve=finite(post_installation_reserve_seconds,'post-installation reserve',30)
        if self.post_installation_reserve>60:raise ContractError('post-installation reserve exceeds bounded lifetime')

        from backend.onprem.intents.application.policy_planning import PolicyPlanningWorkflow
        self.policy_planning = PolicyPlanningWorkflow(
            _assert_traffic_admitted=lambda *args, **kwargs: self._assert_traffic_admitted(*args, **kwargs),
            _attachment_snapshot=lambda *args, **kwargs: self._attachment_snapshot(*args, **kwargs),
            _effect_phase_witness=lambda *args, **kwargs: self._effect_phase_witness(*args, **kwargs),
            _installation_deadline=lambda *args, **kwargs: self._installation_deadline(*args, **kwargs),
            _native_operation_anchor=lambda *args, **kwargs: self._native_operation_anchor(*args, **kwargs),
            _record=lambda *args, **kwargs: self._record(*args, **kwargs),
            _require_verification_budget=lambda *args, **kwargs: self._require_verification_budget(*args, **kwargs),
            _retain_for_reobserve=lambda *args, **kwargs: self._retain_for_reobserve(*args, **kwargs),
            _snapshot=lambda *args, **kwargs: self._snapshot(*args, **kwargs),
            _wait_current=lambda *args, **kwargs: self._wait_current(*args, **kwargs),
            _wait_for_evidence=lambda *args, **kwargs: self._wait_for_evidence(*args, **kwargs),
            admission=self.admission,
            clock=self.clock,
            get=lambda *args, **kwargs: self.get(*args, **kwargs),
            membership=self.membership,
            observer=self.observer,
            planner=self.planner,
            planning_retry_attempts=self.planning_retry_attempts,
            qos_claim_authorizer=self.qos_claim_authorizer,
            registry=self.registry,
            repository=self.repository,
            scenario_adapter=self.scenario_adapter,
        )
        self._formal_validation_authority = self.policy_planning._formal_validation_authority
        self._formal_zero_action_hold = self.policy_planning._formal_zero_action_hold
        self._formal_hold_closing_guard = self.policy_planning._formal_hold_closing_guard
        self._formal_validation_snapshot = self.policy_planning._formal_validation_snapshot
        self._formal_precheck_retry = self.policy_planning._formal_precheck_retry
        self._formal_refresh_planner_input = self.policy_planning._formal_refresh_planner_input
        self._formal_precheck = self.policy_planning._formal_precheck
        from backend.onprem.intents.application.formal_evaluation import FormalEvaluationWorkflow
        self.formal_evaluation = FormalEvaluationWorkflow(
            transition_adapter=getattr(self.scenario_adapter, 'transition_adapter', None),
            _apply_attached=lambda *args, **kwargs: self._apply_attached(*args, **kwargs),
            _assert_traffic_admitted=lambda *args, **kwargs: self._assert_traffic_admitted(*args, **kwargs),
            _attachment_snapshot=lambda *args, **kwargs: self._attachment_snapshot(*args, **kwargs),
            _await_installation=lambda *args, **kwargs: self._await_installation(*args, **kwargs),
            _cancel_session_admissions=lambda *args, **kwargs: self._cancel_session_admissions(*args, **kwargs),
            _cleanup_bootstrap=lambda *args, **kwargs: self._cleanup_bootstrap(*args, **kwargs),
            _cleanup_failed_plan=lambda *args, **kwargs: self._cleanup_failed_plan(*args, **kwargs),
            _formal_hold_closing_guard=lambda *args, **kwargs: self._formal_hold_closing_guard(*args, **kwargs),
            _formal_validation_authority=lambda *args, **kwargs: self._formal_validation_authority(*args, **kwargs),
            _formal_validation_snapshot=lambda *args, **kwargs: self._formal_validation_snapshot(*args, **kwargs),
            _formal_zero_action_hold=lambda *args, **kwargs: self._formal_zero_action_hold(*args, **kwargs),
            _installation_deadline=lambda *args, **kwargs: self._installation_deadline(*args, **kwargs),
            _materialize_bound_cohort=lambda *args, **kwargs: self._materialize_bound_cohort(*args, **kwargs),
            _materialize_deferred_admission=lambda *args, **kwargs: self._materialize_deferred_admission(*args, **kwargs),
            _materialize_native_parameters=lambda *args, **kwargs: self._materialize_native_parameters(*args, **kwargs),
            _record=lambda *args, **kwargs: self._record(*args, **kwargs),
            _require_verification_budget=lambda *args, **kwargs: self._require_verification_budget(*args, **kwargs),
            _restore_batch=lambda *args, **kwargs: self._restore_batch(*args, **kwargs),
            _retain_for_reobserve=lambda *args, **kwargs: self._retain_for_reobserve(*args, **kwargs),
            _snapshot=lambda *args, **kwargs: self._snapshot(*args, **kwargs),
            _wait_for_evidence=lambda *args, **kwargs: self._wait_for_evidence(*args, **kwargs),
            cleanup_timeout_seconds=self.cleanup_timeout_seconds,
            clock=self.clock,
            evaluator=self.evaluator,
            get=lambda *args, **kwargs: self.get(*args, **kwargs),
            membership=self.membership,
            observer=self.observer,
            pre_traffic_admission=self.pre_traffic_admission,
            registry=self.registry,
            repository=self.repository,
        )
        self._formal_failure = self.formal_evaluation._formal_failure
        self._formal_restore_check = self.formal_evaluation._formal_restore_check
        self._effect_phase_witness = self.formal_evaluation._effect_phase_witness
        self._formal_execute = self.formal_evaluation._formal_execute
        self._formal_execute_impl = self.formal_evaluation._formal_execute_impl
        self._formal_postcheck = self.formal_evaluation._formal_postcheck
        self._formal_postcheck_impl = self.formal_evaluation._formal_postcheck_impl
        from backend.onprem.intents.application.release_recovery import ReleaseRecoveryWorkflow
        self.release_recovery = ReleaseRecoveryWorkflow(
            _cancel_session_admissions=lambda *args, **kwargs: self._cancel_session_admissions(*args, **kwargs),
            _cleanup_bootstrap=lambda *args, **kwargs: self._cleanup_bootstrap(*args, **kwargs),
            _record=lambda *args, **kwargs: self._record(*args, **kwargs),
            _schedule=lambda *args, **kwargs: self._schedule(*args, **kwargs),
            admission_coordinator=self.admission_coordinator,
            cleanup_timeout_seconds=self.cleanup_timeout_seconds,
            clock=self.clock,
            population_coordinator=self.population_coordinator,
            pre_traffic_admission=self.pre_traffic_admission,
            qos_claim_authorizer=self.qos_claim_authorizer,
            readback_poll_seconds=self.readback_poll_seconds,
            registry=self.registry,
            repository=self.repository,
            traffic_drainer=self.traffic_drainer,
            traffic_releaser=self.traffic_releaser,
        )
        self._cleanup_failed_plan = self.release_recovery._cleanup_failed_plan
        self._coalesce_upf_restoration = self.release_recovery._coalesce_upf_restoration
        self._close_population_admissions = self.release_recovery._close_population_admissions
        self._drain_owned_traffic = self.release_recovery._drain_owned_traffic
        self._continue_release = self.release_recovery._continue_release
        self._release = self.release_recovery._release
        self._release_impl = self.release_recovery._release_impl
        self._resume_blocked_release = self.release_recovery._resume_blocked_release
        self._restore_batch = self.release_recovery._restore_batch
        self._finish_restored_traffic = self.release_recovery._finish_restored_traffic

    async def start(self):
        self.event_loop = asyncio.get_running_loop()
        await invoke(self.repository.initialize)
        if self.city_intents is not None:
            await invoke(self.city_intents.repository.initialize)
        self.closed = False
        self.stop = asyncio.Event()
        operator_port=getattr(self,'operator_local_port',None)
        if operator_port is not None:
            await operator_port.start()
        for owner, operation in await invoke(self.repository.pending):
            self._schedule(operation,owner,recover=operation['status']=='running')
        self.monitor_task = asyncio.create_task(self._monitor())

    async def close(self):
        self.closed = True
        operator_port=getattr(self,'operator_local_port',None)
        if operator_port is not None:
            await operator_port.close()
        self.stop.set()
        if self.monitor_task:
            await self.monitor_task
        # Keep the application process fence until external thread-backed work returns.
        if self.tasks:
            await asyncio.gather(*tuple(self.tasks.values()),return_exceptions=True)

    def _schedule(self, operation, owner, *, recover=False):
        if operation.get('kind') == 'manual_resize_measurement':
            # Only the explicit local operator entry may reconcile this ID.
            # A process restart must never turn an experiment into AI dispatch.
            return
        if operation.get('scenario_iteration'):
            # City failures/restarts require same-decision manual reconciliation.
            # The generic intent scheduler must never replay or replan them.
            return
        if operation.get('purpose') == 'city_infrastructure':
            if operation.get('activation_mode') != 'adoption':
                return
            service = getattr(self, 'infrastructure_service', None)
            if service is not None and operation['operation_id'] not in self.tasks:
                task = asyncio.create_task(service.recover(operation, owner))
                self.tasks[operation['operation_id']] = task
                task.add_done_callback(lambda _: self.tasks.pop(operation['operation_id'], None))
            return
        if operation.get('kind') == 'placement':
            # Placement has a separate typed dispatch/readback path. Re-submit its
            # idempotency key to recover; never route it through intent admission.
            return
        operation_id = operation['operation_id']
        if operation_id in self.tasks or operation['status'] not in {'queued','running'}:
            return
        handler=self._run_population if operation.get('kind')=='population_change' else self._run
        task = asyncio.create_task(handler(operation,owner,recover=recover))
        self.tasks[operation_id] = task
        self.abort_events[operation_id] = asyncio.Event()
        self.admission_events[operation_id] = asyncio.Event()
        def finished(_task):
            self.tasks.pop(operation_id,None)
            self.abort_events.pop(operation_id,None)
            self.admission_events.pop(operation_id,None)
        task.add_done_callback(finished)

    async def change_population(self,intent_id,body,owner,idempotency_key,expected_revision,*,route_constraint=None,parent_authority=None,replacement_constraint=None):
        """Only private typed lifecycle authority may alter the owned cohort."""
        if parent_authority is None:
            raise ApplicationError(409, 'intent.scenario_demand_frozen',
                                   'Public population changes are not allowed during a scenario')
        from backend.onprem.intents.application.population_workflow import queue_population
        return await queue_population(self,intent_id,body,owner,idempotency_key,expected_revision,route_constraint=route_constraint,parent_authority=parent_authority,replacement_constraint=replacement_constraint)

    async def run_scenario_iterations(self, *, scenario_run_id, principal_id, intent_id=None,
                                      snapshot_revision=None, manual_request=None):
        runner = getattr(self, 'scenario_iteration_runner', None)
        if runner is None:
            return dict(status='blocked',scenarioRunId=scenario_run_id,
                        reason='scenario.ai_iteration_runner_not_configured',userActionEligible=False)
        return await runner.run(scenario_run_id=scenario_run_id,principal_id=principal_id,
            intent_id=intent_id,snapshot_revision=snapshot_revision,manual_request=manual_request)

    async def _run_population(self,operation,owner,*,recover=False):
        from backend.onprem.intents.application.population_workflow import run_population
        await run_population(self,operation,owner,recover=recover)

    async def recover_failed_preparation(self,operation_id,owner):
        """Trusted local proof port; deliberately has no HTTP route."""
        return await recover_failed_preparation(self,operation_id,owner)

    async def recover_baseline_preparation(self,intent_id,operation_id,owner,revision):
        return await recover(self,intent_id,operation_id,owner,revision)

    async def _record(self, operation_id, **kwargs):
        await invoke(self.repository.update_operation,operation_id,**kwargs)

    async def _retain_for_reobserve(self,intent,owner,operation_id,snapshot,members,reason):
        current=await invoke(self.repository.get,intent.intent_id,owner)
        same_authority=current['revision']==intent.revision and current.get('status')!='expired'
        await self._record(operation_id,status='stale',
            stage='waiting_observation' if same_authority else 'superseded',
            replan_required=same_authority,replan_observation_id=snapshot.observation_id,
            retained_valid_configuration=True,error={'code':reason})
        if same_authority:
            # Repository UPDATE also fences the revision transactionally; a
            # concurrent PATCH/release after this read cannot be overwritten.
            await invoke(self.repository.update_intent,intent.intent_id,intent.revision,'active',membership=members)

    async def _run(self, operation, owner, *, recover=False):
        with bind(self.audit_sink_factory(operation['operation_id']) if self.audit_sink_factory else None):
            return await self._run_impl(operation, owner, recover=recover)

    async def _run_impl(self, operation, owner, *, recover=False):
        # Retired public drafts/canonical operations cannot resume the old planner.
        # Typed commissioning and release retain their separate safety workflow.
        # Preserve uncertainty when a historical operation already has effects.
        raw = await invoke(self.repository.get, operation['intent_id'], owner)
        if 'text' in raw or operation.get('kind') == 'reconcile':
            uncertain = bool(operation.get('receipts') or operation.get('pending_action')
                             or operation.get('pending_restoration')
                             or operation.get('pending_session_preparation')
                             or operation.get('pending_traffic_start') or operation.get('traffic_started')
                             or operation.get('status') == 'recovery_required')
            state = 'recovery_required' if uncertain else 'needs_definition'
            await self._record(operation['operation_id'], status=state, stage=state,
                               error={'code': 'legacy_text_intent_retired' if 'text' in raw
                                      else 'legacy_canonical_intent_retired'},
                               attentionRequired=True)
            return
        if operation.get('scenario_binding') and operation.get('kind') != 'release':
            raise ApplicationError(503, 'startup_executor_not_configured',
                                   'Historical scenario operation cannot resume AI dispatch')
        op_id, intent_id = operation['operation_id'], operation['intent_id']
        expected_request_id = operation.get('expected_traffic_request_id')
        receipts = list(operation.get('receipts',()))
        native_dispatch_started=False
        leased, uncertain = False, False
        prepared_sessions = bound_sessions = None
        try:
            await self._record(op_id,status='running',stage='recovering' if recover else 'observing')
            if (recover and operation.get('traffic_start_mode')=='runtime'
                    and not receipts and not operation.get('pending_action')
                    and (operation.get('pending_traffic_start') or operation.get('traffic_started'))):
                if self.traffic_start_readback is None:
                    uncertain=True
                    await self._record(op_id,status='recovery_required',stage='recovery_required',
                                       error={'code':'intent_traffic_start_readback_not_configured'})
                    return
                raw=await self.get(intent_id,owner)
                intent=ServiceIntent.from_dict({k:v for k,v in raw.items() if k in ServiceIntent.__dataclass_fields__})
                receipt=await invoke(self.traffic_start_readback,intent,owner,op_id,expected_request_id)
                if not isinstance(receipt,dict) or not receipt.get('service_intent_traffic_lease'):
                    raise ContractError('intent_traffic_start_recovery_unconfirmed')
                await self.confirm_traffic_admission(op_id,owner,receipt)
                await self._record(op_id,traffic_started=True,pending_traffic_start=False,traffic_start_recovered=True)
                operation=await invoke(self.repository.operation,op_id,owner)
                if operation.get('prepared_session_admissions'):
                    from backend.onprem.runtime.policy.pending_admission import PreparedSessionAdmissions
                    prepared_sessions=PreparedSessionAdmissions.from_dict(operation['prepared_session_admissions'])
                recover=False
            if recover and operation.get('pending_restoration'):
                restoration=operation['pending_restoration']
                restored=await self._restore_batch(op_id,owner,resume=restoration)
                if restoration.get('phase')=='failure_shared_qos':
                    raw=await self.get(intent_id,owner)
                    intent=ServiceIntent.from_dict({k:v for k,v in raw.items() if k in ServiceIntent.__dataclass_fields__})
                    await self._record(op_id,failed_shared_qos_restored=True,pending_restoration=None)
                    await self._cleanup_failed_plan(intent,owner,op_id,operation['failure_receipts'])
                    return
                if restoration['release']:
                    raw=await self.get(intent_id,owner)
                    intent=ServiceIntent.from_dict({k:v for k,v in raw.items() if k in ServiceIntent.__dataclass_fields__})
                    if restoration.get('phase') in {'policy','infrastructure'}:
                        if restoration['phase']=='policy':
                            await self._record(op_id,policy_released=list(operation.get('policy_release_prefix',()))+restored)
                        else:
                            await self._record(op_id,infrastructure_restoration_complete=True,infrastructure_released=restored)
                        await self._continue_release(intent,owner,op_id,operation.get('deferred_restoration_receipts',()))
                        return
                    await invoke(self.repository.release_policy,intent_id)
                    await self._finish_restored_traffic(intent,owner,op_id)
                state='expired' if restoration['release'] else 'degraded'
                await self._record(op_id,status='completed' if restoration['release'] else state,stage='completed' if restoration['release'] else state,pending_release=None,pending_restoration=None)
                await invoke(self.repository.update_intent,intent_id,operation['revision'],state)
                await invoke(self.repository.release_leases,op_id)
                return
            if (recover and operation['kind']=='release' and operation.get('policy_restoration_complete')
                    and operation.get('release_phase') in {'policy_restored','draining_traffic','restoring_infrastructure'}):
                raw=await self.get(intent_id,owner)
                intent=ServiceIntent.from_dict({k:v for k,v in raw.items() if k in ServiceIntent.__dataclass_fields__})
                await self._continue_release(intent,owner,op_id,operation.get('deferred_restoration_receipts',()))
                return
            await self._assert_traffic_admitted(op_id,owner)
            if (recover and operation.get('pending_session_preparation') and not receipts
                    and not operation.get('pending_action') and not operation.get('pending_traffic_start')
                    and not operation.get('traffic_started') and self.pre_traffic_admission
                    and getattr(self.pre_traffic_admission,'has_bootstrap',lambda *_:False)(op_id,owner)):
                # Only the durable original bootstrap state machine can resume;
                # every unknown native dispatch phase is readback-only there.
                recover=False
            if recover:
                # Never replay an uncertain apply. Readback first, preserve ownership.
                from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
                recovery_budget=NativeDeadline.at(self.clock()+self.cleanup_timeout_seconds,clock=self.clock)
                if receipts and self.registry:
                    from backend.onprem.domain.intents.action_contracts import ActionReceipt
                    with deadline_scope(recovery_budget,independent=True):
                        receipts = [dict(document(await invoke(self.registry.readback,ActionReceipt.from_dict(
                            {k:v for k,v in r.items() if k!='action_id'}))),action_id=r.get('action_id')) for r in receipts]
                pending = operation.get('pending_action')
                if pending and self.registry:
                    from backend.onprem.domain.intents.action_contracts import ActionRequest, ActionReceipt
                    receipt = ActionReceipt(ActionRequest.from_dict(pending),'recovery_required',
                        before=operation.get('pending_before',{}),started_at=operation.get('created_at',0))
                    with deadline_scope(recovery_budget,independent=True):
                        receipts.append(document(await invoke(self.registry.readback,receipt)))
                await self._record(op_id,status='recovery_required',stage='recovery_required',receipts=receipts,
                                   error={'code':'external_state_requires_reconciliation'})
                uncertain = True
                return
            raw = await self.get(intent_id,owner)
            if raw.get('status') == 'expired' and operation['kind'] != 'release':
                raise IntentConflict('Released intent requires a new revision')
            if operation.get('scenario_binding') and operation['kind']!='release':
                await self._require_attached_baseline(op_id,owner)
            elif operation.get('city_traffic') and operation['kind']!='release':
                raise ApplicationError(409,'SCENARIO_BASELINE_UNAVAILABLE',
                    'Current native scenario traffic baseline is required before AI work')
            if 'text' in raw:
                raise ContractError('needs_definition:legacy_text_intent_retired')
            intent = ServiceIntent.from_dict({k:v for k,v in raw.items() if k in ServiceIntent.__dataclass_fields__})
            from backend.onprem.domain.intents.scope import canonicalize_city_objectives
            intent=canonicalize_city_objectives(intent,operation.get('city_traffic'),self.authority.allowed_metrics)
            if intent.revision != operation['revision']:
                raise IntentConflict('Intent revision changed')
            if operation['kind']=='release':
                await self._release(intent,owner,op_id)
                return
            issues = intent.definition_issues(self.authority)
            if issues:
                raise ContractError('needs_definition:' + ','.join(issues))
            if not intent.is_active(self.clock()):
                raise ContractError('intent_not_active')
            await self._assert_traffic_admitted(op_id,owner)
            if operation.get('traffic_start_mode') == 'runtime' and not operation.get('traffic_started'):
                if self.traffic_starter is None:
                    raise ContractError('city_traffic_starter_not_configured')
                prepared_sessions=await self._prepare_session_admissions(intent,operation,owner)
                if await invoke(self.repository.current_intent_traffic,intent_id,owner):
                    raise ContractError('intent_traffic_already_active')
                await self._record(op_id,stage='starting_traffic',pending_traffic_start=True)
                try:
                    from backend.onprem.intents.application.traffic_diagnostics import run_stage
                    metadata={'intent':intent,'operation_id':op_id,'owner':owner}
                    if prepared_sessions and prepared_sessions.held_ue_allocation:
                        from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
                        metadata['reservation']=await run_stage('reservation_decode',HeldUEAllocation.from_dict,prepared_sessions.held_ue_allocation)
                    validate=getattr(self.pre_traffic_admission,'validate_before_start',None)
                    if validate:
                        await run_stage('reservation_readiness',validate,op_id,owner)
                    traffic_receipt = await invoke(self.traffic_starter,operation['city_traffic'],**metadata)
                except Exception as exc:
                    from backend.onprem.intents.application.traffic_diagnostics import diagnose
                    import logging
                    failure=diagnose(exc)
                    logging.getLogger(__name__).warning('Traffic start blocked diagnostic=%s',json.dumps(failure,sort_keys=True))
                    await self._record(op_id,traffic_admission_failed=True,pending_traffic_start=False,
                        traffic_start_failure=failure)
                    raise ContractError('traffic_admission_failed') from None
                if not isinstance(traffic_receipt,dict) or not traffic_receipt.get('service_intent_traffic_lease'):
                    raise ContractError('intent_traffic_lease_receipt_missing')
                await self.confirm_traffic_admission(op_id,owner,traffic_receipt)
                await self._record(op_id,traffic_started=True,pending_traffic_start=False)
                await self._assert_traffic_admitted(op_id,owner)
            if expected_request_id:
                await self._record(op_id,stage='waiting_traffic_admission')
                await self._await_traffic_admission(op_id,owner,min(intent.valid_until,self.clock()+120))
            if prepared_sessions and prepared_sessions.selection_required:
                await self._record(op_id,stage='waiting_native_session_binding')
                bound_sessions=await self._await_session_bindings(intent,prepared_sessions,op_id,owner)
            wait_for_current = getattr(self.observer,'wait_for_current',None)
            if wait_for_current:
                await self._record(op_id,stage='waiting_observation')
                wait_args = {'expected_request_id':expected_request_id} if 'expected_request_id' in inspect.signature(wait_for_current).parameters else {}
                initial_timeout = getattr(self.observer,'initial_observation_timeout_seconds',120)
                from backend.onprem.domain.intents.contracts import finite
                finite(initial_timeout,'initial observation timeout',.001)
                initial_observation_deadline=min(intent.valid_until,self.clock()+initial_timeout)
                snapshot = await self._wait_current(wait_for_current,intent,initial_observation_deadline,op_id,wait_args)
                if not 0 <= self.clock()-snapshot.observed_at <= snapshot.maximum_age_seconds:
                    raise ContractError('observation_stale')
            else:
                snapshot = await self._snapshot(intent)
            await self._assert_traffic_admitted(op_id,owner)
            if expected_request_id and snapshot.traffic_request_id != expected_request_id:
                raise IntentConflict('Traffic request does not match intent operation')
            membership = self.membership.resolve(intent,snapshot.sessions)
            members = document(membership)
            await invoke(self.repository.update_intent,intent_id,intent.revision,'active',membership=members)
            if bound_sessions and not set(bound_sessions.session_keys)<={m.session_token for m in membership.members}:
                raise ContractError('native_bound_sessions_missing_from_current_service_membership')
            if membership.rejected:
                raise ContractError('unresolved_members:' + ','.join(sorted({reason for _,reason in membership.rejected})))
            await self._record(op_id,stage='planning',before=snapshot.to_dict(),membership=members)
            if not membership.members:
                owned_claims,_ = await invoke(self.repository.qos_state,intent_id=intent_id)
                if owned_claims:
                    await self._release(intent,owner,op_id,purpose='membership_withdrawal')
                    await invoke(self.repository.update_intent,intent_id,intent.revision,'active',membership=members)
                    return
                await self._record(op_id,status='completed',stage='waiting_members',
                    membership=members,before=snapshot.to_dict(),waiting_members=True)
                await invoke(self.repository.update_intent,intent_id,intent.revision,'active',membership=members)
                return
            raise ContractError('legacy_ai_planning_retired:use_city_discussion')
        except Exception as error:
            failure_context = locals().copy()
            failure_context['error'] = error
            await self._formal_failure(failure_context)
            uncertain = failure_context.get('uncertain', uncertain)
        finally:
            try:
                if leased and not uncertain:
                    bridge=getattr(getattr(self.pre_traffic_admission,'planner',None),'bootstrap',None)
                    if bridge and bridge.current(op_id,owner):
                        await invoke(bridge.executor.journal.release_transient_leases,op_id,owner)
                    else:
                        await invoke(self.repository.release_leases,op_id)
            finally:
                if operation.get('scenario_binding') and operation['kind']!='release':
                    durable=await invoke(self.repository.operation,op_id,owner)
                    if ((durable.get('status')=='completed' and durable.get('stage')=='completed')
                            or durable.get('status') in {'failed','recovery_required'}):
                        callback=getattr(self.scenario_adapter,'record_formal_outcome',None)
                        if not callable(callback):
                            raise ApplicationError(503,'SCENARIO_ATTACHMENT_NOT_CONFIGURED',
                                'Scenario outcome recorder is unavailable')
                        await invoke(callback,durable['scenario_binding'],owner,op_id,
                            outcome='completed' if durable['status']=='completed' else 'failed',
                            baseline_ref=durable.get('baseline_ref'),
                            operation_reader=self.repository.operation)

from backend.onprem.core.time_codec import TICK_COMMISSION_WINDOW, TICK_WINDOW, age_fresh
from backend.onprem.domain.evidence.batch import SOURCE, require, validate_operation
from backend.onprem.storage.core.connection import open_db
from backend.onprem.storage.core import sql_intent as sql_records
from backend.onprem.storage.core.sql import execute as execute_statement
from backend.onprem.domain.intents.contracts import spaced_json_digest
from dataclasses import dataclass, asdict
from backend.onprem.domain.intents.contracts import finite


from backend.onprem.domain.intents.contracts import compact_json_digest as preparation_recovery_fingerprint


@dataclass(frozen=True)
class PreparationRecoveryProof:
    operation_id:str
    intent_id:str
    owner:str
    intent_revision:int
    request_id:str
    operation_fingerprint:str
    observed_at:float
    current_held_start_operation_id:str
    generation:int
    native_zero_evidence:dict
    evidence_references:tuple[str,...]
    source:str='fixed-reservation-only-no-dispatch/v1'
    dispatch_started:bool=False
    external_effects_absent:bool=True

    def validate(self,operation,owner,current_traffic,now):
        if (self.source!='fixed-reservation-only-no-dispatch/v1'
                or self.dispatch_started is not False or self.external_effects_absent is not True
                or self.owner!=owner or self.operation_id!=operation['operation_id']
                or self.intent_id!=operation['intent_id'] or self.intent_revision!=operation['revision']
                or self.request_id!=operation.get('expected_traffic_request_id')
                or self.operation_fingerprint!=preparation_recovery_fingerprint(operation)
                or type(self.generation) is not int or self.generation<0
                or not isinstance(self.evidence_references,tuple) or not self.evidence_references
                or any(not isinstance(r,str) or not r for r in self.evidence_references)):
            raise ContractError('preparation_recovery_authority_or_no_dispatch_proof_invalid')
        if (operation.get('kind')!='reconcile' or operation.get('status')!='recovery_required'
                or operation.get('pending_session_preparation') is not True
                or any(operation.get(k) for k in ('receipts','pending_action','pending_traffic_start','traffic_started',
                    'traffic_admission_receipt','prepared_session_admissions','pending_restoration'))):
            raise ContractError('preparation_recovery_original_operation_has_external_effects_or_changed')
        if not age_fresh(now-finite(self.observed_at,'preparation readback clock',0), TICK_COMMISSION_WINDOW):
            raise ContractError('preparation_recovery_readback_stale')
        traffic=current_traffic or {}
        lease=traffic.get('receipt',{}).get('service_intent_traffic_lease',{})
        if (not self.current_held_start_operation_id or self.current_held_start_operation_id==self.operation_id
                or traffic.get('start_operation_id')!=self.current_held_start_operation_id
                or lease.get('operation_id')!=self.current_held_start_operation_id
                or lease.get('intent_id')!=self.intent_id or lease.get('owner_id')!=owner
                or lease.get('request_id')!=self.request_id):
            raise ContractError('preparation_recovery_current_held_owner_not_proven')
        evidence=self.native_zero_evidence
        if (not isinstance(evidence,dict) or evidence.get('amf_complete') is not True
                or evidence.get('smf_complete') is not True
                or type(evidence.get('amf_context_count')) is not int or evidence['amf_context_count']!=0
                or type(evidence.get('smf_session_count')) is not int or evidence['smf_session_count']!=0):
            raise ContractError('preparation_recovery_native_global_zero_unproven')
        upfs=evidence.get('upfs')
        if (not isinstance(upfs,list) or len(upfs)!=4
                or {r.get('target_id') for r in upfs if isinstance(r,dict)}!=
                    {'upf-embb','upf-urllc','upf-mmtc','upf-v2x'}):
            raise ContractError('preparation_recovery_all_native_upfs_required')
        for row in upfs:
            if (row.get('complete') is not True or not isinstance(row.get('epoch'),str) or not row['epoch']
                    or any(type(row.get(k)) is not int or row[k]!=0 for k in ('session_count','residual_count'))
                    or not age_fresh(now-finite(row.get('observed_at'),'UPF readback clock',0), TICK_COMMISSION_WINDOW)):
                raise ContractError('preparation_recovery_native_upf_zero_unproven')

    def summary(self):
        return {'source':self.source,'observed_at':self.observed_at,
            'external_effects_absent':True,'dispatch_started':False,
            'proof_sha256':spaced_json_digest(asdict(self))}


async def recover_failed_preparation(service,operation_id,owner):
    from backend.onprem.intents.application.execution import invoke
    reader=getattr(service,'preparation_recovery_reader',None)
    if not callable(reader):raise ContractError('trusted_preparation_recovery_not_configured')
    operation=await invoke(service.repository.operation,operation_id,owner)
    proof=await invoke(reader,operation,owner)
    if type(proof) is not PreparationRecoveryProof:
        raise ContractError('typed_preparation_recovery_proof_required')
    traffic=await invoke(service.repository.current_intent_traffic,operation['intent_id'],owner)
    proof.validate(operation,owner,traffic,service.clock())
    return await invoke(service.repository.recover_failed_preparation,operation_id,owner,
        proof.operation_fingerprint,proof.summary(),expected_traffic_fingerprint=preparation_recovery_fingerprint(traffic))


"""Readback-only recovery of a baseline preparation that never held or dispatched."""
from pathlib import Path
from backend.onprem.domain.intents.contracts import compact_json_digest as fingerprint




def reservation_fence(path):
    """One readonly SQLite snapshot, no GenerationStore constructor or DDL."""
    from backend.onprem.storage.ue.generations import decode_generation
    with open_db(Path(path).resolve(strict=True), mode='ro', timeout=5) as db:
        execute_statement(db, sql_records.Query.RECOVERY_115);execute_statement(db, sql_records.Query.RECOVERY_115_Q)
        row=execute_statement(db, sql_records.Query.RECOVERY_116).fetchone()
        generation=decode_generation(row)
        tables={r[0] for r in execute_statement(db, sql_records.Query.RECOVERY_118)}
        require('ue_held_reservation' in tables,'baseline_recovery_held_inventory_unavailable')
        row=execute_statement(db, sql_records.Query.RECOVERY_120).fetchone()
        held=json.loads(row[0]) if row else None
    require(generation is not None,'baseline_recovery_generation_unavailable')
    return {'generation':generation['generation'],'desired':generation['desired'],
        'allocation':generation['allocation'],'created':generation['created'],'held':held}

def validate_fence(value,operation):
    require(value.get('allocation')==[] and isinstance(value.get('desired'),dict)
        and set(value['desired'])=={'embb','urllc','mmtc','v2x'}
        and all(type(v) is int and v==0 for v in value['desired'].values())
        and type(value.get('generation')) is int
        and type(value.get('created')) in (int,float) and value['created']<=operation['created_at'],
        'baseline_recovery_generation_not_original_empty')
    held=value.get('held')
    if held is not None:
        from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
        held=HeldUEAllocation.from_dict(held)
        require(held.operation_id!=operation['operation_id'] and held.state=='released'
            and held.created_at<=operation['created_at'], 'baseline_recovery_held_or_consumed_outcome_uncertain')

@dataclass(frozen=True)
class BaselineNoHoldRecoveryProof:
    operation_id:str
    intent_id:str
    owner:str
    revision:int
    operation_fingerprint:str
    reservation_fingerprint:str
    generation:int
    observed_at:float
    native_evidence_sha256:str
    source:str=SOURCE

    def validate(self,operation,owner,now):
        validate_operation(operation)
        require(self.source==SOURCE and self.operation_id==operation['operation_id']
            and self.intent_id==operation['intent_id'] and self.owner==owner
            and self.revision==operation['revision']
            and self.operation_fingerprint==fingerprint(operation)
            and age_fresh(now-self.observed_at, TICK_WINDOW),
            'baseline_recovery_proof_scope_or_clock_changed')
        import re
        require(all(isinstance(v,str) and re.fullmatch('[0-9a-f]{64}',v) for v in
            (self.operation_fingerprint,self.reservation_fingerprint,self.native_evidence_sha256))
            and type(self.generation) is int and self.generation>=0,'baseline_recovery_proof_invalid')

    def summary(self):
        return dict(source=self.source,observed_at=self.observed_at,generation=self.generation,
            reservation_fingerprint=self.reservation_fingerprint,native_evidence_sha256=self.native_evidence_sha256,
            proof_sha256=fingerprint(asdict(self)),dispatch_started=False,external_effects_absent=True)

async def recover(service,intent_id,operation_id,owner,revision):
    from backend.onprem.intents.application.admission import BaselineDeviceAdmissionPreparer
    from backend.onprem.intents.application.execution import invoke
    operation=await invoke(service.repository.operation,operation_id,owner)
    require(operation['intent_id']==intent_id and operation['revision']==revision,'baseline_recovery_owner_or_revision_changed')
    if (operation.get('status')=='traffic_admission_failed'
            and (operation.get('baseline_preparation_recovery_proof') or {}).get('source')==SOURCE):
        return operation
    validate_operation(operation)
    preparer=service.pre_traffic_admission
    require(type(preparer) is BaselineDeviceAdmissionPreparer,'baseline_recovery_trusted_preparer_required')
    controller=preparer.controller
    # Existing process/controller ownership remains intact. This lock prevents
    # another local reservation from racing the native read and journal CAS.
    async with controller._lock:
        controller._assert_startup_not_quarantined()
        require(not await invoke(service.repository.current_intent_traffic,intent_id,owner),
                'baseline_recovery_existing_traffic')
        before=await invoke(reservation_fence,controller.store.path)
        validate_fence(before,operation)
        raw=await invoke(controller.adapter.observe,before['generation'])
        from backend.onprem.domain.evidence.ue import empty_native_snapshot
        now=service.clock()
        require(empty_native_snapshot(raw,before['generation'],now)
            and all(raw.get('sources',{}).get(k,{}).get('available') is True
                for k in ('ue','amf','smf','upf')),'baseline_recovery_fresh_global_native_zero_unproven')
        after=await invoke(reservation_fence,controller.store.path)
        require(before==after,'baseline_recovery_reservation_fence_changed')
        validate_fence(after,operation)
        proof=BaselineNoHoldRecoveryProof(operation_id,intent_id,owner,revision,fingerprint(operation),
            fingerprint(after),before['generation'],now,fingerprint(raw))
        proof.validate(operation,owner,service.clock())
        return await invoke(service.repository.recover_baseline_no_hold,operation_id,owner,
            proof.operation_fingerprint,proof.summary())

from contextlib import contextmanager
from contextvars import ContextVar

_audit = ContextVar('intent_execution_audit', default=None)


@contextmanager
def bind(sink):
    token = _audit.set(sink)
    try:
        yield
    finally:
        _audit.reset(token)


@contextmanager
def span(kind, role, phase, tool=None):
    audit = _audit.get()
    started, clock = time.time(), time.monotonic()
    metadata = dict(kind=kind, role=role, phase=phase, tool=tool, started_at=started)
    if audit:
        audit(**metadata, status='started')
    try:
        yield
    except BaseException as error:
        if audit:
            audit(**metadata, status='cancelled' if type(error).__name__ == 'CancelledError' else 'failed',
                  ended_at=time.time(), duration_ms=round((time.monotonic()-clock)*1000, 3))
        raise
    else:
        if audit:
            audit(**metadata, status='completed', ended_at=time.time(),
                  duration_ms=round((time.monotonic()-clock)*1000, 3))
