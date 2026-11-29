"""Build Intent services and native controller dependencies from pinned server configuration."""

from backend.onprem.core.time_codec import clamp_max_age
from copy import deepcopy
from datetime import datetime, timezone
from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX
from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.iteration import _need, initial_receipt
import json
import os
from pathlib import Path
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import (
    _receiver_samples,
    continuity_demand_ids,
    probe_demand_ids,
)
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import refusal_reason, safe_error_code
from backend.onprem.orchestration.managed_rounds.managed_round_lifecycle import _ManagedPolicyMixin
from backend.onprem.orchestration.managed_rounds.managed_round_lifecycle import _ManagedRoundLifecycleMixin
from backend.onprem.orchestration.managed_rounds.managed_plan_execution import _ManagedPlanExecutionMixin
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import _ManagedDecisionInputsMixin
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import _DiscussionRetryMixin
from backend.onprem.orchestration.managed_rounds.managed_plan_execution import _ManagedEffectVerificationMixin


class ScenarioIterationRunner(
    _ManagedPolicyMixin,
    _ManagedRoundLifecycleMixin,
    _ManagedPlanExecutionMixin,
    _ManagedDecisionInputsMixin,
    _DiscussionRetryMixin,
    _ManagedEffectVerificationMixin,
):
    """Production city loop over the commissioned planner, registry and evaluator.

    SQLite owns dispatch and recovery. There is no automatic replay, generated
    policy, resource algorithm, traffic lifetime, or compensation in this loop.
    """

    def __init__(self, service, context, policy):
        self.service, self.context, self.policy = service, context, deepcopy(policy)

    @property
    def authority(self):
        return self.context.round_ledger.authority

    def _current_managed_intent(self, intent, *, proposal_canonical=None):
        current = self.authority.read()
        return self.authority.read_native_intent_binding(current.get('roundId'),
            current.get('principalId'), intent=intent, proposal_canonical=proposal_canonical)

    async def _capture(self, run_id, owner=None, *, startup_policy_digest=None, decision_round_id=None,
                       discussion_intent=None, reserved_intent=None, next_round_intent=None):
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.storage.city.topology import TopologyHistory
        deadline = self._monotonic()+self.policy['observationTimeoutSeconds']
        startup = None
        workload_rows = None
        current_workload_metrics = None
        decision_observation = None
        if startup_policy_digest is not None:
            from backend.onprem.domain.city.observations import Response
            from backend.onprem.domain.city.startup_summary import StartupSummary
            city = self.context.bootstrap_commission.city
            current, producer = self.authority.iteration_context(run_id, owner)
            receipt = producer['startupReceipt']
            definition = await invoke(self.context.city_scenario_repository.read_city_definition, run_id,
                config_revision=receipt['configRevision'], scenario_revision=receipt['scenarioRevision'])
            frozen_canonical = await invoke(self._frozen_decision_intent, city, run_id, owner,
                receipt['scenarioRevision'], producer)
            control = current.get('controlReceipt') or initial_receipt(run_id)
            decision_control = dict(control, phase='ready-for-decision', blockReason=None)
            results = []

            def summarize(snapshot, model, frames):
                response = model.read_scenario_startup(city, snapshot.snapshot_revision, run_id)
                _need(type(response) is Response and type(response.data) is StartupSummary,
                      'scenario.ai_pinned_startup_unavailable')
                summary = response.data
                if not summary.ai_adjustment_eligible or not summary.traffic_active_ue_count:
                    import logging
                    logging.getLogger(__name__).warning('managed_workload_not_qualified status=%s issues=%s',
                        summary.status,sorted({(problem.code,problem.reason) for ue in summary.ues
                            for demand in ue.demands for problem in demand.issues})[:12])
                _need(summary.ai_adjustment_eligible is True and summary.traffic_active_ue_count > 0,
                      'scenario.actual_application_workload_required')
                from backend.onprem.intents.observability.metrics import current_workload_metric_snapshot
                rows = [row for row in frames.get('qualified_workload_rows',())
                        if row[4].get('round_id')==run_id]
                _need(bool(rows), 'scenario.actual_application_workload_required')
                _, rates = current_workload_metric_snapshot(snapshot, rows,
                    definition.scenario_revision,datetime.now(timezone.utc),clamp_max_age(self.service.observer.maximum_age))
                results.append((snapshot, response, rates))

            # Build the city model inside the same full native cut used to close
            # the new receiver report. A second full-city observation could
            # outlive the original report's 15-second freshness constraint.
            observer = self.service.observer
            end=self.service.clock()+max(0, deadline-self._monotonic())
            bound_intent = discussion_intent or next_round_intent
            if next_round_intent is not None:
                _need(discussion_intent is None and reserved_intent is None and control['rounds']
                      and control['phase'] == 'ready-for-decision' and not control.get('revertPending'),
                      'scenario.ai_next_round_not_ready')
            if bound_intent is None and reserved_intent is None:
                closed = await observer.refresh_managed_startup_workload(run_id, owner,
                    deadline=end, city_observer=summarize)
            else:
                if reserved_intent is not None:
                    _need(discussion_intent is None and not control['rounds'] and control['phase']=='ready-for-decision',
                        'scenario.ai_native_submission_reconciliation_required')
                    reserved=self.authority.read_reserved_native_intent_binding(run_id,owner,intent=reserved_intent)
                else:
                    self.authority.read_native_intent_binding(run_id,owner,intent=bound_intent)
                closed=await observer._refresh_owned_city_workload(self.context,producer,owner,
                    deadline=end,with_routes=True,city_observer=summarize)
            after, updated = self.authority.iteration_context(run_id, owner)
            _need(after == current and len(results) == 1
                  and updated['sequence'] == producer['sequence']+1
                  and updated['workloadObservations'][:-1] == producer.get('workloadObservations', [])
                  and {k:v for k,v in updated.items() if k not in ('sequence','workloadObservations')} ==
                      {k:v for k,v in producer.items() if k not in ('sequence','workloadObservations')},
                  'scenario.ai_definition_pin_changed')
            producer = updated
            snapshot, response, current_workload_metrics = results[0]
            workload_rows = await invoke(observer._city_workload_rows, producer, closed_windows=closed,
                **({'reserved_intent':reserved_intent} if reserved_intent is not None else
                   {'intent':bound_intent} if bound_intent is not None else {}))
            workload = producer['workloadObservations'][-1]
            until = self._decision_input_until(workload, deadline)
            _need(self.authority.iteration_context(run_id, owner) == (after, updated),
                  'scenario.ai_actual_receiver_window_expired')
            summary = response.data
            event = 'traffic-observed' if control['phase'] == 'awaiting-traffic' else 'decision-input-observation'
            if discussion_intent is None:
                managed_digest = (reserved['bindingDigest'] if reserved_intent is not None
                                  else control['nativeIntentBinding']['bindingDigest'] if next_round_intent is not None
                                  else None)
                # Per-UE receiver samples of this cut: the baseline a round's progress
                # (regression, no-progress) is measured against, from round 1 on.
                decision_observation = dict(scenarioRunId=run_id, source=snapshot.evidence.source,
                    snapshotRevision=snapshot.snapshot_revision, evidenceRef='city-snapshot:'+snapshot.snapshot_revision,
                    observedAt=snapshot.evidence.observed_at.isoformat(), validUntil=until.isoformat() if managed_digest is None else None,
                    kind='application-workload', activeUes=summary.traffic_active_ue_count,
                    policyDigest=startup_policy_digest,
                    managedReceiverSamples=_receiver_samples(producer, workload_rows[1]),
                    **({'managedIntentBindingDigest':managed_digest} if managed_digest is not None else {}))
        else:
            capture = getattr(self.context, 'city_observation_capture', None)
            _need(callable(capture), 'scenario.ai_city_capture_not_configured')
            snapshot, _ = await invoke(capture, deadline=deadline)
        from backend.onprem.intents.observability.metrics import capture_city_metric_sources
        raw = await invoke(self.context.round_ledger.queries.live_snapshot, run_id)
        traffic_execution = getattr(getattr(getattr(self.context, 'round_coordinator', None),
            'resources', None), 'traffic_execution', None)
        capture_probes = getattr(traffic_execution, 'capture_application_probes', None)
        application_probes = None
        probe_demands, timeline_demands = [], []
        if owner is not None and getattr(self.context, 'city_demand_workspace', None) is not None:
            _, producer = self.authority.iteration_context(run_id, owner)
            if producer['requestId'].startswith(CITY_START_REQUEST_PREFIX):
                # This capture is not published until its metrics are complete.
                # Resolve only the immutable scenario pin carried by this cut;
                # querying its new snapshot revision here would read no record.
                from backend.onprem.domain.city.observations import CitySnapshot,ScenarioDefinitionPin
                city=self.context.bootstrap_commission.city
                _need(type(snapshot) is CitySnapshot and snapshot.city_id==city.definition.city_id
                    and snapshot.config_revision==city.config_revision
                    and all(type(pin) is ScenarioDefinitionPin for pin in (snapshot.scenario_definition_pins or ())),
                    'scenario.ai_definition_pin_changed')
                pins=[pin for pin in (snapshot.scenario_definition_pins or ()) if pin.scenario_run_id==run_id]
                _need(len(pins)==1 and pins[0].city_id==snapshot.city_id
                    and pins[0].config_revision==snapshot.config_revision
                    and pins[0].snapshot_revision==snapshot.snapshot_revision
                    and pins[0].scenario_digest==producer['cityScenarioDefinitionDigest'],
                    'scenario.ai_definition_pin_changed')
                source = await invoke(self.context.city_demand_workspace.repository.source,
                    snapshot.city_id, run_id, owner, pins[0].scenario_revision, require_frozen=True)
                from backend.onprem.domain.intents.city_resolution import resolve_city_intent
                canonical = resolve_city_intent(dict(schemaVersion='cityverse.city-demand/v1',
                    requestId=producer['requestId'], cityDefinitionRef=source['cityDefinitionRef'],
                    scenarioDemandRef=source['scenarioDemandRef']), principal=owner, source=source)
                probe_demands = probe_demand_ids(canonical)
                timeline_demands = continuity_demand_ids(canonical)
        if callable(capture_probes) and probe_demands:
            try:
                # From here on every probe of these jobs carries this round's binding.
                binding = self._probe_binding(run_id, owner)
                application_probes = await invoke(capture_probes, raw,
                    deadline=deadline, demand_ids=probe_demands, binding=binding)
                # A continuous sampler may return retained windows from an earlier
                # generation of the same job. Never present those as current RTT.
                binding = self._probe_binding(run_id, owner)
                application_probes = dict(application_probes, rows=[
                    dict(row, status='conflicting', reason='application_probe_binding_changed')
                    if row.get('status') == 'valid' and row.get('probeBinding') != binding else row
                    for row in application_probes.get('rows', ())])
            except Exception:
                application_probes = dict(schemaVersion='cityverse.application-probes/v1',
                    rows=[dict(status='unavailable')])
        if decision_observation is not None:
            if probe_demands and application_probes:
                decision_observation['probeCapturedAt'] = self.service.clock()
                decision_observation['managedProbeSamples'] = self._capture_probe_samples(
                    application_probes, workload_rows, run_id, owner, decision_observation['probeCapturedAt'])
        snapshot = await invoke(capture_city_metric_sources, snapshot=snapshot,
            observer=self.service.observer, raw=raw, now=datetime.now(timezone.utc), application_probes=application_probes,
            packet_timeline_demands=frozenset(timeline_demands),
            workload_rows=workload_rows, **({'current_workload_metrics':current_workload_metrics}
                                          if current_workload_metrics is not None else {}))
        history = TopologyHistory(self.context.settings.round_state_file.with_name('topology-health.sqlite3'))
        if startup_policy_digest is not None:
            # Freeze the model input only once the same native cut includes its
            # bound workload rates, application echo windows and timeline.
            decision_context = await invoke(self._decision_context, city, definition, summary,
                snapshot, decision_round_id, frozen_canonical, decision_control)
            startup = (response, frozen_canonical, decision_context)
        await invoke(history.publish_city_snapshot, snapshot)
        if decision_observation is not None:
            self._event(run_id, owner, event, decision_observation)
        return (snapshot.snapshot_revision, startup, workload_rows, closed) if startup is not None else snapshot.snapshot_revision

    async def run(self, *, scenario_run_id, principal_id, intent_id=None,
                  snapshot_revision=None, manual_request=None):
        from backend.onprem.intents.application.execution import invoke
        run_id, owner = scenario_run_id, principal_id
        try:
            policy_digest = self._policy()
            current, producer = self.authority.iteration_context(run_id,owner)
            if producer['requestId'].startswith(CITY_START_REQUEST_PREFIX) and (intent_id is None
                    or (current.get('controlReceipt') or {}).get('nativeIntentBinding') is not None):
                import asyncio
                # Reuse the service's existing in-process task ownership. DB
                # CAS and the native idempotency key still own crash recovery.
                if run_id in self.service.tasks:
                    return self.authority.read_control(run_id)
                from backend.onprem.operations.deployment.qer_remeasurement import pending_remeasurement
                _need(not pending_remeasurement(self.context,run_id),'scenario.operator_remeasurement_in_progress')
                task=asyncio.current_task()
                self.service.tasks[run_id]=task
                try:
                    return await self._run_managed(run_id,owner,manual_request,expected_intent_id=intent_id)
                finally:
                    if self.service.tasks.get(run_id) is task:
                        self.service.tasks.pop(run_id,None)
            intent = await self._intent(intent_id,owner)
            receipt = current.get('controlReceipt') or initial_receipt(run_id)
            if (receipt['phase'] == 'waiting-user' or receipt.get('abort')
                    or receipt['phase'] in {'proposal-ready', 'decision-paused'} and manual_request is None):
                return receipt
            if receipt['phase'] == 'paused' and manual_request is None:
                return receipt
            revision = (receipt.get('latestObservation') or {}).get('snapshotRevision') or snapshot_revision
            observer = self.service.observer
            typed_native = (callable(getattr(observer,'refresh_city_workload',None))
                and observer.ports.city_scenario_context() is not None
                and observer.ports.intent_observation_source() is None)
            if manual_request is not None or receipt['phase'] == 'awaiting-traffic' and typed_native:
                # Recovery reads current facts, never renews old evidence or
                # replans/recounts the durable decision's original input.
                revision = await self._capture(run_id, owner)
            _,producer,proof = await self._inputs(run_id,owner,revision,
                require_traffic=receipt['phase'] == 'awaiting-traffic')
            if receipt['phase'] == 'awaiting-traffic':
                receipt = self._event(run_id,owner,'traffic-observed',dict(proof,kind='application-workload',
                    activeUes=proof['startupSummary']['trafficActiveUeCount'],policyDigest=policy_digest,
                    intentId=intent.intent_id))
            _need(receipt['trafficEvidence'].get('policyDigest') == policy_digest
                  and receipt['trafficEvidence'].get('intentId') == intent.intent_id,
                  'scenario.ai_iteration_authority_changed')
            if receipt['phase'] in {'applying','deciding'}:
                receipt = self._event(run_id,owner,'failure',dict(reason='scenario.ai_restart_reconciliation_required',
                    evidenceRef='restart:'+receipt['currentRound']))
            if receipt['phase'] in {'proposal-ready', 'decision-paused'}:
                await self._retry_discussion(run_id, owner, intent, receipt, manual_request,
                    proof, policy_digest)
                return self.authority.read_control(run_id)
            if receipt['phase'] == 'paused':
                if manual_request is None:
                    return receipt
                if receipt['rounds'][-1].get('assessment') is not None:
                    await self._retry_discussion(run_id, owner, intent, receipt, manual_request,
                        proof, policy_digest)
                    return self.authority.read_control(run_id)
                await self._retry(run_id,owner,receipt,manual_request)
            while True:
                receipt = self.authority.read_control(run_id)
                phase = receipt['phase']
                if phase in {'waiting-user','paused','aborted','proposal-ready','decision-paused'}:
                    return receipt
                if phase == 'ready-for-decision':
                    _,producer,proof = await self._inputs(run_id,owner,receipt['latestObservation']['snapshotRevision'],
                        require_traffic=False)
                    await self._decide(run_id,owner,intent,producer,proof,policy_digest)
                elif phase == 'decided':
                    raise RoundConflict('scenario.legacy_ai_execution_retired')
                elif phase == 'verifying':
                    await self._verify(run_id,owner,intent,receipt)
                elif phase == 'awaiting-observation':
                    revision = await self._capture(run_id, owner)
                    _,_,proof = await self._inputs(run_id,owner,revision,require_traffic=False)
                    done = self._event(run_id,owner,'post-action-observation',proof)
                    operation = done['rounds'][-1]['decision']['formalOperationId']
                    await self.service._record(operation,status='completed',stage='completed',
                        scenario_control_receipt=done,after_city_snapshot=revision)
                    await invoke(self.service.repository.release_leases,operation)
                else:
                    raise RoundConflict('scenario.ai_unexpected_phase')
        except Exception as error:
            # A failed call is never converted into no-op, completion or replay.
            import logging,traceback
            reason = refusal_reason(error)
            logging.getLogger(__name__).warning('managed_city_iteration_refused type=%s code=%s reason=%s message=%s frames=%s',
                type(error).__name__,safe_error_code(error),reason,__import__('re').sub(r'\d{6,}','#',str(error))[:200],
                [(Path(frame.filename).name,frame.name,frame.lineno)
                    for frame in traceback.extract_tb(error.__traceback__)[-14:]])
            try:
                receipt = self.authority.read_control(run_id)
                if receipt['rounds'] and receipt['phase'] not in {'waiting-user','ready-for-decision','aborted','paused'}:
                    return self._event(run_id,owner,'failure',dict(reason=reason[:256],
                        evidenceRef='failure:'+receipt['currentRound'],errorType=type(error).__name__))
            except Exception:
                pass
            return dict(status='blocked',scenarioRunId=run_id,reason=reason,userActionEligible=False)


def configured_application_controller_config():
    """Read controller settings without clients or journals or manual SHA approval."""
    path = Path(os.environ.get('CITYVERSE_APPLICATION_CONTROLLER_CONFIG_FILE', ''))
    if not path.is_absolute() or path.is_symlink():
        raise ValueError('Absolute application controller config required')
    raw = path.read_bytes()
    if len(raw) > 1048576:
        raise ValueError('Application controller config exceeds size limit')
    config = json.loads(raw)
    if set(config) != {'schema', 'context', 'namespace', 'journal', 'templates', 'slots', 'binding_registry'} or config['schema'] != 'cityverse.application-controller/v1':
        raise ValueError('Application controller configuration schema invalid')
    return config
