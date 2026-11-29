"""Prepare and refresh the decision inputs for a managed discussion round."""
from backend.onprem.core.time_codec import DECISION_INPUT_WINDOW, EVIDENCE_MAX_AGE_SECONDS
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from backend.onprem.domain.scenarios.iteration import _need
from backend.onprem.core.errors import ContractError


@dataclass
class _ManagedDecisionRound:
    """In-memory handoff of one decision's inputs and exact native actions.

    This owns no current observation handle. Native adapters still obtain and
    check their current evidence in the dispatch scope; saved inputs are only
    reconstructed when resuming a round from its durable control receipt.
    """
    decision_round_id: str
    formal_operation_id: str
    observation_revision: str
    snapshot: object
    membership: object
    proposal: object = None
    effect_snapshot: object = None
    baseline_trace: dict | None = None
    prepared: list = field(default_factory=list)
    native_receipts: dict = field(default_factory=dict)
    qos_claim: object = None
    schedule: object = None


def validate_formal_device_runtime(context, config):
    """The production intent entry uses one commissioned FreeRAN native stack."""
    controller = getattr(context, 'ue_controller', None)
    driver = getattr(controller, 'driver', None)
    backend = getattr(driver, 'backend', None)
    if driver is not None and backend != 'free-ran-ue':
        raise ContractError('formal_intent_requires_free_ran_ue_driver')
    profile_data = config.get('ue_device_profile')
    if profile_data is None:
        if config.get('requires_pre_traffic_admission') is True and backend == 'free-ran-ue':
            raise ContractError('formal_free_ran_device_profile_not_configured')
        return
    from backend.onprem.domain.intents.device_contracts import DeviceDriverProfile
    profile = DeviceDriverProfile(**profile_data)
    actual_profile = getattr(driver, 'device_profile', None)
    if (profile.driver != 'free-ran-ue' or backend != 'free-ran-ue'
            or actual_profile != profile or not config.get('ue_device_image')
            or getattr(driver, 'image', None) != config['ue_device_image']
            or config['ue_device_image'].split('@')[-1] != profile.image_digest):
        raise ContractError('formal_free_ran_device_runtime_configuration_mismatch')


def decision_input_valid_until(report_ends, *, now, remaining_seconds):
    """validUntil of a first-round decision input: measurement end plus the publication budget.

    The census, probes and metrics run between the receiver window closing and the write, so the
    budget is the decision-input window, never the 15s evidence window; the observation deadline
    still caps it.
    """
    from datetime import timedelta
    return min(datetime.fromtimestamp(DECISION_INPUT_WINDOW.valid_until(min(report_ends)), timezone.utc),
               now + timedelta(seconds=max(0, remaining_seconds)))


def probe_cutoff(captured_at):
    """Earliest probe window start that still describes this decision input."""
    return captured_at - EVIDENCE_MAX_AGE_SECONDS


def _managed_executor(kind):
    """(prepare, apply) for managed kinds other than update_qos/resize_nf."""
    if kind == 'scale_nf':
        from backend.onprem.orchestration.managed_rounds.nf_capacity_actions import prepare_scale, apply_scale
        return prepare_scale, apply_scale
    if kind in {'add_upf', 'assign_sessions'}:
        from backend.onprem.orchestration.managed_rounds.upf import prepare_upf, apply_upf
        return prepare_upf, apply_upf
    if kind == 'deploy_gnb':
        from backend.onprem.orchestration.managed_rounds.gnb import prepare_gnb, apply_gnb
        return prepare_gnb, apply_gnb
    if kind == 'reattach_ue':
        from backend.onprem.orchestration.managed_rounds.reattach import prepare_reattach, apply_reattach
        return prepare_reattach, apply_reattach
    _need(False, 'scenario.ai_action_scope_not_commissioned')


def _model_selectable(service, kinds):
    """One choke point for what the model can see/pick (schema, prompt, authorization)."""
    from backend.onprem.domain.intents.managed_actions import model_selectable, UPF_ACTIONS_SWITCH
    config = getattr(service, 'resource_configuration', None) or {}
    try:
        reattach = any(c.status == 'configured' for c in service.registry.get('reattach_ue').capabilities())
    except Exception:
        reattach = False
    try:
        gnb = any(c.status == 'configured' for c in service.registry.get('deploy_gnb').capabilities())
    except Exception:
        gnb = False
    enabled = config.get(UPF_ACTIONS_SWITCH) is True
    selectable = set(kinds)
    if enabled and selectable.intersection({'add_upf', 'assign_sessions'}):
        try:
            provider = service.registry.get('add_upf').provider
            capabilities = provider.api.capabilities()
            from backend.onprem.runtime.resources.clients import FixedOriginUpfControlApi
            if isinstance(provider.api, FixedOriginUpfControlApi):
                from backend.onprem.orchestration.managed_rounds.upf import managed_upf_sites
                if not managed_upf_sites(service):
                    selectable.discard('add_upf')
        except Exception:
            capabilities = {}
        if capabilities.get('add_upf') is not True:
            selectable.discard('add_upf')
        # This runner's measured cohort consists of already-established PDU keys.
        # New-session admission is a separate pretraffic operation with reserved identities.
        replacement = False
        if (reattach and config.get('managed_workload_interruption_seconds', 0) and
                any(t.get('action') == 'assign_sessions' and t.get('fixed_parameters') == {'mode':'reestablish'}
                    for t in config.get('targets', ()))):
            from backend.onprem.orchestration.managed_rounds.replacement_admission import ReplacementAdmissionPort
            try:
                replacement = bool(ReplacementAdmissionPort.from_service(service).grants)
            except Exception:
                replacement = False
        if capabilities.get('assign_sessions') is not True or not (capabilities.get('session_migration') is True or replacement):
            selectable.discard('assign_sessions')
    return model_selectable(selectable, deploy_gnb_available=gnb, upf_enabled=enabled, reattach_available=reattach)


def continuity_demand_ids(canonical):
    """Demands under active continuity: only these need the per-packet probe timeline in snapshots."""
    return [row['demandId'] for row in canonical['serviceDemands']
            if (row.get('resolvedContinuityProfile') or {}).get('mode') not in (None, 'observe-only')]


def probe_demand_ids(canonical):
    """Demands needing the application echo probe: an echo-defined target or active continuity."""
    from backend.onprem.domain.intents.quality_targets import ECHO_DEFINITION
    echo = {ECHO_DEFINITION, 'udp-application-echo-forward-closed-cohort-v1'}
    continuity = set(continuity_demand_ids(canonical))
    return [row['demandId'] for row in canonical['serviceDemands']
            if row['demandId'] in continuity
            or any(target.get('measurementDefinitionRef') in echo
                   for target in (row.get('resolvedQualityProfile') or {}).get('targets', ()))]


def _prediction_basis(assessment, plan):
    """Explicit marker: was this plan authorized on an unknown effect prediction?"""
    from backend.onprem.domain.intents.managed_actions import (
        ALLOWED_WITH_UNKNOWN_PREDICTION,
        POST_VERIFIED_KINDS,
    )
    guards = [g for g in assessment.get('guards', []) if g.get('proposalId') == plan.plan_id]
    prediction = guards[0].get('predictedServiceFeasibility') if len(guards) == 1 else None
    from backend.onprem.intents.planning.capacity_policy_validator import _qos_trial_plan
    if _qos_trial_plan(plan.actions):
        return dict(predictionBasis='qos-trial', allowedWithUnknownPrediction=False), []
    if prediction == 'unknown' and not all(a.kind in POST_VERIFIED_KINDS for a in plan.actions):
        from backend.onprem.intents.planning.capacity_policy_validator import _unknown_only_measured_after
        if _unknown_only_measured_after(guards[0]):
            # RTT/loss have no effect model: authorized to run, then judged on the measured echo probe.
            return dict(predictionBasis='unknown-measured-after', allowedWithUnknownPrediction=True), [
                ALLOWED_WITH_UNKNOWN_PREDICTION]
    if prediction == 'unknown':
        return dict(predictionBasis='unknown-post-verified', allowedWithUnknownPrediction=True), [
            ALLOWED_WITH_UNKNOWN_PREDICTION]
    return dict(predictionBasis='calibrated-feasible', allowedWithUnknownPrediction=False), []


def _qos_trial(actions):
    from backend.onprem.intents.planning.capacity_policy_validator import _qos_trial_plan
    return _qos_trial_plan(actions)


def _receiver_samples(producer, rows):
    """Per-UE receiver samples of one closed workload cut (rows: demand, _, report, key, _)."""
    samples = []
    for demand, _, report, key, _ in rows or ():
        received = report['receiverInterval']
        samples.append(dict(roundId=producer['roundId'],requestId=producer['requestId'],
            generation=producer['generation'],demandId=demand.demand_id,serviceId=demand.service_id,
            ueId=demand.ue_id,sessionKey=key.token,nativeJobId=report['nativeJobId'],
            direction=report['direction'],windowMs=report['durationSeconds']*1000,
            received={k:received[k] for k in ('source_start','source_end','bits_per_second')}))
    return samples


def _qos_prior(decision_round):
    """Shared-QoS state of the plan's sessions before this round (the revert target)."""
    _, claim, _ = decision_round.qos_claim
    keys = sorted(claim.get('effective', {}))
    own = claim.get('own_claims', {})
    previous = claim.get('previous', {})
    return {key: dict(claim=deepcopy(own.get(key)), effective=deepcopy(previous.get(key))) for key in keys}


def _check_evidence(plan):
    kinds = {a.kind for a in plan.actions}
    rows = ['receiver-domain/v1:exact-demand-quality', 'continuity:explicit-observe-only']
    if 'resize_nf' in kinds:
        rows += ['native-preflight:in-place-no-restart', 'city-resize-dispatch:positive-delta-hold',
                 'resize-floor:commissioned-manifest-requests']
    if 'scale_nf' in kinds:
        rows += ['native-preflight:stateless-sbi-nf', 'scale:resourceVersion-cas', 'scale:ready-replicas']
    if kinds & {'add_upf', 'assign_sessions'}:
        rows += ['native-upf-controller:expected-version-cas', 'assign-sessions:migration-capability']
    if 'deploy_gnb' in kinds:
        rows += ['gnb-runtime:facility-ready']
    if 'reattach_ue' in kinds:
        rows += ['ue-runtime:reattach_ue_via_gnb']
    return rows

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import age_fresh
from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX
from backend.onprem.domain.scenarios.iteration import _id, initial_receipt
import time


class _ManagedDecisionInputsMixin:
    def _decision_input_until(self, workload, deadline):
        """validUntil of the first-round decision input; refuses a measurement past its publication budget."""
        report_ends = [report[field]['source_end'] for demand in workload['demands']
            for report in demand['workloadReports'] for field in ('receiverInterval', 'senderInterval')]
        until = decision_input_valid_until(report_ends, now=datetime.fromtimestamp(self.service.clock(), timezone.utc),
                                           remaining_seconds=deadline-self._monotonic())
        _need(datetime.fromtimestamp(self.service.clock(), timezone.utc) < until,
              'scenario.ai_actual_receiver_window_expired')
        return until

    def _monotonic(self):
        """The observation deadline's monotonic source; the service may provide its own (tests), else time.monotonic."""
        return getattr(self.service, 'monotonic', time.monotonic)()

    def _receiver_windows_current(self, reports):
        """A paused discussion's retry publishes its new windows as a decision input: same budget as round one."""
        for report in reports:
            for field in ('senderInterval','receiverInterval'):
                _need(age_fresh(self.service.clock()-report[field]['source_end'], DECISION_INPUT_WINDOW),
                      'scenario.ai_actual_receiver_window_expired')

    def _capture_probe_samples(self, application_probes, workload_rows, run_id, owner, captured_at):
        entries = [(d.demand_id, key.token, report['nativeJobId']) for d, _, report, key, _ in workload_rows[1]]
        return list(self._bound_probes(application_probes, entries, self._probe_binding(run_id, owner),
                                       probe_cutoff(captured_at)).values())

    def _probe_binding(self, run_id, owner):
        from backend.onprem.domain.intents.quality_targets import probe_binding
        _, producer = self.authority.iteration_context(run_id, owner)
        return probe_binding(producer['roundId'], producer['requestId'], producer['generation'])

    async def _inputs(self, run_id, owner, revision, *, require_traffic, decision_round_id=None,
                      current_startup=None,discussion_windows=None):
        import msgspec
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.city.observations import Response, CitySnapshot
        from backend.onprem.domain.city.startup_summary import StartupSummary
        from backend.onprem.core.struct_digest import digest
        current, producer = self.authority.iteration_context(run_id, owner)
        city = self.context.bootstrap_commission.city
        query = self.context.city_model_service
        if current_startup is None:
            response = await invoke(query.read_scenario_startup, city, revision, run_id)
        else:
            response, canonical, decision_context = current_startup
        _need(type(response) is Response and type(response.data) is StartupSummary,
              'scenario.ai_pinned_startup_unavailable')
        summary = response.data
        definition = await invoke(self.context.city_scenario_repository.read_city_definition, run_id,
            config_revision=summary.config_revision, scenario_revision=summary.scenario_revision)
        _need(definition is not None and digest(definition) == producer['cityScenarioDefinitionDigest']
              and summary.scenario_run_id == run_id
              and summary.config_revision == city.config_revision and summary.snapshot_revision == revision,
              'scenario.ai_definition_pin_changed')
        validation = await invoke(query.validate_scenario_references, city, msgspec.to_builtins(definition))
        _need(validation.valid and validation.normalized.scenario_digest == summary.scenario_digest,
              'scenario.ai_profile_pin_changed')
        _need(summary.expected_ue_count == len(definition.participants) == len(summary.ues)
              and {u.ue_id for u in summary.ues} == {u.ue_id for u in definition.participants}
              and {d.demand.demand_id for u in summary.ues for d in u.demands}
              == {d.demand_id for d in definition.demands}, 'scenario.ai_population_incomplete')
        if require_traffic:
            _need(summary.ai_adjustment_eligible is True and summary.traffic_active_ue_count > 0,
                  'scenario.actual_application_workload_required')
        snap = await invoke(query.read_snapshot, city.definition.city_id, revision)
        _need(type(snap) is Response and type(snap.data) is CitySnapshot,
              'scenario.ai_city_observation_unavailable')
        ev = snap.data.evidence
        managed_binding=(current.get('controlReceipt') or {}).get('nativeIntentBinding')
        valid_until = ev.valid_until
        if discussion_windows is not None:
            # The read-only retry has not consumed an attempt yet. Its new
            # closed windows are recorded in the producer, while the control
            # receipt still refers to the previous attempt's city observation.
            from backend.onprem.storage.scenario.recovery import paused_discussion
            from backend.onprem.domain.intents.contracts import ServiceIntent
            _need(current_startup is not None and paused_discussion(current)
                  and decision_round_id==current['controlReceipt']['rounds'][-1]['decisionRoundId']
                  and decision_context['identityAndVersion']['snapshotRevision']==revision,
                  'scenario.ai_discussion_observation_changed')
            self.authority.read_native_intent_binding(run_id,owner,intent=ServiceIntent.from_dict(managed_binding['nativeIntent']))
            latest=producer['workloadObservations'][-1]
            expected={r['demandId']:r['workloadReports'][0] for r in latest['demands']}
            _need(bool(expected) and set(expected)==set(discussion_windows) and
                  all(discussion_windows[k][1]==v for k,v in expected.items())
                  and ev.observed_at<=datetime.now(timezone.utc),'scenario.ai_discussion_observation_changed')
            self._receiver_windows_current(expected.values())
        elif current_startup is not None:
            recorded = (current.get('controlReceipt') or {}).get('latestObservation') or {}
            _need(recorded.get('snapshotRevision') == revision
                  and recorded.get('observedAt') == ev.observed_at.isoformat(),
                  'scenario.ai_definition_pin_changed')
            if managed_binding is None:
                valid_until = iso_datetime(recorded['validUntil'], normalize_z=False)
            else:
                control = current.get('controlReceipt') or {}
                next_round = (managed_binding['state']=='bound' and bool(control.get('rounds'))
                              and control.get('phase')=='ready-for-decision')
                _need((managed_binding['state']=='pending' or next_round) and recorded.get('validUntil') is None
                    and recorded.get('managedIntentBindingDigest')==managed_binding['bindingDigest'],
                    'scenario.ai_definition_pin_changed')
        elif managed_binding is not None:
            from backend.onprem.domain.intents.contracts import ServiceIntent
            managed_intent=ServiceIntent.from_dict(managed_binding['nativeIntent'])
            reader=(self.authority.read_reserved_native_intent_binding if managed_binding['state']=='pending'
                else self.authority.read_native_intent_binding)
            reader(run_id,owner,intent=managed_intent)
            _need(ev.observed_at<=datetime.now(timezone.utc),'scenario.ai_city_observation_future')
        else:
            _need(ev.freshness(datetime.now(timezone.utc)) == 'fresh', 'scenario.ai_city_observation_stale')
        # Partial city census is permitted only as explicitly marked input;
        # action validators still demand the complete facts they consume.
        proof = dict(scenarioRunId=run_id, source=ev.source, evidenceRef='city-snapshot:'+revision,
            observedAt=ev.observed_at.isoformat(), validUntil=valid_until.isoformat() if valid_until else None,
            snapshotRevision=revision, completeness=ev.completeness,
            configRevision=summary.config_revision, scenarioRevision=summary.scenario_revision,
            scenarioDigest=summary.scenario_digest, startupSummary=msgspec.to_builtins(summary),
            scenarioDefinition=msgspec.to_builtins(definition))
        if managed_binding is not None:
            proof.update(validUntil=None,managedIntentBindingDigest=managed_binding['bindingDigest'])
        if decision_round_id is not None:
            if current_startup is None:
                canonical = await invoke(self._frozen_decision_intent, city, run_id, owner,
                    definition.scenario_revision, producer)
                control = current.get('controlReceipt') or initial_receipt(run_id)
                decision_context = await invoke(self._decision_context, city, definition, summary,
                    snap.data, decision_round_id, canonical, control)
            if canonical is not None:
                proof['canonicalIntent'] = deepcopy(canonical)
            proof['cityDecisionContext'] = decision_context
        return current, producer, proof

    def _frozen_decision_intent(self, city, run_id, owner, scenario_revision, producer):
        canonical = None
        if producer['requestId'].startswith(CITY_START_REQUEST_PREFIX):
            # Read the exact frozen revision, rather than today's catalog or
            # the successful subset of the native startup population.
            from backend.onprem.domain.intents.city_resolution import resolve_city_intent
            source = self.context.city_demand_workspace.repository.source(
                city.definition.city_id, run_id, owner, scenario_revision, require_frozen=True)
            canonical = resolve_city_intent(dict(schemaVersion='cityverse.city-demand/v1',
                requestId=producer['requestId'], cityDefinitionRef=source['cityDefinitionRef'],
                scenarioDemandRef=source['scenarioDemandRef']), principal=owner, source=source)
        return canonical

    def _decision_context(self, city, definition, summary, snapshot, decision_round_id, canonical, control):
        from backend.onprem.intents.observability.context import assemble_city_decision_context
        prior_rounds = control.get('rounds', [])
        from datetime import timedelta
        from backend.onprem.storage.city.topology import TopologyHistory
        from backend.onprem.intents.observability.assurance import read_city_snapshot_window
        profiles = [row['resolvedContinuityProfile']
            for row in (canonical or {}).get('serviceDemands', ()) if row.get('resolvedContinuityProfile')]
        windows = [profile.get('windowMs', 0) for profile in profiles if profile.get('mode')!='observe-only']
        previous_context = prior_rounds[-1].get('executionContext', {}).get('cityDecisionContext') if prior_rounds else None
        history_start = snapshot.evidence.observed_at-timedelta(milliseconds=max(windows, default=0))
        if previous_context:
            prior = previous_context['identityAndVersion']
            if ((prior['cityId'],prior['configRevision'],prior['scenarioRunId'],prior['scenarioRevision'])
                    == (snapshot.city_id,snapshot.config_revision,definition.scenario_run_id,definition.scenario_revision)):
                history_start = min(history_start, iso_datetime(prior['observedAt']))
        assurance_snapshots = ()
        if windows:
            history = TopologyHistory(self.context.settings.round_state_file.with_name('topology-health.sqlite3'))
            assurance_snapshots = read_city_snapshot_window(history,
                city_id=city.definition.city_id, config_revision=city.config_revision,
                window_start=history_start, window_end=snapshot.evidence.observed_at)
        return assemble_city_decision_context(
            city=city, scenario=definition, startup=summary, snapshot=snapshot,
            decision_round_id=decision_round_id, now=datetime.now(timezone.utc),
            canonical_intent=canonical, assurance_snapshots=assurance_snapshots,
            capacity_profiles=getattr(self.service.observer, 'city_capacity_profiles', ()),
            previous_context=previous_context,
            orchestration_state=dict(phase=control['phase'],
                completedDecisionRounds=len(prior_rounds), remainingDecisionRounds=max(0, 5-len(prior_rounds)),
                noProgressRounds=control.get('noProgressRounds', 0),
                stopReason=control.get('stopReason'), blockReason=control.get('blockReason'),
                previousRounds=[dict(decisionRoundId=r['decisionRoundId'], index=r['index'],
                    decision=deepcopy(r.get('decision')), verification=deepcopy(r.get('verification')),
                    perUeProgress=deepcopy(r.get('progress')),
                    planSchedule=deepcopy((r.get('authorization') or {}).get('schedule')),
                    planResult=deepcopy(r.get('planResult')),revert=deepcopy(r.get('revert')),
                    operationStates={key: row['state'] for key,row in r['operations'].items()}) for r in prior_rounds],
                allowedActions=deepcopy(self.policy['allowedActions'])))

    async def _intent(self, intent_id, owner):
        from backend.onprem.domain.intents.contracts import ServiceIntent
        _need(_id(intent_id), 'scenario.ai_intent_required')
        row = await self.service.get(intent_id, owner)
        intent = ServiceIntent.from_dict({k: row[k] for k in ServiceIntent.__dataclass_fields__ if k in row})
        if intent.validity_mode=='scenario-managed':
            self._current_managed_intent(intent)
        else:
            _need(intent.is_active(self.service.clock()), 'scenario.ai_intent_expired')
        return intent

    @staticmethod
    def _iteration_snapshot(snapshot, proof):
        from dataclasses import replace
        from backend.onprem.domain.intents.contracts import compact_json_digest
        # Both documents are stored verbatim in this same decision's
        # executionContext. Bind those copies without duplicating a city inside
        # the independently size-limited native observation.
        scoped=deepcopy(proof)
        for field in ('cityDecisionContext','canonicalIntent'):
            if field in scoped:
                scoped[field]={'$ref':'#/'+field,'digest':compact_json_digest(scoped[field])}
        return replace(snapshot,spatial_context=dict(snapshot.spatial_context,scenarioIterationInput=scoped))

    async def _native_input(self, intent, producer, proof):
        snapshot = await self.service._snapshot(intent)
        _need(snapshot.traffic_request_id == producer['requestId'], 'scenario.ai_native_traffic_scope_changed')
        membership = self.service.membership.resolve(intent, snapshot.sessions)
        _need(bool(membership.members) and not membership.rejected, 'scenario.ai_native_membership_unavailable')
        # Supply the entire original population, including unknown/unmet demand,
        # as observation DATA. Never shrink the intent to just successful UEs.
        return self._iteration_snapshot(snapshot,proof), membership

from backend.onprem.core.errors import RoundConflict


_SAFE_CODE=__import__('re').compile(r'[a-z][a-z0-9_.\-]{2,95}')


def safe_error_code(error):
    """Closed-shape reason code of our own typed errors; never free text or secrets.

    Only ContractError/RoundConflict carry machine codes as their message;
    anything else (or a message that is not a bare lowercase code) is 'unclassified'.
    """
    from backend.onprem.core.errors import ContractError
    from backend.onprem.core.errors import RoundConflict
    if isinstance(error,(ContractError,RoundConflict)) and len(error.args)==1:
        text=error.args[0]
        if type(text) is str and _SAFE_CODE.fullmatch(text):
            return text
    return 'unclassified'


def refusal_reason(error):
    """Reason for a refused managed iteration: our own typed codes, else the generic one."""
    if isinstance(error,RoundConflict):
        return str(error)
    code=safe_error_code(error)
    if code!='unclassified':
        return code
    for attribute in ('code','reason_code','reason'):
        value=getattr(error,attribute,None)
        if type(value) is str and _SAFE_CODE.fullmatch(value):
            return value
    return 'scenario.ai_execution_or_evidence_unavailable'

from backend.onprem.domain.scenarios.iteration import _instant


class _DiscussionRetryMixin:
    async def _decide(self, run_id, owner, intent, producer, proof, policy_digest):
        from uuid import uuid4
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.intents.contracts import compact_json_digest
        refresh = getattr(self.service.observer,'refresh_city_workload',None)
        if (callable(refresh) and self.service.observer.ports.city_scenario_context() is not None
                and self.service.observer.ports.intent_observation_source() is None):
            await refresh(intent,deadline=min(intent.valid_until,
                self.service.clock()+self.policy['observationTimeoutSeconds']))
            revision = await self._capture(run_id, owner)
            _,producer,proof = await self._inputs(run_id,owner,revision,require_traffic=False)
            self._event(run_id,owner,'decision-input-observation',proof)
        decision_id = str(uuid4())
        _, producer, proof = await self._inputs(run_id, owner, proof['snapshotRevision'],
            require_traffic=False, decision_round_id=decision_id)
        if producer['requestId'].startswith(CITY_START_REQUEST_PREFIX):
            proof['cityDecisionContext']['orchestrationState']['discussionAttempt'] = dict(
                index=1, attemptId=decision_id + ':1')
        snapshot, membership = await self._native_input(intent, producer, proof)
        receipt = self._event(run_id, owner, 'begin-decision', dict(decisionRoundId=decision_id,
            inputSnapshotRevision=proof['snapshotRevision'], executionContext=dict(intent=intent.to_dict(),
                nativeInput=snapshot.to_dict(), policyDigest=policy_digest,
                cityDecisionContext=proof['cityDecisionContext'],
                **({'canonicalIntent': proof['canonicalIntent']} if 'canonicalIntent' in proof else {}))))
        options = {'allowed_actions':self.policy['allowedActions']}
        metadata = dict(scenario_iteration=dict(scenarioRunId=run_id, decisionRoundId=decision_id,
            index=receipt['rounds'][-1]['index'], policyDigest=policy_digest),
            control_options=options, expected_traffic_request_id=producer['requestId'], traffic_admission_state='accepted')
        operation = await invoke(self.service.repository.submit, intent.to_dict(), owner, decision_id,
            compact_json_digest(metadata), metadata=metadata)
        op_id = operation['operation_id']
        await self.service._record(op_id, status='running', stage='planning', before=snapshot.to_dict())
        _need(producer['requestId'].startswith(CITY_START_REQUEST_PREFIX) and 'canonicalIntent' in proof,
              'scenario.legacy_ai_planning_retired')
        # All online AI decisions use the shared city demand discussion boundary.
        await self._deliberate(run_id, owner, intent, snapshot, membership,
            proof, decision_id, op_id, options)

    async def _deliberate(self, run_id, owner, intent, snapshot, membership, proof,
                          decision_id, op_id, options, *, decision_round=None):
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.agents.discussion.coordinator import DiscussionCoordinator
        from backend.onprem.intents.planning.discussion_contracts import (
            DiscussionResult, RoundBinding)
        canonical = deepcopy(proof['canonicalIntent'])
        canonical['nativeIntentRef'] = dict(id=intent.intent_id, revision=intent.revision)
        canonical['nativeObservationId'] = snapshot.observation_id
        managed_kwargs=(dict(managed_intent=intent,managed_intent_guard=self._current_managed_intent)
            if intent.validity_mode=='scenario-managed' else {})
        try:
            profile = self._discussion_budget()
        except RoundConflict:
            result = DiscussionResult(binding=RoundBinding.from_context(canonical,
                proof['cityDecisionContext'], round_id=decision_id,
                profile_version='city-discussion-budget/invalid', now=self.service.clock(),**managed_kwargs).to_dict(),
                reason_codes=['decision_profile_invalid'])
            profile = None
        else:
            result = None
        prior_response_ids = set()
        saved_control = self.authority.read_control(run_id)
        for saved_round in saved_control.get('rounds', []):
            assessments = [saved_round.get('assessment')]
            assessments.extend(attempt.get('assessment') for attempt in saved_round.get('attempts', []))
            for previous_assessment in assessments:
                if not isinstance(previous_assessment, dict):
                    continue
                prior_response_ids.update(row['responseId'] for row in previous_assessment.get('modelProvenance', [])
                    if isinstance(row, dict) and isinstance(row.get('responseId'), str))
                prior_response_ids.update(row['modelResponseId'] for row in previous_assessment.get('messages', [])
                    if isinstance(row, dict) and isinstance(row.get('modelResponseId'), str))
        deliberate = getattr(self.service.planner, 'deliberate_candidates', None)
        if result is not None:
            pass  # Invalid system profile: preserve an unknown without invoking a model.
        elif callable(deliberate):
            from backend.onprem.intents.planning.proposals import ValidatedResourcePlanner
            refresh_options = {}
            if managed_kwargs and isinstance(self.service.planner, ValidatedResourcePlanner):
                async def refresh_effect_snapshot():
                    binding = self.authority.read_native_intent_binding(run_id, owner, intent=intent)
                    closed_windows = await self.service.observer.refresh_city_workload(intent,
                        deadline=self.service.clock()+self.policy['observationTimeoutSeconds'], with_routes=True)
                    _, producer = self.authority.iteration_context(run_id, owner)
                    fresh = await self._managed_recovery_source(intent, binding, producer, snapshot,
                        closed_windows=closed_windows)
                    if decision_round is not None:
                        decision_round.effect_snapshot = fresh
                    return fresh

                refresh_options['refresh_effect_snapshot'] = refresh_effect_snapshot
                refresh_options['native_assessment_seconds'] = self.policy['observationTimeoutSeconds']
            result = await invoke(deliberate, intent, snapshot, membership,
                city_context=proof['cityDecisionContext'], canonical=canonical,
                round_id=decision_id, control_options=options, discussion_profile=profile,
                prior_response_ids=tuple(sorted(prior_response_ids)), **refresh_options)
        else:
            # Missing production transport is an explicit unknown, never a
            # fallback to the retired single proposer for frozen city demands.
            result = await DiscussionCoordinator(getattr(self.context, 'intent_discussion_model', None),
                budget=profile, clock=self.service.clock,
                canonical=canonical, prior_response_ids=tuple(sorted(prior_response_ids)),
                managed_intent_guard=self._current_managed_intent).deliberate(intent=intent, snapshot=snapshot,
                    membership=membership, city_context=proof['cityDecisionContext'], control_options=options)
        assessment = result.to_dict()
        done = self._event(run_id, owner, 'decision-assessment', dict(
            decisionRoundId=decision_id, reason='city.proposal_only', evidenceRef=op_id,
            formalOperationId=op_id, assessment=assessment))
        await self.service._record(op_id, status='completed', stage='discussion_proposal_only',
            discussion=assessment, execution_state='not_started', observed_fulfilment='not_measured',
            native_effects_unknown=False, scenario_control_receipt=done)

    async def _retry_discussion(self, run_id, owner, intent, receipt, request, proof, policy_digest, *, decision_round=None):
        """Explicit human read-only retry, preserving the city round allowance."""
        from uuid import uuid4
        _need(type(request) is dict and set(request) == {'actor', 'requestRef'}
              and request['actor'] == owner and _id(request['requestRef']),
              'scenario.ai_explicit_retry_required')
        previous = receipt['rounds'][-1]
        _need(not previous['operations'] and previous['decision']['kind'] == 'proposal-only',
              'scenario.ai_discussion_not_read_only')
        if any(row.get('request', {}).get('requestRef') == request['requestRef']
               and row.get('request', {}).get('actor') == owner for row in previous['attempts']):
            return
        decision_id = previous['decisionRoundId']
        if decision_round is None:
            _, producer, proof = await self._inputs(run_id, owner, proof['snapshotRevision'],
                require_traffic=False, decision_round_id=decision_id)
        else:
            _,producer=self.authority.iteration_context(run_id,owner)
        _need(producer['requestId'].startswith(CITY_START_REQUEST_PREFIX), 'scenario.ai_discussion_city_start_required')
        proof['cityDecisionContext']['orchestrationState']['discussionAttempt'] = dict(
            index=previous['attempt'] + 1, attemptId=str(uuid4()))
        if decision_round is None:
            snapshot, membership = await self._native_input(intent, producer, proof)
        else:
            snapshot,membership=decision_round.snapshot,decision_round.membership
        op_id = previous['decision']['formalOperationId']
        # Reopen only the read-only planning stage before replacing the denied
        # assessment. The binding reader must not see a stale terminal grant.
        await self.service._record(op_id,status='running',stage='planning',before=snapshot.to_dict())
        self._event(run_id, owner, 'decision-discussion-retry', dict(proof, **request,
            executionContext=dict(intent=intent.to_dict(), nativeInput=snapshot.to_dict(),
                policyDigest=policy_digest, cityDecisionContext=proof['cityDecisionContext'],
                canonicalIntent=proof['canonicalIntent'])))
        await self._deliberate(run_id, owner, intent, snapshot, membership, proof, decision_id,
            op_id, {'allowed_actions': self.policy['allowedActions']},decision_round=decision_round)

    async def _retry(self, run_id, owner, receipt, request):
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.intents.action_contracts import ActionReceipt, ActionRequest
        _need(type(request) is dict and set(request) == {'actor','requestRef'}
              and request['actor'] == owner and _id(request['requestRef']), 'scenario.ai_explicit_retry_required')
        current = receipt['rounds'][-1]
        _need(current.get('assessment') is None, 'scenario.ai_discussion_manual_recovery_required')
        _need(current.get('decision') is not None, 'scenario.ai_inference_recovery_policy_required')
        states, natives = {}, {}
        for key,row in current['operations'].items():
            dispatch = row.get('dispatch')
            executor = getattr(self.context,'city_deployment_executor',None)
            capacity = executor.repository.resize_claim(key) if executor is not None else None
            if capacity is not None and capacity['status'] == 'held':
                _need(row['state'] != 'succeeded', 'scenario.ai_completed_capacity_claim_unconfirmed')
                states[key] = 'not-executed'
                continue
            if not dispatch:
                _need(capacity is None or capacity['status'] == 'held',
                      'scenario.ai_resize_dispatch_reconciliation_required')
                _need(row['state'] != 'succeeded', 'scenario.ai_completed_receipt_missing')
                states[key] = 'not-executed'
                continue
            prior = next((r.get('nativeReceipt') or r.get('nativeReceipts', {}).get(key)
                          for r in reversed(row['receipts'])
                          if r.get('nativeReceipt') or r.get('nativeReceipts', {}).get(key)), None)
            native = (ActionReceipt.from_dict(prior) if prior else ActionReceipt(
                ActionRequest.from_dict(dispatch['request']), 'recovery_required', before=dispatch['before'],
                started_at=_instant(dispatch['observedAt']).timestamp()))
            from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
            with deadline_scope(NativeDeadline.at(
                    self.service.clock()+self.policy['actionTimeoutSeconds'], clock=self.service.clock)):
                native = await invoke(self.service.registry.readback,native)
            _need(native.state in {'installation_confirmed','effect_verified'},
                  'scenario.ai_unknown_dispatch_reconciliation_required')
            if capacity is not None:
                executor.repository.commit_resize(key,native)
            states[key], natives[key] = 'succeeded', native.to_dict()
        self._event(run_id,owner,'manual-retry',self._proof(run_id,request['requestRef'],
            **request,reconciledOperations=states,nativeReceipts=natives))
