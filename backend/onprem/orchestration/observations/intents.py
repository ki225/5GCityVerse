"""Capture bounded current city facts for Intent observation."""

from backend.onprem.core.time_codec import (
    COMMISSION_MAX_AGE_SECONDS,
    EVIDENCE_MAX_AGE_SECONDS,
    clamp_max_age,
)
from backend.onprem.domain.intents.contracts import (
    objective_targets,
    timestamp,
    finite,
)
from backend.onprem.storage.core import sql_intent as sql_records
from backend.onprem.storage.core.sql import execute as execute_statement
from dataclasses import asdict, dataclass
import asyncio
import time
from copy import deepcopy
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.evidence.observations import ObservationSnapshot, evaluate_objective
from backend.onprem.domain.intents.scope import MembershipResolver
from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS
from typing import Callable
from backend.onprem.intents.application.policy_planning import wait_for_current_observation
from backend.onprem.orchestration.observations.native_intent_projection import spatial_assumption_ref
from backend.onprem.orchestration.observations.city_workload_observation import _CityWorkloadObservationMixin
from backend.onprem.orchestration.observations.native_intent_projection import _NativeIntentProjectionMixin


@dataclass(frozen=True)
class ObservationPorts:
    intent_continuous_effect_reader: Callable
    intent_continuous_raw_reader: Callable
    intent_empty_population_reader: Callable
    intent_nf_load_reader: Callable
    intent_observation_source: Callable
    intent_path_binding_reader: Callable
    intent_resource_telemetry: Callable
    intent_service_routes: Callable
    intent_session_binding_reader: Callable
    placement_service: Callable
    resident_population: Callable
    round_ledger: Callable
    ue_controller: Callable
    city_scenario_context: Callable = lambda: None


class CurrentCityObserver(
    _CityWorkloadObservationMixin,
    _NativeIntentProjectionMixin,
):
    """Consume only the current accepted window, retaining its actual clocks and identity."""
    def __init__(self, ports: ObservationPorts, config, *, clock=time.time):
        self.ports, self.config, self.clock = ports, config, clock
        self.maximum_age = float(config.get('maximum_observation_age_seconds', COMMISSION_MAX_AGE_SECONDS))
        # Preserve the effective formal-service default, and expose the same
        # operator value to the service's outer deadline and this inner wait.
        self.initial_observation_timeout_seconds=finite(
            config.get('initial_observation_timeout_seconds',120),'initial observation timeout',.001)
        self.resource_telemetry = self.ports.intent_resource_telemetry()
        self.session_binding_reader = self.ports.intent_session_binding_reader()
        self.nf_load_reader = self.ports.intent_nf_load_reader()
        self.empty_population_reader = self.ports.intent_empty_population_reader()

    def _planning_context(self, raw, intent, sessions):
        """Current native geography is evidence, never a static demand catalog."""
        from backend.onprem.domain.intents.contracts import compact_json_digest as _digest
        spatial = raw.get('spatialDemand')
        result = {}
        if spatial:
            runtime = self.ports.placement_service()
            repository = getattr(runtime, 'repository', None)
            reader = getattr(runtime, 'context_reader', None)
            if repository is not None and callable(reader):
                with repository.connect() as db:
                    owner = execute_statement(db, sql_records.Query.COMPOSITION_117, (intent.intent_id,)).fetchone()
                if owner is None:
                    raise ContractError('spatial_intent_owner_unknown')
                topology = runtime.read_topology()
                result = reader(intent.intent_id, owner['owner'], topology)
            else:
                # Raw native attachment is still useful to a QER-only commissioned
                # controller. No slots, capacity or placement actions are invented.
                result = {'source': 'current-native-scenario', 'round_id': raw.get('roundId'),
                    'generation': raw.get('generation'), 'spatial_demand': spatial,
                    'placement_status': 'not_configured', 'configured_actions': []}
        paths = ()
        path_revision = ''
        route_reader = self.ports.intent_path_binding_reader()
        routes = self.ports.intent_service_routes()
        descriptors = [self._route_session(s) for s in sessions]
        bound = ([r for r in descriptors if routes.has_session(raw, r)]
                 if callable(getattr(routes, 'has_session', None)) else [])
        if callable(route_reader) or bound and callable(getattr(routes, 'observe_bindings', None)):
            value = (route_reader(intent, tuple(sessions)) if callable(route_reader)
                     else routes.observe_bindings(raw, bound))
            if not isinstance(value, dict) or not value.get('source') or not isinstance(value.get('bindings'), list):
                raise ContractError('native_path_binding_evidence_invalid')
            if not 0 <= self.clock() - timestamp(value.get('observed_at')) <= self.maximum_age:
                raise ContractError('native_path_binding_evidence_stale')
            paths = tuple(value['bindings'])
            path_revision = value.get('revision')
            if not isinstance(path_revision, str) or not path_revision:
                raise ContractError('native_path_binding_revision_missing')
            if bound:
                from backend.onprem.domain.intents.effect_evidence import PathEvidence
                windows = routes.receiver_windows(raw, bound)
                enriched = []
                for path in paths:
                    proofs = []
                    for window in windows:
                        route = window.get('serviceRoute') or {}
                        if route.get('session_key') != path.get('session_key'):
                            continue
                        if window.get('pathEvidence'):
                            proof = PathEvidence.from_dict(window['pathEvidence'])
                            if (proof.session_key != path['session_key'] or proof.application_pod_uid != path['application_pod_uid']
                                    or proof.endpoint_revision != path['endpoint_revision'] or proof.upf_epoch != path['upf_epoch']):
                                raise ContractError('receiver_path_native_identity_changed')
                            proofs.append(proof.to_dict())
                            continue
                        # Missing forwarding IDs or a producer flow identity is
                        # unknown evidence. Never synthesize those identities.
                        if not path.get('pdr_ids') or not path.get('far_ids') or not window.get('flow_id'):
                            continue
                        proof = PathEvidence(evidence_id=_digest([path, window]), intent_id=intent.intent_id,
                            operation_id=window.get('flow_operation_id', route['operation_id']), round_id=route['round_id'], generation=route['generation'],
                            session_key=path['session_key'], upf_target_id=path['upf_target_id'], upf_epoch=path['upf_epoch'],
                            pfcp_seid=str(path['pfcp_seid']), pdr_ids=tuple(path['pdr_ids']), far_ids=tuple(path['far_ids']),
                            application_instance_id=path['application_instance_id'], application_pod_uid=path['application_pod_uid'],
                            endpoint_revision=path['endpoint_revision'], flow_id=window['flow_id'], receiver_id=window['receiverPodUid'],
                            native_evidence_refs=(_digest(path), _digest(window)),
                            window_started_at=timestamp(window['startedAt']), observed_at=timestamp(window['finishedAt']))
                        proofs.append(proof.to_dict())
                    enriched.append(dict(path, receiver_path_evidence=proofs))
                paths = tuple(enriched)
        workload = raw.get('workload') or raw.get('resolvedRequirements')
        return dict(spatial_context=result, spatial_context_ref=spatial_assumption_ref(result) if result else '',
            topology_revision=result.get('topology', {}).get('revision', spatial.get('topologyRevision') if spatial else None),
            demand_revision=_digest([raw.get('allocation', {}).get('demandGroups'), workload]) if spatial else '',
            cohort_digest=_digest(sorted(s.key.token for s in sessions)),
            path_bindings_ref=path_revision, path_evidence=paths,
            offered_load_ref=_digest(workload or {'traffic_mode': raw.get('trafficMode', 'functional'),
                'allocation': raw.get('allocation', {}), 'profile': 'scenario-offered-load-v1'}))

    @staticmethod
    def _route_session(session):
        return dict(sessionKey=session.key.token, supi=session.key.supi,
                    sessionId=session.key.pdu_session_id, smContextRef=session.key.established_epoch)

    def _application_reports(self, raw, session):
        routes = self.ports.intent_service_routes()
        native = self._route_session(session)
        if not callable(getattr(routes, 'has_session', None)) or not routes.has_session(raw, native):
            return None
        reports = routes.receiver_windows(raw, (native,))
        if not reports:
            raise ContractError('current_application_receiver_measurements_missing')
        return reports

    def needs_reconcile(self, intent, snapshot):
        membership = MembershipResolver().resolve(intent, snapshot.sessions)
        tokens = tuple(sorted({m.session_token for m in membership.members}))
        flows = tuple(sorted({m.session_token + ':' + m.flow_id for m in membership.members if m.flow_id}))
        return bool(membership.rejected) or any(
            evaluate_objective(objective, snapshot, objective_targets(objective, intent.intent_id, tokens, flows),
                self.clock()).status != 'passed'
            for objective in intent.objectives)

    def bind_admissions(self, intent, prepared, batch):
        source = self.ports.intent_observation_source()
        bind = getattr(source, 'bind_admissions', None)
        if callable(bind):
            return bind(intent, prepared, batch)
        # A native reader may already resolve the newly established identities.
        # The runtime subsequently requires those actual keys in the fresh cohort.
        if self.session_binding_reader is None:
            raise ContractError('native_admission_observer_not_configured')

    async def after_change(self, intent, not_before, deadline, *, expected_request_id=None,
                           initial_snapshot=None):
        source = self.ports.intent_observation_source()
        measure = getattr(source, 'measure_after', None)
        if callable(measure):
            from backend.onprem.intents.application.execution import invoke
            await invoke(measure, intent, not_before, deadline)
        while self.clock() < self._effect_deadline(intent,deadline):
            from backend.onprem.intents.application.execution import invoke
            snapshot = initial_snapshot if initial_snapshot is not None else await invoke(self.snapshot, intent)
            initial_snapshot = None
            if expected_request_id is not None and snapshot.traffic_request_id != expected_request_id:
                raise ContractError('post_installation_observation_request_changed')
            fresh = snapshot.fresh_metrics(self.clock())
            if (self.clock()<self._effect_deadline(intent,deadline) and fresh
                    and 0 <= self.clock()-snapshot.observed_at <= snapshot.maximum_age_seconds
                    and all(m.observed_at - m.window_seconds >= not_before for m in fresh)):
                return snapshot
            await asyncio.sleep(min(1, max(0, self._effect_deadline(intent,deadline) - self.clock())))
        raise ContractError('post_installation_measurement_deadline_exceeded')

    def effect_measurement_plan(self, intent=None):
        from backend.onprem.domain.evidence.intent_observations import measurement_plan
        if getattr(intent, 'validity_mode', None) == 'scenario-managed':
            from backend.onprem.core.errors import ContractError
            protocol = self.config.get('scenario_ai_iteration', {}).get('measurementProtocol')
            if not isinstance(protocol, dict):
                raise ContractError('scenario_managed_effect_measurement_not_commissioned')
            return measurement_plan(protocol)
        return measurement_plan(self.config.get('effect_measurement', {}))

    async def capture_effect_baseline(self,intent,snapshot,deadline):
        if not callable(self.ports.intent_continuous_raw_reader()):
            return None
        if deadline-self.clock()<self.effect_measurement_plan(intent)['required_remaining_seconds']:
            raise ContractError('insufficient_continuous_baseline_budget')
        return await self.measure_effect_windows(intent,self.clock(),deadline)

    def _effect_deadline(self, intent, deadline):
        if intent.validity_mode != 'scenario-managed':
            return min(deadline,intent.valid_until)
        ledger = self.ports.round_ledger()
        current = ledger.authority.read()
        ledger.authority.read_native_intent_binding(current.get('roundId'),current.get('principalId'),intent=intent)
        return deadline

    async def _measure_native_effect_windows(self, intent, not_before, deadline):
        """Compose actual continuous history with a separate current native read."""
        from backend.onprem.runtime.scenarios.engine import current_deadline, NativeDeadline, deadline_scope
        from backend.onprem.intents.observations.native_collection import collection_deadline
        from backend.onprem.domain.evidence.intent_observations import validate_trace, historical_snapshots
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.domain.evidence.sessions import session_rows
        plan=self.effect_measurement_plan(intent)
        wall_end=self._effect_deadline(intent,deadline)
        remaining=min([wall_end-self.clock()]+[d.remaining() for d in current_deadline()])
        if remaining<=plan['closing_native_budget_seconds']:
            raise ContractError('post_installation_measurement_deadline_exceeded')
        # Convert exactly once; native read receives an absolute monotonic bound.
        native_deadline=time.monotonic()+remaining-plan['closing_native_budget_seconds']
        ledger=self.ports.round_ledger()
        control=await asyncio.to_thread(ledger.queries.batch_control)
        opening=await asyncio.to_thread(ledger.queries.live_snapshot,control.get('roundId'))
        phase_scope=self._receiver_native_scope(opening)
        phase_start=self.clock()
        cutoff=max(not_before if not_before is not None else phase_start,phase_start)+(plan['warmup_seconds'] or 0)
        raw_budget=NativeDeadline(self.clock()+max(0,native_deadline-time.monotonic()),native_deadline,
                                  self.clock,time.monotonic)
        with deadline_scope(raw_budget):
            raw=await invoke(self.ports.intent_continuous_raw_reader(),not_before=cutoff,
                             deadline=native_deadline,count=plan['consecutive_windows'])
        # The raw records keep their actual per-endpoint epochs and byte counts.
        trace=deepcopy(raw)
        trace.update(phase_started_at=cutoff,phase_deadline=wall_end,phase_scope=phase_scope)
        validate_trace(trace,cutoff=cutoff,deadline=wall_end,
                       minimum_seconds=plan['minimum_evaluation_seconds'])
        if min([wall_end-self.clock()]+[d.remaining() for d in current_deadline()])<=0:
            raise ContractError('post_installation_measurement_deadline_exceeded')
        with collection_deadline(wall_end):
            initial = None
            if opening.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
                closed = await self.refresh_city_workload(intent,deadline=wall_end,not_before=cutoff,with_routes=True)
                if closed is not None:
                    current = await invoke(ledger.queries.live_snapshot, control.get('roundId'))
                    initial = await invoke(self.from_city_workload, current, intent, closed_windows=closed)
            after=await self.after_change(intent,cutoff,wall_end,
                expected_request_id=opening.get('requestId'),
                **({'initial_snapshot': initial} if initial is not None else {}))
        closing=await asyncio.to_thread(ledger.queries.live_snapshot,control.get('roundId'))
        if phase_scope!=self._receiver_native_scope(closing):
            raise ContractError('continuous_measurement_policy_or_owner_changed')
        typed = closing.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
        owners=({report['binding']['sessionKey']:report['binding']
                 for demand in closing['startupReceipt']['demands'] for report in demand.get('workloadReports',())}
                if typed else {row.get('sessionKey'):row for row in session_rows(closing)})
        for flow in trace['streams']:
            identity=flow['identity']; binding=identity.get('binding') or {}
            owner=owners.get(identity['session_key'])
            if (owner is None or (binding != owner if typed else any(binding.get(k)!=owner.get(k) for k in
                    set(IDENTITY_FIELDS)|{'supi','sessionId','podUid','upfEpoch','smContextRef','ueIp'}))
                    or any((identity.get('round_fence') or {}).get(k)!=closing.get(k,0 if k=='populationRevision' and not typed else None)
                           for k in ('roundId','generation','populationRevision'))):
                raise ContractError('continuous_measurement_native_owner_changed')
        now=self.clock()
        if (now>=wall_end or not 0<=now-after.observed_at<=clamp_max_age(after.maximum_age_seconds)
                or not after.fresh_metrics(now)):
            raise ContractError('continuous_receiver_measurement_stale')
        protocol=dict(plan,native_trace=trace)
        trace['native_qer_readback']=[asdict(m) for m in after.metrics if
            m.name in {'qer_ul_cap_bps','qer_dl_cap_bps'} and m.source=='native-upf-qer'
            and m.unit=='bps' and m.usable(now,EVIDENCE_MAX_AGE_SECONDS)]
        trace['native_configuration_revision']=after.configuration_revision
        trace['phase_closed_at']=now
        return {'windows':historical_snapshots(trace),'after':after,'measurement_protocol':protocol}

    async def measure_effect_windows(self, intent, not_before, deadline):
        """Read one continuous producer job; never sum restarted one-shot jobs.

        The existing coordinator's one-shot samples have real idle gaps. Native
        snapshot polling cannot turn those into continuous offered traffic.
        """
        source = self.ports.intent_observation_source()
        # Providers install the native producer during lifespan, after this
        # observer is constructed. Resolve it per call; never replace a trusted
        # explicitly configured effect reader with the native default.
        reader = next((candidate for candidate in (
            self.ports.intent_continuous_effect_reader(),
            getattr(source, 'measure_effect_windows', None)) if callable(candidate)), None)
        if reader is None and callable(self.ports.intent_continuous_raw_reader()):
            reader = self._measure_native_effect_windows
        if not callable(reader):
            raise ContractError('continuous_receiver_measurement_not_configured')
        from backend.onprem.intents.application.execution import invoke
        effective_deadline = self._effect_deadline(intent,deadline)
        if self.clock() >= effective_deadline:
            raise ContractError('post_installation_measurement_deadline_exceeded')
        result = await invoke(reader, intent, not_before,effective_deadline)
        if (not isinstance(result, dict) or not isinstance(result.get('windows'), (tuple, list))
                or not result['windows'] or len(result['windows']) >
                    (24000 if (result.get('measurement_protocol') or {}).get('native_trace') else 12)):
            raise ContractError('continuous_receiver_measurement_invalid')
        windows = tuple(s if isinstance(s, ObservationSnapshot) else ObservationSnapshot.from_dict(s)
                        for s in result['windows'])
        if self.clock() >= self._effect_deadline(intent,deadline):
            raise ContractError('post_installation_measurement_deadline_exceeded')
        # Only the final frame is current authorization. Earlier frames retain
        # original clocks as evaluation history; they never renew native facts.
        after=result.get('after',windows[-1])
        if not isinstance(after,ObservationSnapshot):
            raise ContractError('continuous_receiver_current_snapshot_invalid')
        if not after.fresh_metrics(self.clock()):
            raise ContractError('continuous_receiver_measurement_stale')
        return {'windows': windows, 'after':after, 'measurement_protocol':result.get('measurement_protocol')
                or self.effect_measurement_plan(intent)}

    wait_for_current = wait_for_current_observation

    def snapshot(self, intent):
        source = self.ports.intent_observation_source()
        if source is not None:
            value = source.snapshot(intent)
            return value if isinstance(value, ObservationSnapshot) else ObservationSnapshot.from_dict(value)
        ledger = self.ports.round_ledger()
        control = ledger.queries.batch_control()
        if not control.get('roundId') or control.get('stage') == 'completed':
            controller = self.ports.ue_controller()
            state = controller.status() if controller is not None else {}
            if (state.get('status') == 'stopped' and state.get('evidenceSources') and not state.get('errors')
                    and all(type(state.get(k)) is int and state[k] == 0
                            for k in ('requested', 'allocated', 'registered', 'pduEstablished', 'trafficVerified', 'failed'))):
                at = timestamp(state['observedAt'])
                if 0 <= self.clock() - at <= self.maximum_age:
                    version = f"fleet-zero:{state['generation']}"
                    return ObservationSnapshot(f'{version}:{at}', at, version,
                        maximum_age_seconds=self.maximum_age, traffic_request_id=control.get('requestId', ''))
            raise ContractError('no_active_city_observation')
        raw = ledger.queries.live_snapshot(control['roundId'])
        # Finite legacy scenario rows are not a source for typed city execution.
        return self.from_city_workload(raw, intent)
