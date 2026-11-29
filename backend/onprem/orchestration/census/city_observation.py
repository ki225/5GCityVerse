from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable

from datetime import datetime, timezone
import json
import logging
import threading
import time
from copy import deepcopy
from backend.onprem.runtime.sources.bootstrap_population_reader import (
    BootstrapPhasePopulationReader,
    CommissionedPopulationSourceReader,
)
from backend.onprem.orchestration.city_bootstrap.infrastructure_capture import (
    bootstrap_claim_cut,
    bootstrap_functional_readiness,
    bootstrap_residents_present,
    bootstrap_target_dependencies,
    capture_bootstrap_infrastructure,
)
from backend.onprem.orchestration.composition.observation_sources import compose_pinned_observation_sources


def configured_city_observation(context):
    """Compose capture and historical model reads independently of mutation gates."""
    from backend.onprem.domain.city.profiles import ProfileCatalog
    from backend.onprem.orchestration.census.city_model import CityModelService
    from backend.onprem.storage.city.topology import TopologyHistory
    from backend.onprem.orchestration.census.collection import NativeObservation
    from backend.onprem.runtime.sources.capture_timing import (
        capture_phase as _capture_phase,
        timed_capture_call as _timed_capture_call,
    )
    from backend.onprem.orchestration.observations.city_reads import SingleFlight
    from backend.onprem.storage.scenario.lifecycle_reader import ScenarioLifecycleReader
    from backend.onprem.storage.rounds.commands import RoundServices
    from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
    commission = getattr(context, 'bootstrap_commission', None)
    if commission is None:
        return None
    configuration = getattr(context, 'city_observation_configuration', None)
    sources = (compose_pinned_observation_sources(context, configuration) if configuration is not None
               else dict(getattr(context, 'city_observation_sources', {}) or {}))
    # Retain the configured read port, not a mutation of the deferred controller
    # driver. The real native driver is installed only after this composition.
    population_source = sources.get('population_reader')
    existing_source = getattr(context, 'city_ran_source', None)
    if type(existing_source) is CommissionedPopulationSourceReader:
        from backend.onprem.domain.intents.bootstrap_continuation import require
        require(type(population_source) is CommissionedPopulationSourceReader
            and existing_source.context is context and population_source.context is context
            and existing_source.configuration is configuration
            and population_source.configuration is configuration,
            'Formal RAN read port configuration changed during application composition')
        # Keep one configured access port across repeated service composition.
        # Its resolver still rereads current source files/claims on every call.
    else:
        context.city_ran_source = population_source
    supported = {'inventory', 'population_reader', 'population_bindings', 'fact_readers',
        'manifest_binding', 'accounting_policy', 'admission_profile', 'capacity_repository',
        'application_reader', 'application_scope_reader', 'session_reader', 'flow_reader',
        'application_profile_bindings', 'dynamic_authority', 'journal_sources'}
    if set(sources) - supported:
        raise ValueError('Unsupported commissioned city observation port')
    if 'inventory' not in sources:
        sources['inventory'] = getattr(getattr(context, 'city_infrastructure', None), 'inventory', None)
    if 'capacity_repository' not in sources:
        sources['capacity_repository'] = getattr(context, 'city_allocation_repository', None)
    ports = getattr(context, 'bootstrap_ports', None)
    history = TopologyHistory(context.settings.round_state_file.with_name('topology-health.sqlite3'))
    # Lazy, read-only ports remain usable for submissions made after startup.
    # Construction never initializes/migrates a database or invents definitions.
    scenario_store = RoundServices(context.settings.round_state_file, initialize=False)
    scenario_repository = ScenarioScheduleRepository(scenario_store.database, initialize=False)
    # Formal composition retains its registered city-effect read source.
    # Standalone read-only model composition still owns the original lazy
    # round reader; without a typed city source it cannot waive cancelled runs.
    lifecycle_authority = getattr(context.round_ledger, 'authority', scenario_store.authority)
    if lifecycle_authority.rounds.database.path.resolve() != scenario_store.database.path.resolve():
        raise ValueError('Lifecycle authority and configured scenario database differ')
    lifecycle_reader = ScenarioLifecycleReader(lifecycle_authority)
    context.city_scenario_repository = scenario_repository
    # Profiles remain commission authority. A new catalogue must not silently
    # substitute changed profile bytes under the same published revision.
    context.city_model_service = CityModelService(ProfileCatalog(commission.source_profiles),
        snapshot_reader=history.read_city_snapshot, lifecycle_reader=lifecycle_reader,
        scenario_reader=scenario_repository.read_city_definition)
    def authority():
        # Only explicitly commissioned deployment composition can observe its
        # exact unbound roster before first bootstrap. Observation-only/injected
        # sources retain the durable binding requirement; neither grants writes.
        deployment = getattr(context, 'city_deployment_configuration', None)
        check = (context.resident_population.check_bootstrap_infrastructure if deployment is not None
                 else context.resident_population.check_bootstrap)
        revisions = check(commission.binding, require_bound=deployment is None)
        return {'commissionDigest': commission.digest, **revisions,
                'owner': context.round_ledger.queries.ownership_control()}
    return_current_handle = object()
    return_session_handle = object()
    @_capture_phase('prepare_sources')
    def prepare_sources(*, current_operation=False):
        """Assemble readers only; live evidence is acquired by capture."""
        from backend.onprem.runtime.sources.bootstrap_configuration import configuration_file_snapshot
        source_document = configuration.read() if configuration is not None else None
        source_files = configuration_file_snapshot(source_document)
        selected = (compose_pinned_observation_sources(context, configuration,
                    current_operation=current_operation) if configuration is not None else dict(sources))
        if configuration is not None:
            selected['capacity_repository'] = getattr(context, 'city_allocation_repository', None)
            if (configuration.read() != source_document
                    or configuration_file_snapshot(source_document) != source_files):
                raise EvidenceUnavailable('Observation source configuration changed during composition')
        deployment = getattr(context, 'city_deployment_configuration', None)
        owner_bound = any(t.get('binding_mode') == 'commissioned-deployment-owners/v1'
                          for t in selected['inventory'].policy.targets) if selected.get('inventory') else False
        parent_inputs = None
        if deployment is not None and owner_bound:
            from backend.onprem.runtime.sources.bootstrap_configuration import deployment_parent_bindings
            if getattr(commission, 'execution_reader', None) is not None:
                selected['bootstrap_parent_bindings'] = context.city_deployment_parent_bindings
            else:
                root = deployment.read()
                refs = (root['observationSources'], root['deploymentPlan'])
                files = configuration_file_snapshot(*refs)
                selected['bootstrap_parent_bindings'] = deployment_parent_bindings(deployment)
                parent_inputs = refs, files
        for key, port in (('manifest_binding', 'observation_mapping'),
                          ('accounting_policy', 'accounting_policy')):
            reader = getattr(ports, port, None)
            if key not in selected and callable(reader):
                selected[key] = reader(commission)
        return selected, source_document, source_files, parent_inputs
    @_capture_phase('capture_sources')
    def capture(*, deadline=None, phase_population=None, bootstrap_native_window=None,
                _current_consumer=None, _prepared_sources=None, _pdu_admission=False,
                _pdu_ue_id=None, _pdu_upf_id=None):
        import math
        from backend.onprem.runtime.sources.bootstrap_configuration import configuration_file_snapshot
        started = time.monotonic()
        if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
            raise EvidenceIntegrityFault('Finite inherited city capture deadline required')
        if deadline is not None and deadline <= started:
            raise EvidenceUnavailable('City capture deadline already expired')
        budget_deadline = started + commission.observation_operation_timeout_ms / 1000
        deadline = budget_deadline if deadline is None else min(deadline, budget_deadline)
        selected, source_document, source_files, parent_inputs = (prepare_sources(current_operation=_current_consumer is not None)
                                    if _prepared_sources is None else _prepared_sources)
        selected = dict(selected)
        if _pdu_admission:
            selected.update(application_reader=None, application_scope_reader=None, flow_reader=None)
        if time.monotonic() >= deadline:
            raise EvidenceUnavailable('City capture deadline expired during source composition')
        deployment = getattr(context, 'city_deployment_configuration', None)
        owner_bound = any(t.get('binding_mode') == 'commissioned-deployment-owners/v1'
                          for t in selected['inventory'].policy.targets) if selected.get('inventory') else False
        if phase_population is not None:
            selected['population_reader'] = phase_population
            # The phase reader proves ALL residents absent and all SMF contexts
            # zero, and the ordinary application census proves no traffic. No
            # paths exist to project; probing absent UPFs would invent a need
            # for an already running core at cold bootstrap.
            selected['session_reader'] = None
            selected['flow_reader'] = None
        def fenced_authority():
            root = deployment.read() if deployment is not None else None
            result = authority()
            if configuration is not None and (configuration.read() != source_document
                    or configuration_file_snapshot(source_document) != source_files):
                raise EvidenceUnavailable('Prepared observation source configuration changed')
            if deployment is not None and owner_bound:
                if getattr(commission, 'execution_reader', None) is not None:
                    changed = context.city_deployment_parent_bindings != selected['bootstrap_parent_bindings']
                else:
                    refs = (root['observationSources'], root['deploymentPlan'])
                    changed = (refs, configuration_file_snapshot(*refs)) != parent_inputs
                if changed:
                    raise EvidenceUnavailable('Prepared bootstrap parent authority changed')
            for key, port in (('manifest_binding', 'observation_mapping'),
                              ('accounting_policy', 'accounting_policy')):
                reader = getattr(ports, port, None)
                if callable(reader) and reader(commission) != selected.get(key):
                    raise EvidenceUnavailable('Rendered observation authority changed')
            return result
        frames = {}
        arguments = dict(commission=commission, authority_reader=fenced_authority,
            capture_sink=lambda **frame: frames.update(frame), deadline_monotonic=deadline,
            lifecycle_reader=lifecycle_reader, bootstrap_native_window=bootstrap_native_window, **selected)
        if _current_consumer is not None:
            from backend.onprem.runtime.sources.city_session_facts import CurrentCitySessionSourceReader
            if ((_current_consumer is not return_current_handle and _current_consumer is not return_session_handle
                    and not callable(_current_consumer))
                    or type(selected.get('session_reader')) is not CurrentCitySessionSourceReader
                    or phase_population is not None):
                raise EvidenceIntegrityFault('Configured current session source and materialization consumer required')
            # The single registration reader has no source AGE gate. Commissioned
            # image/role/main+sidecar identities, full roster membership,
            # finite/nonfuture clocks and native closing remain mandatory.
            population = selected.get('population_reader')
            from backend.onprem.runtime.ue.registration_evidence import (
                RegistrationEvidenceReader)
            if type(population) is CommissionedPopulationSourceReader:
                focused_supi = None
                if _pdu_ue_id is not None:
                    residents = [b for b in commission.bindings if b.ue_id == _pdu_ue_id]
                    if not _pdu_admission or len(residents) != 1:
                        raise EvidenceConflict('Exact PDU admission resident required')
                    focused_supi = residents[0].supi
                population = population.for_bootstrap(native_window=bootstrap_native_window,
                                                      focused_supi=focused_supi)
            elif (type(population) is RegistrationEvidenceReader
                    and all(target.pod_name for target in population.config.targets)
                    and _pdu_ue_id is None):
                pass
            else:
                raise EvidenceIntegrityFault('Exact commissioned current population source required')
            selected['population_reader'] = population
            arguments['population_reader'] = selected['population_reader']
            if _pdu_upf_id is not None:
                if not _pdu_admission or _pdu_ue_id is None:
                    raise EvidenceConflict('Selected UPF requires exact PDU admission scope')
                arguments['session_reader'] = selected['session_reader'].for_pdu_target(_pdu_upf_id)
            handle = (NativeObservation.capture_session_current(**arguments)
                if _current_consumer is return_session_handle else NativeObservation.capture_city_current(**arguments))
            if _current_consumer is return_current_handle or _current_consumer is return_session_handle:
                return handle
            with handle:
                model = CityModelService(ProfileCatalog(commission.source_profiles),
                    snapshots=(handle.snapshot,), lifecycle_reader=lifecycle_reader,
                    scenario_reader=scenario_repository.read_city_definition)
                return _current_consumer(handle.snapshot, model, frames)
        result = NativeObservation.capture_city(**arguments)
        return result, frames
    capture_unscoped = capture
    @_capture_phase('capture_operation')
    def capture_owned(*, deadline=None, phase_population=None, bootstrap_native_window=None,
                _current_consumer=None, _prepared_sources=None, _pdu_admission=False,
                _pdu_ue_id=None, _pdu_upf_id=None):
        from datetime import timedelta
        from contextlib import nullcontext, ExitStack
        outer = deadline if deadline is not None else time.monotonic()+commission.observation_operation_timeout_ms/1000
        scheduler=getattr(getattr(context,'topology_monitor',None),'foreground_scope',None)
        if _current_consumer is return_current_handle or _current_consumer is return_session_handle:
            # A live handle carries this SAME-thread operation scope through
            # query materialization and terminal native closure. Never return
            # it after exiting the bounded execution identity provider.
            stack = ExitStack()
            try:
                stack.enter_context(scheduler(deadline=outer) if callable(scheduler) else nullcontext())
                end = min(time.monotonic()+commission.observation_operation_timeout_ms/1000, outer)
                scope = getattr(context, 'city_deployment_execution_scope', None)
                deadline_at = datetime.now(timezone.utc)+timedelta(seconds=max(0,end-time.monotonic()))
                stack.enter_context(scope(deadline_at) if scope is not None else nullcontext())
                handle = capture_unscoped(deadline=end, phase_population=phase_population,
                    bootstrap_native_window=bootstrap_native_window,
                    _current_consumer=_current_consumer, _prepared_sources=_prepared_sources,
                    _pdu_admission=_pdu_admission, _pdu_ue_id=_pdu_ue_id, _pdu_upf_id=_pdu_upf_id)
                handle.bind_operation_scope(stack)
                return handle
            except BaseException:
                stack.close()
                raise
        with scheduler(deadline=outer) if callable(scheduler) else nullcontext():
            end = min(time.monotonic()+commission.observation_operation_timeout_ms/1000,outer)
            scope = getattr(context, 'city_deployment_execution_scope', None)
            deadline_at = datetime.now(timezone.utc)+timedelta(seconds=max(0,end-time.monotonic()))
            with scope(deadline_at) if scope is not None else nullcontext():
                return capture_unscoped(deadline=end, phase_population=phase_population,
                    bootstrap_native_window=bootstrap_native_window,
                    _current_consumer=_current_consumer, _prepared_sources=_prepared_sources)
    snapshot_flight = SingleFlight()
    snapshot_flight_thread = threading.local()
    def capture(*, deadline=None, phase_population=None, bootstrap_native_window=None,
                _current_consumer=None, _prepared_sources=None, _pdu_admission=False,
                _pdu_ue_id=None, _pdu_upf_id=None):
        """Whole-city snapshot callers (background census, AI evidence, setup reads) share ONE in-flight capture.

        Concurrent snapshots otherwise run in parallel over the same native-read and watch seats and each
        takes roughly twice as long. A caller always gets a capture opened after it asked. Current-handle,
        bootstrap-window, phase and PDU-focused captures own live per-operation handles and are never shared.
        """
        options = dict(deadline=deadline, phase_population=phase_population,
            bootstrap_native_window=bootstrap_native_window, _current_consumer=_current_consumer,
            _prepared_sources=_prepared_sources, _pdu_admission=_pdu_admission,
            _pdu_ue_id=_pdu_ue_id, _pdu_upf_id=_pdu_upf_id)
        if (_current_consumer is not None or phase_population is not None or bootstrap_native_window is not None
                or _prepared_sources is not None or _pdu_admission or _pdu_ue_id is not None
                or _pdu_upf_id is not None or getattr(snapshot_flight_thread, 'owner', False)):
            return capture_owned(**options)
        outer = deadline if deadline is not None else time.monotonic()+commission.observation_operation_timeout_ms/1000
        def owned():
            snapshot_flight_thread.owner = True
            try:
                return capture_owned(**dict(options, deadline=outer))
            finally:
                snapshot_flight_thread.owner = False
        snapshot, frames = snapshot_flight.run(owned, deadline=outer)
        return snapshot, deepcopy(frames)
    def consume_current(consumer, *, deadline=None):
        """Materialize this operation's query/AI inputs before closing its cut.

        The callback receives a real common snapshot, its read-only city model,
        and collector frames. Returning JSON never restores the live handle.
        """
        return capture(deadline=deadline, _current_consumer=consumer)
    def prepare_current():
        """Prepare this read's sources without opening a current handle."""
        selected = prepare_sources(current_operation=True)
        def consume_prepared(consumer, *, deadline=None):
            return plan_with_resident_inventory(consumer, deadline=deadline, prepared=selected)
        return consume_prepared
    def capture_current(*, deadline=None):
        """Open a real operation cut; the caller must close/revoke the handle."""
        return capture(deadline=deadline, _current_consumer=return_current_handle)
    def capture_session_current(*, deadline=None, pdu_admission=False, pdu_ue_id=None, pdu_upf_id=None):
        """System route preflight only; not a full-city observation/AI port."""
        return capture(deadline=deadline, _current_consumer=return_session_handle,
                       _pdu_admission=pdu_admission, _pdu_ue_id=pdu_ue_id, _pdu_upf_id=pdu_upf_id)
    def collect():
        return capture()[0]
    context.city_observation_capture = capture
    context.city_observation_collect = collect
    context.city_observation_consume_current = consume_current
    context.city_observation_prepare_current = prepare_current
    context.city_observation_capture_current = capture_current
    context.city_observation_capture_session_current = capture_session_current
    @_capture_phase('bootstrap_capture')
    def bootstrap_capture(*, deadline, current_consumer=None, prepared=None):
        from contextlib import nullcontext
        from datetime import timedelta
        from backend.onprem.domain.intents.bootstrap_continuation import require
        from backend.onprem.runtime.resources.city_inventory import LocalRuntimeAbsenceSource
        from backend.onprem.core.errors import LocalRuntimeCaptureChanged
        deployment = getattr(context, 'city_deployment_configuration', None)
        root = deployment.read() if deployment is not None else {}
        if 'runtimeAbsence' not in root:
            if current_consumer is None:
                return capture(deadline=deadline)
            return capture(deadline=deadline, _current_consumer=lambda snapshot, model, frames:
                (current_consumer(snapshot, model, frames), frames))
        require(configuration is not None, 'Bootstrap phase requires pinned observation sources')
        if prepared is None:
            prepared = prepare_sources(current_operation=current_consumer is not None)
        phase_sources = prepared[0]
        reader = phase_sources.get('population_reader')
        require(reader is not None, 'Bootstrap phase native population reader not commissioned')
        from backend.onprem.runtime.ue.registration_evidence import (
            RegistrationEvidenceReader)
        if type(reader) is CommissionedPopulationSourceReader:
            reader = reader.for_bootstrap()
        require(type(reader) in (CommissionedPopulationSourceReader, RegistrationEvidenceReader),
                'Typed bootstrap population reader unavailable')
        bindings = tuple(phase_sources['population_bindings'])
        inventory = phase_sources['inventory']
        gate = context.city_deployment_host_gate
        physical = LocalRuntimeAbsenceSource(**root['runtimeAbsence'], host_gate=gate)
        # Both status and scenario planning acquire the observation slot before
        # the host lock. Nested capture re-enters the slot on this same thread.
        scheduler = getattr(getattr(context, 'topology_monitor', None), 'foreground_scope', None)
        with (scheduler(deadline=deadline) if callable(scheduler) else nullcontext(),
              gate.enter(commission_digest=commission.digest, context=commission.context,
                         namespace=commission.namespace)):
            context.city_deployment_authority(ownership=False)
            deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
            # Routing only: do not spend a full host/controller census merely
            # deciding which complete evidence producer to call. This list is
            # never used as absence, capacity or registration evidence. Both
            # branches below acquire their own complete fenced native proof.
            residents_present = _timed_capture_call('resident_routing', bootstrap_residents_present, inventory,commission,bindings,deadline=deadline)
            arguments = dict(commission=commission, inventory=inventory,
                journal_sources=phase_sources['journal_sources'], manifest_binding=phase_sources['manifest_binding'],
                bootstrap_parent_bindings=context.city_deployment_parent_bindings,
                resident_bindings=bindings, deadline_at=deadline_at,
                include_configmaps=phase_sources.get('dynamic_authority') is not None)
            opening = _timed_capture_call('bootstrap_claim_opening', bootstrap_claim_cut, context, phase_sources, deadline_at=deadline_at)
            before = _timed_capture_call('physical_opening', physical.capture, **arguments)
            require(residents_present or set(before.absent_resident_pods) | set(before.retired_resident_pods)
                    == {name for name, _ in bindings},
                    'Resident physical absence is incomplete')
            # Explicit startup phase, not an exception fallback: some planned
            # infrastructure is physically absent and no resident exists. Read
            # physical/ledger/app facts only; protocol counts remain unknown.
            if before.absent_targets and not residents_present and not before.retired_resident_pods:
                require(current_consumer is None, 'Scenario requires ready infrastructure')
                value = capture_bootstrap_infrastructure(context, phase_sources, physical, before,
                    arguments, deadline=deadline, opening=opening)
                return None, {'infrastructure_census': value}
            population_document = configuration.read()['population']
            source_targets = population_document.get('sourceTargets') if population_document else None
            require(type(source_targets) is dict, 'Phase-aware protocol source mapping not commissioned')
            from backend.onprem.runtime.resources.bootstrap_window import BootstrapNativeWindow
            before_native=json.loads(before.native_json)
            closed = []
            def close_physical():
                value = _timed_capture_call('physical_closing', physical.capture, **arguments, preceding_native=before_native)
                closed.append(value)
                return json.loads(value.native_json)
            window = BootstrapNativeWindow(commission, inventory, before_native, opening[0], close_physical,
                deadline_at=deadline_at,runtime_proof=before)
            if type(reader) is CommissionedPopulationSourceReader:
                reader = reader.for_bootstrap(native_window=window)
            phase = (reader if residents_present or before.retired_resident_pods else
                BootstrapPhasePopulationReader(reader, commission, before, source_targets))
            try:
                with window.current_scope(deadline_at=deadline_at):
                    if current_consumer is None:
                        result, frames = capture(deadline=deadline, phase_population=phase,
                            bootstrap_native_window=window, _prepared_sources=prepared)
                    else:
                        def project(snapshot, model, frames):
                            return current_consumer(snapshot, model, frames), frames
                        result, frames = capture(deadline=deadline, _current_consumer=project,
                            bootstrap_native_window=window, _prepared_sources=prepared)
            finally:
                window.revoke()
            require(len(closed) == 1, 'Fresh bootstrap physical closing unavailable')
            classified = (frames.get('projection') or {}).get('classification', {})
            app_proof = frames.get('application_receipt') or {}
            settled = app_proof if app_proof.get('nativeComplete') is True else {}
            before.qualify_application_sandboxes(commission,classified,opening[1],
                settled_targets=settled.get('settledApplications', {}).get('targets'))
            after = closed[0]
            after.qualify_application_sandboxes(commission,classified,opening[1],
                settled_targets=settled.get('settledApplicationsClosing', {}).get('targets'))
            after_native=json.loads(after.native_json)
            require(before_native.get('evidenceRef') and
                    after_native.get('continuityFrom')==before_native['evidenceRef'],
                    'Physical bootstrap continuity evidence unavailable')
            def stable(receipt):
                from backend.onprem.domain.evidence.native_census import census_facts
                native = json.loads(receipt.native_json)
                body = census_facts(native)
                return (receipt.commission_digest, receipt.absent_targets, receipt.absent_resident_pods,
                        receipt.runtime_pods, receipt.runtime_sandboxes, receipt.runtime_containers,
                        receipt.retired_resident_pods,
                        receipt.journal_revisions, receipt.runtime_identity, body)
            before_state, after_state = stable(before), stable(after)
            same_scope = (before.commission_digest == after.commission_digest
                          and before.journal_revisions == after.journal_revisions
                          and before.runtime_identity == after.runtime_identity)
            message = 'Physical bootstrap source changed around protocol and application census'
            if same_scope and before_state != after_state and time.monotonic() < deadline:
                raise LocalRuntimeCaptureChanged(message)
            require(before_state == after_state and time.monotonic() < deadline, message)
            closing = _timed_capture_call('bootstrap_claim_closing', bootstrap_claim_cut, context, phase_sources, deadline_at=deadline_at)
            def stable_journals(values):
                return {name:{k:v for k,v in row.items() if k != 'observedAt'} for name,row in values.items()}
            require(stable_journals(opening[0]) == stable_journals(closing[0]) and opening[1] == closing[1],
                    'Bootstrap writer universe changed around full protocol capture')
            from backend.onprem.domain.evidence.bootstrap import bootstrap_native_facts
            frames['bootstrap_source_cut'] = dict(native=bootstrap_native_facts(after_native),
                journals=closing[0], claims=closing[1], effective={identifier:
                    context.city_allocation_repository.effective_deployment_manifest(identifier)
                    for identifier in closing[1]})
            frames['bootstrap_runtime_identity'] = after.runtime_identity
            context.city_deployment_authority(ownership=False)
            frames['physical_absence'] = before
            return result, frames
    def plan_with_resident_inventory(consumer, *, deadline=None, prepared=None):
        from contextlib import nullcontext
        from datetime import timedelta
        seconds = commission.observation_operation_timeout_ms / 1000
        now = time.monotonic()
        deadline = min(deadline, now + seconds) if deadline is not None else now + seconds
        scope = getattr(context, 'city_deployment_execution_scope', None)
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-now))
        with scope(deadline_at) if scope else nullcontext():
            deployment = getattr(context, 'city_deployment_configuration', None)
            if deployment and 'runtimeAbsence' in deployment.read():
                result, _ = bootstrap_capture(deadline=deadline, current_consumer=consumer, prepared=prepared)
                return result
            return capture(deadline=deadline, _current_consumer=consumer, _prepared_sources=prepared)
    consume_current.with_resident_inventory = plan_with_resident_inventory
    @_capture_phase('bootstrap_census_read')
    def bootstrap_census(current_commission, *, deadline, current_protocol=False):
        from dataclasses import replace
        from backend.onprem.domain.evidence.bootstrap import BootstrapCensus, BootstrapTarget
        if current_commission.digest != commission.digest:
            raise EvidenceUnavailable('Bootstrap capture commission changed')
        def protocol_snapshot(snapshot, _model, _frames):
            return snapshot

        result, frames = bootstrap_capture(deadline=deadline,
            current_consumer=protocol_snapshot if current_protocol else None)
        if 'infrastructure_census' in frames:
            value = frames['infrastructure_census']
            value.inspect_infrastructure(commission, now=time.time())
            return value
        projection = frames.get('projection')
        if projection is None or frames.get('population_frame') is None or frames.get('application_receipt') is None:
            logging.getLogger(__name__).warning(
                'Bootstrap shared capture unavailable projectionAvailable=%s populationFrameAvailable=%s applicationReceiptAvailable=%s',
                projection is not None, frames.get('population_frame') is not None,
                frames.get('application_receipt') is not None)
            raise EvidenceUnavailable('Full shared bootstrap capture unavailable')
        classified = projection['classification']
        phases = bootstrap_target_dependencies(commission)
        functional = _timed_capture_call('bootstrap_functional_readiness', bootstrap_functional_readiness, commission, sources['inventory'], projection, deadline=deadline)
        targets = []
        expected = [(r['name'], r['kind']) for r in commission.compiled['compiledCity']['coreComponents']]
        from backend.onprem.domain.city.startup import deployed_gnb_cells
        expected.extend((cell['id'], 'ran') for cell in deployed_gnb_cells(commission.compiled))
        dependency_reader = getattr(context, 'city_deployment_dependencies', None)
        dependency_cut = None
        if dependency_reader is not None:
            capture_dependencies = getattr(dependency_reader, 'capture', None)
            if not callable(capture_dependencies):
                raise EvidenceUnavailable('Closed infrastructure dependency capture required')
            dependency_targets = tuple((identifier, 'ran' if kind == 'ran' else 'core')
                                       for identifier, kind in expected)
            dependency_cut = capture_dependencies(dependency_targets, deadline=deadline)
            if type(dependency_cut) is not dict or set(dependency_cut) != set(dependency_targets):
                raise EvidenceUnavailable('Closed infrastructure dependency target set differs')
        for identifier, kind in expected:
            matches = [r for r in classified.values() if r['component_id'] == identifier]
            target_rows = [r for r in projection.get('targets', ()) if r['target_id'] == identifier]
            instances = result.gnb_instances if kind == 'ran' else result.nf_instances
            observed = [i for i in instances or () if any(r['instance_id'] == i.instance_id for r in matches)]
            # Supporting core workloads are also counted by the complete native
            # classification, not promoted to fake NF instances.
            state = 'unknown'
            if observed and all(i.state.readiness == 'ready' for i in observed):
                state = 'ready'
            elif matches and all(r.get('kubernetes_ready') is True for r in matches):
                # This is only the explicitly rendered Kubernetes probe result;
                # no database/NF protocol health is inferred from Pod readiness.
                state = 'ready'
            elif len(target_rows) == 1 and target_rows[0].get('state') in {'pending', 'absent'}:
                state = target_rows[0]['state']
            if state == 'ready' and identifier in functional:
                state = functional[identifier]['state']
            if state == 'absent' and getattr(context, 'city_deployment_configuration', None) is not None:
                physical = frames.get('physical_absence')
                if physical is None or identifier not in physical.absent_targets:
                    state = 'unknown'
            resumable = False
            if dependency_cut is not None:
                dependency = dependency_cut[(identifier, 'ran' if kind == 'ran' else 'core')]
                if not dependency['complete']:
                    if dependency['resumable']:
                        state, resumable = 'pending', True
                    elif state == 'ready':
                        state = 'unknown'
            targets.append(BootstrapTarget(identifier, kind, state,
                functional[identifier]['evidence_ref'] if identifier in functional else
                result.evidence.evidence_refs[0] if result.evidence.evidence_refs else 'unavailable', resumable,
                phases[identifier]))
        population_source = sources.get('population_reader')
        serving_gnb_mapping = None
        if type(population_source) is CommissionedPopulationSourceReader:
            serving_gnb_mapping = {t.logical_id: population_source.source_targets.get(t.logical_id)
                                   for t in population_source.config.gnb_targets}
        value = BootstrapCensus.from_capture(commission, revision=result.snapshot_revision,
            population_frame=frames['population_frame'], application_receipt=frames['application_receipt'],
            targets=tuple(targets), capture_revision=result.snapshot_revision,
            capture_complete=result.evidence.completeness == 'complete', serving_gnb_mapping=serving_gnb_mapping)
        # A locally positive domain cannot bypass enclosing inventory, ledger or
        # authority-fence failures in the same collection.
        return replace(value, complete=value.complete and result.evidence.completeness == 'complete',
            source_cut_json=json.dumps(frames['bootstrap_source_cut'],sort_keys=True,separators=(',',':'))
                if frames.get('bootstrap_source_cut') is not None else None,
            runtime_identity=frames.get('bootstrap_runtime_identity'),
            city_snapshot=result,city_owner_projection=projection.get('commissioned_owners'))
    bootstrap_census_unscoped = bootstrap_census
    @_capture_phase('bootstrap_census')
    def bootstrap_census(current_commission, *, deadline, current_protocol=False):
        from contextlib import nullcontext
        from datetime import timedelta
        scheduler=getattr(getattr(context,'topology_monitor',None),'foreground_scope',None)
        with scheduler(deadline=deadline) if callable(scheduler) else nullcontext():
            scope = getattr(context, 'city_deployment_execution_scope', None)
            end = min(deadline, time.monotonic()+commission.observation_operation_timeout_ms/1000)
            deadline_at = datetime.now(timezone.utc)+timedelta(seconds=max(0,end-time.monotonic()))
            with scope(deadline_at) if scope is not None else nullcontext():
                deployment = getattr(context, 'city_deployment_configuration', None)
                root = deployment.read() if deployment is not None else {}
                physical = None
                if 'runtimeAbsence' in root:
                    from backend.onprem.runtime.resources.city_inventory import LocalRuntimeAbsenceSource
                    physical = LocalRuntimeAbsenceSource(**root['runtimeAbsence'], host_gate=context.city_deployment_host_gate)
                    identity = _timed_capture_call('physical_identity_opening', physical.current_identity, deadline_at=deadline_at)
                result = bootstrap_census_unscoped(current_commission, deadline=end,
                    current_protocol=current_protocol)
                if physical is not None:
                    _timed_capture_call('physical_identity_closing', physical.require_current, identity, deadline_at=deadline_at)
                return result
    collect.bootstrap_census = bootstrap_census
    # An explicitly supplied adapter is preserved. This fills only an absent
    # read port, and grants no mutation/artifact/ownership permission.
    from backend.onprem.orchestration.census.bootstrap_evidence import BootstrapPorts
    if type(ports) is BootstrapPorts and ports.read_census is None:
        from dataclasses import replace
        context.bootstrap_ports = replace(ports, read_census=bootstrap_census)
        if getattr(context, 'city_bootstrap', None) is not None:
            context.city_bootstrap.ports = context.bootstrap_ports
    return collect
