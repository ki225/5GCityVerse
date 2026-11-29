from __future__ import annotations

from backend.onprem.core.errors import RoundRuntimeBlocked
from pathlib import Path
import asyncio
import os
import re
from backend.onprem.orchestration.composition.runtime_lifespan import CapacityStartupBlocked
from backend.onprem.orchestration.composition.owned_teardown import configured_owned_native_teardown_factory
from backend.onprem.orchestration.composition.census_controllers import scenario_runtime_enabled


async def configured_round_coordinator(context):
    """Start only receipt-verified AI100 or explicit unverified commissioning."""
    if not scenario_runtime_enabled() and getattr(context, 'bootstrap_commission', None) is not None:
        # A formal registration-only bootstrap may pin the image needed by
        # later application observations without enabling any traffic runner.
        # Do not construct scenario transports or policy readers in this mode.
        from backend.onprem.domain.city.bootstrap import BootstrapCommission
        if type(context.bootstrap_commission) is not BootstrapCommission:
            raise ValueError('Validated bootstrap commission required')
        return None
    from backend.onprem.runtime.traffic.capability import IperfCapabilityTraffic
    from backend.onprem.orchestration.census.collection import NativeObservation
    from backend.onprem.runtime.scenarios.coordinator import NativeRoundCoordinator
    from backend.onprem.runtime.scenarios.native_round_resources import NativeRoundResources
    from backend.onprem.core.settings import PROJECT_ROOT
    from backend.onprem.runtime.ue.kubernetes import TRAFFIC_IMAGE
    from backend.onprem.domain.scenarios.lifecycle import current_reader
    from backend.onprem.runtime.scenarios.coordinator import terminal_cleanup_authorizer
    from backend.onprem.runtime.policy.absence import configured_pcf_query_reader
    pcf_query_reader = configured_pcf_query_reader(os.environ)
    from backend.onprem.runtime.traffic.cri import configured_read_transport
    from backend.onprem.runtime.traffic.manager import configured_manager_transport
    if not scenario_runtime_enabled():
        configured_manager_transport(os.environ, detached_enabled=False)
        configured_read_transport(os.environ, getattr(context.ue_controller, "driver", None),
                                  detached_enabled=False)
        return None
    from backend.onprem.domain.capacity.path_calibration import calibration_from_environment
    calibration = calibration_from_environment(os.environ)
    driver, adapter = context.ue_controller.driver, context.ue_controller.adapter
    from backend.onprem.domain.city.bootstrap import BootstrapCommission
    from backend.onprem.runtime.ue.registration_driver import ResidentFreeRanKubeadmDriver
    resident_driver = type(driver) is ResidentFreeRanKubeadmDriver
    traffic_capable = bool(driver is not None and driver.traffic_enabled)
    if resident_driver:
        # The legacy flag creates eager traffic containers. Typed residents
        # already own an idle managed container; scenario admission exclusively
        # owns their later PDU/flow activation. Never enable the eager flag.
        commission = getattr(context, 'bootstrap_commission', None)
        traffic_capable = False
        if type(commission) is BootstrapCommission and commission.count > 0:
            identity = commission.city.profile(commission.city.definition.ues.identity_profile_ref, 'identity')
            profile = identity.resident_pod
            if (profile is not None and driver.resident_pod_profile == profile
                    and driver.registration_profile == commission.registration
                    and (driver.context, driver.namespace) == (commission.context, commission.namespace)
                    and (driver.image, driver.init_image) == (commission.registration.image, commission.init_image)
                    and driver.batch_size == 1 and driver.traffic_enabled is False
                    and driver.startup_mode == 'registration-only-v1'
                    and callable(driver._final_mutation_guard)):
                profile.validate(identity.per_ue_resources, commission.policy.ue_memory_limit_bytes)
                traffic_capable = True
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        DeploymentSourcesConfiguration,
        ObservationSourcesConfiguration,
    )
    deployment = getattr(context, 'city_deployment_configuration', None)
    observation = getattr(context, 'city_observation_configuration', None)
    formal_city = (resident_driver and type(deployment) is DeploymentSourcesConfiguration
        and type(observation) is ObservationSourcesConfiguration
        and deployment.commission.digest == commission.digest == observation.commission.digest
        and getattr(context, 'city_deployment_executor', None) is not None
        and all(callable(getattr(context, name, None)) for name in (
            'city_observation_capture_current', 'city_observation_capture_session_current',
            'city_deployment_authority')))
    if formal_city:
        # Typed startup consumes the commissioned current city/session captures,
        # not the retired whole-generation adapter installed before composition.
        documents = observation.read()
        formal_city = all(documents.get(name) is not None for name in (
            'inventory', 'population', 'sessions', 'applications', 'pendingSources'))
        if not formal_city:
            raise RoundRuntimeBlocked('Formal city scenario sources are incomplete')
    if (os.environ.get("CITYVERSE_ONPREM_RUNTIME") != "kubeadm"
            or os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") != "native"
            or not traffic_capable
            or (not formal_city and (not isinstance(adapter, NativeObservation) or adapter.driver is not driver
                or getattr(adapter.native, "reference_db", None) is None))):
        raise RoundRuntimeBlocked("NONE scenarios require native durable evidence and traffic-enabled kubeadm mutation driver")
    if any(not re.fullmatch(r".+@sha256:[0-9a-f]{64}", image) for image in (driver.image, driver.init_image, TRAFFIC_IMAGE)):
        raise RoundRuntimeBlocked("NONE scenarios require digest-pinned UE and traffic images")
    kubeconfig = Path(os.environ.get("KUBECONFIG", ""))
    if not kubeconfig.is_absolute() or not kubeconfig.is_file():
        raise RoundRuntimeBlocked("NONE scenarios require one explicit existing KUBECONFIG shared with the native driver")
    if not await asyncio.to_thread(context.runtime_policy_clear):
        raise RoundRuntimeBlocked("Configured policy inventory or quarantine is unresolved")
    # Applications are prepared per scenario, never a bootstrap prerequisite.
    traffic = IperfCapabilityTraffic("kubectl", kubeconfig, driver.context, driver.namespace)
    traffic.failure_sink = getattr(context, 'traffic_failure_sink', None)
    from backend.onprem.runtime.policy.absence import PcfRoundAbsence
    native_teardown_factory=configured_owned_native_teardown_factory(context,os.environ)
    resources = NativeRoundResources(context.ue_controller, traffic, policy_quiet=context.runtime_policy_clear,
        session_workload_compiler=getattr(context,'intent_session_workload_compiler',None),
        owned_native_teardown_factory=native_teardown_factory or getattr(context,'owned_native_teardown_factory',None),
        pcf_absence=PcfRoundAbsence(driver, getattr(context.round_ledger.queries, 'control_snapshot', current_reader(context.round_ledger)),
                                    release_reader=context.round_ledger.queries.released_snapshot_matches,
                                    generation_reader=context.ue_controller.store.read_generation,
                                    held_reader=getattr(context.round_ledger.leases, 'intent_traffic_held', None),
                                                                query_reader=pcf_query_reader),
        duration=5, concurrency=4)
    resources.subset_leasing_enabled = True
    # Formal scenarios keep one native offered-load test alive between
    # observations and RTT reads. The capability.sample API remains available
    # for explicit one-shot diagnostics.
    continuous_directory = Path(os.environ.get('CITYVERSE_ONPREM_CONTINUOUS_TRAFFIC_DIRECTORY',
                                               PROJECT_ROOT / '.tmp' / 'onprem-continuous-traffic'))
    if not continuous_directory.is_absolute() or continuous_directory.is_symlink():
        raise RoundRuntimeBlocked('Continuous native ownership requires an absolute private journal directory')
    def application_stream(job):
        if not job.get('serviceRoute'):
            return None
        factory = getattr(context, 'intent_application_stream_factory', None)
        if not callable(factory):
            raise RoundRuntimeBlocked('Commissioned application stream factory is unavailable')
        return factory(job)
    resources.configure_continuous(continuous_directory, server_stream_factory=application_stream)
    context.intent_continuous_raw_reader = resources.read_continuous
    if calibration.enabled:
        raise RoundRuntimeBlocked("Commissioning requires the retired fixed-profile batch provider")
    if not formal_city:
        raise CapacityStartupBlocked("Scenario backend requires a formal city deployment")
    from backend.onprem.core.contracts import ExecutionHooks
    from backend.onprem.orchestration.commission.admission import admission_span, timed_admission_lock
    from backend.onprem.orchestration.scenario_runs.service import patch_evaluation
    hooks = ExecutionHooks(admission_span, timed_admission_lock,
        lambda round_id, **patch: patch_evaluation(context.scenario_schedule, round_id, **patch))
    if formal_city:
        resources.city_context = context
    coordinator = NativeRoundCoordinator(
        context.round_ledger, resources,
        verified_max_ues=0,
        calibration=calibration, hooks=hooks,
        city_context=context if formal_city else None,
        measurement_timings=context.measurement_timings,
        intent_traffic_restorer=getattr(context,'intent_traffic_restorer',None),
        intent_traffic_renewer=getattr(context,'intent_traffic_renewer',None),
        )
    driver.terminal_authorizer = terminal_cleanup_authorizer(context.ue_controller, context.round_ledger)
    return coordinator
