"""Configure commissioned census, bootstrap and city controller dependencies."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceIntegrityFault

from pathlib import Path
import json
import os
import re


def configured_daily_native_observer(context):
    """Wire the observation-only FRU reader; UERANSIM remains explicitly unavailable."""
    from backend.onprem.core.errors import LocalKubernetesError
    driver = context.ue_controller.driver
    if driver is None:
        return None
    from backend.onprem.orchestration.census.daily_snapshot import CityDailyNativeObserver

    from functools import partial
    from backend.onprem.runtime.sources.kubernetes import execute_daily_read
    ran_backend = getattr(driver, "backend", None)
    kubectl = partial(execute_daily_read, driver, kubeconfig=os.environ.get("KUBECONFIG", ""))

    placeholders = {name: f"unavailable-{name}" for name in ("embb", "urllc", "mmtc", "v2x")}
    amf_pod = "unavailable-amf"
    gnb_pods, upf_pods, n6_pods = dict(placeholders), dict(placeholders), dict(placeholders)
    def resolve_pods(*, timeout):
        from backend.onprem.runtime.sources.kubernetes import daily_read_args
        inventory = json.loads(kubectl(daily_read_args("pods", driver.namespace), timeout=timeout))

        def one(*, app=None, nf=None, role=None, runtime=None):
            from backend.onprem.domain.evidence.identity import select_unique_pod
            try:
                return select_unique_pod(inventory.get("items", []), app=app, nf=nf, role=role, runtime=runtime)["metadata"]["name"]
            except ValueError as exc:
                raise LocalKubernetesError("Daily native pod inventory is ambiguous or incomplete") from exc

        return {
            "amf": one(app="free5gc-amf", nf="amf"),
            "gnb": {name: one(app=f"gnb-{name}", role="ran", runtime="kubeadm") for name in placeholders},
            "upf": {name: one(app=f"upf-{name}", role="upf") for name in placeholders},
            "n6": {name: one(app=f"n6-{name}", role="upf") for name in placeholders},
        }
    return CityDailyNativeObserver(
        kubectl, lambda timeout: context.ue_controller.status(), driver.namespace, amf_pod,
        gnb_pods, {name: f"upf-{name}-evidence" for name in placeholders}, upf_pods, n6_pods,
        ran_backend=ran_backend,
        pod_resolver=resolve_pods if ran_backend == "free-ran-ue" else None,
    )


def authoritative_inventory_options(environ, smf_url):
    """Translate supervisor-only opt-in settings into constructor arguments."""
    authoritative = environ.get("CITYVERSE_ONPREM_SMF_INVENTORY_ENABLED", "false").lower() == "true"
    if not authoritative:
        return {"authoritative_inventory": False, "inventory_token": ""}
    image = environ.get("CITYVERSE_ONPREM_SMF_INVENTORY_IMAGE", "")
    endpoint = environ.get("CITYVERSE_ONPREM_SMF_INVENTORY_URL", "")
    if not re.fullmatch(r"docker\.io/cityverse/free5gc-smf@sha256:[0-9a-f]{64}", image):
        raise ValueError("Authoritative SMF inventory requires the exact immutable custom image reference")
    if endpoint != smf_url.rstrip("/") + "/nsmf-oam/v1/sm-contexts":
        raise ValueError("Authoritative SMF inventory endpoint must exactly match the configured SMF origin")
    return {"authoritative_inventory": True, "inventory_image": image}


def verify_authoritative_smf_runtime(driver, image):
    """Read-only identity fence for the configured Deployment and ready Pod."""
    deployment = driver.kubectl("get", "deployment", "smf", "-o", "json")
    containers = deployment.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
    selected = [item for item in containers if item.get("name") == "smf"]
    if len(selected) != 1 or selected[0].get("image") != image:
        raise ValueError("Authoritative SMF inventory Deployment image mismatch")
    pods = driver.kubectl("get", "pods", "-l", "app.kubernetes.io/name=smf", "-o", "json").get("items", [])
    ready = []
    for pod in pods:
        if pod.get("metadata", {}).get("deletionTimestamp"):
            continue
        spec = [item for item in pod.get("spec", {}).get("containers", []) if item.get("name") == "smf"]
        status = [item for item in pod.get("status", {}).get("containerStatuses", []) if item.get("name") == "smf"]
        if len(spec) == len(status) == 1 and status[0].get("ready") is True:
            ready.append((spec[0], status[0]))
    digest = image.rsplit("@", 1)[1]
    if (len(ready) != 1 or ready[0][0].get("image") != image
            or not str(ready[0][1].get("imageID", "")).endswith("@" + digest)):
        raise ValueError("Authoritative SMF inventory ready Pod image identity mismatch")


def configured_native_collector(store, driver=None):
    from backend.onprem.runtime.ue.kubernetes import KubeadmDriver
    from backend.onprem.runtime.sources.oam import NativeOamAdapter
    from backend.onprem.orchestration.census.collection import NativeObservation
    from backend.onprem.orchestration.census.collection import NativeSubscriberReader
    from backend.onprem.runtime.sources.bootstrap_population_reader import credentials
    if os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") != "native":
        return None
    urls = json.loads(os.environ.get("CITYVERSE_ONPREM_UPF_EVIDENCE_URLS", "{}"))
    if not urls:
        raise EvidenceIntegrityFault('Explicit native UPF evidence sources are not commissioned')
    from pymongo import MongoClient
    driver = driver or KubeadmDriver(os.environ.get("CITYVERSE_ONPREM_KUBE_CONTEXT", ""), os.environ.get("CITYVERSE_ONPREM_NAMESPACE", "free5gc-onprem"))
    mongo = MongoClient(os.environ["CITYVERSE_ONPREM_MONGO_URI"], serverSelectionTimeoutMS=3000, connectTimeoutMS=3000, socketTimeoutMS=3000)
    reader = NativeSubscriberReader(mongo[os.environ.get("CITYVERSE_ONPREM_MONGO_DATABASE", "free5gc")], credentials(Path(os.environ["CITYVERSE_ONPREM_CREDENTIALS_FILE"])))
    smf_url = os.environ["CITYVERSE_ONPREM_SMF_OAM_URL"].rstrip("/")
    inventory_options = authoritative_inventory_options(os.environ, smf_url)
    inventory_image = inventory_options.pop("inventory_image", None)
    if inventory_image is not None:
        verify_authoritative_smf_runtime(driver, inventory_image)
    native = NativeOamAdapter(os.environ["CITYVERSE_ONPREM_AMF_OAM_URL"], smf_url,
        reference_db=store.path.with_suffix(".oam.sqlite3"),
        initialize_references=False,
        **inventory_options)
    collector=NativeObservation(store, driver, native, reader, urls)
    if getattr(driver,'device_profile',None) is not None:
        from backend.onprem.intents.interfaces.configuration import load_configuration
        collector.device_observer=configured_native_device_observer(collector,load_configuration())
    return collector


def configured_native_device_observer(collector,config):
    """Composition at the real NativeObservation constructor, never browser authority."""
    from backend.onprem.orchestration.observations.devices import DeviceObservation
    from backend.onprem.runtime.resources.clients import FixedOriginSessionQerApi
    values=config.get('session_inventory',{})
    qos=config.get('providers',{}).get('qos',{})
    endpoints=config.get('ue_device_endpoints')
    if (not values.get('network_scope') or not values.get('smf_id') or not values.get('upf_bindings')
        or not qos.get('origin') or not endpoints):
        raise ValueError('not_configured: native device census and DN endpoints required')
    api=FixedOriginSessionQerApi(qos['origin'],
        timeout=min(qos.get('timeout',5),10))
    profile=getattr(collector.driver,'device_profile',None)
    if profile is None or getattr(collector.driver,'backend','ueransim')!=profile.driver:
        raise ValueError('not_configured: native device driver/profile vendor mismatch')
    observer_class=DeviceObservation
    if profile.driver=='free-ran-ue':
        from backend.onprem.runtime.sources.free_ran import FreeRanDeviceRanReader
        observer_class=DeviceObservation
        gnb_reader=FreeRanDeviceRanReader(collector.driver)
    else:
        ran=config.get('ue_device_ran')
        if not ran:
            raise ValueError('not_configured: matching isolated UERANSIM RAN proof required')
        from backend.onprem.runtime.sources.ueransim import NativeDeviceRanReader
        gnb_reader=NativeDeviceRanReader(collector.driver,**ran)
    current_upfs=configured_current_upfs(config)
    def upf_reader(target,*,upf_scope=None):
        if upf_scope is not None:return collector._upf(target,upf_scope=upf_scope,finalize_scope=False)
        name=values['upf_bindings'][target].get('collector_target',target)
        if name not in collector.upf_urls:
            raise EvidenceIntegrityFault('Explicit device UPF collector target mapping required')
        return collector._upf(name)
    observer=observer_class(collector.driver,collector.store,api,
        network_scope=values['network_scope'],smf_id=values['smf_id'],upf_bindings=values['upf_bindings'],
        native_oam=collector.native,subscribers=collector.subscribers,
        gnb_reader=gnb_reader,upf_reader=upf_reader,
        endpoints=endpoints,current_upfs=current_upfs)
    collector.driver.device_ran_reader=gnb_reader
    return observer

import time

from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.action_contracts import CommissionedUpfRegistry
from backend.onprem.runtime.sources.upf import CurrentUpfSource


def configured_current_upfs(config, *, clock=time.time):
    values = config.get('commissioned_upfs')
    if not values:
        return None
    if values != {'enabled': True}:
        raise ContractError('invalid_current_upf_consumer_configuration')
    from backend.onprem.runtime.resources.clients import FixedOriginUpfControlApi, NativeControllerClient
    native = config.get('providers', {}).get('upf', {})
    if not native.get('origin'):
        raise ContractError('current_upf_registry_controller_not_configured')
    api = FixedOriginUpfControlApi(NativeControllerClient(native['origin'], timeout=min(native.get('timeout', 10), 15)))
    return CurrentUpfSource(CommissionedUpfRegistry(api.current_registry),
        descriptors=config.get('session_inventory', {}).get('upf_bindings', {}), clock=clock)

from backend.onprem.runtime.sources.bootstrap_population_reader import CommissionedPopulationSourceReader


def bind_commissioned_ran_driver(context):
    """Bind the formal read port only after native driver resolution, without IO."""
    from backend.onprem.runtime.ue.kubernetes import KubeadmDriver
    from backend.onprem.domain.intents.bootstrap_continuation import require
    driver = context.ue_controller.driver
    source = context.city_ran_source
    commission = context.bootstrap_commission
    if driver is None:
        require(not commission.count or context.bootstrap_ports.bootstrap_phase == 'core-infrastructure'
            or os.environ.get('CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED', 'false').lower() != 'true',
            'Expected native resident driver was not resolved')
        return
    require(isinstance(driver, KubeadmDriver)
        and type(source) is CommissionedPopulationSourceReader
        and source.context is context
        and (driver.context, driver.namespace) == (commission.context, commission.namespace)
        and (source.config.context, source.config.namespace) == (driver.context, driver.namespace),
        'Resolved native driver and same-context formal RAN source required')
    driver.city_ran_source = source


def configured_formal_bootstrap_ports(context):
    """Install only real private-authority ports after the deployment producer.

    Driver creation is deliberately deferred until the common native capture
    supplies read_census; neither constructor injection nor observation config
    alone can activate a mutation path.
    """
    from backend.onprem.orchestration.census.bootstrap_evidence import BootstrapPorts
    from backend.onprem.domain.intents.bootstrap_continuation import require
    require(context.city_deployment_configuration is not None and context.bootstrap_ports is None
            and context.city_deployment_executor is not None, 'Formal bootstrap factory authority required')
    commission = context.bootstrap_commission
    root = context.city_deployment_configuration.read()
    phase = root.get('bootstrapPhase', 'full')
    dispatch, final_guard = None, None
    if commission.count and phase == 'full':
        from backend.onprem.runtime.ue.registration_ports import make_bootstrap_registration_ports
        dispatch, final_guard = make_bootstrap_registration_ports(context)
        context.city_bootstrap.registration_batch_adapter = dispatch.registration_batch_adapter
        context.city_bootstrap.registration_batch_repository = context.city_allocation_repository
    def ownership(current):
        require(current.digest == commission.digest, 'Bootstrap owner commission changed')
        context.city_deployment_authority()
    context.bootstrap_ports = BootstrapPorts(read_census=None,
        prepare_infrastructure=context.city_prepare_infrastructure,
        artifact_admission=context.city_deployment_artifact_admission,
        final_mutation_guard=final_guard, ownership_guard=ownership,
        infrastructure_binding=context.city_deployment_parent_binding,
        adopt_population=context.city_bootstrap_adoption, dispatch_registration=dispatch,
        registration_placement=context.city_registration_placement,
        reconcile_registration=getattr(dispatch, 'reconcile_registration', None),
        recover_registration=getattr(dispatch, 'recover_registration', None),
        infrastructure_resource_timeout_ms=root['infrastructureResourceTimeoutMilliseconds'],
        observation_operation_timeout_ms=commission.observation_operation_timeout_ms,
        continue_infrastructure=context.city_continue_infrastructure,
        infrastructure_operation_id=context.city_infrastructure_operation_id,
        validate_infrastructure_resume=context.city_validate_infrastructure_resume,
        bootstrap_phase=phase)
    context.city_bootstrap.ports = context.bootstrap_ports


def configured_driver(*, commission=None, ports=None):
    """Formal factory never falls back to the eager PDU/traffic legacy driver."""
    if os.environ.get("CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED", "false").lower() != "true":
        return None
    from backend.onprem.domain.city.bootstrap import BootstrapCommission
    from backend.onprem.orchestration.census.bootstrap_evidence import BootstrapPorts
    if type(commission) is not BootstrapCommission or type(ports) is not BootstrapPorts:
        raise ValueError('not_configured: validated compiled bootstrap and trusted native ports required')
    ports.validate(commission)
    if ports.bootstrap_phase == 'core-infrastructure':
        return None
    if not commission.count:
        return None
    identity = commission.city.profile(commission.city.definition.ues.identity_profile_ref, 'identity')
    if identity.resident_pod is None:
        raise ValueError('not_configured: explicit residentPod container budgets and idle manager required')
    identity.resident_pod.validate(identity.per_ue_resources, commission.policy.ue_memory_limit_bytes)
    from backend.onprem.runtime.ue.registration_driver import ResidentFreeRanKubeadmDriver
    return ResidentFreeRanKubeadmDriver(commission.context, commission.namespace,
        registration_profile=commission.registration, artifact_admission=ports.artifact_admission,
        resident_pod_profile=identity.resident_pod,
        final_mutation_guard=ports.final_mutation_guard, init_image=commission.init_image,
        batch_interval=commission.policy.batch_interval_seconds, tempo_ms=commission.policy.tempo_ms,
        typed_launch_burst=commission.policy.launch_burst, typed_launch_max_pending=commission.policy.max_pending,
        traffic_enabled=False, resource_profile=None)

from backend.onprem.orchestration.census.city_model import city_facts
from backend.onprem.domain.intents.infrastructure import InfrastructurePolicy
from backend.onprem.runtime.resources.native_city_inventory import NativeCityInventory, NativeCityPorts


def configured_native_city_ports(context, policy, allocation_repository, *, observation_sources=None):
    """Construct trusted readers only; never perform native I/O during composition."""
    if type(policy) is not InfrastructurePolicy or allocation_repository is None:
        raise ValueError("Commissioned city policy and allocation repository required")
    controller = context.ue_controller
    driver = controller.driver
    ledger = context.round_ledger
    intent_observer = context.intent_service.observer
    bindings = intent_observer.session_binding_reader
    authority_reader = context.city_release_command_reader
    policy_reader = context.city_policy_release_reader
    if (driver is None or ledger is None or bindings is None
            or not callable(authority_reader)
            or not callable(getattr(policy_reader, "read", None))):
        raise ValueError("Trusted native city readers and command authority required")
    from backend.onprem.runtime.scenarios.city_demand import NativeCityDemand
    from backend.onprem.runtime.scenarios.demand_release import NativeCityDemandRelease, NativeCityReleaseVerifier
    inventory = NativeCityInventory(driver=driver, project_city=city_facts, policy=policy,
        repository=allocation_repository, session_binding_reader=bindings,
        required_manifest=context.city_required_manifest, bootstrap_context=context, observation_sources=observation_sources)
    coordinator_reader = lambda: context.round_coordinator
    demand = NativeCityDemand(inventory=inventory, policy=policy,
        repository=allocation_repository, coordinator_reader=coordinator_reader,
        round_ledger=ledger, ue_controller=controller, session_binding_reader=bindings)
    release = NativeCityDemandRelease(repository=allocation_repository,
        round_ledger=ledger, coordinator_reader=coordinator_reader,
        command_authority_reader=authority_reader, policy_reader=policy_reader)
    verifier = NativeCityReleaseVerifier(repository=allocation_repository,
        round_ledger=ledger, coordinator_reader=coordinator_reader,
        command_authority_reader=authority_reader, release_port=release)
    return NativeCityPorts(inventory, demand, release, verifier, driver, ledger)

from backend.onprem.core.errors import RoundRuntimeBlocked


def policy_quarantine_registry_from_environment(environment):
    """Resolve the trusted startup-only quarantine registry location."""
    from backend.onprem.core.settings import PROJECT_ROOT
    configured = environment.get("CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY")
    if configured is None:
        return PROJECT_ROOT / ".tmp" / "onprem-policy-quarantine.json"
    registry = Path(configured)
    parent = registry.parent
    invalid_parent = (parent.is_symlink() or not parent.is_dir()
                      or (os.name != "nt" and parent.stat().st_mode & 0o077 != 0))
    if (not registry.is_absolute() or registry.is_symlink() or invalid_parent
            or (registry.exists() and not registry.is_file())):
        raise RoundRuntimeBlocked(
            "Configured policy quarantine registry requires an absolute path in a private directory")
    return registry


def scenario_runtime_enabled():
    return os.environ.get("CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED", "false").lower() == "true"


def configured_ue_controller(settings, *, bootstrap_commission=None, bootstrap_ports=None, defer_driver=False):
    from backend.onprem.orchestration.census.collection import NativeObservation
    """Construct the controller and its evidence adapters once at the system root."""
    from backend.onprem.runtime.ue.allocations import GenerationStore
    from backend.onprem.runtime.sources.oam import NativeOamAdapter
    from backend.onprem.runtime.ue.controller import UEController
    from backend.onprem.runtime.sources.oam import HttpEvidenceAdapter
    from backend.onprem.runtime.sources.oam import CombinedEvidenceAdapter
    store = GenerationStore(settings.ue_state_file, initialize=False)
    driver = None if defer_driver else configured_driver(commission=bootstrap_commission, ports=bootstrap_ports)
    adapter = (configured_native_collector(store, driver)
        if not defer_driver and os.environ.get('CITYVERSE_ONPREM_EVIDENCE_MODE') == 'native' else None)
    if adapter is None:
        adapter = HttpEvidenceAdapter('' if defer_driver else os.environ.get('CITYVERSE_ONPREM_EVIDENCE_URL', ''))
        if not defer_driver and os.environ.get('CITYVERSE_ONPREM_AMF_OAM_URL'):
            adapter = CombinedEvidenceAdapter(NativeOamAdapter(
                os.environ['CITYVERSE_ONPREM_AMF_OAM_URL'], os.environ.get('CITYVERSE_ONPREM_SMF_OAM_URL', ''),
                reference_db=store.path.with_suffix('.oam.sqlite3'), initialize_references=False), adapter)
    return UEController(store, adapter=adapter, driver=driver, native_observer_type=NativeObservation)


def configured_city_service(settings, controller):
    from backend.onprem.orchestration.city_bootstrap.city import CityService
    from backend.onprem.storage.intents.applications import ExecutionRepository
    from backend.onprem.core.time_codec import utc_now
    return CityService(ExecutionRepository(settings.state_file, clock=utc_now), ue_controller=controller)
