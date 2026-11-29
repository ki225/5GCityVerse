import json
import os
from pathlib import Path
from backend.onprem.runtime.resources.providers import (
    ApplicationPlacementProvider,
    KubernetesResourceProvider,
    NodeProvisioner,
    SessionQerProvider,
    UpfLifecycleProvider,
)
from backend.onprem.runtime.resources.clients import (
    FixedOriginApplicationControlApi,
    FixedOriginNodeApi,
    FixedOriginSessionQerApi,
    FixedOriginUpfControlApi,
    KubectlResourceClient,
    NativeControllerClient,
)
from backend.onprem.runtime.resources.applications import ApplicationLifecycleController
from backend.onprem.runtime.resources.application_readback import ApplicationReadback
from backend.onprem.runtime.resources.upf_control import (
    KubectlUpfPathProbe,
    KubectlUpfReadback,
    NativeSmfUpfClient,
)
from backend.onprem.runtime.resources.upf import UpfLifecycleController
from backend.onprem.runtime.resources.service_routes import ApplicationEndpointProvider, ServiceFlowProvider
from backend.onprem.runtime.sources.service_route_registry import CurrentRouteResources, ServiceRouteRegistry
from backend.onprem.runtime.sources.native_session_reader import NativeServiceSessionReader
from backend.onprem.orchestration.managed_rounds.intent_setup import configured_application_controller_config


def configured_resource_providers(context=None, config=None):
    """Bind server-owned integrations. Never feed request-body configuration into this factory.

    Keys: qos(origin,controller_origin), kubernetes(context,namespace,
    pod_allowlist,in_place_resize,observer_origin), upf(origin,templates),
    nodes(origin,pools). Missing integrations stay absent.
    """
    from backend.onprem.domain.capacity.configuration import validate_provider_configuration
    config = validate_provider_configuration(config)
    providers = dict(getattr(context, "intent_resource_providers", {}) or {})

    def client(values, origin_key="origin"):
        return NativeControllerClient(values[origin_key],
            timeout=values.get("timeout", 10))

    if config.get("qos"):
        values = config["qos"]
        control = client(values, "controller_origin") if values.get("controller_origin") else None
        api = FixedOriginSessionQerApi(values["origin"], capability_reader=(lambda: control.commissioned("qos")) if control else None,
            inventory_reader=(lambda keys: control.call("qer/inventory", {"session_keys": keys})) if control else None,
            timeout=min(values.get("timeout", 5), 10))
        providers["qos"] = SessionQerProvider(api)
    if config.get("kubernetes"):
        values = config["kubernetes"]
        namespace = values["namespace"]
        kubernetes = KubectlResourceClient(context=values["context"], namespace=values["namespace"])
        if values.get("observer_origin"):
            observer = client(values, "observer_origin")
            memory_reader = lambda pod, container: observer.call("metrics/memory", {"pod": pod,
                "container": container, "namespace": namespace})
            service_reader = lambda pod: observer.call("services/read", {"pod": pod,
                "namespace": namespace}).get("service_ids", ())
        else:
            from backend.onprem.intents.observations.session_bindings import NativeKubernetesObserver
            inventory_reader = getattr(context, "intent_nf_service_inventory_reader", None)
            native_observer = NativeKubernetesObserver(kubernetes, pod_allowlist=values["pod_allowlist"],
                service_inventory_reader=inventory_reader)
            memory_reader = native_observer.memory
            service_reader = native_observer.services if inventory_reader else None
        providers["kubernetes"] = KubernetesResourceProvider(kubernetes,
            pod_allowlist=values["pod_allowlist"], in_place_resize=values.get("in_place_resize") is True,
            memory_reader=memory_reader, service_reader=service_reader)
    if config.get("upf"):
        values = config["upf"]
        providers["upf"] = UpfLifecycleProvider(FixedOriginUpfControlApi(client(values)), templates=values["templates"])
    if config.get("applications"):
        values = config["applications"]
        providers["applications"] = ApplicationPlacementProvider(
            FixedOriginApplicationControlApi(client(values)), templates=values["templates"])
    if config.get("nodes"):
        values = config["nodes"]
        providers["nodes"] = NodeProvisioner(FixedOriginNodeApi(client(values)), pools=values["pools"])
    if config.get("kubernetes_scale"):
        from backend.onprem.orchestration.managed_rounds.nf_capacity_actions import DeploymentScaleProvider
        values = config["kubernetes_scale"]
        providers["kubernetes_scale"] = DeploymentScaleProvider(
            KubectlResourceClient(context=values["context"], namespace=values["namespace"]),
            deployments=values["deployments"], min_replicas=values.get("min_replicas", 1),
            max_replicas=values.get("max_replicas", 3),
            ready_timeout_seconds=values.get("ready_timeout_seconds", 120))
    if "gnb_deployment" not in providers:
        from backend.onprem.orchestration.managed_rounds.gnb import GnbDeploymentProvider
        providers["gnb_deployment"] = GnbDeploymentProvider(lambda: getattr(context, 'deploy_gnb_at_facility', None))
    if "ue_reattach" not in providers:
        # Injected port; capability stays not_configured until it exists.
        from backend.onprem.orchestration.managed_rounds.reattach import UeReattachProvider, resolve_reattach_port
        providers["ue_reattach"] = UeReattachProvider(lambda: resolve_reattach_port(context))
    configure_service_routes(context, config, providers)
    return providers


def configured_application_controller_adapter():
    config = configured_application_controller_config()
    client = KubectlResourceClient(context=config['context'], namespace=config['namespace'])
    from backend.onprem.runtime.sources.service_route_registry import ServiceRouteRegistry
    # endpoint-native reader is independent of route references, avoiding a
    # controller -> registry -> controller inspection recursion.
    readback = ApplicationReadback(client)
    def native_reader(target):
        return controller.endpoint(target)
    bindings = ServiceRouteRegistry(config['binding_registry'], native_reader=native_reader)
    controller = ApplicationLifecycleController(client, config['journal'], templates=config['templates'], slots=config['slots'], binding_reader=bindings, readback=readback)
    return controller


def configured_resource_controller_adapter():
    """Construct the UPF controller without cluster writes.

    CITYVERSE_UPF_CONTROLLER_CONFIG_FILE selects a bounded local JSON document
    with schema cityverse.upf-controller/v1. No second approval hash is needed.
    Context, namespace, journal, templates and optional native SMF/path probes
    remain deployment settings, never public request input. Exact existing
    Pod identities and independent native observations still fence operations.
    """
    path = Path(os.environ.get('CITYVERSE_UPF_CONTROLLER_CONFIG_FILE',''))
    if not path.is_absolute() or path.is_symlink():
        raise ValueError('Absolute UPF controller configuration required')
    with path.open('rb') as stream:
        raw = stream.read(1_048_577)
    if len(raw)>1_048_576:
        raise ValueError('UPF controller configuration exceeds size limit')
    return resource_controller_from_document(json.loads(raw))


def resource_controller_from_document(config, *, initialize_journal=True):
    allowed={'schema','context','namespace','journal','templates',
        'smf_origin','probe_target','path_probes','kubernetes_timeout','existing_targets'}
    if (not isinstance(config,dict) or set(config)-allowed
            or config.get('schema')!='cityverse.upf-controller/v1' or not Path(config['journal']).is_absolute()):
        raise ValueError('Invalid UPF controller configuration schema')
    client=KubectlResourceClient(context=config['context'],namespace=config['namespace'],
        timeout=config.get('kubernetes_timeout',5))
    smf = NativeSmfUpfClient(config['smf_origin']) if config.get('smf_origin') else None
    path_reader=KubectlUpfPathProbe(client,config['path_probes']) if config.get('path_probes') else None
    pins=config.get('existing_targets',{})
    readback=KubectlUpfReadback(client,path_reader=path_reader,probe_target=config.get('probe_target'),
        pinned_pods={k:{f:v[f] for f in ('pod_name','pod_uid')} for k,v in pins.items()})
    controller=UpfLifecycleController(client,config['journal'],templates=config.get('templates',{}),
        smf=smf,readback=readback,existing_targets=pins,initialize_journal=initialize_journal)
    return controller


def configure_service_routes(context, config, providers):
    values = config.get('service_routes')
    if not values:
        return
    if context is None or not providers.get('qos') or not providers.get('applications'):
        raise ValueError('Service routes require server context, native QoS and application providers')
    from pathlib import Path
    from backend.onprem.runtime.resources.clients import KubectlResourceClient
    from backend.onprem.runtime.resources.upf_control import KubectlUpfReadback
    from backend.onprem.intents.application.session_rebuild import SessionRebuildProvider
    path = Path(values['journal_file'])
    if not path.is_absolute():
        raise ValueError('Service route journal must be an absolute operator path')
    kubernetes = KubectlResourceClient(context=values['context'], namespace=values['namespace'])
    pins = {}
    for target, spec in values['session_targets'].items():
        if bool(spec.get('pod_name')) != bool(spec.get('pod_uid')):
            raise ValueError('Existing session route Pod name and UID must be pinned together')
        if spec.get('pod_name'):
            pins[target] = {field: spec[field] for field in ('pod_name', 'pod_uid')}
    reader = NativeServiceSessionReader(providers['qos'].api, KubectlUpfReadback(kubernetes, pinned_pods=pins), kubernetes,
        values['session_targets'])
    registry = ServiceRouteRegistry(path, native_reader=providers['applications'].api.endpoint, session_reader=reader)
    registry.current_snapshot_reader = context.round_ledger.queries.live_snapshot
    registry.current_ownership_reader = getattr(context.round_ledger.leases, 'intent_traffic_lease', None)
    registry.application_activity_reader = providers['applications'].api.inspect
    context.intent_service_routes = registry
    context.intent_application_stream_factory = lambda job: providers['applications'].api.stream_reader(
        job['serviceRoute']['application_instance_id'], job['receiver_uid'], direction=job['direction'])
    from backend.onprem.intents.application.execution import ScenarioTransitionAdapter
    transition = ScenarioTransitionAdapter(registry,
        lambda: getattr(getattr(context, 'round_coordinator', None), 'resources', None),
        lambda: getattr(getattr(context, 'intent_service', None), 'event_loop', None),
        commissioned=values.get('scenario_transition', {}).get('enabled', False))
    context.intent_scenario_transition_adapter = registry.scenario_transition_adapter = transition
    registry.current_scenario_attachment_reader = lambda round_id: context.intent_service.repository.active_scenario_attachment(round_id)
    resources = CurrentRouteResources(lambda:getattr(getattr(context,'round_coordinator',None),'resources',None), registry)
    providers['application_endpoints'] = ApplicationEndpointProvider(registry)
    providers['service_flows'] = ServiceFlowProvider(resources, registry, context.round_ledger.queries.live_snapshot,
        loop_getter=lambda:getattr(getattr(context,'intent_service',None),'event_loop',None))
    providers['session_routes'] = SessionRebuildProvider(registry, context.round_ledger, service_reader=lambda: getattr(context,'intent_service',None), loop_reader=lambda:getattr(context,'intent_event_loop',None), binding_reader=lambda:getattr(context,'intent_session_binding_reader',None))
    existing = getattr(getattr(context, 'round_coordinator', None), 'resources', None)
    if existing is not None:
        existing.service_routes = registry
