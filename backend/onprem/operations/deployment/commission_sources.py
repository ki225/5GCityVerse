"""Generate static scenario resources and the direct AI provider configuration."""
import json
from pathlib import Path
import shlex
from backend.onprem.core.config_files import require
from backend.onprem.operations.deployment.commission_catalog import write_catalog
from backend.onprem.runtime.resources.application_readback import application_echo_container, application_echo_service_ports
from backend.onprem.runtime.resources.applications import validate_catalog

ECHO_PROBE_PROFILE = dict(port=5301, count=200, intervalMs=5, responseTimeoutMs=500, lateGraceMs=100)

def application_catalog(c, node, manager, slot_count=None):
    # One slot per resident UE by default; each slot serves one live iperf3 instance (maxConcurrentFlowsPerInstance=1).
    slot_count = c.count if slot_count is None else slot_count
    require(slot_count >= 1, 'Application slot count must be positive')
    profile, = [r for r in c.source_profiles if r.kind == 'application']
    listeners, containers, ports = {}, [], []
    for direction, name, port in [('ul','traffic',5201),('dl','traffic-dl',5203)]:
        listeners[direction] = dict(container=name, port=port)
        containers.append(dict(name=name,image=manager, command=['iperf3','-s','-p',str(port),
            '--json-stream','--forceflush','-i','5'], env=[dict(name='TMPDIR',value='/dev/shm')],
            ports=[dict(containerPort=port,protocol=p) for p in ('TCP','UDP')],
            readinessProbe=dict(tcpSocket=dict(port=port),periodSeconds=5,timeoutSeconds=2),
            securityContext=dict(allowPrivilegeEscalation=False,readOnlyRootFilesystem=True,capabilities=dict(drop=['ALL'])),
            resources=dict(requests=dict(cpu='2m',memory='16Mi'),limits=dict(memory='32Mi'))))
        ports.extend(dict(name=direction+'-'+p.lower(),port=port,targetPort=port,protocol=p) for p in ('TCP','UDP'))
    # Commissioned UDP echo sidecar (same traffic-manager image) so RTT/loss targets can be measured.
    probe = dict(ECHO_PROBE_PROFILE)
    containers.append(application_echo_container(probe, manager))
    ports.extend(application_echo_service_ports(probe))
    templates = {profile.ref:dict(container='traffic',port=5201,protocol='TCP',direction_listeners=listeners,
        application_probe=dict(probe, container='application-echo', measurementDefinitionRef='udp-application-echo-roundtrip-v1'),
        pod=dict(apiVersion='v1',kind='Pod',metadata=dict(labels={}),spec=dict(containers=containers,
        restartPolicy='Always',securityContext=dict(runAsNonRoot=True,runAsUser=1000,runAsGroup=1000,
        seccompProfile=dict(type='RuntimeDefault')))), service=dict(apiVersion='v1',kind='Service',spec=dict(ports=ports)))}
    names = {f'central-traffic-{i}':f'cityverse-central-traffic-{i}' for i in range(slot_count)}
    slots = {slot:dict(template_id=profile.ref,node_ids=[node],pod_name=obj,service_name=obj,endpoint_id=obj)
             for slot,obj in names.items()}
    validate_catalog(templates, slots)
    from backend.onprem.domain.capacity.pod_requests import pod_spec_requests
    amount = pod_spec_requests(templates[profile.ref]['pod']['spec'])
    resources = json.loads(profile.payload)['resources']
    require((amount.cpu_millicores, amount.memory_bytes) == (resources['cpuMillicores'], resources['memoryBytes']),
            'Commissioned application Pod requests must equal the city application profile')
    return templates, slots, {slot:pin(profile) for slot in slots}

def pin(record):
    return dict(ref=record.ref, version=record.version, digest=record.digest)


def scale_provider(commission, workloads):
    """The kubernetes_scale provider: each scalable core component with the Deployment name the render gave it, or None."""
    from backend.onprem.domain.intents.managed_actions import scale_rejection
    # The Deployment name is read from the rendered-observation mapping (the render's controller matched to the component
    # by its role label, validated one-to-one at admission), never derived from the component name.
    scalable = {w['componentId']: dict(nfType=str(w.get('nfType') or w['kind']).upper(), deployment=w['workloadName'])
                for w in workloads if w['workloadKind'] == 'Deployment' and w['kind'] != 'ran'
                and scale_rejection(w.get('nfType') or w['kind']) is None}
    return {'context': commission.context, 'namespace': commission.namespace, 'deployments': scalable,
            'min_replicas': 1, 'max_replicas': 3, 'ready_timeout_seconds': 120} if scalable else None


def write_operator_configuration(commission, origin, directory, workloads):
    template = Path(__file__).resolve().parents[4] / 'infrastructure/onprem/examples/city-20ue/operator/intent-configuration.example.json'
    options = json.loads(template.read_text(encoding='utf-8'))
    config = dict(schema=options['schema'], providers={'qos': {'origin': origin, 'timeout': 5}},
                  policy_catalog=options['policy_catalog'],
                  scenario_ai_iteration={key: value for key, value in options['scenario_ai_iteration'].items()
                    if key in ('maxRounds', 'intervalSeconds', 'decisionTimeoutSeconds', 'actionTimeoutSeconds',
                               'negotiationMaxToolCalls', 'negotiationMaxToolRounds', 'negotiationTimeoutSeconds',
                               'negotiationTokenBudget')})
    scale = scale_provider(commission, workloads)
    if scale:
        config['providers']['kubernetes_scale'] = scale
    intent = directory / 'intent-configuration.json'
    with intent.open('x', encoding='utf-8') as stream:
        json.dump(config, stream, indent=2)
    intent.chmod(0o600)
    return {'CITYVERSE_DEMAND_CATALOG_FILE': str(write_catalog(commission, directory)),
            'CITYVERSE_INTENT_CONFIG_FILE': str(intent)}


def source_documents(c, mapping, manifest, docs, observed, kube, args, save, plan, credentials):
    files = args.state_dir / 'journals'
    files.mkdir(mode=0o700, exist_ok=True)
    identity = c.city.profile(c.city.definition.ues.identity_profile_ref, 'identity')
    manager = identity.resident_pod.traffic_manager_image
    templates, slots, profiles = application_catalog(c, args.node, manager)
    apps = dict(templates=templates, slots=slots, profileBindings=profiles, managerImage=manager)
    origin = 'http://' + observed['Service','smf']['spec']['clusterIP'] + ':8000'
    sessions = dict(smfOrigin=origin, requestTimeoutSeconds=5,
                    targets={r['workloadName']: {} for r in mapping['workloads'] if r.get('nfType') == 'UPF'})
    resources = dict(schemaVersion='cityverse.observation-sources/v2',
                     sessions=save('sessions.json', sessions), applications=save('applications.json', apps))
    directory = Path(manifest['path']).parent
    variables = write_operator_configuration(c, origin, directory, mapping['workloads'])
    variables.update(CITYVERSE_ONPREM_ROUND_STATE_FILE=str(files/'rounds.sqlite3'),
        CITYVERSE_MANAGED_QOS_SOCKET=str(args.state_dir/'managed-qos'/'smf.sock'),
        KUBECONFIG=str(args.kubeconfig),
        CITYVERSE_GNB_ARTIFACT_DIR=str(args.gnb_artifact))
    with (directory/'operator.env').open('x', encoding='utf-8') as stream:
        for key, value in variables.items():
            stream.write('export ' + key + '=' + shlex.quote(str(value)) + '\n')
    return dict(schemaVersion='cityverse.deployment-sources/v2', observationSources=save('scenario-resources.json', resources),
        deploymentPlan=save('bootstrap-plan.json', plan), bootstrapPhase='full',
        infrastructureResourceTimeoutMilliseconds=args.infrastructure_timeout_seconds*1000,
        bootstrapSubscriptions=save('bootstrap-subscriptions.json', {'credentialsFile': {'path': str(credentials)}}))
