"""Write the commissioned runtime sources and intent authorities for a city."""
from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS
import json
from pathlib import Path
import shlex
import shutil
import subprocess
from datetime import datetime, timedelta, timezone

from backend.onprem.domain.intents.infrastructure import InfrastructurePolicy
from backend.onprem.domain.intents.infrastructure import (
    commissioned_host_budget_digest,
    policy_manifest_digest,
)
from backend.onprem.domain.intents.bootstrap_continuation import require
from backend.onprem.runtime.resources.city_inventory import LocalRuntimeAbsenceSource
from backend.onprem.runtime.resources.applications import ApplicationLifecycleController
from backend.onprem.runtime.resources.application_readback import application_echo_container, application_echo_service_ports

# Echo probe profile: 1000 packets at 200 pps (5 ms) = ~5.0 s send + 0.3 s deadline, inside the 5 s target window and
# the 10 s probe budget. One probe already holds the 1000 packets (loss floor ceil(10/threshold): 334 basic, 1000 high).
ECHO_PROBE_PROFILE = dict(port=5301, count=1000, intervalMs=5, responseTimeoutMs=200, lateGraceMs=100)


def pin(record):
    return dict(ref=record.ref, version=record.version, digest=record.digest)


def infrastructure(c, rows, node, cluster_uid, namespace_uid, scope):
    host = c.city.definition.deployment.host_ref
    envelope = c.compiled['city']['hostEnvelope']
    def memory(values):
        return int(values['memoryBytes']) // 1048576 if 'memoryBytes' in values else int(values['memoryMiB'])
    ceilings = {key: dict(cpu_millicores=site['admissionBudget']['cpuMillicores'],
                          memory_mib=memory(site['admissionBudget']))
                for key, site in c.compiled['city']['sites'].items()}
    targets = []
    for row in rows:
        kind = 'gnb' if row['kind'] == 'ran' else 'upf' if row.get('nfType') == 'UPF' else 'core'
        checks = ['identity','configuration','kubernetes_ready']
        if kind == 'gnb':
            checks.append('ngap')
        if kind == 'upf' or row.get('nfType') == 'SMF':
            checks.append('smf_registry')
        targets.append(dict(resource_id=row['componentId'], kind=kind, management_mode='bootstrap',
            binding_mode='commissioned-deployment-owners/v1', manifest_entry_id=row['workloadName'],
            checks=checks, namespace=c.namespace, name=None, native_uid=None, configuration_digest=None,
            image_digest=None, site_id=row['siteId'], node_id=node['name'], slice_id=None))
    policy = dict(schema_version='cityverse.infrastructure-policy/v2',
        source_ref=dict(id='city-bootstrap', revision=1, digest=''),
        catalog_ref=dict(id='city-catalog', revision=1, digest='sha256:'+c.city.config_digest.removeprefix('sha256:')),
        budget_ref=dict(id='host-budgets', revision=1, digest=commissioned_host_budget_digest(c.compiled['city'])),
        namespace=c.namespace, cluster_uid=cluster_uid, namespace_uid=namespace_uid, network_scope=scope,
        manifest_digest='', targets=targets, backing=[dict(backing_id=host, backing_uid=node['uid'],
        cpu_millicores=envelope['cpuMillicores'], memory_mib=memory(envelope), site_ceilings=ceilings)])
    policy['source_ref']['digest'] = policy['manifest_digest'] = policy_manifest_digest(policy)
    InfrastructurePolicy.from_dict(policy)
    return policy


def population(c, rows, objects):
    targets = {}
    def target(row, role, logical, port, executable):
        spec = objects[row['workloadKind'],row['workloadName']]['spec']['template']['spec']
        container = spec['containers'][0]
        targets[logical] = row['componentId']
        result = dict(logical_id=logical, role=role, pod_name=None, container=container['name'],
            image=container['image'], runtime_image_id=container['image'], port=port, process_executable=executable)
        if role == 'gnb':
            reader, = [x for x in spec['containers'] if x['name'] != container['name']]
            result.update(read_container=reader['name'], read_image=reader['image'])
        return result
    smf, = [r for r in rows if r.get('nfType') == 'SMF']
    amf, = [r for r in rows if r.get('nfType') == 'AMF']
    boot = c.compiled['bootstrap']
    gnb_rows = {r['componentId']:r for r in rows if r['kind'] == 'ran'}
    cells = []
    for key, config in [(boot['selectedGnbId'], boot['gnbConfiguration']),
                        *boot.get('gnbConfigurations', {}).items()]:
        ran = config['gnb']
        cells.append(dict(target=target(gnb_rows[key], 'gnb', key, ran['api']['port'], '/free-ran-ue/free-ran-ue'),
                          gnb_id=ran['gnbId'], gnb_name=ran['gnbName']))
    plmn = boot['gnbConfiguration']['gnb']['plmnId']
    smf_labels = objects[smf['workloadKind'],smf['workloadName']]['spec']['selector']['matchLabels']
    label = next(k for k,v in smf_labels.items() if v == 'smf')
    config = dict(context=c.context, namespace=c.namespace, smf_label_key=label, smf_label_value='smf',
                  amf=target(amf, 'amf','amf',8080,'/free5gc/amf'),
                  smfs=[target(smf,'smf','smf',8000,None)], gnb=cells[0]['target'],
                  gnb_id=cells[0]['gnb_id'], gnb_name=cells[0]['gnb_name'], additional_gnbs=cells[1:],
                  request_timeout_seconds=30, plmn=plmn['mcc']+plmn['mnc'], membership_census=True)
    return dict(configuration=config, sourceTargets=targets, bindingMode='commissioned-deployment-owners/v1',
                bindings=[dict(ueId=b.ue_id, podName=f'cv-ue-g1-{i}') for i,b in enumerate(c.bindings)])


def session_sources(c, rows, objects, pop, origin, scope):
    upf, = [r for r in rows if r.get('nfType') == 'UPF']
    name = upf['workloadName']
    pod = objects[upf['workloadKind'],upf['workloadName']]['spec']['template']
    nets = json.loads(pod['metadata']['annotations']['k8s.v1.cni.cncf.io/networks'])
    interfaces = {n['interface']:n['ips'][0].split('/')[0] for n in nets}
    boot = c.compiled['bootstrap']
    ran = boot['gnbConfiguration']['gnb']
    peers = dict(n3=ran['ranN3Ip'], n6=boot['upf']['n6Subnet']+'.1')
    config = pop['configuration']
    smf = config['smfs'][0]['logical_id']
    gnb = config['gnb']['logical_id']
    gnb_ids = [gnb, *(cell['target']['logical_id'] for cell in config['additional_gnbs'])]
    services = c.city.profile(c.city.definition.service_catalog_ref,'services').services
    policy = dict(sessionLimit=c.count, smfId=smf, gnbId=gnb, gnbPodName=None,
        gnbContainer=config['gnb']['container'], gnbN3Interface='n3', dataNetworkId=services[0].dnn,
        probe=dict(container='upf-evidence', interfaces=interfaces, peers=peers,
                   method='python-icmp',transport='kubectl'))
    if config['additional_gnbs']:
        policy['additionalGnbPaths'] = [dict(gnbId=scope['target']['logical_id'],gnbPodName=None,
            gnbContainer=scope['target']['container'],gnbN3Interface='n3',
            n3Peer=boot['gnbConfigurations'][pop['sourceTargets'][scope['target']['logical_id']]]['gnb']['ranN3Ip'])
            for scope in config['additional_gnbs']]
    return dict(smfOrigin=origin, requestTimeoutSeconds=5, mode='current-native-session-cut/v1',
        networkScope=scope, bindingMode='commissioned-deployment-owners/v1',
        targets={name:dict(pod_name=None,pod_uid=None,native_upf_id=None,
        container=pod['spec']['containers'][0]['name'],n6_interface='n6')},
        instanceIds=dict(smf={smf:pop['sourceTargets'][smf]}, upf={name:upf['componentId']},
                         gnb={k:pop['sourceTargets'][k] for k in gnb_ids}),
        candidateObservation=dict(mode='commissioned-ip-reachability/v1',targets={name:policy}))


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
    ApplicationLifecycleController.validate_catalog(templates, slots)
    from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
    _, cpu, memory = CityDeploymentExecutor._envelope(templates[profile.ref]['pod'])
    resources = json.loads(profile.payload)['resources']
    require((cpu, memory) == (resources['cpuMillicores'], resources['memoryBytes']),
            'Commissioned application Pod requests must equal the city application profile')
    return templates, slots, {slot:pin(profile) for slot in slots}


def runtime_absence(kube, node, base, host):
    pid = int(subprocess.check_output(['systemctl','show','--property=MainPID','--value','kubelet'],text=True))
    proc = Path('/proc')/str(pid)
    require((proc/'exe').resolve(strict=True).name == 'kubelet', 'Kubelet main process unavailable')
    args = (proc/'cmdline').read_bytes().decode().rstrip('\0').split('\0')
    configs = [arg.split('=',1)[1] for arg in args if arg.startswith('--config=')]
    configs.extend(args[i+1] for i,arg in enumerate(args[:-1]) if arg == '--config')
    require(len(configs) <= 1, 'Ambiguous kubelet configuration')
    extra = {'kubeletConfig':{'path':configs[0]}} if configs else {}
    endpoint, _ = LocalRuntimeAbsenceSource._kubelet_endpoint(extra,args)
    endpoint = 'unix://'+str(Path(endpoint.removeprefix('unix://')).resolve(strict=True))
    crictl = str(Path(shutil.which('crictl') or '/usr/bin/crictl').resolve(strict=True))
    version = LocalRuntimeAbsenceSource._read(dict(crictlPath=crictl,runtimeEndpoint=endpoint),
                          ('version',), datetime.now(timezone.utc)+timedelta(seconds=15))
    return dict(schemaVersion='cityverse.local-runtime-absence/v2', **base, **extra,
        nodeName=node['name'], nodeUid=node['uid'], hostBootId=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
        runtimeEndpoint=endpoint, crictlPath=crictl, runtimeName=version['runtimeName'],runtimeVersion=version['runtimeVersion'],
        runtimeApiVersion=version['runtimeApiVersion'], hostAdmissionPolicyPath=host['path'],
        writerScope='enrolled-kubernetes-only',migrationEvidenceRef='fresh-namespace:'+base['namespaceUid'],
        kubeletPid=pid,kubeletStartTicks=int((proc/'stat').read_text().rsplit(')',1)[1].split()[19]))


def source_documents(c, mapping, manifest, docs, observed, kube, args, save, plan, credentials):
    files = args.state_dir/'journals'
    files.mkdir(mode=0o700,exist_ok=True)
    paths = dict(zip(('city-allocations','intent-journal','resident-population','runtime-generations','application-journal','upf-journal'),
                     (str(files/n) for n in ('intents.sqlite3','intents.sqlite3','ue.population.db','ue.sqlite3','applications.sqlite3','upf.sqlite3'))))
    routes = str(files/'service-routes.sqlite3')
    node = kube.get('Node',args.node)['metadata']
    cluster = kube.get('Namespace','kube-system')['metadata']['uid']
    ns = kube.get('Namespace',c.namespace)['metadata']['uid']
    scope, = {b.network_scope for b in c.bindings}
    objects = {(d['kind'],d['metadata']['name']):d for d in docs}
    rows = mapping['workloads']
    policy = infrastructure(c,rows,node,cluster,ns,scope)
    policy_ref = save('city-infrastructure-policy.json',policy)
    admission, = [r for r in c.source_profiles if r.kind == 'admission']
    backing, = policy['backing']
    accounting = dict(schemaVersion='cityverse.native-accounting/v2',configRevision=c.city.config_revision,
        hostRef=c.city.definition.deployment.host_ref,backingId=backing['backing_id'],backingUid=node['uid'],
        failureDomain='node-'+node['uid'],admissionProfileRef=admission.ref,admissionProfileDigest=admission.digest,
        admissionProfile=dict(ref=admission.ref,version=admission.version,kind='admission',data=json.loads(admission.payload)),
        resourceBasis='requests',overcommit='forbidden',requiredJournalSources=sorted(paths))
    inventory = dict(policy=policy_ref,renderedManifest=manifest,accountingPolicy=save('accounting-policy.json',accounting),
                     admissionProfile=save('admission-profile.json',pin(admission)),dynamicAuthority=None)
    base = dict(commissionDigest=c.digest,context=c.context,namespace=c.namespace)
    city_scope = dict(**base,cityId=c.city.definition.city_id,configRevision=c.city.config_revision,configDigest=c.city.config_digest)
    host = save('host-admission-policy.json',dict(schemaVersion='cityverse.host-admission/v2',mode='bootstrap-exclusive',
        **base,lockPath=str(files/'writers.lock'),journalPaths=paths,auxiliaryJournalPaths={'service-routes':routes}))
    identity = c.city.profile(c.city.definition.ues.identity_profile_ref,'identity')
    manager = identity.resident_pod.traffic_manager_image
    templates,slots,profiles = application_catalog(c,args.node,manager)
    app = dict(schema='cityverse.application-controller/v1',context=c.context,namespace=c.namespace,
               journal=paths['application-journal'],binding_registry=routes,templates=templates,slots=slots)
    app_ref = save('application-controller.json',app)
    upf = save('upf-controller.json',dict(schema='cityverse.upf-controller/v1',context=c.context,namespace=c.namespace,
               journal=paths['upf-journal'],templates={},existing_targets={}))
    pending = dict(paths)
    pending['application-journal'] = dict(controllerConfig=app_ref,targetSites={k:c.city.definition.bootstrap.central_site_id for k in slots})
    pending['upf-journal'] = dict(controllerConfig=upf,targetSites={})
    apps = dict(applicationJournal=app['journal'],routeJournal=routes,requestTimeoutSeconds=30,
                maximumAgeSeconds=COMMISSION_MAX_AGE_SECONDS,templates=templates,slots=slots,profileBindings=profiles,managerImage=manager)
    pop = population(c,rows,objects)
    origin = 'http://'+observed['Service','smf']['spec']['clusterIP']+':8000'
    sessions = session_sources(c,rows,objects,pop,origin,scope)
    obs = dict(schemaVersion='cityverse.observation-sources/v2',**city_scope,inventory=save('inventory.json',inventory),
        population=save('population.json',pop),sessions=save('sessions.json',sessions),applications=save('applications.json',apps),
        pendingSources=save('pending-sources.json',pending))
    mongo = objects['StatefulSet','mongodb']['spec']['template']['spec']['containers'][0]
    live_base = dict(**base,clusterUid=cluster,namespaceUid=ns)
    subscriptions = dict(schemaVersion='cityverse.bootstrap-subscriptions/v2',**live_base,
        bindingMode='commissioned-deployment-owners/v1',bootstrapTarget='mongodb',containerName=mongo['name'],
        image=mongo['image'],database='free5gc',credentialsFile={'path':str(credentials)},
        credentialsSecretUid=kube.get('Secret','cityverse-ue-credentials')['metadata']['uid'])
    artifacts = dict(schemaVersion='cityverse.deployment-artifacts/v1',commissionDigest=c.digest,
        nativePair=dict(image=c.compiled['bootstrap']['nativePair']['image'],artifactDirectory=str(args.gnb_artifact)),
        ueArtifact=dict(image=c.registration.image,artifactDirectory=str(args.ue_artifact)))
    directory = Path(manifest['path']).parent
    variables = write_operator_configuration(c, policy, origin, directory,sessions=sessions,objects=objects,observed=observed)
    variables.update(CITYVERSE_ONPREM_CITY_INFRASTRUCTURE_POLICY_FILE=policy_ref['path'],
        CITYVERSE_ONPREM_ROUND_STATE_FILE=str(files/'rounds.sqlite3'),
        CITYVERSE_ONPREM_CONTINUOUS_TRAFFIC_DIRECTORY=str(files/'continuous-traffic'),
        CITYVERSE_MANAGED_QOS_SOCKET=str(args.state_dir/'managed-qos'/'smf.sock'),
        CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY=str(files/'policy-quarantine.json'),
        CITYVERSE_APPLICATION_CONTROLLER_CONFIG_FILE=app_ref['path'],CITYVERSE_UPF_CONTROLLER_CONFIG_FILE=upf['path'],
        CITYVERSE_ONPREM_CREDENTIALS_FILE=str(credentials),KUBECONFIG=str(args.kubeconfig),
        CITYVERSE_GNB_ARTIFACT_DIR=str(args.gnb_artifact))
    with (directory/'operator.env').open('x',encoding='utf-8') as stream:
        for k,v in variables.items():
            stream.write('export '+k+'='+shlex.quote(str(v))+'\n')
    return dict(schemaVersion='cityverse.deployment-sources/v2',**city_scope,
        observationSources=save('observation-sources.json',obs),hostAdmissionPolicy=host,
        artifactPolicy=save('artifact-policy.json',artifacts),deploymentPlan=save('fresh-plan.json',plan),
        bootstrapPhase='full',infrastructureResourceTimeoutMilliseconds=args.infrastructure_timeout_seconds*1000,
        observationOperationTimeoutMilliseconds=420000,
        runtimeAbsence=save('fresh-runtime.json',runtime_absence(kube,node,live_base,host)),
        bootstrapSubscriptions=save('bootstrap-subscriptions.json',subscriptions))

from backend.onprem.operations.deployment.native_env import _intent_configuration, _policy_inventory
from backend.onprem.operations.deployment.commission_catalog import write_catalog
from backend.onprem.orchestration.city_bootstrap.city_infrastructure import registered_af_policy_inventory
from backend.onprem.runtime.resources.clients import FixedOriginSessionQerApi
from backend.onprem.storage.core import sql_acceptance as acceptance
from backend.onprem.storage.core.sql import execute as execute_statement
from backend.onprem.storage.core.connection import open_db


MANAGED_INTENT_ACTIONS = ('update_qos', 'scale_nf', 'reattach_ue', 'deploy_gnb')


def add_multi_action_resources(config, commission):
    """Open scale_nf and reattach_ue next to update_qos from the commissioned city.

    Defaults: stateless SBI Deployments (named like the component) scale 1..3;
    the first resident UE may move to the first additional gNB. resize_nf is not
    opened here: it works on Pod names (Deployment Pods carry generated suffixes)
    and needs an operator calibration profile, so the operator adds it by hand.
    """
    from backend.onprem.domain.intents.managed_actions import scale_rejection
    components = commission.compiled['compiledCity']['coreComponents']
    types = {c['name']: str(c.get('nfType') or c['kind']).upper() for c in components}
    scalable = {name: nf_type for name, nf_type in types.items() if scale_rejection(nf_type) is None}
    # These targets are derived from the commissioned city below; drop any static
    # copies from the template so CapacityPolicyValidator sees one row per target.
    config['targets'] = [t for t in config['targets'] if t['action'] not in ('scale_nf', 'reattach_ue', 'deploy_gnb')]
    if scalable:
        config['providers']['kubernetes_scale'] = {
            'context': commission.context,
            'namespace': commission.namespace,
            'deployments': scalable,
            'min_replicas': 1,
            'max_replicas': 3,
            'ready_timeout_seconds': 120,
        }
    for name, nf_type in sorted(scalable.items()):
        config['targets'].append({
            'target_id': name,
            'action': 'scale_nf',
            'preserves_guarantees': True,
            'fixed_cost': 1,
            'numeric_bounds': {'replicas': [1, 3]},
            'fixed_parameters': {'nf_type': nf_type},
        })
    bootstrap = commission.compiled['bootstrap']
    other_gnbs = [g for g in bootstrap.get('additionalGnbIds', ()) if g != bootstrap['selectedGnbId']]
    from backend.onprem.runtime.ue.gnb_deployment import planned_cells
    candidates = sorted(planned_cells(commission.compiled)) if commission.compiled.get('city', {}).get('gnbs') else []
    for facility in candidates:
        config['targets'].append(dict(target_id=facility, action='deploy_gnb',
                                      preserves_guarantees=True, fixed_cost=1,
                                      fixed_parameters={'facility_id': facility}))
    if commission.bindings and other_gnbs:
        supi = commission.bindings[0].supi
        config['targets'].append({
            'target_id': supi,
            'action': 'reattach_ue',
            'preserves_guarantees': True,
            'fixed_cost': 1,
            'disruption_seconds': 30,
            'fixed_parameters': {'supi': supi, 'target_gnb_id': other_gnbs[0]},
        })
    for binding in commission.bindings:
        for facility in candidates:
            # A policy has one exact destination. Distinct UE/facility targets keep grants independent.
            config['targets'].append(dict(target_id=binding.supi + '@' + facility, action='reattach_ue',
                                          preserves_guarantees=True, fixed_cost=1, disruption_seconds=30,
                                          fixed_parameters={'supi': binding.supi, 'target_gnb_id': facility}))
    allowed = [a for a in MANAGED_INTENT_ACTIONS if a != 'scale_nf' or scalable]
    allowed = [a for a in allowed if a != 'reattach_ue' or (commission.bindings and (other_gnbs or candidates))]
    allowed = [a for a in allowed if a != 'deploy_gnb' or candidates]
    upf_grants = {row['action'] for row in config['targets']
                  if row['action'] in ('add_upf', 'assign_sessions') and config['providers'].get('upf')}
    facility_targets = {t['target_id'] for t in config['targets'] if t['action'] == 'add_upf'
                        and t.get('fixed_parameters', {}).get('facility_id')}
    interruption = config.get('managed_workload_interruption_seconds', 0)
    if (type(interruption) in (int,float) and interruption > 0
            and config.get('managed_upf_actions_enabled') is True and 'assign_sessions' in upf_grants
            and 'assign_sessions' in config['scenario_ai_iteration'].get('allowedActions', ())
            and any(b.get('allow_session_migration') is True and 'assign_sessions' in b.get('allowed_actions', ())
                    for b in config['budgets'].values())):
        for target in config['targets']:
            if (target['action'] == 'assign_sessions' and target['target_id'] in facility_targets
                    and target.get('fixed_parameters') == {'mode':'new_sessions'}):
                target['fixed_parameters'] = {'mode':'reestablish'}
                target.setdefault('disruption_seconds', interruption)
    for budget in config['budgets'].values():
        commissioned = upf_grants.intersection(budget.get('allowed_actions', ()))
        budget['allowed_actions'] = [*allowed, *sorted(commissioned)]
    iteration = config['scenario_ai_iteration']
    iteration['allowedActions'] = [*allowed, *sorted(upf_grants.intersection(iteration.get('allowedActions', ())))]
    return config


def operator_intent_policy(commission, policy, smf_origin, *, sessions, objects, observed):
    targets = [row['resource_id'] for row in policy['targets'] if row['kind'] == 'upf']
    if len(targets) != 1 or policy['namespace'] != commission.namespace:
        raise ValueError('A single initial shared UPF in the commissioned namespace is required')
    FixedOriginSessionQerApi(smf_origin)
    template = (Path(__file__).resolve().parents[4] / 'infrastructure/onprem/examples'
                / 'city-20ue/operator/intent-configuration.example.json')
    config = json.loads(template.read_text(encoding='utf-8'))
    # The SMF exposes its own exact-session capability and QER inventory endpoints.
    config['providers'] = {'qos': {'origin': smf_origin, 'timeout': 5}}
    target, = sessions['targets']
    if sessions['instanceIds']['upf'].get(target) != targets[0]:
        raise ValueError('Native UPF does not match the commissioned city object')
    workload = objects['Deployment', target]['spec']['template']
    interfaces = {n['interface']: n for n in json.loads(workload['metadata']['annotations']['k8s.v1.cni.cncf.io/networks'])}
    service = target + '-evidence'
    service_uid = observed['Service',service]['metadata']['uid']
    config['targets'][0]['target_id'] = target
    config['qos_telemetry_targets'] = {target: {'upf_id': target}}
    config['session_inventory'] = dict(network_scope=sessions['networkScope'],
        smf_id=next(iter(sessions['instanceIds']['smf'])),upf_bindings={
            target: dict(native_node_ip=interfaces['n4']['ips'][0].split('/')[0])})
    config['native_nf_load'] = dict(context=commission.context,namespace=commission.namespace,targets={
        target:dict(container=sessions['targets'][target]['container'],native_upf_name=target,
            evidence_service=service,evidence_service_uid=service_uid,n3_interface='n3',n6_interface='n6',
            n3_network=commission.namespace+'/'+interfaces['n3']['name'],
            n6_network=commission.namespace+'/'+interfaces['n6']['name'])})
    config['path_capacity_publication'] = True
    add_multi_action_resources(config, commission)
    protocol = config['scenario_ai_iteration']['measurementProtocol']
    protocol['warmup_source_ref'] = config['scenario_ai_iteration']['revision']
    return config


def write_operator_configuration(commission, policy, smf_origin, output, *, sessions, objects, observed):
    directory = Path(output).resolve(strict=True)
    config = operator_intent_policy(commission,policy,smf_origin,sessions=sessions,objects=objects,observed=observed)

    inventory = directory / 'policy-journal-inventory.json'
    journal = directory / 'af-policy.sqlite3'
    intent = directory / 'intent-configuration.json'
    for path in (inventory, journal, intent):
        if path.exists() or path.is_symlink():
            raise FileExistsError(path)
    journal.touch(mode=0o600, exist_ok=False)
    with open_db(journal, mode='create', fenced=False) as db:
        with db:
            execute_statement(db, acceptance.Query.CONSTRAINED_94)
    for path, document in ((intent, config), (inventory, {'version': 1, 'journals': [str(journal)]})):
        with path.open('x', encoding='utf-8') as stream:
            json.dump(document, stream, indent=2)
            stream.write('\n')
        path.chmod(0o600)
    for validate, path in ((_intent_configuration, intent), (_policy_inventory, inventory)):
        problem = validate(str(path))
        if problem:
            raise ValueError(problem)
    registered_af_policy_inventory(inventory)
    return {'CITYVERSE_DEMAND_CATALOG_FILE': str(write_catalog(commission, directory)),
            'CITYVERSE_INTENT_CONFIG_FILE': str(intent),
            'CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY': str(inventory)}
