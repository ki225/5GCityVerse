"""Commission a fresh single-node city. Only the backend creates workloads."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import uuid

import yaml

from backend.onprem.operations.deployment import journal_preparation, source_staging, native_runtime
from backend.onprem.operations.deployment.commission_sources import source_documents
from backend.onprem.domain.intents.bootstrap_continuation import require


ROOT = Path(__file__).resolve().parents[4]
WORKLOADS = {'Deployment', 'StatefulSet', 'Pod'}
PREREQUISITES = {'Service', 'ConfigMap', 'Secret', 'ServiceAccount', 'Role', 'RoleBinding',
                 'NetworkAttachmentDefinition', 'NetworkPolicy', 'PodDisruptionBudget',
                 'PersistentVolume', 'PersistentVolumeClaim', 'StorageClass'}
CLUSTER_SCOPED = {'Namespace', 'Node', 'PersistentVolume', 'StorageClass'}
OWNER = 'cityverse.io/commission-owner'


class Planned(Exception):
    pass


class Cluster:
    def __init__(self, config, context, namespace):
        self.command = ['kubectl', '--kubeconfig', str(config), '--context', context,
                        '--request-timeout=20s']
        self.namespace = namespace

    def call(self, args, obj=None):
        result = subprocess.run(self.command + args, text=True, capture_output=True,
                                input=json.dumps(obj) if obj is not None else None, timeout=35)
        if result.returncode:
            raise ValueError('kubectl ' + args[0] + ' failed: ' + result.stderr.strip()[:500])
        return json.loads(result.stdout) if result.stdout.strip() else None

    def get(self, kind, name):
        scope = [] if kind in CLUSTER_SCOPED else ['-n', self.namespace]
        resource = ('network-attachment-definitions.k8s.cni.cncf.io'
                    if kind == 'NetworkAttachmentDefinition' else kind)
        return self.call(['get', resource, name, *scope, '--ignore-not-found', '-o', 'json'])

    def inventory(self, kinds):
        resources = ['network-attachment-definitions.k8s.cni.cncf.io' if k=='NetworkAttachmentDefinition'
                     else k for k in sorted(kinds)]
        listing = self.call(['get',','.join(resources),'-n',self.namespace,'-o','json'])
        return {(o['kind'],o['metadata']['name']):o for o in listing['items']}

    def create(self, doc):
        return self.call(['create', '-f', '-', '-o', 'json'], doc)


def verify_local_images(documents, native_images):
    """Check locally distributed image aliases through the same CRI as kubelet."""
    required = set(native_images)
    for doc in documents:
        if doc['kind'] not in WORKLOADS:
            continue
        spec = doc['spec'] if doc['kind'] == 'Pod' else doc['spec']['template']['spec']
        for container in [*spec.get('initContainers', []), *spec['containers']]:
            ref = container['image']
            if ref.startswith(('docker.io/cityverse/', 'cityverse/')) or container.get('imagePullPolicy') == 'Never':
                required.add(ref)
    executable = shutil.which('crictl')
    require(executable, 'Install crictl on this Kubernetes node to verify local images')
    command = [executable, '--runtime-endpoint', 'unix:///run/containerd/containerd.sock', 'images', '-o', 'json']
    result = subprocess.run(command, capture_output=True, text=True, timeout=30)
    require(result.returncode == 0, 'Could not list the local kubelet containerd image inventory')
    images = json.loads(result.stdout)['images']
    available = {ref for image in images for ref in image.get('repoDigests', [])}
    aliases = set()
    tags = {}
    for ref in required:
        name, sep, digest = ref.partition('@')
        require(sep and re.fullmatch(r'sha256:[a-f0-9]{64}', digest), f'Image lacks a manifest digest: {ref}')
        registry, slash, image = name.rpartition('/')
        name = registry + slash + image.split(':')[0]
        if name.startswith('cityverse/'):
            name = 'docker.io/' + name
        if ':' in image:
            tags[name + ':' + image.split(':', 1)[1]] = digest
        require((name, digest) != ('docker.io/cityverse/amf',
                'sha256:cf7126165cde25cca7e173cbce753833c70055f4f838b085fb8917f03186c870'),
                'Rendered AMF lacks the membership API. Regenerate values, city inputs and render with the current AMF.')
        require((name, digest) != ('docker.io/cityverse/traffic-manager',
                'sha256:53f8f3f0a050c7513be271678e4e84495957f5505e2d132a0fab0624d21e6ff4'),
                'Selected traffic manager lacks native census. Regenerate values, city profiles and render.')
        aliases.add(name + '@' + digest)
    missing = sorted(aliases - available)
    require(not missing, 'Import these exact image manifests and repository aliases into containerd k8s.io: ' +
            ', '.join(missing))
    if aliases:
        ctr = shutil.which('ctr')
        require(ctr, 'Install ctr to check the canonical tagged names in containerd k8s.io')
        inventory = subprocess.run([ctr, '--address', '/run/containerd/containerd.sock', '-n', 'k8s.io',
                                    'images', 'ls'], capture_output=True, text=True, timeout=30, check=True)
        verify_containerd_tags(tags, inventory.stdout, images, aliases)


def verify_containerd_tags(expected, listing, cri_images=(), required_digests=()):
    # CRI ImageStatus may normalize a short tag. Kubelet's subsequent container
    # creation still needs the canonical name as an actual containerd image record.
    expected = dict(expected)
    tagged = {}
    required = set(required_digests)
    expected.update({alias: alias.rsplit('@', 1)[1] for alias in required})
    for image in cri_images:
        matches = required.intersection(image.get('repoDigests', ()))
        for alias in matches:
            repo, digest = alias.split('@')
            for tag in image.get('repoTags', ()):
                canonical = 'docker.io/' + tag if tag.startswith('cityverse/') else tag
                if canonical.startswith(repo + ':'):
                    expected[canonical] = digest
    for line in listing.splitlines():
        fields = line.split()
        if len(fields) < 4:
            continue
        name, digest = fields[0], fields[2]
        tagged[name] = (digest, 'io.cri-containerd.image=managed' in fields[-1].split(','))
        if name.startswith('cityverse/') and '@' not in name and ':' in name:
            canonical = 'docker.io/' + name
            if canonical.rsplit(':', 1)[0] + '@' + digest in required:
                expected[canonical] = digest
    missing = sorted(tag if '@' in tag else f'{tag}@{digest}' for tag, digest in expected.items()
                     if tagged.get(tag) != (digest, True))
    require(not missing, 'Image alias missing, unlabelled or bound to another manifest in containerd k8s.io: '
            + ', '.join(missing))


def partition(documents, mapping):
    workloads = {(r['workloadKind'], r['workloadName']): r for r in mapping['workloads']}
    creates, retained = [], []
    for doc in documents:
        key = doc['kind'], doc['metadata']['name']
        if key in workloads:
            row = workloads.pop(key)
            creates.append(dict(kind=key[0], name=key[1], siteId=row['siteId'],
                                bootstrapTarget=row['componentId'],
                                bootstrapKind='ran' if row['kind'] == 'ran' else 'core'))
        else:
            require(key[0] in PREREQUISITES, f'Unassigned rendered object {key}')
            retained.append(doc)
    require(not workloads, 'Rendered workload mapping is incomplete')
    return creates, retained


def snapshot(obj, save):
    meta = obj['metadata']
    require(meta.get('uid') and meta.get('resourceVersion') and not meta.get('deletionTimestamp'),
            'Retained object has no current Kubernetes identity')
    for k, empty in [('annotations', {}), ('labels', {}), ('ownerReferences', [])]:
        meta.setdefault(k, empty)
    key = obj['kind'] + '-' + meta['name']
    return dict(kind=obj['kind'], name=meta['name'], observedObject=save('observed-' + key + '.json', obj))


def write(path, value):
    # Readers and restart logic treat a published receipt as complete.
    with tempfile.NamedTemporaryFile(dir=path.parent) as stream:
        stream.write(json.dumps(value, indent=2).encode('utf-8'))
        stream.flush()
        os.fsync(stream.fileno())
        os.link(stream.name, path)


def link_indices():
    result = subprocess.check_output(['ip','-j','link','show'], text=True)
    names = {'cv-n2','cv-n4','cv-n3-embb','cv-n6-embb','cv-gw-embb'}
    return {i['ifname']:i['ifindex'] for i in json.loads(result) if i['ifname'] in names}


def bind_storage(kube, objects, workloads, owner, save):
    """Pin the Bound volume and claim before either becomes a city prerequisite."""
    kept = []
    for (kind,name), volume in list(objects.items()):
        if kind != 'PersistentVolume':
            continue
        volume_spec = volume['spec']
        claim = volume_spec.get('claimRef')
        if claim:
            require(claim['namespace'] == kube.namespace, 'MongoDB claim namespace changed')
        matches = [(d,t,i) for d in workloads if d['kind'] == 'StatefulSet'
                   for t in d['spec'].get('volumeClaimTemplates',[]) for i in range(d['spec'].get('replicas',1))
                   if t['spec'].get('storageClassName') == volume_spec.get('storageClassName')
                   and set(t['spec']['accessModes']) == set(volume_spec['accessModes'])
                   and (not claim or f"{t['metadata']['name']}-{d['metadata']['name']}-{i}" == claim['name'])]
        require(len(matches) == 1, 'Local volume must match one commissioned StatefulSet claim')
        workload,template,ordinal = matches[0]
        claim_name = f"{template['metadata']['name']}-{workload['metadata']['name']}-{ordinal}"
        pvc = kube.get('PersistentVolumeClaim',claim_name)
        if pvc is None:
            pvc = kube.create(dict(apiVersion='v1',kind='PersistentVolumeClaim',
                metadata=dict(name=claim_name,namespace=kube.namespace,labels={OWNER:owner}),
                spec={**template['spec'],'volumeName':name}))
        require(pvc['metadata'].get('labels',{}).get(OWNER) == owner and pvc['spec'].get('volumeName') == name,
                'Existing PVC owner or volume differs')
        deadline = time.monotonic()+45
        while True:
            pvc = kube.get('PersistentVolumeClaim',claim_name)
            volume = kube.get(kind,name)
            if pvc['status'].get('phase') == 'Bound' and volume['spec']['claimRef'].get('uid') == pvc['metadata']['uid']:
                break
            require(time.monotonic()<deadline, 'Kubernetes did not bind the local MongoDB volume')
            time.sleep(0.5)
        objects[kind,name] = volume
        kept.append(dict(**snapshot(pvc,save),workloadName=workload['metadata']['name'],
                         claimTemplate=template['metadata']['name'],ordinal=ordinal))
    return kept


def commission(args, scratch):
    sources = json.loads(args.city_inputs.read_bytes())
    state = args.state_dir
    storage = state / 'mongodb'
    smf = state / 'smf'
    socket_dir = state / 'managed-qos'
    require(len(os.fsencode(socket_dir / 'smf.sock')) < 108, 'Managed QoS socket path exceeds the Linux Unix socket limit')
    native = ROOT / 'backend/onprem'
    overlay = {'localStorage': {'mongodb': {'enabled': True, 'path': str(storage),
                                            'nodeName': args.node, 'createStorageClass': False}},
               'nativeRuntime': {'enabled': True, 'smf': {'stateHostPath': str(smf),
                   'managedQos': {'socketDirectory': str(socket_dir), 'lockFile': str(state/'journals'/'writers.lock')}}}}
    for role, file in [('ranEvidence', 'api/network/evidence_endpoint.py'), ('upfEvidence', 'operations/collectors/upf.py')]:
        overlay['nativeRuntime'][role] = {'sourceRevision': hashlib.sha256(
            (native / file).read_text(encoding='utf-8').encode()).hexdigest()}
    layer = scratch / 'native-values.json'
    write(layer, overlay)
    sources['overlays'] = [*sources['overlays'], str(layer)]
    inputs = scratch / 'city-inputs.json'
    write(inputs, sources)
    creds = scratch / 'credential-groups.json'
    write(creds, json.loads(args.credentials.read_bytes()))
    native_runtime.commission_ue_credentials(creds, 'free5gc-onprem', lambda _: '', lambda _: None)
    def generate(c, manifest, mapping, save):
        from backend.onprem.operations.deployment.host_n6 import n6_plan, configure as configure_n6, verify_cluster_use
        docs = list(yaml.safe_load_all(Path(manifest['path']).read_bytes()))
        n6 = n6_plan(docs)
        creates, retained = partition(docs, mapping)
        kube = Cluster(args.kubeconfig, c.context, c.namespace)
        node = kube.get('Node', args.node)
        require(node and node['metadata']['labels'].get('kubernetes.io/hostname') == args.node,
                'Target node hostname must match')
        identity = c.city.profile(c.city.definition.ues.identity_profile_ref, 'identity')
        verify_local_images(docs, (c.registration.image, identity.resident_pod.traffic_manager_image))
        scope = kube.get('Namespace', c.namespace)
        owner_file = state / 'ownership.json'
        owner = json.loads(owner_file.read_bytes()) if owner_file.is_file() else None
        require(scope is None or (owner and scope['metadata'].get('labels', {}).get(OWNER) == owner['id']),
                'Target namespace already belongs to another deployment')
        existing = {}
        if scope is not None:
            kinds = {d['kind'] for d in docs} - CLUSTER_SCOPED
            existing = kube.inventory(kinds)
            for item in creates:
                require((item['kind'],item['name']) not in existing,
                        f"Backend create-set collision: {item['kind']}/{item['name']}")
        for obj in retained:
            kind, name = obj['kind'], obj['metadata']['name']
            old = kube.get(kind, name) if kind in CLUSTER_SCOPED else existing.get((kind,name))
            require(not old or (owner and old['metadata'].get('labels', {}).get(OWNER) == owner['id']),
                    f'Prerequisite already exists outside this deployment: {kind}/{name}')
        print(json.dumps({'namespace': c.namespace, 'node': args.node, 'ueCount': c.count,
                          'n6ParentAddress': n6[2]+'/32',
                          'backendCreates': creates, 'scriptPrerequisites':
                              [d['kind'] + '/' + d['metadata']['name'] for d in retained]}), flush=True)
        if not args.apply:
            raise Planned()
        if not owner:
            owner = {'id': str(uuid.uuid4()), 'context': c.context, 'namespace': c.namespace,
                     'nodeUid': node['metadata']['uid'], 'commission': c.digest}
            write(owner_file, owner)
        require((owner['nodeUid'], owner['commission']) == (node['metadata']['uid'], c.digest),
                'Existing state is for a different node or commission')
        socket_dir.mkdir(mode=0o700, exist_ok=True)
        info = socket_dir.lstat()
        require(stat.S_ISDIR(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o700
                and info.st_uid in (os.geteuid(), 65532) and not any(socket_dir.iterdir()),
                'Expected a private, empty SMF socket directory inside this installation')
        os.chown(socket_dir, 65532, 65532, follow_symlinks=False)
        if scope is None:
            scope = kube.create(dict(apiVersion='v1', kind='Namespace', metadata=dict(name=c.namespace,
                             labels={OWNER:owner['id'], 'cityverse.io/platform':'kubeadm'})))
        receipt = state/'namespace.json'
        identity = dict(uid=scope['metadata']['uid'], clusterUid=kube.get('Namespace','kube-system')['metadata']['uid'])
        if receipt.exists():
            require(json.loads(receipt.read_bytes()) == identity, 'Namespace or cluster incarnation changed')
        else:
            write(receipt, identity)
        link_file = state/'links.json'
        before = link_indices()
        verify_cluster_use(kube, owner, n6[2])
        boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        previous = json.loads(link_file.read_bytes()) if link_file.exists() else {}
        owned = previous.get('links',{}) if previous.get('bootId') == boot else {}
        require(all(owned.get(name) == idx for name,idx in before.items()),
                'Existing host links belong to another installation')
        try:
            subprocess.run(['bash', str(ROOT/'infrastructure/onprem/scripts/create-host-network.sh'),
                            '--apply'], check=True)
        finally:
            owned.update({k:v for k,v in link_indices().items() if k not in before})
            tmp_link = scratch/'links.json'
            write(tmp_link, dict(previous if previous.get('bootId') == boot else {},bootId=boot,links=owned))
            os.replace(tmp_link,link_file)
        configure_n6(state, n6, True)
        if not kube.get('StorageClass','cityverse-local'):
            kube.create(dict(apiVersion='storage.k8s.io/v1',kind='StorageClass',
                metadata=dict(name='cityverse-local',labels={OWNER:owner['id']}),
                provisioner='kubernetes.io/no-provisioner',volumeBindingMode='WaitForFirstConsumer',reclaimPolicy='Retain'))
        native_runtime.main(['--apply', '--context', c.context, '--namespace', c.namespace,
             '--node', args.node, '--kubeconfig', str(args.kubeconfig), '--state-directory', str(state),
             '--mongo-data-directory', str(storage), '--smf-state-directory', str(smf),
             '--unbound-pv-owner',owner['id'],
             '--ue-credentials-source', str(creds)])
        observed = {}
        for doc in retained:
            kind, name = doc['kind'], doc['metadata']['name']
            obj = kube.get(kind,name) if kind in CLUSTER_SCOPED else existing.get((kind,name))
            if obj is None:
                doc['metadata'].setdefault('labels', {})[OWNER] = owner['id']
                obj = kube.create(doc)
            require(obj['metadata']['labels'].get(OWNER) == owner['id'], 'Prerequisite owner changed')
            from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
            require(CityDeploymentExecutor.matches_native(doc,obj), f'Retained prerequisite changed: {kind}/{name}')
            observed[kind, name] = obj
        storage_deps = bind_storage(kube,observed,docs,owner['id'],save)
        kept = [snapshot(obj,save) for obj in observed.values()]
        ext = external_references(docs) - {(d['kind'], d['metadata']['name']) for d in docs}
        external = []
        for kind, name in sorted(ext):
            obj = kube.get(kind, name)
            require(obj is not None, f'Missing external prerequisite: {kind}/{name}')
            external.append(snapshot(obj, save))
        plan = dict(schemaVersion='cityverse.bootstrap-deployment-plan/v1', commissionDigest=c.digest,
                    renderedManifest=manifest, creates=creates, retained=kept,
                    retainedExternalDependencies=external,retainedDependencies=storage_deps)
        return source_documents(c, mapping, manifest, docs, observed, kube, args, save, plan, creds)
    stage = source_staging.stage_source_configuration(current_city_inputs=inputs,
        commission_template=args.commission_template, deployment_sources_template=None, chart_directory=args.chart,
        output_directory=scratch/'staged', fresh_sources=generate)
    environment = json.loads(Path(stage['environment']['path']).read_bytes())
    from backend.onprem.runtime.sources.bootstrap_configuration import configured_commission
    from backend.onprem.storage.city.residents import ResidentPopulationRepository
    compiled_commission = configured_commission(environment)
    host = json.loads(Path(environment['CITYVERSE_HOST_ADMISSION_POLICY_FILE']).read_bytes())
    roster_path = Path(host['journalPaths']['resident-population'])
    # Journal enrollment verifies the original identity rows. Seed only a new
    # database in this commission's private state, before that verification.
    if not roster_path.exists():
        pending_roster = scratch/'initial-population.db'
        population = ResidentPopulationRepository(pending_roster)
        population.initialize(tuple(b.resident() for b in compiled_commission.bindings),expected_revision=0)
        os.link(pending_roster, roster_path)
        pending_roster.unlink()
    report = journal_preparation.prepare_configured_journals(apply=True, environ=environment)
    require(report['status'] in {'validated','prepared','enrollment-validated','enrollment-migrated'},
            'Writer journal enrollment incomplete: '+report['status'])
    operator_settings = scratch/'staged'/'operator.env'
    # environment.json is the completion marker. A retry before its publication
    # must select the settings from this successful staging attempt.
    pending_settings = scratch/'operator.publish'
    shutil.copyfile(operator_settings, pending_settings)
    os.replace(pending_settings, state/'operator.env')
    write(state/'environment.json', environment)
    print(f'Commission ready for native startup: {state / "environment.json"}')


def external_references(documents):
    refs = set()
    def visit(value):
        if isinstance(value, list):
            for item in value:
                visit(item)
        elif isinstance(value, dict):
            for key, obj in value.items():
                if key in ('configMap', 'configMapRef', 'configMapKeyRef') and isinstance(obj, dict) and obj.get('name'):
                    refs.add(('ConfigMap', obj['name']))
                visit(obj)
    for d in documents:
        if d['kind'] in WORKLOADS:
            spec = d['spec'] if d['kind'] == 'Pod' else d['spec']['template']['spec']
            refs.add(('ServiceAccount', spec.get('serviceAccountName', 'default')))
            visit(spec)
    return refs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ['city-inputs','commission-template','chart','state-dir','kubeconfig',
                 'credentials','gnb-artifact','ue-artifact']:
        parser.add_argument('--'+name, type=Path, required=True)
    parser.add_argument('--node', required=True)
    parser.add_argument('--infrastructure-timeout-seconds', type=int, default=600,
                        help='Deadline for one backend infrastructure operation, including native evidence (default 600)')
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    require(args.infrastructure_timeout_seconds > 0, 'Positive infrastructure operation timeout required')
    os.umask(0o077)
    for key, value in vars(args).items():
        if isinstance(value, Path):
            require(value.is_absolute() and value.resolve() == value, f'Canonical absolute path required: {key}')
            if key != 'state_dir':
                require(value.exists(), f'Missing {key}: {value}')
    os.environ['CITYVERSE_GNB_ARTIFACT_DIR'] = str(args.gnb_artifact)
    require(re.fullmatch(r'/var/lib/[a-zA-Z0-9/_-]+', str(args.state_dir)),
            'The chart requires local volume paths under /var/lib; use a new --state-dir such as /var/lib/cityverse-4gnb')
    if args.apply:
        import fcntl
        require(os.geteuid() == 0, 'Root on the target node required for --apply')
        state = args.state_dir
        state.mkdir(mode=0o700, parents=True, exist_ok=True)
        require(state.stat().st_uid == os.getuid() and not state.stat().st_mode & 0o077,
                'State directory must be private and owned by the operator')
        lock_path = state/'commission.lock'
        if not lock_path.exists() and not (state/'ownership.json').is_file():
            require(not any(state.iterdir()), 'A new installation requires an empty private state directory')
        with lock_path.open('a') as lock:
            fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
            require(not (state/'environment.json').exists(), 'Already commissioned; use environment.json to start')
            commission(args, Path(tempfile.mkdtemp(prefix='commission-', dir=state)))
    else:
        scratch = Path(tempfile.mkdtemp(prefix='cityverse-plan-'))
        try:
            commission(args, scratch)
        except Planned:
            shutil.rmtree(scratch)
        except Exception:
            print(f'Private plan diagnostics: {scratch}',file=sys.stderr)
            raise


if __name__ == '__main__':
    try:
        main()
    except (ValueError, RuntimeError, OSError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
