"""Read commissioned bootstrap inputs and project the configured city."""
from dataclasses import dataclass
import hashlib
import json
import re
import msgspec
from pathlib import Path
from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.validation import validate_definition
from backend.onprem.domain.evidence.registration import AuthorizedService, RegistrationOnlyProfile
from backend.onprem.domain.intents.bootstrap_continuation import require
from backend.onprem.domain.city.bootstrap import BootstrapCommission, BootstrapPolicy, ResidentBinding


def compile_commission(definition, records, runtime, base, compiled, native, mapping, execution):
    """Re-run the actual infra compiler; a copied compiledCity assertion is not authority."""
    from infrastructure.onprem.city_compiler.compiler import compile_city
    expected = compile_city(definition, records, runtime, base)
    require(digest(expected) == digest(compiled), 'Compiled values differ from validated city/profile inputs')
    source_profiles = tuple(sorted((profile_record(p['ref'], p['version'], p['kind'], p['data'])
                                   for p in records), key=lambda p: p.ref))
    catalog = ProfileCatalog(source_profiles)
    city = validate_definition(definition, catalog).normalized
    require(city is not None, 'Validated CityDefinition required')
    applications = catalog.resolve(city.definition.application_services.profile_catalog_ref, 'applications')[1]
    for reference in applications.profile_ids:
        _, application = catalog.resolve(reference, 'application')
        if application.execution_policy_ref is not None:
            catalog.resolve(application.execution_policy_ref, 'application-execution')
    require(type(mapping) is dict and set(mapping) == {'version', 'entries'}
            and isinstance(mapping['version'], str) and bool(mapping['version'].strip())
            and type(mapping['entries']) is list, 'Explicit identity mapping required')
    identities = {r.ue_id: r for r in city.profile(city.definition.ues.identity_profile_ref, 'identity').identities}
    services = {r.id: r for r in city.profile(city.definition.service_catalog_ref, 'services').services}
    bindings = []
    fields = {'ueId', 'deviceId', 'supi', 'credentialRef', 'networkScope', 'credentialGroup',
              'accessServiceId', 'nativeAccessSlice'}
    for row in mapping['entries']:
        require(type(row) is dict and set(row) == fields, 'Exact native identity mapping fields required')
        identity = identities.get(row['ueId'])
        require(identity is not None and row['credentialRef'] == identity.credential_ref,
                'Native identity mapping must resolve the declared credential reference')
        require(row['accessServiceId'] in identity.service_ids, 'Bootstrap access service is not entitled')
        binding = ResidentBinding(row['ueId'], row['deviceId'], row['supi'], row['credentialRef'],
            row['networkScope'], row['credentialGroup'], row['accessServiceId'], row['nativeAccessSlice'],
            tuple(identity.service_ids))
        binding.resident()  # validate immutable identity, without generating credentials
        # Current native driver still uses an explicitly selected legacy credential adapter.
        # This is an adapter capability check, not the roster source or a count limit.
        from backend.onprem.core.settings import SLICES
        access = services[binding.access_service_id]
        legacy = SLICES.get(binding.native_access_slice)
        require(legacy is not None and (access.sst, access.sd.lower(), access.dnn)
                == (legacy['sst'], legacy['sd'].lower(), 'internet'),
                'Native bootstrap credential/access adapter does not support this service')
        require(re.fullmatch(r'imsi-[0-9]{15}', binding.supi)
                and (int(binding.supi[5:]) - 208930100000001) // 250 == binding.credential_group,
                'Native credential adapter cannot represent the explicit identity; migration required')
        bindings.append(binding)
    require(len(bindings) == city.definition.ues.count and {r.ue_id for r in bindings} == set(identities),
            'Native mapping must cover exactly the declared UE roster, not the subscription pool')
    for attr in ('ue_id', 'device_id', 'supi'):
        require(len({getattr(r, attr) for r in bindings}) == len(bindings), 'Duplicate mapped identity')
    registration = RegistrationOnlyProfile.from_document(native) if native is not None else None
    if bindings:
        require(registration is not None and registration.identity_mapping_version == mapping['version'],
                'Matching explicit native registration profile required')
        expected_auth = {r.supi: {AuthorizedService(services[s].dnn, services[s].sst, services[s].sd.lower())
                                 for s in r.service_ids} for r in bindings}
        require({s: set(a) for s, a in registration.authorizations} == expected_auth,
                'Native entitlements must equal declared UE service entitlements')
    else:
        require(registration is None, 'Infrastructure-only bootstrap must not carry a phantom UE profile')
    require(type(execution) is dict and set(execution) == {'context', 'namespace', 'initImage', 'policy'},
            'Explicit native runtime and execution policy required')
    require(re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', execution['initImage'])
            and bool(execution['context']) and bool(execution['namespace']), 'Pinned native runtime required')
    policy = BootstrapPolicy(**execution['policy'])
    resources = city.profile(city.definition.ues.identity_profile_ref, 'identity').per_ue_resources
    resident_pod = city.profile(city.definition.ues.identity_profile_ref, 'identity').resident_pod
    if resident_pod is not None:
        resident_pod.validate(resources, policy.ue_memory_limit_bytes)
    if bindings:
        require(resources.cpu_millicores > 0 and resources.memory_bytes > 0
                and policy.ue_memory_limit_bytes >= resources.memory_bytes,
                'Declared per-UE Pod resources and explicit memory limit required')
    authority_digest = digest(dict(compiled=compiled, native=native, mapping=mapping, execution=execution,
        sourceProfilePins=[dict(ref=p.ref, version=p.version, digest=p.digest, kind=p.kind) for p in source_profiles]))
    return BootstrapCommission(city, msgspec.json.encode(compiled), registration, tuple(bindings),
        mapping['version'], policy, execution['context'], execution['namespace'], execution['initImage'], authority_digest,
        source_profiles)


def load_commission(path):
    """Compile configured inputs without an operator-supplied hash approval."""
    from infrastructure.onprem.city_compiler.input import load, load_city
    def configured_file(path):
        p = Path(path)
        require(p.is_absolute() and p.is_file() and not p.is_symlink(), 'Absolute regular commissioning file required')
        require(p.stat().st_size <= 16 * 1024 * 1024, 'Commissioning file exceeds bound')
        return p
    document = load(configured_file(path))
    require(type(document) is dict and set(document) == {'schemaVersion', 'cityInput', 'baseValues', 'compiledValues',
            'registrationProfile', 'identityMapping', 'execution', 'commissionDigest'}
            and document['schemaVersion'] == 'cityverse.bootstrap-commission/v1', 'Invalid bootstrap commission envelope')
    def ref(name, optional=False):
        value = document[name]
        if value is None and optional:
            return None
        require(type(value) is dict and set(value) == {'path'}, 'Configured file path required')
        return configured_file(value['path'])
    definition, records, runtime = load_city(ref('cityInput'))
    native_path = ref('registrationProfile', True)
    result = compile_commission(definition, records, runtime, load(ref('baseValues')), load(ref('compiledValues')),
        load(native_path) if native_path else None, load(ref('identityMapping')), document['execution'])
    require(result.digest == document['commissionDigest'], 'Commissioned profile or referenced input changed')
    return result


def configured_commission(environ):
    path = environ.get('CITYVERSE_BOOTSTRAP_COMMISSION_FILE')
    if not path:
        return None
    return load_commission(path)


def observation_file(reference):
    """Read one stable, bounded local file; no credential or hash approval."""
    require(type(reference) is dict and set(reference) == {'path'},
            'Exact observation file reference required')
    path = Path(reference['path'])
    require(path.is_absolute() and path.is_file() and not path.is_symlink()
            and path.resolve() == path, 'Regular absolute observation source required')
    before = path.stat()
    with path.open('rb') as stream:
        raw = stream.read(16 * 1024 * 1024 + 1)
    after = path.stat()
    require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
            == (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
            and len(raw) <= 16 * 1024 * 1024,
            'Observation source changed during read or exceeds size bound')
    return raw


def source_revision(reference):
    """Content identity computed from current input, not an authorization key."""
    return hashlib.sha256(observation_file(reference)).hexdigest()


def configuration_file_snapshot(*documents):
    """Capture referenced local inputs for one operation, with no approval key.

    Subsequent dispatch compares this automatically captured cut rather than
    asking an operator to approve hashes. JSON references are followed once;
    manifests and other non-JSON payloads remain opaque bytes.
    """
    files = {}
    def visit(value):
        if isinstance(value, dict):
            # Kubernetes objects are opaque configuration payloads, not file
            # reference envelopes. Their volume/probe/path fields are not
            # paths on the backend host.
            if 'apiVersion' in value and 'kind' in value:
                return
            if set(value) == {'path'}:
                path = value['path']
                if path in files:
                    return
                raw = observation_file(value)
                files[path] = raw
                try:
                    child = json.loads(raw)
                except (ValueError, UnicodeError):
                    return
                visit(child)
            else:
                for child in value.values():
                    visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)
    for document in documents:
        visit(document)
    return files


def observation_document(reference):
    def unique(items):
        result = {}
        for key, value in items:
            require(key not in result, 'Duplicate observation configuration field')
            result[key] = value
        return result
    return json.loads(observation_file(reference), object_pairs_hook=unique,
        parse_constant=lambda _: require(False, 'Nonfinite observation configuration'))


@dataclass(frozen=True)
class ObservationSourcesConfiguration:
    """Read authority only; no artifact, mutation, schema-adoption or ownership grant."""
    path: str
    commission: BootstrapCommission

    def read(self, *, now=None):
        import time
        now = time.time() if now is None else now
        value = observation_document({'path': self.path})
        fields = {'schemaVersion', 'commissionDigest', 'cityId', 'configRevision', 'configDigest',
                  'context', 'namespace', 'inventory', 'population',
                  'sessions', 'applications', 'pendingSources'}
        require(type(value) is dict and set(value) == fields
                and value['schemaVersion'] == 'cityverse.observation-sources/v2',
                'Exact observation source configuration required')
        c = self.commission
        expected = dict(commissionDigest=c.digest, cityId=c.city.definition.city_id,
            configRevision=c.city.config_revision, configDigest=c.city.config_digest,
            context=c.context, namespace=c.namespace)
        require(all(value[k] == v for k, v in expected.items()), 'Observation commission scope differs')
        # Null preserves unconfigured state;
        # a malformed configured domain never falls back to an implicit source.
        for name in ('inventory', 'population', 'sessions', 'applications', 'pendingSources'):
            if value[name] is not None:
                value[name] = observation_document(value[name])
                require(type(value[name]) is dict, 'Observation domain configuration must be an object')
        def check_references(item):
            if type(item) is dict:
                if set(item) == {'path'}:
                    observation_file(item)
                else:
                    for child in item.values():
                        check_references(child)
            elif type(item) is list:
                for child in item:
                    check_references(child)
        check_references(value)
        return value


def configured_observation_sources(environ, commission):
    path = environ.get('CITYVERSE_OBSERVATION_SOURCES_FILE')
    if not path:
        return None
    require(type(commission) is BootstrapCommission,
            'Observation sources require a bootstrap commission')
    result = ObservationSourcesConfiguration(path, commission)
    result.read()
    return result


@dataclass(frozen=True)
class DeploymentSourcesConfiguration:
    """Separate, externally pinned create authority; observation never grants it."""
    path: str
    commission: BootstrapCommission

    def _read_host_policy(self, reference):
        """Formal reads require the published, externally pinned policy file."""
        return observation_file(reference)

    def read(self, *, now=None):
        import time
        now = time.time() if now is None else now
        value = observation_document({'path': self.path})
        fields = {'schemaVersion', 'commissionDigest', 'cityId', 'configRevision', 'configDigest',
                  'context', 'namespace', 'observationSources',
                  'hostAdmissionPolicy', 'artifactPolicy', 'deploymentPlan',
                  'infrastructureResourceTimeoutMilliseconds'}
        optional = {'bootstrapSubscriptions', 'runtimeAbsence', 'bootstrapContinuation', 'bootstrapPhase',
                    'observationOperationTimeoutMilliseconds', 'residentReplacement'}
        require(type(value) is dict and fields <= set(value) and not set(value) - fields - optional
                and value['schemaVersion'] == 'cityverse.deployment-sources/v2',
                'Exact deployment source configuration required')
        c = self.commission
        expected = dict(commissionDigest=c.digest, cityId=c.city.definition.city_id,
            configRevision=c.city.config_revision, configDigest=c.city.config_digest,
            context=c.context, namespace=c.namespace)
        require(all(value[k] == v for k, v in expected.items()), 'Deployment commission scope differs')
        require(type(value['infrastructureResourceTimeoutMilliseconds']) is int
                and value['infrastructureResourceTimeoutMilliseconds'] > 0,
                'Explicit positive infrastructure resource timeout required')
        if 'observationOperationTimeoutMilliseconds' in value:
            require(type(value['observationOperationTimeoutMilliseconds']) is int
                    and value['observationOperationTimeoutMilliseconds'] > 0,
                    'Explicit positive observation operation timeout required')
        for name in ('observationSources', 'hostAdmissionPolicy', 'artifactPolicy', 'deploymentPlan'):
            if name == 'hostAdmissionPolicy':
                self._read_host_policy(value[name])
            else:
                observation_file(value[name])
        require(value.get('bootstrapPhase', 'full') in {'full', 'core-infrastructure'},
                'Unknown formal bootstrap phase')
        for name in (optional - {'bootstrapPhase', 'observationOperationTimeoutMilliseconds'}) & set(value):
            observation_file(value[name])
        return value


def configured_deployment_sources(environ, commission):
    path = environ.get('CITYVERSE_DEPLOYMENT_SOURCES_FILE')
    if not path:
        return None
    require(type(commission) is BootstrapCommission,
            'Deployment sources require a bootstrap commission')
    result = DeploymentSourcesConfiguration(path, commission)
    result.read()
    return result

def deployment_plan(configuration):
    """Exact create/read-only-retain partition of the commissioned render.

    The externally pinned plan assigns dependencies to bootstrap commands. It
    is not inferred from resource names, proximity, or Helm ownership labels.
    """
    import yaml
    from infrastructure.onprem.city_compiler.input import UniqueLoader
    from infrastructure.onprem.city_compiler.admission import validate_rendered, rendered_observation_mapping
    root = configuration.read()
    c = configuration.commission
    observation = ObservationSourcesConfiguration(**root['observationSources'], commission=c).read()
    require(observation['inventory'] is not None, 'Deployment requires commissioned native inventory')
    manifest_ref = observation['inventory']['renderedManifest']
    plan = observation_document(root['deploymentPlan'])
    require(type(plan) is dict and {'schemaVersion', 'commissionDigest', 'renderedManifest', 'creates', 'retained'} <= set(plan)
            and not set(plan) - {'schemaVersion', 'commissionDigest', 'renderedManifest', 'creates', 'retained',
                                'retainedDependencies', 'retainedExternalDependencies'}
            and plan['schemaVersion'] == 'cityverse.bootstrap-deployment-plan/v1'
            and plan['commissionDigest'] == c.digest and plan['renderedManifest'] == manifest_ref,
            'Exact commissioned deployment plan required')
    raw = observation_file(manifest_ref)
    documents = list(yaml.load_all(raw, Loader=UniqueLoader))
    require(all(type(d) is dict and type(d.get('metadata')) is dict for d in documents),
            'Complete rendered object documents required')
    names = {(d.get('kind'), d['metadata'].get('name')): d for d in documents}
    require(len(names) == len(documents), 'Duplicate deployment target')
    validate_rendered(Path(manifest_ref['path']), c.compiled)
    mapping = rendered_observation_mapping(Path(manifest_ref['path']), c.compiled,
        manifest_digest='sha256:' + hashlib.sha256(raw).hexdigest(), namespace=c.namespace)
    require(observation_file(manifest_ref) == raw, 'Rendered manifest changed during validation')
    workloads = {(r['workloadKind'], r['workloadName']): r for r in mapping['workloads']}
    targets = {r['componentId']: ('ran' if r['kind'] == 'ran' else 'core') for r in mapping['workloads']}
    sites = {f.id for f in c.city.definition.facilities if f.kind in {'central', 'edge', 'distributed'}}
    allowed = {'Pod', 'Deployment', 'StatefulSet', 'ConfigMap', 'Service', 'Secret',
        'PersistentVolumeClaim', 'ServiceAccount', 'Role', 'RoleBinding',
        'NetworkAttachmentDefinition', 'PodDisruptionBudget', 'NetworkPolicy'}
    require(type(plan['creates']) is list and type(plan['retained']) is list,
            'Explicit ordered create and retained dependency lists required')
    seen, creates, retained = set(), [], []
    for item in plan['creates']:
        require(type(item) is dict and set(item) == {'kind', 'name', 'siteId', 'bootstrapTarget', 'bootstrapKind'},
                'Exact bootstrap deployment target binding required')
        key = (item['kind'], item['name'])
        require(key in names and key not in seen and item['kind'] in allowed,
                'Duplicate, missing or unsupported create target')
        document = names[key]
        host_ran = key in workloads and workloads[key]['kind'] == 'ran' and item['siteId'] is None
        require(document['metadata'].get('namespace') == c.namespace and (item['siteId'] in sites or host_ran)
                and targets.get(item['bootstrapTarget']) == item['bootstrapKind'],
                'Create target scope or bootstrap owner differs')
        if key in workloads:
            row = workloads[key]
            require(item['siteId'] == row['siteId'] and item['bootstrapTarget'] == row['componentId'],
                    'Workload placement or target differs from commissioned render')
        seen.add(key)
        creates.append((item, document))
    for item in plan['retained']:
        require(type(item) is dict and set(item) == {'kind', 'name', 'observedObject'},
                'Exact retained native identity pin required')
        key = (item['kind'], item['name'])
        require(key in names and key not in seen, 'Duplicate or missing retained dependency')
        before = observation_document(item['observedObject'])
        meta = before.get('metadata', {})
        require(before.get('kind') == item['kind'] and meta.get('name') == item['name']
                and before.get('apiVersion') == names[key]['apiVersion']
                and meta.get('namespace') == names[key]['metadata'].get('namespace')
                and type(meta.get('uid')) is str and bool(meta['uid'])
                and type(meta.get('resourceVersion')) is str and bool(meta['resourceVersion'])
                and not meta.get('deletionTimestamp'), 'Retained dependency identity incomplete')
        # Full old-owner metadata and storage spec are operator-pinned, not
        # relabelled/adopted to make the new deployment appear to own them.
        require(all(k in meta for k in ('labels', 'annotations', 'ownerReferences')),
                'Retained dependency requires explicit prior ownership')
        seen.add(key)
        retained.append((names[key], before))
    require(seen == set(names), 'Every rendered object needs explicit create or retained authority')
    dependencies = plan.get('retainedDependencies', [])
    require(type(dependencies) is list, 'Explicit retained dependency list required')
    dependency_names = set()
    for item in dependencies:
        require(type(item) is dict and set(item) == {'kind', 'name', 'workloadName', 'claimTemplate',
                    'ordinal', 'observedObject'} and item['kind'] == 'PersistentVolumeClaim'
                and type(item['ordinal']) is int and item['ordinal'] >= 0,
                'Exact derived retained PVC binding required')
        workload = names.get(('StatefulSet', item['workloadName']))
        require(workload is not None and item['ordinal'] < workload['spec'].get('replicas', 1),
                'Retained PVC is outside commissioned StatefulSet scope')
        templates = [t for t in workload['spec'].get('volumeClaimTemplates', [])
                     if t['metadata']['name'] == item['claimTemplate']]
        expected_name = item['claimTemplate'] + '-' + item['workloadName'] + '-' + str(item['ordinal'])
        require(len(templates) == 1 and item['name'] == expected_name
                and expected_name not in dependency_names and ('PersistentVolumeClaim', expected_name) not in names,
                'Retained PVC template, ordinal or unique identity differs')
        before = observation_document(item['observedObject'])
        meta = before.get('metadata', {})
        require(before.get('apiVersion') == 'v1' and before.get('kind') == 'PersistentVolumeClaim'
                and meta.get('name') == expected_name and meta.get('namespace') == c.namespace
                and type(meta.get('uid')) is str and bool(meta['uid'])
                and type(meta.get('resourceVersion')) is str and bool(meta['resourceVersion'])
                and not meta.get('deletionTimestamp') and before.get('status', {}).get('phase') == 'Bound'
                and type(before.get('spec', {}).get('volumeName')) is str
                and before['spec']['volumeName']
                and all(k in meta for k in ('labels', 'annotations', 'ownerReferences')),
                'Retained PVC identity, ownership or bound storage incomplete')
        desired = dict(apiVersion='v1', kind='PersistentVolumeClaim',
            metadata=dict(name=expected_name, namespace=c.namespace), spec=templates[0]['spec'])
        volumes = [old for _, old in retained if old['kind'] == 'PersistentVolume'
                   and old['metadata']['name'] == before['spec']['volumeName']]
        require(len(volumes) == 1 and all(volumes[0].get('spec', {}).get('claimRef', {}).get(k) == v
                for k, v in dict(name=expected_name, namespace=c.namespace, uid=meta['uid']).items()),
                'Retained PVC must bind the exact retained PV and claim UID')
        retained.append((desired, before))
        dependency_names.add(expected_name)
    retained.extend(retained_external_dependencies(c, names, plan.get('retainedExternalDependencies', [])))
    started = set()
    for item, _ in creates:
        parent = (item['bootstrapKind'], item['bootstrapTarget'])
        if item['kind'] in {'Pod', 'Deployment', 'StatefulSet'}:
            started.add(parent)
        else:
            require(parent not in started, 'Bootstrap dependencies must precede their workload creates')
    configuration.read()
    return root, observation, creates, retained


def retained_external_dependencies(commission, documents, items):
    """Exact external source/SA prerequisites; no creation or guessed ownership."""
    require(type(items) is list, 'Explicit retained external dependency list required')
    references, config_references = set(), {}
    def visit(value):
        if type(value) is list:
            for child in value: visit(child)
        elif type(value) is dict:
            for key in ('configMap', 'configMapRef', 'configMapKeyRef'):
                source = value.get(key)
                if type(source) is dict and source.get('name'):
                    references.add(('ConfigMap', source['name']))
                    config_references.setdefault(source['name'], []).append((key, source))
            for child in value.values(): visit(child)
    for document in documents.values():
        if document['kind'] not in {'Pod', 'Deployment', 'StatefulSet'}: continue
        spec = document['spec'] if document['kind'] == 'Pod' else document['spec']['template']['spec']
        references.add(('ServiceAccount', spec.get('serviceAccountName', 'default')))
        visit(spec)
    references -= set(documents)
    native = commission.compiled.get('nativeRuntime', {})
    source_pins = {}
    for role, key in (('ranEvidence', 'onprem__api__network__evidence_endpoint.py'),
                      ('upfEvidence', 'onprem__operations__collectors__upf.py')):
        profile = native.get(role, {})
        if profile.get('existingSourceConfigMap'):
            source_pins[profile['existingSourceConfigMap']] = (key, profile.get('sourceRevision'))
    seen, retained = set(), []
    for item in items:
        require(type(item) is dict and set(item) == {'kind', 'name', 'observedObject'},
                'Exact retained external identity pin required')
        target = (item['kind'], item['name'])
        require(target in references and target not in seen, 'Unreferenced or duplicate external prerequisite')
        before = observation_document(item['observedObject'])
        meta = before.get('metadata', {})
        require(before.get('apiVersion') == 'v1' and before.get('kind') == item['kind']
                and meta.get('name') == item['name'] and meta.get('namespace') == commission.namespace
                and type(meta.get('uid')) is str and bool(meta['uid'])
                and type(meta.get('resourceVersion')) is str and bool(meta['resourceVersion'])
                and not meta.get('deletionTimestamp') and meta.get('ownerReferences') == []
                and type(meta.get('labels')) is dict and type(meta.get('annotations')) is dict,
                'Retained external identity, ownership or scope incomplete')
        if item['kind'] == 'ConfigMap':
            source = source_pins.get(item['name'])
            require(source is not None, 'External ConfigMap lacks commissioned source profile')
            key, expected = source
            data = before.get('data', {})
            require(type(expected) is str and len(expected) == 64 and type(data.get(key)) is str
                    and hashlib.sha256(data[key].encode()).hexdigest() == expected,
                    'External collector content differs from commissioned source revision')
            relative = key.replace('__', '/')
            require(all(form == 'configMap' and ref.get('items') == [dict(key=key, path=relative)]
                        for form, ref in config_references[item['name']]),
                    'External collector mount key or module path differs')
        desired = {k: v for k, v in before.items() if k not in {'metadata', 'status'}}
        desired['metadata'] = dict(name=item['name'], namespace=commission.namespace)
        retained.append((desired, before)); seen.add(target)
    require(seen == references, 'Every external ConfigMap and ServiceAccount requires an exact retained prerequisite')
    return retained


def deployment_artifact_policy(configuration, manifests):
    """Validate native-pair configuration; capability still requires verification."""
    root = configuration.read()
    value = observation_document(root['artifactPolicy'])
    c = configuration.commission
    required = {'schemaVersion', 'commissionDigest', 'nativePair'}
    require(type(value) is dict and required <= set(value) <= required | {'ueArtifact'}
            and value['schemaVersion'] == 'cityverse.deployment-artifacts/v1'
            and value['commissionDigest'] == c.digest, 'Exact deployment artifact authority required')
    images = set()
    for document in manifests:
        spec = (document.get('spec') if document['kind'] == 'Pod' else
                document.get('spec', {}).get('template', {}).get('spec'))
        if spec:
            images.update(row['image'] for row in spec['containers'] + spec.get('initContainers', []))
    images.add(c.init_image)
    resident_pod = c.city.profile(c.city.definition.ues.identity_profile_ref, 'identity').resident_pod
    if resident_pod is not None:
        images.add(resident_pod.traffic_manager_image)
    if c.registration:
        images.add(c.registration.image)
    require(all(type(i) is str and re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', i) for i in images),
            'Container artifacts must have immutable content identities')
    pair = c.compiled['bootstrap'].get('nativePair')
    require(pair is not None, 'Compiled gNB image unavailable')
    def check_artifact(artifact, expected, role, *, configured=True):
        require(type(artifact) is dict and set(artifact) == {'image', 'artifactDirectory'}
                and artifact['image'] == expected and (not configured or expected in images),
                f'{role} artifact differs from its configured image')
        directory = Path(artifact['artifactDirectory'])
        require(directory.is_absolute() and directory.is_dir() and not directory.is_symlink()
                and directory.resolve() == directory, f'Exact local {role} artifact directory required')
    check_artifact(value['nativePair'], pair['image'], 'gNB')
    if c.registration is not None:
        check_artifact(value.get('ueArtifact', value['nativePair']), c.registration.image, 'UE')
    else:
        require('ueArtifact' not in value, 'UE artifact requires a registration profile')
    if 'residentReplacement' in root:
        replacement = observation_document(root['residentReplacement'])
        require(c.registration is not None and type(replacement) is dict
                and set(replacement) == {'ueId', 'image', 'artifactDirectory'}
                and any(b.ue_id == replacement['ueId'] for b in c.bindings)
                and type(replacement['image']) is str
                and re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', replacement['image']),
                'Exact resident replacement artifact and target required')
        check_artifact({k: replacement[k] for k in ('image', 'artifactDirectory')},
                       replacement['image'], 'resident replacement', configured=False)
        value['residentReplacement'] = replacement
    return value


def deployment_parent_bindings(configuration):
    """Read-only planned-parent descriptors, not physical dispatch authority."""
    root, observation, creates, _ = deployment_plan(configuration)
    pins = dict(deploymentPlanSha256=source_revision(root['deploymentPlan']),
        renderedManifestSha256=source_revision(observation['inventory']['renderedManifest']))
    return {item['bootstrapKind'] + ':' + item['bootstrapTarget']: dict(pins) for item, _ in creates}


def continuation_manifest_equal(previous, current):
    """Compare immutable requests with exact units and known omitted Pod defaults.

    Never round quantities: a sub-millicore or one-byte difference is drift.
    Canonical copies are comparison-only; persisted requests remain untouched.
    """
    from copy import deepcopy
    from fractions import Fraction
    import re

    def quantity(value):
        match = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)([a-zA-Z]*)', str(value))
        require(match is not None, 'Unsupported continuation resource quantity')
        factors = {'': 1, 'n': Fraction(1, 10**9),
            'u': Fraction(1, 10**6), 'm': Fraction(1, 1000),
            'k': 1000, 'K': 1000, 'M': 1000**2,
            'G': 1000**3, 'T': 1000**4,
            'Ki': 1024, 'Mi': 1024**2,
            'Gi': 1024**3, 'Ti': 1024**4}
        require(match[2] in factors, 'Unsupported continuation resource unit')
        return Fraction(match[1]) * factors[match[2]]

    def normalize(value):
        result = deepcopy(value)
        kind = result.get('kind')
        pod = (result.get('spec', {}) if kind == 'Pod' else
               result.get('spec', {}).get('template', {}).get('spec', {})
               if kind in {'Deployment', 'StatefulSet', 'DaemonSet', 'Job', 'ReplicaSet'} else {})
        for field in ('imagePullSecrets', 'tolerations'):
            if pod.get(field) == []:
                pod.pop(field)
        for container in pod.get('containers', []) + pod.get('initContainers', []):
            for role in ('requests', 'limits'):
                resources = container.get('resources', {}).get(role, {})
                for resource in ('cpu', 'memory'):
                    if resource in resources:
                        resources[resource] = quantity(resources[resource])
        for resource in ('cpu', 'memory'):
            if resource in pod.get('overhead', {}):
                pod['overhead'][resource] = quantity(pod['overhead'][resource])
        return result
    old, new = normalize(previous), normalize(current)
    # The gNB retains its commissioning revision when an application is added.
    # Both the radio configuration checksum and runtime profile must still match.
    if old.get('kind') == new.get('kind') == 'Deployment':
        for item in (old, new):
            meta = item.get('spec', {}).get('template', {}).get('metadata', {})
            annotations = meta.get('annotations', {})
            if (meta.get('labels', {}).get('cityverse.io/component') == 'gnb'
                    and re.fullmatch('[0-9a-f]{64}', annotations.get('checksum/config', ''))
                    and annotations.get('cityverse.io/runtime-profile-digest')
                    and re.fullmatch('sha256:[0-9a-f]{64}', annotations.get('cityverse.io/config-revision', ''))):
                annotations['cityverse.io/config-revision'] = '<commissioning revision>'
    return old == new


def committed_manifest_equal(expected, effective):
    """Consume a closed readiness repair without mutating original source pins."""
    from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
    return continuation_manifest_equal(expected,effective) or gnb_readiness_revision(expected,effective)

from backend.onprem.core.config_files import compiled_values
from backend.onprem.core.errors import EvidenceIntegrityFault
from backend.onprem.domain.city.projections import city_projection
from backend.onprem.domain.city.projections import infra_from_compiled


def configured_city_views():
    """Both HTTP views describe the same app-scoped compiler snapshot."""
    values = compiled_values()
    return infra_from_compiled(values), city_projection(values)


def configured_city(path=None):
    if path is not None:
        raise EvidenceIntegrityFault('Raw values path retired; use external city authority')
    config, city = configured_city_views()
    return config, city['configRevision']


def configured_infra(path=None):
    return configured_city(path)[0]
