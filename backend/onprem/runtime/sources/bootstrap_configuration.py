"""Read commissioned bootstrap inputs and project the configured city."""
from dataclasses import dataclass
import json
import re
import msgspec
from pathlib import Path
from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.validation import validate_definition
from backend.onprem.domain.evidence.registration import AuthorizedService, RegistrationOnlyProfile
from backend.onprem.core.config_files import require
from backend.onprem.domain.city.bootstrap import BootstrapCommission, ResidentBinding


def compile_commission(definition, records, compiled, native, mapping, execution):
    """Load the rendered configuration and its native subscriber settings."""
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
    memory_limit = execution['policy']['ue_memory_limit_bytes']
    require(type(memory_limit) is int and memory_limit > 0, 'Positive UE memory limit required')
    resources = city.profile(city.definition.ues.identity_profile_ref, 'identity').per_ue_resources
    resident_pod = city.profile(city.definition.ues.identity_profile_ref, 'identity').resident_pod
    if resident_pod is not None:
        resident_pod.validate(resources, memory_limit)
    if bindings:
        require(resources.cpu_millicores > 0 and resources.memory_bytes > 0
                and memory_limit >= resources.memory_bytes,
                'Declared per-UE Pod resources and explicit memory limit required')
    config_digest = digest(dict(compiled=compiled, native=native, mapping=mapping, execution=execution,
        sourceProfilePins=[dict(ref=p.ref, version=p.version, digest=p.digest, kind=p.kind) for p in source_profiles]))
    return BootstrapCommission(city, msgspec.json.encode(compiled), registration, tuple(bindings),
        execution['context'], execution['namespace'], execution['initImage'], config_digest,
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
    require(type(document) is dict and set(document) == {'schemaVersion', 'cityInput', 'compiledValues',
            'registrationProfile', 'identityMapping', 'execution'}
            and document['schemaVersion'] == 'cityverse.bootstrap-commission/v1', 'Invalid bootstrap commission envelope')
    def ref(name, optional=False):
        value = document[name]
        if value is None and optional:
            return None
        require(type(value) is dict and set(value) == {'path'}, 'Configured file path required')
        return configured_file(value['path'])
    definition, records, _ = load_city(ref('cityInput'))
    native_path = ref('registrationProfile', True)
    return compile_commission(definition, records, load(ref('compiledValues')),
        load(native_path) if native_path else None, load(ref('identityMapping')), document['execution'])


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
class ScenarioResources:
    applications: dict
    sessions: dict

    def scenario_resources(self):
        return {'applications': self.applications, 'sessions': self.sessions}


def configured_observation_sources(environ):
    path = environ.get('CITYVERSE_OBSERVATION_SOURCES_FILE')
    if not path:
        return None
    root = observation_document({'path': path})
    return ScenarioResources(observation_document(root['applications']), observation_document(root['sessions']))


class SlotSourcesError(Exception):
    """The commissioned application slots cannot be read; `code` is the reason shown to the UI."""
    def __init__(self, code, detail=''):
        super().__init__(f'{code}: {detail}' if detail else code)
        self.code = code


class CommissionedSlotReader:
    """Reads the commissioned application profile bindings on demand.

    The deployment file may appear after the backend started, so nothing is read at construction.
    A successful read is cached and re-read when the file's identity or mtime changes; a failed
    read is never cached, so the next call tries again.
    """
    def __init__(self, environ):
        self.environ = environ
        self._stamp = self._bindings = None

    def __call__(self):
        path = self.environ.get('CITYVERSE_OBSERVATION_SOURCES_FILE')
        if not path:
            raise SlotSourcesError('observation_sources_unconfigured')
        root = Path(path)
        try:
            stat = root.stat()
        except (FileNotFoundError, NotADirectoryError):
            self._stamp = self._bindings = None
            raise SlotSourcesError('not_commissioned', path) from None
        except OSError as error:
            raise SlotSourcesError('observation_sources_invalid', str(error)) from error
        stamp = (str(root), stat.st_ino, stat.st_size, stat.st_mtime_ns)
        if stamp == self._stamp:
            return self._bindings
        try:
            document = observation_document({'path': path})
            bindings = observation_document(document['applications'])['profileBindings']
            if type(bindings) is not dict or any(type(pin) is not dict or type(pin.get('ref')) is not str
                                                 for pin in bindings.values()):
                raise ValueError('profileBindings must map slots to pinned profile refs')
        except Exception as error:
            self._stamp = self._bindings = None
            raise SlotSourcesError('observation_sources_invalid', str(error)) from error
        self._stamp, self._bindings = stamp, bindings
        return bindings


@dataclass(frozen=True)
class DeploymentSourcesConfiguration:
    """The rendered workloads and their bootstrap wave assignments."""
    path: str
    commission: BootstrapCommission

    def read(self):
        return observation_document({'path': self.path})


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
    import yaml
    root = configuration.read()
    plan = observation_document(root['deploymentPlan'])
    rendered = yaml.safe_load_all(observation_file(plan['renderedManifest']))
    objects = {(obj['kind'], obj['metadata']['name']): obj for obj in rendered if obj}
    creates = [(item, objects[item['kind'], item['name']]) for item in plan['creates']]
    return root, creates, list(objects.values())
