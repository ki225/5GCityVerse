"""Validate resident registration against its commissioned sources and incarnation evidence."""
from dataclasses import asdict, dataclass
import hashlib
import json
import re


CAPABILITY = 'cityverse.free-ran-ue.registration-only/v1'
# Bound supported by the commissioned native RequestedManagedNSSAI encoder.
MAX_REQUESTED_SLICES = 8
SOCKET = '/run/fru-control/ue.sock'
BINARY = '/free-ran-ue/free-ran-ue'


def ue_control_unready(pod):
    """A failed readiness check invalidates prior evidence. A pass alone never proves NAS registration."""
    if not any(c.get('name') == 'ue' and c.get('readinessProbe')
               for c in pod.get('spec', {}).get('containers', ())):
        return False
    return not any(c.get('name') == 'ue' and c.get('ready') is True
                   for c in pod.get('status', {}).get('containerStatuses', ()))


def ue_exited(pod):
    # restartPolicy is Never, while the traffic sidecar keeps the Pod Running.
    return any(c['name'] == 'ue' and 'terminated' in c.get('state', {})
               for c in (pod or {}).get('status', {}).get('containerStatuses', ()))


@dataclass(frozen=True, order=True)
class AuthorizedService:
    dnn: str
    sst: int
    sd: str

    def __post_init__(self):
        if (not isinstance(self.dnn, str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,99}', self.dnn)
                or type(self.sst) is not int or not 0 <= self.sst <= 255
                or not isinstance(self.sd, str) or not re.fullmatch(r'[0-9a-f]{6}', self.sd)):
            raise ValueError('Explicit DNN/SST/six-hex SD required')


@dataclass(frozen=True)
class RegistrationOnlyProfile:
    image: str
    # (SUPI, services) tuples prevent a caller mutating a dict after admission.
    authorizations: tuple[tuple[str, tuple[AuthorizedService, ...]], ...]
    registration_timeout_ms: int
    activation_timeout_ms: int
    control_timeout_ms: int
    stop_timeout_ms: int
    identity_mapping_version: str

    def __post_init__(self):
        if not isinstance(self.identity_mapping_version, str) or not 1 <= len(self.identity_mapping_version) <= 128:
            raise ValueError('Explicit native identity mapping version required')
        if not isinstance(self.image, str) or not re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', self.image):
            raise ValueError('Immutable admitted native image required')
        if any(type(n) is not int or not 0 < n <= 86400000 for n in (
                self.registration_timeout_ms, self.activation_timeout_ms, self.control_timeout_ms, self.stop_timeout_ms)):
            raise ValueError('All protocol budgets must be explicitly configured')
        if self.control_timeout_ms <= self.activation_timeout_ms:
            raise ValueError('Transport deadline must exceed activation deadline')
        if type(self.authorizations) is not tuple or not self.authorizations:
            raise ValueError('Explicit per-UE authorization tuple required')
        seen = set()
        for entry in self.authorizations:
            if type(entry) is not tuple or len(entry) != 2:
                raise ValueError('Invalid authorization entry')
            supi, services = entry
            if (not isinstance(supi, str) or not re.fullmatch(r'imsi-[0-9]{15}', supi) or supi in seen
                    or type(services) is not tuple or not 1 <= len(services) <= 1024
                    or any(type(s) is not AuthorizedService for s in services) or len(set(services)) != len(services)):
                raise ValueError('Invalid per-UE service authorization')
            if len({(service.sst, service.sd) for service in services}) > MAX_REQUESTED_SLICES:
                raise ValueError('Native registration supports at most eight distinct requested slices')
            seen.add(supi)

    @classmethod
    def from_document(cls, document):
        """Decode compiler output; origin/admission is a separate trusted port."""
        try:
            if (type(document) is not dict or set(document) != {'schemaVersion', 'startupMode', 'image',
                    'identityMappingVersion', 'authorizations', 'timeouts'}
                    or document['schemaVersion'] != 'cityverse.native-registration-profile/v1'
                    or document['startupMode'] != 'registration-only-v1'
                    or type(document['authorizations']) is not list):
                raise ValueError('Invalid native profile envelope')
            budgets = document['timeouts']
            if type(budgets) is not dict or set(budgets) != {'registrationMilliseconds', 'activationMilliseconds', 'controlMilliseconds', 'stopMilliseconds'}:
                raise ValueError('Explicit protocol budgets required')
            entries = []
            for entry in document['authorizations']:
                if type(entry) is not dict or set(entry) != {'supi', 'services'} or type(entry['services']) is not list:
                    raise ValueError('Invalid authorization envelope')
                services = []
                for s in entry['services']:
                    if type(s) is not dict or set(s) != {'dnn', 'sst', 'sd'}:
                        raise ValueError('Invalid service envelope')
                    services.append(AuthorizedService(**s))
                entries.append((entry['supi'], tuple(services)))
            return cls(document['image'], tuple(entries), budgets['registrationMilliseconds'],
                       budgets['activationMilliseconds'], budgets['controlMilliseconds'], budgets['stopMilliseconds'],
                       document['identityMappingVersion'])
        except (KeyError, TypeError):
            raise ValueError('Malformed native registration profile') from None

    def services(self, supi):
        for candidate, services in self.authorizations:
            if candidate == supi:
                return services
        raise ValueError('UE has no commissioned service authorization')

    @property
    def digest(self):
        return hashlib.sha256(json.dumps(asdict(self), sort_keys=True, separators=(',', ':')).encode()).hexdigest()

    def command(self):
        return [BINARY, 'ue-managed', '--config', '/run/fru/ue.json', '--socket', SOCKET,
                '--registration-timeout-ms', str(self.registration_timeout_ms),
                '--control-timeout-ms', str(self.control_timeout_ms), '--stop-timeout-ms', str(self.stop_timeout_ms)]


def _nssai_authorization(snapshot, services):
    """Validate native negotiated slices, never infer Allowed from config.

    One slice may authorize several DNNs. NAS Requested NSSAI contains that
    slice once; the actual Registration Accept must authorize the whole set.
    The control incarnation/revision and surrounding read fences bind these
    fields to the current native process, not to a saved subscriber record.
    """
    if (type(services) is not tuple or not services
            or any(type(service) is not AuthorizedService for service in services)
            or type(snapshot) is not dict
            or type(snapshot.get('sliceAuthorizationVerified')) is not bool):
        raise ValueError('Native NSSAI authorization contract unavailable')
    authorizations = snapshot.get('authorizedServices')
    if (type(authorizations) is not list
            or any(type(row) is not dict or set(row) != {'dnn', 'sst', 'sd'} for row in authorizations)
            or tuple(AuthorizedService(**row) for row in authorizations) != services):
        raise ValueError('Native service scope differs from commissioned services')
    expected = sorted({(service.sst, service.sd) for service in services})
    if len(expected) > MAX_REQUESTED_SLICES:
        raise ValueError('Unsupported commissioned Requested NSSAI cardinality')
    parsed = {}
    for field in ('requestedNssai', 'allowedNssai'):
        rows = snapshot.get(field)
        if type(rows) is not list or len(rows) > MAX_REQUESTED_SLICES:
            raise ValueError('Native NSSAI list invalid')
        values = []
        for row in rows:
            if (type(row) is not dict or set(row) != {'sst', 'sd'}
                    or type(row['sst']) is not int or not 0 <= row['sst'] <= 255
                    or type(row['sd']) is not str or not re.fullmatch(r'[0-9a-f]{6}', row['sd'])):
                raise ValueError('Native S-NSSAI invalid')
            values.append((row['sst'], row['sd']))
        if values != sorted(set(values)):
            raise ValueError('Native NSSAI must be canonical and unique')
        parsed[field] = values
    if parsed['requestedNssai'] != expected:
        raise ValueError('Requested NSSAI differs from commissioned slices')
    verified = snapshot['sliceAuthorizationVerified']
    if verified and (snapshot.get('registrationState') != 'registered' or parsed['allowedNssai'] != expected):
        raise ValueError('Contradictory native slice authorization')
    if snapshot.get('registrationState') == 'registered' and not verified:
        raise ValueError('Registered UE has no negotiated slice authorization')
    return verified


def nssai_authorization_ready(snapshot, *, services):
    """Fail-closed predicate; callers retain independent scope/time fences."""
    try:
        return _nssai_authorization(snapshot, services)
    except (ValueError, TypeError, KeyError):
        return False
