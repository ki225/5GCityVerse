"""Validate resident registration against its commissioned sources and incarnation evidence."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
from dataclasses import asdict, dataclass
import hashlib
import ipaddress
import json
import math
import re


CAPABILITY = 'cityverse.free-ran-ue.registration-only/v1'
# Bound supported by the commissioned native RequestedManagedNSSAI encoder.
MAX_REQUESTED_SLICES = 8
SOCKET = '/run/fru-control/ue.sock'
BINARY = '/free-ran-ue/free-ran-ue'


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
        raise EvidenceConflict('UE has no commissioned service authorization')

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


def native_snapshot(raw, *, supi, services):
    def unique(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise ValueError('Duplicate native JSON field')
            obj[key] = value
        return obj
    try:
        if not isinstance(raw, str) or len(raw.encode()) > 131072:
            raise ValueError('Oversized response')
        row = json.loads(raw, object_pairs_hook=unique)
        fields = {'schemaVersion', 'capability', 'supi', 'incarnation', 'revision', 'registrationState',
                  'sessionState', 'operationId', 'lastProtocolEventAt', 'reason', 'dnn', 'sst', 'sd',
                  'ueIp', 'maximumSessions', 'authorizedServices',
                  'requestedNssai', 'allowedNssai', 'sliceAuthorizationVerified'}
        if (type(row) is not dict or set(row) not in (fields, fields | {'nextPduSessionId'}) or row.get('schemaVersion') != 'cityverse.ue-control/v1'
                or row.get('capability') != CAPABILITY or row.get('supi') != supi
                or not re.fullmatch(r'[0-9a-f]{32}', row.get('incarnation', ''))
                or type(row.get('revision')) is not int or row['revision'] < 1
                or row.get('maximumSessions') != 1 or type(row['maximumSessions']) is not int
                or row.get('registrationState') not in {'registering', 'registered', 'stopping', 'deregistered', 'unknown'}
                or row.get('sessionState') not in {'absent', 'pending', 'active', 'unknown'}):
            raise ValueError('Native contract mismatch')
        if 'nextPduSessionId' in row and (type(row['nextPduSessionId']) is not int
                or not 1 <= row['nextPduSessionId'] <= 15):
            raise ValueError('Native PDU session identity invalid')
        authorizations = row['authorizedServices']
        if type(authorizations) is not list or not 1 <= len(authorizations) <= 1024:
            raise ValueError('Invalid native service authorization list')
        parsed_services = []
        for service in authorizations:
            if type(service) is not dict or set(service) != {'dnn', 'sst', 'sd'}:
                raise ValueError('Invalid native service authorization envelope')
            # Decode before equality: Python considers True == 1 == 1.0.
            parsed_services.append(AuthorizedService(**service))
        if tuple(parsed_services) != services:
            raise ValueError('Native service authorization mismatch')
        _nssai_authorization(row, services)
        if any(type(row[k]) is not str for k in ('operationId', 'lastProtocolEventAt', 'reason', 'dnn', 'sd', 'ueIp')) or type(row['sst']) is not int:
            raise ValueError('Invalid native field type')
        if row['sessionState'] == 'absent':
            if any(row.get(k) for k in ('operationId', 'dnn', 'sd', 'ueIp')):
                raise ValueError('Contradictory absent session')
        else:
            if (not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', row.get('operationId', ''))
                    or AuthorizedService(row['dnn'], row['sst'], row['sd']) not in services):
                raise ValueError('Unowned active operation')
        if row['sessionState'] == 'active':
            ipaddress.ip_address(row['ueIp'])
        return row
    except (ValueError, TypeError, KeyError):
        raise EvidenceIntegrityFault('Native UE control evidence invalid') from None


@dataclass(frozen=True)
class RegistrationCorroboration:
    """Registration source facts, not a write capability or an expiring lease."""
    supi: str
    process_incarnation: str
    observed_at: float
    amf_registered: bool
    ran_registered: bool
    pdu_session_count: int
    amf_evidence_ref: str
    ran_evidence_ref: str
    complete_smf_census_ref: str
    commissioned_services: tuple[AuthorizedService, ...] = ()

    def readiness(self, snapshot, *, now):
        valid = (all(type(n) in (int, float) and math.isfinite(n) for n in (self.observed_at, now))
                 and self.observed_at <= now)
        return _registration_readiness(self, snapshot, clock_valid=valid)


def _registration_readiness(proof, snapshot, *, clock_valid):
    slices_ready = nssai_authorization_ready(snapshot, services=proof.commissioned_services)
    registered = (clock_valid and slices_ready and proof.supi == snapshot['supi']
                  and proof.process_incarnation == snapshot['incarnation']
                  and proof.amf_registered is True and proof.ran_registered is True
                  and bool(proof.amf_evidence_ref) and bool(proof.ran_evidence_ref)
                  and snapshot['registrationState'] == 'registered')
    census = type(proof.pdu_session_count) is int and proof.pdu_session_count >= 0 and bool(proof.complete_smf_census_ref)
    return {'registrationReady': registered,
            'bootstrapReady': registered and census and proof.pdu_session_count == 0 and snapshot['sessionState'] == 'absent',
            # PDU readiness needs independently correlated SMF/PFCP/path evidence.
            'pduReady': False, 'nativeSessionState': snapshot['sessionState']}

from backend.onprem.core.errors import EvidenceUnavailable



class RegistrationEvidenceUnavailable(EvidenceUnavailable):
    def __init__(self, reason):
        self.reason = reason
        super().__init__('registration_evidence:' + reason)


def fail(reason):
    raise RegistrationEvidenceUnavailable(reason)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


@dataclass(frozen=True)
class RegistrationSourceTarget:
    logical_id: str
    role: str
    pod_name: str | None
    container: str
    image: str
    port: int
    # SMF supplies its process-generated BootEpoch; no shell in distroless SMF.
    process_executable: str | None
    runtime_image_id: str
    # Resolved only from the exact admitted gNB controller template. The API
    # deliberately listens on loopback; this pinned sidecar shares its netns.
    read_container: str | None = None
    read_image: str | None = None

    def __post_init__(self):
        if ((self.read_container is None) != (self.read_image is None)
                or self.read_container is not None and (
                    self.role != 'gnb' or self.read_container == self.container
                    or not isinstance(self.read_container, str)
                    or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', self.read_container)
                    or not isinstance(self.read_image, str)
                    or not re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', self.read_image))):
            raise ValueError('Exact gNB loopback reader pair required')
        if (self.role not in {'amf', 'gnb', 'smf'}
                or any(not isinstance(s, str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', s)
                       for s in (self.logical_id, self.container))
                or self.pod_name is not None and (not isinstance(self.pod_name, str)
                    or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', self.pod_name))
                or not isinstance(self.image, str) or not re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', self.image)
                or type(self.port) is not int or not 1 <= self.port <= 65535
                or not isinstance(self.runtime_image_id, str) or not re.fullmatch(r'(?:[^\s]*[@/])?sha256:[0-9a-f]{64}', self.runtime_image_id)
                or (self.role == 'smf' and self.process_executable is not None)
                or (self.role != 'smf' and (not isinstance(self.process_executable, str)
                    or not re.fullmatch(r'/[A-Za-z0-9_./-]+', self.process_executable)))):
            raise ValueError('Exact commissioned native target required')


@dataclass(frozen=True)
class RegistrationGnbScope:
    """One additional deployed gNB source (multi-gNB cities); same contract as the primary."""
    target: RegistrationSourceTarget
    gnb_id: str
    gnb_name: str

    def __post_init__(self):
        if type(self.target) is dict:
            object.__setattr__(self, 'target', RegistrationSourceTarget(**self.target))
        if (type(self.target) is not RegistrationSourceTarget or self.target.role != 'gnb'
                or not isinstance(self.gnb_id, str) or not re.fullmatch(r'[0-9a-f]{6}', self.gnb_id)
                or not isinstance(self.gnb_name, str) or not self.gnb_name):
            raise ValueError('Explicit additional gNB source scope required')


@dataclass(frozen=True)
class RegistrationEvidenceConfig:
    context: str
    namespace: str
    amf: RegistrationSourceTarget
    gnb: RegistrationSourceTarget
    smfs: tuple[RegistrationSourceTarget, ...]
    # Complete current SMF membership in the commissioned native namespace.
    smf_label_key: str
    smf_label_value: str
    gnb_id: str
    gnb_name: str
    plmn: str
    request_timeout_seconds: float
    membership_census: bool = False
    # Additional deployed gNBs; the primary gnb/gnb_id/gnb_name stays first.
    additional_gnbs: tuple[RegistrationGnbScope, ...] = ()

    def __post_init__(self):
        if type(self.additional_gnbs) in (list, tuple):
            object.__setattr__(self, 'additional_gnbs', tuple(
                RegistrationGnbScope(**row) if type(row) is dict else row for row in self.additional_gnbs))
        if (type(self.additional_gnbs) is not tuple
                or any(type(row) is not RegistrationGnbScope for row in self.additional_gnbs)
                or len({self.gnb_id, *(row.gnb_id for row in self.additional_gnbs)}) != 1 + len(self.additional_gnbs)):
            raise ValueError('Explicit additional gNB source scope required')
        if (type(self.membership_census) is not bool
                or not isinstance(self.context, str) or not self.context
                or not isinstance(self.namespace, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,62}', self.namespace)
                or type(self.amf) is not RegistrationSourceTarget or self.amf.role != 'amf'
                or type(self.gnb) is not RegistrationSourceTarget or self.gnb.role != 'gnb'
                or type(self.smfs) is not tuple or not self.smfs or len(self.smfs) > 1024
                or any(type(t) is not RegistrationSourceTarget or t.role != 'smf' for t in self.smfs)
                or len({t.pod_name for t in self.targets if t.pod_name is not None})
                   != sum(t.pod_name is not None for t in self.targets)
                or len({t.logical_id for t in self.targets}) != len(self.targets)
                or not isinstance(self.smf_label_key, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9./_-]*', self.smf_label_key)
                or not isinstance(self.smf_label_value, str) or not self.smf_label_value
                or not isinstance(self.gnb_id, str) or not re.fullmatch(r'[0-9a-f]{6}', self.gnb_id)
                or not isinstance(self.gnb_name, str) or not self.gnb_name
                or not isinstance(self.plmn, str) or not re.fullmatch(r'[0-9]{5,6}', self.plmn)):
            raise ValueError('Explicit native registration source scope required')
        if (type(self.request_timeout_seconds) not in (float, int)
                or not math.isfinite(self.request_timeout_seconds) or self.request_timeout_seconds <= 0):
            raise ValueError('Explicit finite request budget required')

    @property
    def gnb_targets(self):
        return (self.gnb, *(row.target for row in self.additional_gnbs))

    @property
    def targets(self):
        return (self.amf, *self.gnb_targets, *self.smfs)

    def gnb_scope(self, target):
        """(gnbId, gnbName) a gNB source must report."""
        if target is None or target.logical_id == self.gnb.logical_id:
            return self.gnb_id, self.gnb_name
        row, = (r for r in self.additional_gnbs if r.target.logical_id == target.logical_id)
        return row.gnb_id, row.gnb_name


@dataclass(frozen=True)
class RegistrationSourceReceipt:
    """Immutable source observation; only the current operation can authorize writes."""
    source: str
    target_id: str
    pod_identity: tuple
    process_incarnation: str
    observed_at: float
    received_at: float
    body_sha256: str


@dataclass(frozen=True)
class RegistrationEvidence:
    proof: RegistrationCorroboration
    native_snapshot: dict
    pod_identity: tuple
    evidence_ref: str
    source_receipts: tuple[RegistrationSourceReceipt, ...]
    total_smf_contexts: int
    serving_gnb_id: str
    session_contexts: tuple | None = None


def strict_json(raw):
    def unique(pairs):
        result = {}
        for k, v in pairs:
            if k in result:
                raise EvidenceIntegrityFault('duplicate_source_field')
            result[k] = v
        return result
    def reject_nonfinite(_value):
        raise EvidenceIntegrityFault('nonfinite_source_field')

    try:
        return json.loads(raw, object_pairs_hook=unique, parse_constant=reject_nonfinite)
    except (ValueError, TypeError):
        raise EvidenceIntegrityFault('malformed_source_json')


@dataclass(frozen=True)
class RegistrationPopulationState:
    supi: str
    state: str
    evidence_ref: str
    pod_uid: str | None = None
    connection_state: str = 'unknown'

@dataclass(frozen=True)
class RegistrationPopulationEvidence:
    """Complete registration source carrier, never restored as write authority."""
    revision: str
    observed_at: float
    bindings: tuple[tuple[str, str], ...]
    evidence: tuple[RegistrationEvidence, ...]
    failures: tuple[tuple[str, str], ...]
    source_receipts: tuple[...]
    total_smf_contexts: int
    namespace_evidence_ref: str
    complete: bool
    contexts: tuple[tuple[str, str, dict], ...] | None = None
    states: tuple[RegistrationPopulationState, ...] = ()
    resident_pod_uids: tuple[str, ...] | None = None
    ran_readout: dict | None = None
    focused_supi: str | None = None
    additional_ran_readouts: tuple[dict, ...] = ()

@dataclass(frozen=True)
class RegistrationBatchEvidence:
    """Evidence for selected resident identities within an exact roster."""
    bindings: tuple[tuple[str, str], ...]
    states: tuple[RegistrationPopulationState, ...]
    evidence: tuple[RegistrationEvidence, ...]
    source_receipts: tuple[RegistrationSourceReceipt, ...]
    registered_supis: frozenset[str]

from backend.onprem.core.time_codec import iso_datetime



def image_digest(value):
    """Accept only explicit digest identities; never a tag or unknown runtime ID."""
    if type(value) is not str:
        raise ValueError('Missing runtime image digest')
    match = re.fullmatch(r'(?:[^\s]+[@/])?(sha256:[0-9a-f]{64})', value)
    if not match:
        raise ValueError('Invalid runtime image digest')
    return match.group(1)


def runtime_image_matches(actual, expected):
    """Accept CRI's untagged spelling of the same pinned repository and manifest."""
    if actual == expected:
        return True
    if not isinstance(expected, str):
        return False
    match = re.fullmatch(r'([^@\s]+):[\w][\w.-]{0,127}@(sha256:[0-9a-f]{64})', expected, re.ASCII)
    return match is not None and actual == f'{match[1]}@{match[2]}'


def container_identity(uid, container_id, actual, restarts, started, *, image, runtime_image_id=None):
    """Strict scalar fence shared by raw Pod validation and census consumers."""
    if (type(uid) is not str or not uid or uid.strip() != uid
            or type(restarts) is not int or restarts < 0
            or type(container_id) is not str or not re.fullmatch(r'[a-z][a-z0-9+.-]*://[^\s]+', container_id)
            or type(started) is not str
            or not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z', started)):
        raise ValueError('Invalid container identity fields')
    iso_datetime(started)
    actual_digest = image_digest(actual)
    if runtime_image_id is not None:
        image_digest(runtime_image_id)
        if not runtime_image_matches(actual, runtime_image_id):
            raise EvidenceConflict('Runtime image pin mismatch')
    elif actual_digest != image_digest(image):
        raise EvidenceConflict('Runtime image digest mismatch')
    return uid, container_id, actual, restarts, started


def validate_resident_fence(identity, *, image):
    if (type(identity) is not tuple or len(identity) != 6 or type(identity[0]) is not str
            or not re.fullmatch(r'cv-ue-g[1-9][0-9]*-[0-9]+', identity[0])
            or type(identity[3]) is not int or identity[3] != 0):
        raise ValueError('Invalid resident identity fence')
    container_identity(identity[1], identity[2], identity[4], identity[3], identity[5], image=image)


def registration_source_identity(pod, target, *, namespace):
    """Pure identity projection shared by transport reads and city joins."""
    identity = pod_container_identity(pod,namespace=namespace,name=target.pod_name,
        container=target.container,image=target.image,runtime_image_id=target.runtime_image_id)
    if target.read_container is not None:
        sidecar = pod_container_identity(pod,namespace=namespace,name=target.pod_name,
            container=target.read_container,image=target.read_image)
        return (*identity,sidecar)
    return identity


def pod_container_identity(pod, *, namespace, name, container, image, runtime_image_id=None):
    """Return UID/container/image/restarts/start-time, without trusting Ready.

    Kubernetes objects permit unrelated fields. Identity-bearing fields are
    required and strictly typed; running state has no parallel terminal state.
    An explicit runtime pin is exact. Otherwise its digest must match the
    admitted single-platform image manifest, not an arbitrary image config ID.
    """
    try:
        if type(pod) is not dict:
            raise ValueError('Invalid Pod')
        meta, spec, status = pod['metadata'], pod['spec'], pod['status']
        if any(type(v) is not dict for v in (meta, spec, status)):
            raise ValueError('Invalid Pod envelope')
        if (any(type(meta.get(k)) is not str or not meta[k] or meta[k].strip() != meta[k]
                for k in ('name', 'namespace', 'uid'))
                or meta['name'] != name or meta['namespace'] != namespace
                or meta.get('deletionTimestamp') is not None or status.get('phase') != 'Running'):
            raise ValueError('Invalid Pod identity')
        specs, states = spec['containers'], status['containerStatuses']
        if (type(specs) is not list or type(states) is not list
                or any(type(v) is not dict for v in (*specs, *states))):
            raise ValueError('Invalid container list')
        matches = [v for v in specs if v.get('name') == container]
        current = [v for v in states if v.get('name') == container]
        if len(matches) > 1 or len(current) > 1:
            raise EvidenceIntegrityFault('Duplicate container identity')
        if len(matches) == 1 and matches[0].get('image') != image:
            raise EvidenceConflict('Container image specification mismatch')
        if len(matches) != 1 or len(current) != 1:
            raise ValueError('Container image specification mismatch')
        c = current[0]
        if (type(c.get('state')) is not dict or set(c['state']) != {'running'}
                or type(c['state']['running']) is not dict or set(c['state']['running']) != {'startedAt'}):
            raise ValueError('Invalid running container identity')
        return container_identity(meta['uid'], c['containerID'], c['imageID'], c['restartCount'],
            c['state']['running']['startedAt'], image=image, runtime_image_id=runtime_image_id)
    except (KeyError, TypeError, ValueError, AttributeError):
        raise EvidenceUnavailable('Strict Pod/container identity unavailable') from None
