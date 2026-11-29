"""Compile bounded batch jobs and their detached reservation contracts."""
from __future__ import annotations
from backend.onprem.core.time_codec import EXTENDED_MAX_AGE_SECONDS
from dataclasses import asdict, dataclass
import hashlib
import ipaddress
import json
import math
import re
from backend.onprem.domain.intents.policy_errors import PolicyBlocked

_POOLS = {name: ipaddress.ip_network(f"10.{101+i}.0.0/21")
          for i, name in enumerate(("embb", "urllc", "mmtc", "v2x"))}


_ENDPOINTS = {name: f"172.22.{61+i}.20" for i, name in enumerate(_POOLS)}


_SNAT_PEERS = {name: f"172.22.{61+i}.10" for i, name in enumerate(_POOLS)}


_NSSAI = {'embb': (1, '000001'), 'urllc': (2, '000002'), 'mmtc': (3, '000004'), 'v2x': (4, '000005')}


_UUID = r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'


LEGACY_PROFILE = 'scenario-5s-v1'


COMMISSIONING_PROFILE = 'audio-1mbps-embb-bidir10s-v2'


SHARD_PROFILE = 'round-500-bidir18s-v4'


SHARD_DURATION_SECONDS = 18


SHARD_POST_CLEANUP_MAX_AGE_SECONDS = EXTENDED_MAX_AGE_SECONDS


SHARD_LAUNCH_INTERVAL_MS = 35


SHARD_LAUNCH_SLOTS = 20


SHARD_SERVER_READINESS_ATTEMPTS = 100


def _profile(profile):
    if profile not in (LEGACY_PROFILE, COMMISSIONING_PROFILE, SHARD_PROFILE):
        raise PolicyBlocked('Unknown batch profile')
    return profile == COMMISSIONING_PROFILE


BATCH_ERROR_CODES = frozenset('batch.' + name for name in (
    'receiver_socket_identity_mismatch', 'client_socket_identity_mismatch', 'iperf_cookie_mismatch',
    'worker_failed', 'worker_result_invalid', 'worker_timestamp_invalid', 'receiver_timestamp_invalid',
    'native_binding_changed', 'cleanup_unverified', 'window_unverified', 'offered_load_mismatch',
    'receiver_readiness_failed', 'failure_persistence_failed', 'transport_deadline_expired',
    'transport_command_invalid', 'detached_control_failed'))


class BatchBlocked(PolicyBlocked):
    def __init__(self, code, message):
        if code not in BATCH_ERROR_CODES:
            raise ValueError('Unrecognized local batch failure category')
        self.code = code
        super().__init__(message)


@dataclass(frozen=True)
class BatchJob:
    key: str
    supi: str
    generation: int
    ue_pod: str
    ue_uid: str
    receiver_pod: str
    receiver_uid: str
    ue_ip: str
    tun: str
    endpoint: str
    receiver_peer: str
    direction: str
    port: int
    offered_kbps: int
    session_id: str
    pfcp_seid: str
    sm_context_ref: str
    dnn: str
    sst: int
    sd: str
    upf_name: str
    upf_epoch: str
    duration: int = 5
    route_binding_id: str = ""
    route_version: str = ""
    route_path_revision: str = ""


@dataclass(frozen=True)
class DetachedReceiverContract:
    """Canonical reservation provenance, never a caller-selected time limit."""
    canonical: str
    sha256: str


def detached_receiver_contract(reservation, jobs, *, round_id, generation,
                               shard_index, shard_count, token):
    # Lazy import avoids the provider/worker module import cycle. Use the same
    # complete reservation validation as dispatch, including fixed old offsets.
    if (type(round_id) is not str or re.fullmatch(_UUID, round_id) is None
            or type(generation) is not int or generation < 1
            or type(shard_index) is not int or type(shard_count) is not int
            or not 2 <= shard_count <= 10 or not 0 <= shard_index < shard_count
            or type(token) is not str or re.fullmatch(r'[a-f0-9]{32}', token) is None
            or not isinstance(reservation, dict)
            or any(type(reservation.get(key)) is not int for key in ('generation', 'shardIndex', 'shardCount'))
            or not isinstance(jobs, (tuple, list)) or not jobs
            or any(type(job) is not BatchJob for job in jobs)
            or any(type(job.generation) is not int or job.generation != generation for job in jobs)
            or not validate_detached_reservation(reservation, round_id=round_id,
                generation=generation, shard_index=shard_index, shard_count=shard_count,
                token=token, jobs=jobs)):
        raise PolicyBlocked('Invalid detached receiver reservation binding')
    value = dict(schema='cityverse.detached-receiver-contract/v1', roundId=round_id,
                 generation=generation, shardIndex=shard_index, shardCount=shard_count,
                 token=token, jobs=[asdict(job) for job in jobs], reservation=reservation)
    try:
        canonical = json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
    except (TypeError, ValueError):
        raise PolicyBlocked('Invalid detached receiver contract encoding') from None
    return DetachedReceiverContract(canonical, hashlib.sha256(canonical.encode()).hexdigest())


def validate_receiver_contract(contract, jobs, **expected):
    """Revalidate frozen bytes, full jobs, reservation and optional caller scope."""
    if (type(contract) is not DetachedReceiverContract or type(contract.canonical) is not str
            or type(contract.sha256) is not str
            or hashlib.sha256(contract.canonical.encode()).hexdigest() != contract.sha256):
        raise PolicyBlocked('Invalid detached receiver contract digest')
    try:
        value = json.loads(contract.canonical)
        if not isinstance(value, dict) or value.get('schema') != 'cityverse.detached-receiver-contract/v1':
            raise ValueError()
        fields = dict(round_id=value['roundId'], generation=value['generation'],
                      shard_index=value['shardIndex'], shard_count=value['shardCount'], token=value['token'])
        if any(key not in fields or type(fields[key]) is not type(item) or fields[key] != item
               for key, item in expected.items()):
            raise ValueError()
        rebuilt = detached_receiver_contract(value['reservation'], jobs, **fields)
        if rebuilt != contract:
            raise ValueError()
    except (KeyError, TypeError, ValueError):
        raise PolicyBlocked('Invalid detached receiver contract binding') from None
    return value['reservation']


def _text(value, pattern, label):
    if not isinstance(value, str) or re.fullmatch(pattern, value) is None:
        raise PolicyBlocked(f"Invalid batch {label}")
    return value


SHARD_CLIENT_CHILD_TIMEOUT_SECONDS = 40

SHARD_SERVER_CHILD_TIMEOUT_SECONDS = 48


from backend.onprem.domain.scenarios.workload import SCHEMA as DETACHED_SCHEMA
from backend.onprem.domain.scenarios.workload import TUNED_SCHEMA, tuning_manifest, validate_tuning

IDENTITY_FIELDS = ("supi", "generation", "ip", "sessionId", "podUid", "interface", "upf",
                   "smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")


DETACHED_RESERVATION_SCHEMA = DETACHED_SCHEMA


DETACHED_ADMISSION_SECONDS = 52

DETACHED_CLIENT_CHILD_SECONDS = 64

DETACHED_SERVER_CHILD_SECONDS = 68

DETACHED_TRANSPORT_SECONDS = 73

DETACHED_LEGACY_DEADLINE_SECONDS = frozenset(((47, 40, 48, 52), (52, 58, 63, 68)))


def detached_manifest_sha256(jobs, tuning=None):
    """Digest the exact fixed-profile worker manifest, including row order."""
    manifest = worker_manifest(jobs, profile=SHARD_PROFILE)
    return hashlib.sha256((manifest if tuning is None else tuning_manifest(manifest, tuning)).encode()).hexdigest()

def detached_job_rows(jobs):
    """Canonical executable data; the worker derives fixed iperf argv from it."""
    return [{"key": job.key, "endpoint": job.endpoint, "port": job.port,
             "ueIp": job.ue_ip, "tun": job.tun, "direction": job.direction,
             "offeredKbps": job.offered_kbps, "duration": job.duration,
             "uePod": job.ue_pod, "ueUid": job.ue_uid,
             "receiverPod": job.receiver_pod, "receiverUid": job.receiver_uid}
            for job in jobs]

def validate_detached_reservation(value, *, round_id, generation, shard_index, shard_count, token, jobs):
    """Validate the complete durable identity needed before a detached start.

    Monotonic deadlines are meaningful only inside the recorded Linux boot.
    Recovery must reject the record if any role reports another boot/container
    epoch; it must never recreate these deadlines from current time.
    """
    tuned = isinstance(value, dict) and value.get("schemaVersion") == TUNED_SCHEMA
    if not isinstance(value, dict) or set(value) != {
            "schemaVersion", "profile", "roundId", "generation", "shardIndex", "shardCount", "token",
            "manifestSha256", "jobs", "createdMonotonic", "admissionDeadline", "clientChildDeadline",
            "serverChildDeadline", "transportDeadline", "clockSource", "clockBootId", "roles"} | ({"trafficTuning"} if tuned else set()):
        return False
    try:
        tuning = validate_tuning(value["trafficTuning"]) if tuned else None
    except PolicyBlocked:
        return False
    if (value.get("schemaVersion") not in {DETACHED_RESERVATION_SCHEMA, TUNED_SCHEMA}
            or value.get("profile") != SHARD_PROFILE or value.get("roundId") != round_id
            or value.get("generation") != generation or value.get("shardIndex") != shard_index
            or value.get("shardCount") != shard_count or type(shard_count) is not int
            or not 2 <= shard_count <= 10 or not 0 <= shard_index < shard_count
            or value.get("token") != token or value.get("manifestSha256") != detached_manifest_sha256(jobs, tuning)
            or value.get("jobs") != detached_job_rows(jobs) or value.get("clockSource") != "CLOCK_BOOTTIME"):
        return False
    times = [value.get(k) for k in ("createdMonotonic", "admissionDeadline", "clientChildDeadline",
                                    "serverChildDeadline", "transportDeadline")]
    if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in times):
        return False
    origin, admission, client_child, server_child, transport = times
    # Reproduce the builder's addition: subtracting across a binary exponent
    # boundary can round a valid 52-second offset to 52.000000000000114.
    # Exact forward comparison rejects even one-ULP deadline alterations.
    allowed_offsets = DETACHED_LEGACY_DEADLINE_SECONDS | {
        (DETACHED_ADMISSION_SECONDS, DETACHED_CLIENT_CHILD_SECONDS,
         DETACHED_SERVER_CHILD_SECONDS, DETACHED_TRANSPORT_SECONDS)}
    if not any((admission, client_child, server_child, transport)
               == tuple(origin + offset for offset in offsets)
               for offsets in allowed_offsets):
        return False
    roles = value.get("roles")
    expected = {("server", j.receiver_pod, j.receiver_uid) for j in jobs} | {
        ("client", j.ue_pod, j.ue_uid) for j in jobs}
    if not isinstance(roles, list) or len(roles) != len(expected):
        return False
    seen = set()
    for row in roles:
        if not isinstance(row, dict) or set(row) != {"role", "namespace", "pod", "podUid",
                                                    "containerID", "restartCount", "bootId", "netns"}:
            return False
        identity = (row.get("role"), row.get("pod"), row.get("podUid"))
        if (identity not in expected or identity in seen
                or not isinstance(row.get("namespace"), str) or not row["namespace"]
                or not isinstance(row.get("containerID"), str)
                or not re.fullmatch(r"(?:containerd|docker|cri-o)://[A-Za-z0-9_.:-]{8,256}", row["containerID"])
                or type(row.get("restartCount")) is not int or row["restartCount"] < 0
                or not isinstance(row.get("bootId"), str)
                or not re.fullmatch(r"[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}", row["bootId"])
                or not isinstance(row.get("netns"), str)
                or not re.fullmatch(r"net:\[[1-9][0-9]*\]", row["netns"])):
            return False
        seen.add(identity)
    boot_ids = {row["bootId"] for row in roles}
    return (seen == expected and len(boot_ids) == 1
            and value.get("clockBootId") == next(iter(boot_ids)))


def worker_manifest(jobs, *, profile=LEGACY_PROFILE):
    """Return the exact immutable TSV bytes supplied to a worker."""
    suffix = '\t' + profile if profile != LEGACY_PROFILE else ''
    return ''.join(f'{j.key}\t{j.endpoint}\t{j.port}\t{j.ue_ip}\t{j.tun}\t{j.direction}\t{j.offered_kbps}{suffix}\n'
                   for j in jobs)

from dataclasses import replace
from backend.onprem.domain.scenarios.workload import direction_rate, valid_rate, rate_budget

def build_jobs(bindings, *, aggregate_kbps=10_000, offered_by_supi=None, profile=LEGACY_PROFILE,
               shard_index=0, traffic_mode="functional"):
    """Compile immutable, shell-safe jobs; no resource/Pod ownership inference.

    Caller must supply exact observed resource identities, then fence them
    before every remote operation. No caller-supplied commands are accepted.
    """
    v2 = _profile(profile)
    if traffic_mode not in ("functional", "qos"):
        raise PolicyBlocked("Unknown traffic mode")
    qos = traffic_mode == "qos"
    if qos and (v2 or offered_by_supi is None):
        raise PolicyBlocked("QoS requires explicit rates and cannot use commissioning profiles")
    if type(shard_index) is not int or not 0 <= shard_index < 10 or (profile != SHARD_PROFILE and shard_index):
        raise PolicyBlocked('Invalid batch shard index')
    if v2 and (not isinstance(bindings,(list,tuple)) or len(bindings)!=2
            or aggregate_kbps!=8000 or offered_by_supi is not None
            or any(not isinstance(b,dict) or b.get('slice')!='embb' for b in bindings)):
        raise PolicyBlocked('Commissioning requires ordered target/control eMBB bindings and exact 8000kbps budget')
    if not isinstance(bindings, (list, tuple)) or not 1 <= len(bindings) <= 50:
        raise PolicyBlocked("Batch requires 1 to 50 actual UE bindings")
    if any(not isinstance(b, dict) for b in bindings):
        raise PolicyBlocked('Each batch binding must be an observed object')
    if type(aggregate_kbps) is not int or not len(bindings) <= aggregate_kbps <= (400_000 if qos else 10_000):
        raise PolicyBlocked("Aggregate offered load must be bounded integer kbps")
    jobs, identities, addresses = [], set(), set()
    generations = set()
    pod_uids, receiver_by_slice, interfaces, smf_refs, pfcp_ids = {}, {}, set(), set(), set()
    rate = aggregate_kbps // len(bindings)
    if offered_by_supi is not None:
        if (not isinstance(offered_by_supi, dict) or
                set(offered_by_supi) != {b.get('supi') for b in bindings} or
                any(not valid_rate(v) or (not qos and type(v) is not int) for v in offered_by_supi.values()) or
                rate_budget(offered_by_supi) > aggregate_kbps):
            raise PolicyBlocked('Per-UE offered load must fit the explicit aggregate budget')
        if qos and any(direction_rate(v, d) > 4000 for v in offered_by_supi.values() for d in ('ul', 'dl')):
            raise PolicyBlocked('QoS per-UE load exceeds scenario limit')
    for index, binding in enumerate(bindings):
        try:
            slice_name = binding['slice']
            if slice_name not in _POOLS:
                raise PolicyBlocked("Unknown batch slice")
            ip = str(ipaddress.IPv4Address(binding['ip']))
            if ipaddress.ip_address(ip) not in _POOLS[slice_name]:
                raise PolicyBlocked("UE address does not belong to selected slice")
            supi = _text(binding['supi'], r'imsi-[0-9]{15}', 'SUPI')
            uid = _text(binding['podUid'], r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', 'UE UID')
            receiver_uid = _text(binding['receiverUid'], r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', 'receiver UID')
            pod = _text(binding['pod'], r'cv-ue-g[0-9]+-[0-9]+', 'UE Pod')
            route = binding.get('serviceRoute')
            receiver = _text(binding['receiverPod'], r'[a-z0-9][a-z0-9.-]{0,252}' if route else rf'n6-{slice_name}-[a-z0-9]+-[a-z0-9]+', 'receiver Pod')
            tun = _text(binding['tun'], r'(?:uesimtun|ueTun)[0-9]+', 'TUN')
            generation = binding['generation']
            session_id = _text(binding['sessionId'], r'[1-9][0-9]*', 'NAS PDU session ID')
            pfcp_seid = _text(binding['pfcpSeid'], r'[1-9][0-9]*', 'native PFCP SEID')
            if int(session_id) > 255 or int(pfcp_seid) > 2**64-1:
                raise PolicyBlocked('NAS/PFCP session identity is out of range')
            sm_context_ref = _text(binding['smContextRef'], 'urn:uuid:' + _UUID, 'full SMF context ref')
            # NativeUPFObserver retains the actual /proc/self/ns/net readlink,
            # e.g. net:[4026532325], not a guessed bare inode number.
            upf_epoch = _text(binding['upfEpoch'], _UUID + r':net:\[[1-9][0-9]*\]:[1-9][0-9]*:' + _UUID, 'native UPF epoch')
            if sm_context_ref in smf_refs or (upf_epoch, pfcp_seid) in pfcp_ids:
                raise PolicyBlocked('Duplicate full SMF context or native PFCP session')
            smf_refs.add(sm_context_ref)
            pfcp_ids.add((upf_epoch, pfcp_seid))
            if (binding['dnn'] != 'internet' or type(binding['sst']) is not int
                    or (binding['sst'], binding['sd']) != _NSSAI[slice_name]
                    or (not route and binding['upf'] != 'upf-' + slice_name)):
                raise PolicyBlocked('Native DNN/S-NSSAI/UPF identity mismatch')
            if type(generation) is not int or generation < 1 or not pod.startswith(f'cv-ue-g{generation}-'):
                raise PolicyBlocked("Batch generation mismatch")
            if supi in identities or ip in addresses:
                raise PolicyBlocked("Duplicate batch UE identity or address")
            for name, observed_uid in ((pod, uid), (receiver, receiver_uid)):
                if name in pod_uids and pod_uids[name] != observed_uid:
                    raise PolicyBlocked('One Pod name cannot refer to multiple UID epochs')
                pod_uids[name] = observed_uid
            if not route and slice_name in receiver_by_slice and receiver_by_slice[slice_name] != (receiver, receiver_uid):
                raise PolicyBlocked('Each slice requires exactly one receiver identity')
            receiver_by_slice[slice_name] = (receiver, receiver_uid)
            if (pod, tun) in interfaces:
                raise PolicyBlocked('One UE TUN cannot belong to multiple batch identities')
            interfaces.add((pod, tun))
            identities.add(supi)
            addresses.add(ip)
            generations.add(generation)
            endpoint, peer = _ENDPOINTS[slice_name], _SNAT_PEERS[slice_name]
            if route:
                from backend.onprem.domain.intents.action_contracts import ServiceRouteBinding
                try:
                    ServiceRouteBinding(**{k: route[k] for k in ServiceRouteBinding.__dataclass_fields__})
                except Exception:
                    raise PolicyBlocked('Invalid commissioned service route') from None
                if (route['application_pod_uid'] != receiver_uid or route['receiver_pod'] != receiver
                        or route['upf_target_id'] != binding['upf'] or route['upf_epoch'] != upf_epoch
                        or str(route['pfcp_seid']) != pfcp_seid or route['generation'] != generation
                        or json.loads(route['session_key'])[1:] != [supi, int(session_id), sm_context_ref]
                        or not route['accepting'] or not route.get('path_revision')):
                    raise PolicyBlocked('Service route differs from exact native flow identity')
                endpoint, peer = route['address'], route['receiver_peer']
            ue_rate = rate if offered_by_supi is None else offered_by_supi[supi]
            for offset, direction in enumerate(('ul', 'dl')):
                jobs.append(BatchJob(f'u{index:02d}-{direction}', supi, generation, pod, uid,
                                     receiver, receiver_uid, ip, tun, endpoint, peer,
                                     direction, ((route.get('direction_ports') or {}).get(direction, route['port'])
                                                 if route else 5200 + shard_index * 100 + index * 2 + offset), direction_rate(ue_rate, direction),
                                     session_id, pfcp_seid, sm_context_ref, binding['dnn'], binding['sst'], binding['sd'],
                                     binding['upf'], upf_epoch, route_binding_id=route['binding_id'] if route else '',
                                     route_version=route['version'] if route else '', route_path_revision=route['path_revision'] if route else ''))
        except (KeyError, TypeError, ValueError) as exc:
            raise PolicyBlocked("Incomplete or malformed batch binding") from exc
    if len(generations) != 1:
        raise PolicyBlocked("Mixed batch generations are forbidden")
    if v2:
        ports={'u00-ul':5201,'u00-dl':5203,'u01-ul':5202,'u01-dl':5204}
        jobs=[replace(j,port=j.port if j.route_binding_id else ports[j.key],duration=10) for j in jobs]
    elif profile == SHARD_PROFILE:
        jobs=[replace(j,duration=SHARD_DURATION_SECONDS) for j in jobs]
    return tuple(jobs)


def build_shards(bindings, *, round_id, generation, aggregate_kbps, offered_by_supi, traffic_mode="functional", minimum_shards=1):
    """Compile exact 1..500 round bindings into bounded, port-disjoint shards."""
    _text(round_id, _UUID, 'round ID')
    if traffic_mode not in ('functional', 'qos'):
        raise PolicyBlocked('Unknown traffic mode')
    qos = traffic_mode == 'qos'
    if (not isinstance(bindings, (list, tuple)) or not 1 <= len(bindings) <= (100 if qos else 500)
            or type(generation) is not int or generation < 1
            or any(not isinstance(b, dict) or b.get('generation') != generation for b in bindings)
            or type(aggregate_kbps) is not int or not len(bindings) <= aggregate_kbps <= (400_000 if qos else 10_000)
            or not isinstance(offered_by_supi, dict)
            or set(offered_by_supi) != {b.get('supi') for b in bindings}
            or len(offered_by_supi) != len(bindings)
            or any(not valid_rate(v) or (not qos and type(v) is not int) for v in offered_by_supi.values())
            or rate_budget(offered_by_supi) > aggregate_kbps):
        raise PolicyBlocked('Invalid exact round batch population or budget')
    # Use every available shard once the population exceeds ten, and stripe
    # each immutable UE-Pod population across those shards.  Common release
    # synchronizes permission to start, but cannot bound scheduler/handshake
    # delay inside one 100-process client worker.  With the platform's fixed
    # 50-UE Pod capacity this keeps each 500-UE client worker at five UEs / ten
    # flows while retaining the ten-shard global barrier and port partition.
    from backend.onprem.domain.scenarios.workload import shard_supis
    try:
        partition = shard_supis(bindings, minimum_shards=minimum_shards)
    except ValueError as exc:
        raise PolicyBlocked(str(exc)) from None
    by_supi = {row['supi']: row for row in bindings}
    buckets = [[by_supi[supi] for supi in sorted(group)] for group in partition]
    shards = []
    for index, rows in enumerate(buckets):
        rates = {b['supi']: offered_by_supi[b['supi']] for b in rows}
        shards.append(build_jobs(rows, aggregate_kbps=rate_budget(rates), offered_by_supi=rates,
                                 profile=SHARD_PROFILE, shard_index=index, traffic_mode=traffic_mode))
    jobs = [job for shard in shards for job in shard]
    if (len(jobs) != 2 * len(bindings) or len({(j.supi, j.direction) for j in jobs}) != len(jobs)
            or len({j.port for j in jobs}) != len(jobs)
            or len({j.ue_ip for j in jobs}) != len(bindings)
            or len({(j.ue_pod, j.tun) for j in jobs}) != len(bindings)
            or len({j.sm_context_ref for j in jobs}) != len(bindings)
            or len({(j.upf_epoch, j.pfcp_seid) for j in jobs}) != len(bindings)
            or any(len({j.ue_uid for j in jobs if j.ue_pod == pod}) != 1
                   for pod in {j.ue_pod for j in jobs})
            or any(len({(j.receiver_pod, j.receiver_uid) for j in jobs if j.upf_name == upf}) != 1
                   for upf in {j.upf_name for j in jobs})):
        raise PolicyBlocked('Duplicate cross-shard round identity')
    return tuple(shards)
