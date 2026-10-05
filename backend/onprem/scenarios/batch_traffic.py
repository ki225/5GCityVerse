"""Offline batch planning and evidence reduction for real pinned-sidecar traffic.

This module does not enable the scenario gate or claim a 50-UE capability.
Each UE needs two real overlapping five-second UDP measurements. Aggregate
offered load is a calibrated lab workload, not a radio/SLA capacity claim.
"""
from dataclasses import dataclass, replace
import base64
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from contextlib import contextmanager
import ipaddress
import json
import math
import re
import time

from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.policy.policy_traffic import receiver_summary, sender_summary


_POOLS = {name: ipaddress.ip_network(f"10.{101+i}.0.0/21")
          for i, name in enumerate(("embb", "urllc", "mmtc", "v2x"))}
_ENDPOINTS = {name: f"172.22.{61+i}.20" for i, name in enumerate(_POOLS)}
# Fixed kubeadm runtime N6 addresses: renderer configures MASQUERADE from each
# UE pool via its n6 interface. Independently verified deployed Pod annotations
# and commands; never learn an accepted peer from the iperf report itself.
_SNAT_PEERS = {name: f"172.22.{61+i}.10" for i, name in enumerate(_POOLS)}
_NSSAI = {'embb': (1, '000001'), 'urllc': (2, '000002'), 'mmtc': (3, '000004'), 'v2x': (4, '000005')}
_UUID = r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'
LEGACY_PROFILE = 'scenario-5s-v1'

SPAN_NAMES = frozenset(('immutable_checkpoint','native_postflight','cancel_sweep1',
                       'worker_join','cancel_sweep2','cleanup','initial_reduce'))

def validate_batch_spans(value):
    """Optional unvalidated timing diagnostics, never freshness/closure proof."""
    def finite_offset(v):
        try:return type(v) in (int,float) and math.isfinite(v) and v>=0
        except (OverflowError,ValueError):return False
    if (not isinstance(value,dict) or set(value)!={'schema','clockAvailable','spans'}
            or value['schema']!='cityverse.batch-spans/v1' or type(value['clockAvailable']) is not bool
            or not isinstance(value['spans'],dict) or set(value['spans'])-SPAN_NAMES):
        return False
    for row in value['spans'].values():
        if not isinstance(row,dict) or set(row)!={'start','end'}: return False
        start,end=row['start'],row['end']
        if any(v is not None and not finite_offset(v) for v in (start,end)): return False
        if end is not None and (start is None or end<start): return False
        if start is None and value['clockAvailable']: return False
    return len(json.dumps(value,allow_nan=False).encode())<=1024

class _BatchSpans:
    """One monotonic clock, locked across both threads; absent/end-null is unavailable."""
    def __init__(self, clock):
        self.clock=clock;self.lock=Lock();self.origin=None;self.last=None
        self.available=True;self.spans={}
    def _now(self):
        if not self.available: return None
        try:
            now=self.clock()
            if type(now) not in (int,float) or not math.isfinite(now) or (self.last is not None and now<self.last):
                raise ValueError('Invalid diagnostic clock')
            if self.origin is None:self.origin=now
            self.last=now;return now-self.origin
        except Exception:
            self.available=False;return None
    @contextmanager
    def measure(self,name):
        with self.lock:
            if name not in SPAN_NAMES or name in self.spans:raise ValueError('Duplicate/unknown diagnostic span')
            self.spans[name]={'start':self._now(),'end':None}
        try:yield
        finally:
            with self.lock:self.spans[name]['end']=self._now()
    def snapshot(self):
        with self.lock:
            return {'schema':'cityverse.batch-spans/v1','clockAvailable':self.available,
                    'spans':{k:dict(v) for k,v in self.spans.items()}}
COMMISSIONING_PROFILE = 'audio-1mbps-embb-bidir10s-v2'
SHARD_PROFILE = 'round-500-bidir10s-v1'


def _profile(profile):
    if profile not in (LEGACY_PROFILE, COMMISSIONING_PROFILE, SHARD_PROFILE):
        raise PolicyBlocked('Unknown batch profile')
    return profile == COMMISSIONING_PROFILE
BATCH_ERROR_CODES = frozenset('batch.' + name for name in (
    'receiver_socket_identity_mismatch', 'client_socket_identity_mismatch', 'iperf_cookie_mismatch',
    'worker_failed', 'worker_result_invalid', 'worker_timestamp_invalid', 'receiver_timestamp_invalid',
    'native_binding_changed', 'cleanup_unverified', 'window_unverified', 'offered_load_mismatch',
    'receiver_readiness_failed', 'failure_persistence_failed', 'transport_deadline_expired',
    'transport_command_invalid'))


class BatchBlocked(PolicyBlocked):
    def __init__(self, code, message):
        if code not in BATCH_ERROR_CODES:
            raise ValueError('Unrecognized local batch failure category')
        self.code = code
        super().__init__(message)


def release_schedule(*, wall, mono_before, mono_after, child_deadline, transport_deadline, duration):
    """One common epoch inside the ORIGINAL child/transport lifetimes.

    Bracket the wall read with monotonic samples. Earliest mapping fences
    release completion two seconds before epoch; latest mapping admits the
    actual measurement plus two seconds tail before the same child deadline.
    No fallback epoch, timeout growth, or replay after partial release.
    """
    values=(wall,mono_before,mono_after,child_deadline,transport_deadline)
    if (any(type(v) not in (int,float) or not math.isfinite(v) for v in values)
            or not 0<=mono_before<=mono_after or wall<0
            or type(duration) is not int or duration not in (5,10)):
        raise BatchBlocked('batch.receiver_readiness_failed','Invalid release scheduling clocks or duration')
    epoch=math.ceil(wall)+6
    lead=epoch-wall
    if mono_after+lead+duration+2>child_deadline:
        raise BatchBlocked('batch.receiver_readiness_failed','Insufficient original child completion budget')
    deadline=min(transport_deadline,mono_before+lead-2)
    if deadline<=mono_after:
        raise BatchBlocked('batch.receiver_readiness_failed','No original release dispatch budget remains')
    return epoch,deadline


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


def _text(value, pattern, label):
    if not isinstance(value, str) or re.fullmatch(pattern, value) is None:
        raise PolicyBlocked(f"Invalid batch {label}")
    return value


def build_jobs(bindings, *, aggregate_kbps=10_000, offered_by_supi=None, profile=LEGACY_PROFILE,
               shard_index=0):
    """Compile immutable, shell-safe jobs; no resource/Pod ownership inference.

    Caller must supply exact observed resource identities, then fence them
    before every remote operation. No caller-supplied commands are accepted.
    """
    v2 = _profile(profile)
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
    if type(aggregate_kbps) is not int or not len(bindings) <= aggregate_kbps <= 10_000:
        raise PolicyBlocked("Aggregate offered load must be bounded integer kbps")
    jobs, identities, addresses = [], set(), set()
    generations = set()
    pod_uids, receiver_by_slice, interfaces, smf_refs, pfcp_ids = {}, {}, set(), set(), set()
    rate = aggregate_kbps // len(bindings)
    if offered_by_supi is not None:
        if (not isinstance(offered_by_supi, dict) or
                set(offered_by_supi) != {b.get('supi') for b in bindings} or
                any(type(v) is not int or v < 1 for v in offered_by_supi.values()) or
                sum(offered_by_supi.values()) > aggregate_kbps):
            raise PolicyBlocked('Per-UE offered load must fit the explicit aggregate budget')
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
            receiver = _text(binding['receiverPod'], rf'n6-{slice_name}-[a-z0-9]+-[a-z0-9]+', 'receiver Pod')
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
                    or binding['upf'] != 'upf-' + slice_name):
                raise PolicyBlocked('Native DNN/S-NSSAI/UPF identity mismatch')
            if type(generation) is not int or generation < 1 or not pod.startswith(f'cv-ue-g{generation}-'):
                raise PolicyBlocked("Batch generation mismatch")
            if supi in identities or ip in addresses:
                raise PolicyBlocked("Duplicate batch UE identity or address")
            for name, observed_uid in ((pod, uid), (receiver, receiver_uid)):
                if name in pod_uids and pod_uids[name] != observed_uid:
                    raise PolicyBlocked('One Pod name cannot refer to multiple UID epochs')
                pod_uids[name] = observed_uid
            if slice_name in receiver_by_slice and receiver_by_slice[slice_name] != (receiver, receiver_uid):
                raise PolicyBlocked('Each slice requires exactly one receiver identity')
            receiver_by_slice[slice_name] = (receiver, receiver_uid)
            if (pod, tun) in interfaces:
                raise PolicyBlocked('One UE TUN cannot belong to multiple batch identities')
            interfaces.add((pod, tun))
            identities.add(supi)
            addresses.add(ip)
            generations.add(generation)
            ue_rate = rate if offered_by_supi is None else offered_by_supi[supi]
            for offset, direction in enumerate(('ul', 'dl')):
                jobs.append(BatchJob(f'u{index:02d}-{direction}', supi, generation, pod, uid,
                                     receiver, receiver_uid, ip, tun, _ENDPOINTS[slice_name], _SNAT_PEERS[slice_name],
                                     direction, 5200 + shard_index * 100 + index * 2 + offset, ue_rate,
                                     session_id, pfcp_seid, sm_context_ref, binding['dnn'], binding['sst'], binding['sd'],
                                     binding['upf'], upf_epoch))
        except (KeyError, TypeError, ValueError) as exc:
            raise PolicyBlocked("Incomplete or malformed batch binding") from exc
    if len(generations) != 1:
        raise PolicyBlocked("Mixed batch generations are forbidden")
    if v2:
        ports={'u00-ul':5201,'u00-dl':5203,'u01-ul':5202,'u01-dl':5204}
        jobs=[replace(j,port=ports[j.key],duration=10) for j in jobs]
    elif profile == SHARD_PROFILE:
        jobs=[replace(j,duration=10) for j in jobs]
    return tuple(jobs)


def build_shards(bindings, *, round_id, generation, aggregate_kbps, offered_by_supi):
    """Compile exact 1..500 round bindings into bounded, port-disjoint shards."""
    _text(round_id, _UUID, 'round ID')
    if (not isinstance(bindings, (list, tuple)) or not 1 <= len(bindings) <= 500
            or type(generation) is not int or generation < 1
            or any(not isinstance(b, dict) or b.get('generation') != generation for b in bindings)
            or type(aggregate_kbps) is not int or not len(bindings) <= aggregate_kbps <= 10_000
            or not isinstance(offered_by_supi, dict)
            or set(offered_by_supi) != {b.get('supi') for b in bindings}
            or len(offered_by_supi) != len(bindings)
            or any(type(v) is not int or v < 1 for v in offered_by_supi.values())
            or sum(offered_by_supi.values()) > aggregate_kbps):
        raise PolicyBlocked('Invalid exact round batch population or budget')
    shards = []
    for index, start in enumerate(range(0, len(bindings), 50)):
        rows = bindings[start:start+50]
        rates = {b['supi']: offered_by_supi[b['supi']] for b in rows}
        shards.append(build_jobs(rows, aggregate_kbps=sum(rates.values()), offered_by_supi=rates,
                                 profile=SHARD_PROFILE, shard_index=index))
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


def validate_socket_pair(job, client, server):
    """Validate the two ends of one NAT-traversing flow, never infer its peer."""
    if not isinstance(client, dict) or not isinstance(server, dict):
        raise BatchBlocked('batch.worker_result_invalid', 'Non-object actual iperf report')
    connected = client.get('start', {}).get('connected', [])
    test = client.get('start', {}).get('test_start', {})
    peer = server.get('start', {}).get('connected', [])
    if (len(connected) != 1 or connected[0].get('local_host') != job.ue_ip
            or connected[0].get('remote_host') != job.endpoint
            or connected[0].get('remote_port') != job.port
            or test.get('protocol') != 'UDP' or test.get('reverse') != int(job.direction == 'dl')):
        raise BatchBlocked('batch.client_socket_identity_mismatch', 'Actual traffic binding or direction mismatch')
    if (len(peer) != 1 or peer[0].get('local_host') != job.endpoint
            or peer[0].get('remote_host') != job.receiver_peer or peer[0].get('local_port') != job.port):
        raise BatchBlocked('batch.receiver_socket_identity_mismatch', 'Actual receiver socket identity mismatch')
    cookie = client.get('start', {}).get('cookie')
    if (not isinstance(cookie, str) or re.fullmatch(r'[A-Za-z0-9]{36}', cookie) is None
            or server.get('start', {}).get('cookie') != cookie):
        raise BatchBlocked('batch.iperf_cookie_mismatch', 'Client and receiver do not identify the same iperf session')


def reduce_evidence(jobs, records, *, now, maximum_age=15, profile=LEGACY_PROFILE):
    """Verify every actual client+receiver record, never fill missing samples.

    Records contain worker wall-clock start/end timestamps, not host exec
    launch times. Caller additionally needs native and resource ownership
    guards before/after execution; this reducer alone is not a live gate.
    """
    if _profile(profile):
        from backend.onprem.scenarios.commissioning_traffic import reduce_baseline
        if maximum_age!=15:raise PolicyBlocked('Fixed commissioning freshness required')
        return reduce_baseline(jobs,records,now=now)
    sharded = profile == SHARD_PROFILE
    duration = 10 if sharded else 5
    if any(j.duration != duration for j in jobs):
        raise PolicyBlocked('Batch job duration does not match its profile')
    if not jobs or len(jobs) > 100 or len({j.key for j in jobs}) != len(jobs):
        raise PolicyBlocked("Invalid batch job set")
    if set(records) != {j.key for j in jobs}:
        raise PolicyBlocked("Missing or extra actual batch measurements")
    if type(now) not in (int, float) or not math.isfinite(now):
        raise PolicyBlocked("Invalid observation clock")
    samples, starts, finishes = [], [], []
    for job in jobs:
        record = records[job.key]
        if (record.get('job') != job or type(record.get('clientExit')) is not int
                or type(record.get('serverExit')) is not int
                or record['clientExit'] != 0 or record['serverExit'] != 0):
            raise BatchBlocked('batch.worker_failed', "Batch worker failed or identity changed")
        start, finish = record.get('startedAt'), record.get('finishedAt')
        if any(type(t) not in (int, float) or not math.isfinite(t) for t in (start, finish)):
            raise BatchBlocked('batch.worker_timestamp_invalid', "Missing actual worker timestamps")
        if not duration-1 <= finish-start <= duration+3 or not 0 <= now-finish < maximum_age or start > now:
            raise BatchBlocked('batch.window_unverified', "Incomplete, future or stale batch window")
        receiver_start, receiver_finish = record.get('receiverStartedAt'), record.get('receiverFinishedAt')
        if any(type(t) not in (int, float) or not math.isfinite(t) for t in (receiver_start, receiver_finish)):
            raise BatchBlocked('batch.receiver_timestamp_invalid', 'Missing actual receiver worker timestamps')
        if (not duration-1 <= receiver_finish-receiver_start <= 32
                or not 0 <= now-receiver_finish < maximum_age
                or receiver_start > start + 1 or receiver_finish < finish - 1
                or receiver_finish > finish + 3):
            raise BatchBlocked('batch.receiver_timestamp_invalid', 'Receiver window is stale or does not cover client measurement')
        client, server = record['client'], record['server']
        if not isinstance(client, dict) or not isinstance(server, dict):
            raise PolicyBlocked('Non-object actual iperf report')
        if client.get('error') or server.get('error'):
            raise PolicyBlocked("Actual iperf process reported failure")
        validate_socket_pair(job, client, server)
        received = receiver_summary(server if job.direction == 'ul' else client)
        sent = sender_summary(client if job.direction == 'ul' else server)
        if not duration-1 <= received['seconds'] <= duration+2 or not duration-1 <= sent['seconds'] <= duration+2:
            raise BatchBlocked('batch.window_unverified', "Truncated actual measurement duration")
        if not 0.8 * job.offered_kbps * 1000 <= sent['bits_per_second'] <= 1.2 * job.offered_kbps * 1000:
            raise BatchBlocked('batch.offered_load_mismatch', "Actual offered workload differs from calibration")
        starts.append(max(start, receiver_start))
        finishes.append(min(finish, receiver_finish))
        samples.append({'job': job, 'startedAt': start, 'finishedAt': min(finish, receiver_finish),
                        'effectiveStartedAt': max(start, receiver_start),
                        'effectiveFinishedAt': min(finish, receiver_finish),
                        'receiverStartedAt': receiver_start, 'receiverFinishedAt': receiver_finish,
                        'receivedMbps': received['bits_per_second'] / 1_000_000,
                        'offeredObservedMbps': sent['bits_per_second'] / 1_000_000,
                        'packets': received['packets'], 'lostPackets': received['lost_packets'],
                        'client': client, 'server': server})
    if min(finishes) - max(starts) < (8 if sharded else 4) or now - min(finishes) >= maximum_age:
        raise BatchBlocked('batch.window_unverified', "Batch windows did not overlap or remain jointly fresh")
    return tuple(samples)


def aggregate_shards(shards, evidence, *, round_id, generation, now, maximum_age=15):
    """Accept only a complete, fresh, simultaneous union of actual flow receipts.

    A receipt is {roundId, generation, shardIndex, token, jobs, records}.
    The caller must durably journal each shard before dispatch and preserve
    failed receipts separately; this function never converts partial data to a
    successful measurement.
    """
    _text(round_id, _UUID, 'round ID')
    if (type(generation) is not int or generation < 1 or not isinstance(shards, tuple)
            or not 1 <= len(shards) <= 10 or not isinstance(evidence, (list, tuple))
            or len(evidence) != len(shards)):
        raise PolicyBlocked('Incomplete round shard evidence')
    seen_tokens, samples = set(), []
    for index, expected in enumerate(shards):
        item = evidence[index]
        if (not isinstance(item, dict) or item.get('roundId') != round_id
                or item.get('generation') != generation or item.get('shardIndex') != index
                or item.get('jobs') != expected or not isinstance(item.get('records'), dict)):
            raise PolicyBlocked('Cross-round, missing or altered shard evidence')
        token = _text(item.get('token'), r'[a-f0-9]{32}', 'shard token')
        if token in seen_tokens:
            raise PolicyBlocked('Duplicate round shard token')
        seen_tokens.add(token)
        samples.extend(reduce_evidence(expected, item['records'], now=now,
                                       maximum_age=maximum_age, profile=SHARD_PROFILE))
    flows = {(sample['job'].supi, sample['job'].direction) for sample in samples}
    expected_flows = {(job.supi, job.direction) for shard in shards for job in shard}
    if (len(flows) != len(samples) or flows != expected_flows
            or len({job.port for shard in shards for job in shard}) != len(samples)):
        raise PolicyBlocked('Duplicate or missing round flow')
    start = max(sample['effectiveStartedAt'] for sample in samples)
    finish = min(sample['effectiveFinishedAt'] for sample in samples)
    if finish - start < 8 or now - finish >= maximum_age:
        raise BatchBlocked('batch.window_unverified', 'All round flows lack an eight-second common effective window')
    return {'samples': tuple(samples), 'effectiveStartedAt': start, 'effectiveFinishedAt': finish,
            'flowCount': len(samples), 'source': 'native-iperf3-receiver'}


# Fixed program, never interpolated shell source. Values arrive as strictly
# validated argv/base64 TSV, and are only passed as quoted command arguments.
# Requirement B1: bounded process groups; B2: actual timestamps/JSON; B3: no
# broad process cleanup; B4: one scheduled batch exec per participating Pod.
WORKER_SCRIPT = r'''#!/usr/bin/env bash
set -Eeuo pipefail
usage() { printf '%s\n' 'Usage: worker server|client|ready|client_ready|release|cancel TOKEN EPOCH BASE64_TSV' >&2; }
[[ $# == 4 ]] || { usage; exit 2; }
role=$1 token=$2 epoch=$3 manifest=$4
[[ $token =~ ^[a-f0-9]{32}$ && $epoch =~ ^[0-9]+$ ]] || exit 2
[[ $role == server || $role == client || $role == ready || $role == client_ready || $role == release || $role == cancel || $role == status ]] || exit 2
directory=/tmp/cityverse-batch-$token
umask 077
start_time() { awk '{print $22}' "/proc/$1/stat" 2>/dev/null; }
live_process() {
  local pid=$1 started=$2 group=${3:-} value tail
  local -a fields
  IFS= read -r value < "/proc/$pid/stat" 2>/dev/null || return 1
  tail=${value##*) }; read -ra fields <<< "$tail"
  [[ ${fields[0]} != Z && ${fields[0]} != X && ${fields[19]} == "$started" &&
     ( -z $group || ${fields[2]} == "$group" ) ]]
}
group_absent() {
  local group=$1 stat_file value tail pgid
  for stat_file in /proc/[0-9]*/stat; do
    IFS= read -r value < "$stat_file" 2>/dev/null || continue
    tail=${value##*) }
    read -r _ _ pgid _ <<< "$tail"
    # Include zombies: an absent supervisor is not descendant-absence proof.
    [[ $pgid != "$group" ]] || return 1
  done
}
retain_audit() {
  # New v2 tokens only. Legacy cleanup and old closed tokens are unchanged.
  [[ -e $directory/audit-v2 ]] || return 0
  [[ -d $directory && ! -L $directory && ! -L /tmp && ! -L $directory/audit-v2 ]] || return 4
  for command in stat readlink sha256sum sync; do command -v "$command" >/dev/null || return 4; done
  [[ $(stat -c '%u:%a' "$directory") == "$EUID:700" ]] || return 4
  if [[ -e $directory/closure.identity ]]; then
    [[ -f $directory/closure.identity && ! -L $directory/closure.identity &&
       $(stat -c '%u:%a:%h' "$directory/closure.identity") == "$EUID:400:1" ]] || return 4
    return 0
  fi
  for name in manifest owner children keys ready; do
    [[ -f $directory/$name && ! -L $directory/$name ]] || return 4
  done
  local owner started extra key pid child_start value tail group link inode boot ns
  local -a fields
  local -A groups=() sockets=() seen=()
  read -r owner started extra < "$directory/owner"
  [[ $owner =~ ^[1-9][0-9]*$ && $started =~ ^[1-9][0-9]*$ && -z $extra ]] || return 4
  local body="OWNER $owner $started" count=0
  while read -r key pid child_start extra; do
    [[ $key =~ ^u0[01]-(ul|dl)$ && $pid =~ ^[1-9][0-9]*$ && $child_start =~ ^[1-9][0-9]*$ && -z $extra && ! ${seen[$key]+yes} ]] || return 4
    seen[$key]=1; groups[$pid]=1; ((count+=1))
    body+=$'\n'"CHILD $key $pid $child_start"
  done < "$directory/children"
  (( count>=1 && count<=4 && count==$(wc -l < "$directory/keys") )) || return 4
  for path in /proc/[0-9]*/stat; do
    IFS= read -r value < "$path" 2>/dev/null || { [[ ! -e $path ]] && continue; return 4; }
    tail=${value##*) };read -ra fields <<< "$tail";group=${fields[2]}
    pid=${path#/proc/};pid=${pid%/stat}
    [[ $pid == "$owner" || ${groups[$group]+yes} ]] || continue
    for fd in /proc/"$pid"/fd/*; do
      [[ -L $fd ]] || continue
      link=$(readlink "$fd") || { [[ ! -L $fd && ! -e $fd ]] && continue; return 4; }
      if [[ $link =~ ^socket:\[([0-9]+)\]$ ]]; then sockets[${BASH_REMATCH[1]}]=1; fi
    done
  done
  IFS= read -r boot < /proc/sys/kernel/random/boot_id
  ns=$(readlink /proc/self/ns/net)
  [[ $boot =~ ^[a-f0-9-]{36}$ && $ns =~ ^net:\[[0-9]+\]$ ]] || return 4
  local temporary=$directory/closure.pending
  [[ ! -e $temporary && ! -L $temporary ]] || return 4
  ( set -o noclobber
    { printf 'AUDITv1 %s %s %s\n' "$token" "$boot" "$ns"
      printf 'MANIFEST %s\n' "$(< "$directory/manifest")"
      printf '%s\n' "$body"
      for inode in "${!sockets[@]}"; do printf 'SOCKET %s\n' "$inode"; done
    } > "$temporary"
  ) || return 4
  (( $(wc -c < "$temporary")<=8192 )) || return 4
  chmod 400 "$temporary" && sync -- "$temporary" || return 4
  ln -- "$temporary" "$directory/closure.identity" && rm -- "$temporary" && sync -- "$directory" || return 4
}
if [[ $role == status ]]; then
  # Pure read-only path: no mkdir/flock/write/signal/cleanup trap or launch.
  for command in stat readlink sha256sum awk; do command -v "$command" >/dev/null || exit 5; done
  [[ ! -L /tmp && -d $directory && ! -L $directory && -d $directory/closed && ! -L $directory/closed &&
     -f $directory/closure.identity && ! -L $directory/closure.identity &&
     $(stat -c '%u:%a' "$directory") == "$EUID:700" &&
     $(stat -c '%u:%a:%h' "$directory/closure.identity") == "$EUID:400:1" ]] || exit 4
  (( $(wc -c < "$directory/closure.identity")<=8192 )) || exit 4
  before=$(sha256sum "$directory/closure.identity");before=${before%% *}
  exec 8< "$directory/closure.identity"
  read -r schema actual_token boot ns extra <&8
  [[ $schema == AUDITv1 && $actual_token == "$token" && -z $extra &&
     $boot == "$(< /proc/sys/kernel/random/boot_id)" && $ns == "$(readlink /proc/self/ns/net)" ]] || exit 4
  read -r kind original extra <&8
  [[ $kind == MANIFEST && $original == "$manifest" && -z $extra ]] || exit 4
  declare -A expected=() found=() groups=() sockets=() flow_ports=()
  decoded=$(printf '%s' "$manifest" | base64 --decode) || exit 4
  while IFS=$'\t' read -r key endpoint port ip tun direction rate profile extra; do
    [[ $key =~ ^u0[01]-(ul|dl)$ && ! ${expected[$key]+yes} ]] || exit 4
    case $key in u00-ul) fixed=5201;; u00-dl) fixed=5203;; u01-ul) fixed=5202;; u01-dl) fixed=5204;; esac
    [[ $port == "$fixed" && $direction == "${key##*-}" && $rate == 4000 &&
       $profile == audio-1mbps-embb-bidir10s-v2 && -z $extra ]] || exit 4
    printf -v hexport '%04X' "$port"; flow_ports[$hexport]=1
    expected[$key]=1
  done <<< "$decoded"
  (( ${#expected[@]}>=1 && ${#expected[@]}<=4 )) || exit 4
  owners=0
  while read -r kind first second third extra <&8; do
    case $kind in
      OWNER) [[ $first =~ ^[1-9][0-9]*$ && $second =~ ^[1-9][0-9]*$ && -z $third && -z $extra ]] || exit 4
        ((owners+=1)); [[ ! -e /proc/$first/stat ]] || exit 4;;
      CHILD) [[ ${expected[$first]+yes} && ! ${found[$first]+yes} && $second =~ ^[1-9][0-9]*$ &&
          $third =~ ^[1-9][0-9]*$ && -z $extra && ! ${groups[$second]+yes} ]] || exit 4
        found[$first]=1;groups[$second]=1; [[ ! -e /proc/$second/stat ]] || exit 4;;
      SOCKET) [[ $first =~ ^[1-9][0-9]*$ && -z $second && -z $third && -z $extra && ! ${sockets[$first]+yes} ]] || exit 4
        sockets[$first]=1;;
      *) exit 4;;
    esac
  done
  (( owners==1 && ${#found[@]}==${#expected[@]} )) || exit 4
  for path in /proc/[0-9]*/stat; do
    IFS= read -r value < "$path" 2>/dev/null || { [[ ! -e $path ]] && continue; exit 4; }
    tail=${value##*) };read -ra fields <<< "$tail"
    [[ ${fields[2]} =~ ^[0-9]+$ && ! ${groups[${fields[2]}]+yes} ]] || exit 4
  done
  for netfile in /proc/net/tcp /proc/net/tcp6 /proc/net/udp /proc/net/udp6; do
    [[ -r $netfile ]] || exit 4
    # Full CURRENT tuple space, not a claimed inventory of historical inodes.
    # Local OR remote fixed port covers listener/control/UDP/reverse flows,
    # even after descriptor transfer outside the recorded process group.
    rows=$(cat "$netfile") || exit 4
    header=1; width=8; [[ $netfile != *6 ]] || width=32
    while read -ra fields; do
      if (( header )); then
        [[ ${fields[0]-} == sl && ${fields[1]-} == local_address &&
           ( ${fields[2]-} == rem_address || ${fields[2]-} == remote_address ) && ${fields[3]-} == st ]] || exit 4
        header=0; continue
      fi
      (( ${#fields[@]}>=10 )) || exit 4
      [[ ${fields[0]} =~ ^[0-9]+:$ && ${fields[1]} =~ ^[A-F0-9]+:[A-F0-9]{4}$ &&
         ${fields[2]} =~ ^[A-F0-9]+:[A-F0-9]{4}$ && ${fields[3]} =~ ^[A-F0-9]{2}$ &&
         ${fields[4]} =~ ^[A-F0-9]{8}:[A-F0-9]{8}$ && ${fields[5]} =~ ^[A-F0-9]{2}:[A-F0-9]+$ &&
         ${fields[6]} =~ ^[A-F0-9]{8}$ && ${fields[7]} =~ ^[0-9]+$ &&
         ${fields[8]} =~ ^[0-9]+$ && ${fields[9]} =~ ^[0-9]+$ ]] || exit 4
      if [[ $netfile == /proc/net/tcp* ]]; then
        [[ ${fields[3]} =~ ^0[1-9ABC]$ ]] || exit 4
      else
        [[ ${fields[3]} == 01 || ${fields[3]} == 07 ]] || exit 4
      fi
      local_ip=${fields[1]%:*};remote_ip=${fields[2]%:*}
      (( ${#local_ip}==width && ${#remote_ip}==width )) || exit 4
      inode=${fields[9]}; [[ ! ${sockets[$inode]+yes} ]] || exit 4
      local_port=${fields[1]##*:};remote_port=${fields[2]##*:}
      if [[ ${flow_ports[$local_port]+yes} || ${flow_ports[$remote_port]+yes} ]]; then
        # Kernel TIME_WAIT has no userspace socket inode. Never exempt UDP,
        # another state, or a TIME_WAIT row with a live inode.
        [[ $netfile == /proc/net/tcp* && ${fields[3]} == 06 && $inode == 0 ]] || exit 4
      fi
    done <<< "$rows"
    (( header==0 )) || exit 4
  done
  # Also reject a retained socket descriptor inherited outside the old group,
  # including non-IP families. An unreadable surviving fd directory is unknown.
  if (( ${#sockets[@]} )); then
    for procdir in /proc/[0-9]*; do
      [[ -d $procdir ]] || continue
      [[ -r $procdir/fd && -x $procdir/fd ]] || { [[ ! -e $procdir ]] && continue; exit 4; }
      for fd in "$procdir"/fd/*; do
        [[ -L $fd ]] || continue
        link=$(readlink "$fd") || { [[ ! -L $fd && ! -e $fd ]] && continue; exit 4; }
        if [[ $link =~ ^socket:\[([0-9]+)\]$ ]]; then
          [[ ! ${sockets[${BASH_REMATCH[1]}]+yes} ]] || exit 4
        fi
      done
    done
  fi
  after=$(sha256sum "$directory/closure.identity");after=${after%% *}
  [[ $before == "$after" && ! -L $directory/closure.identity &&
     $boot == "$(< /proc/sys/kernel/random/boot_id)" && $ns == "$(readlink /proc/self/ns/net)" &&
     $(stat -c '%u:%a:%h' "$directory/closure.identity") == "$EUID:400:1" ]] || exit 4
  printf 'ABSENTv2 %s %s\n' "$token" "$before"
  exit 0
fi
if [[ $role == ready ]]; then
  if [[ -d $directory && ! -L $directory && -f $directory/ready ]]; then printf 'READY\n'; else printf 'PENDING\n'; fi
  exit 0
fi
if [[ $role == client_ready || $role == release ]]; then
  if [[ $role == client_ready && ! -e $directory ]]; then printf 'PENDING\n'; exit 0; fi
  [[ -d $directory && ! -L $directory && ! -e $directory/closed && ! -e $directory/cancelling ]] || exit 4
  exec 9> "$directory/control.lock"
  flock -w 2 9 || exit 4
  [[ ! -e $directory/closed && ! -e $directory/cancelling ]] || exit 4
  [[ -f $directory/manifest && ! -L $directory/manifest && -d $directory/client ]] || { printf 'PENDING\n'; exit 0; }
  [[ $(< "$directory/manifest") == "$manifest" ]] || exit 4
  [[ -f $directory/ready && -f $directory/owner && -f $directory/children && -f $directory/keys ]] || { printf 'PENDING\n'; exit 0; }
  for name in ready owner children keys; do [[ ! -L $directory/$name ]] || exit 4; done
  read -r owner_pid owner_start < "$directory/owner"
  [[ $owner_pid =~ ^[0-9]+$ && $owner_start =~ ^[0-9]+$ ]] && live_process "$owner_pid" "$owner_start" || exit 4
  expected_keys=$(printf '%s' "$manifest" | base64 --decode | awk -F '\t' '{print $1}') || exit 4
  [[ $(< "$directory/keys") == "$expected_keys" ]] || exit 4
  declare -A expected=() seen=() leaders=() armed=()
  while IFS= read -r key; do
    [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && ! ${expected[$key]+present} ]] || exit 4
    expected[$key]=1
  done <<< "$expected_keys"
  (( ${#expected[@]} >= 1 && ${#expected[@]} <= 100 )) || exit 4
  while read -r key pid started extra; do
    [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && $pid =~ ^[0-9]+$ && $started =~ ^[0-9]+$ && -z $extra ]] || exit 4
    [[ ${expected[$key]+present} && ! ${seen[$key]+present} && ! ${leaders[$pid]+present} ]] || exit 4
    seen[$key]=1; leaders[$pid]=1
    live_process "$pid" "$started" "$pid" || exit 4
    [[ -f $directory/$key.armed && ! -L $directory/$key.armed ]] || exit 4
    read -r armed_pid armed_start armed_group extra < "$directory/$key.armed"
    [[ $armed_pid =~ ^[0-9]+$ && $armed_start =~ ^[0-9]+$ && $armed_group == "$pid" && -z $extra ]] || exit 4
    [[ ! ${armed[$armed_pid]+present} ]] || exit 4
    armed[$armed_pid]=1
    live_process "$armed_pid" "$armed_start" "$pid" || exit 4
  done < "$directory/children"
  (( ${#seen[@]} == ${#expected[@]} )) || exit 4
  if [[ $role == client_ready ]]; then printf 'READY\n'; exit 0; fi
  now=$(date +%s)
  (( epoch >= now + 2 && epoch <= now + 10 )) || exit 8
  # Atomic one-shot claim. A partial publication remains quarantined, not retried.
  mkdir "$directory/release-claimed" || exit 13
  [[ ! -e $directory/cancelling && ! -e $directory/closed && $(start_time "$owner_pid") == "$owner_start" ]] || exit 4
  printf '%s\n' "$epoch" > "$directory/release-claimed/epoch"
  mv "$directory/release-claimed/epoch" "$directory/release"
  printf 'RELEASED\n'
  exit 0
fi
if [[ $role == cancel ]]; then
  # Atomically reserve even an absent token: a delayed pre-crash exec must
  # never launch after recovery declared this token closed.
  if mkdir "$directory" 2>/dev/null; then
    mkdir "$directory/closed"
    exit 0
  fi
  [[ -d $directory && ! -L $directory ]] || exit 4
  [[ ! -d $directory/closed || -L $directory/closed ]] || exit 0
  exec 9> "$directory/control.lock"
  flock -w 2 9 || exit 4
  mkdir "$directory/cancelling" 2>/dev/null || true
  flock -u 9
  [[ -d $directory && ! -L $directory && -f $directory/owner ]] || exit 4
  read -r owner_pid owner_start < "$directory/owner"
  [[ $owner_pid =~ ^[0-9]+$ && $owner_start =~ ^[0-9]+$ ]] || exit 4
  if [[ -e /proc/$owner_pid/stat && $(start_time "$owner_pid") != "$owner_start" ]]; then exit 4; fi
  if [[ -e /proc/$owner_pid/stat && $(awk '{print $3}' "/proc/$owner_pid/stat") != Z ]]; then
    kill -TERM "$owner_pid"
    for ((attempt=0;attempt<30;attempt++)); do
      [[ ! -d $directory/closed || -L $directory/closed ]] || exit 0
      sleep 0.1
    done
    exit 4
  fi
  # A ready marker certifies that every child PID/start tuple was persisted.
  # A crash before this marker remains quarantined, never guessed clean.
  [[ -f $directory/ready && -f $directory/children && -f $directory/keys ]] || exit 4
  [[ $(wc -l < "$directory/children") == "$(wc -l < "$directory/keys")" ]] || exit 4
  while read -r key pid started; do
    [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && $pid =~ ^[0-9]+$ && $started =~ ^[0-9]+$ ]] || exit 4
    if [[ -e /proc/$pid/stat ]]; then
      [[ $(start_time "$pid") == "$started" ]] || exit 4
      kill -TERM -- "-$pid" 2>/dev/null || true
    fi
  done < "$directory/children"
  # Completed workers normally have no remaining process groups. A fixed
  # grace sleep then ages valid measurements without helping cleanup. Keep
  # the full TERM grace whenever ANY recorded group still exists, including
  # zombies; the unchanged final PID/start and group checks remain mandatory.
  needs_grace=0
  while read -r key pid started; do
    if ! group_absent "$pid"; then needs_grace=1; break; fi
  done < "$directory/children"
  if (( needs_grace )); then sleep 2.2; fi
  while read -r key pid started; do
    if [[ -e /proc/$pid/stat ]]; then
      [[ $(start_time "$pid") == "$started" ]] || exit 4
      [[ $(awk '{print $3}' "/proc/$pid/stat") == Z ]] || exit 4
    fi
    group_absent "$pid" || exit 4
  done < "$directory/children"
  # This atomic marker is written only after every recorded PGID is absent.
  # Keep it permanently for this Pod lifetime; never reopen a used token.
  retain_audit || exit 4
  mkdir "$directory/closed"
  while read -r key; do
    [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ ]] || exit 4
    rm -f -- "$directory/$key.json" "$directory/$key.meta" "$directory/$key.err"
  done < "$directory/keys"
  rm -f -- "$directory/ready" "$directory/owner" "$directory/children" "$directory/keys"
  exit 0
fi
for dependency in awk base64 date iperf3 setsid timeout wc sleep mv flock; do
  command -v "$dependency" >/dev/null || exit 5
done
umask 077
# Bound new work, not recovery. Never prune closed tokens: an old pending exec
# may still carry one. Cancellation must still be able to close its own token.
token_count=0
for token_directory in /tmp/cityverse-batch-*; do
  [[ -d $token_directory ]] || continue
  ((token_count+=1))
done
(( token_count < 4096 )) || exit 12
mkdir "$directory" || exit 6
printf '%s\n' "$manifest" > "$directory/manifest"
[[ $role != client ]] || mkdir "$directory/client"
declare -a keys=() pids=() starts=() endpoints=() ports=() ips=() tuns=() directions=() rates=()
printf '%s %s\n' "$$" "$(start_time "$$")" > "$directory/owner"
cleanup() {
  trap - EXIT TERM INT
  local index pid current unresolved=0
  mkdir "$directory/cancelling" 2>/dev/null || true
  for index in "${!pids[@]}"; do
    pid=${pids[$index]}
    if [[ -e /proc/$pid/stat ]]; then
      current=$(start_time "$pid") || continue
      if [[ $current != "${starts[$index]}" ]]; then unresolved=1; continue; fi
      kill -TERM -- "-$pid" 2>/dev/null || true
    fi
  done
  # timeout --kill-after owns a final bound even if the exec channel disappears.
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  # Reaping the timeout leader alone says nothing about surviving descendants.
  # Preserve exact token/children records when a group cannot be proved absent.
  sleep 0.1
  for pid in "${pids[@]}"; do group_absent "$pid" || unresolved=1; done
  (( unresolved == 0 )) || return 4
  retain_audit || return 4
  mkdir "$directory/closed"
  for index in "${keys[@]}"; do
    rm -f -- "$directory/$index.json" "$directory/$index.meta" "$directory/$index.err"
  done
  rm -f -- "$directory/ready" "$directory/owner" "$directory/children" "$directory/keys"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
durations=()
while IFS=$'\t' read -r key endpoint port ip tun direction rate profile extra; do
  [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && $endpoint =~ ^172\.22\.6[1-4]\.20$ ]] || exit 7
  [[ $port =~ ^52[0-9][0-9]$ && $ip =~ ^10\.10[1-4]\.[0-7]\.[0-9]{1,3}$ ]] || exit 7
  [[ $tun =~ ^uesimtun[0-9]+$ && $direction =~ ^(ul|dl)$ && $rate =~ ^[0-9]+$ ]] || exit 7
  (( rate >= 1 && rate <= 10000 )) || exit 7
  duration=5
  [[ -z $extra ]] || exit 7
  if [[ -n $profile ]]; then
    [[ $profile == audio-1mbps-embb-bidir10s-v2 && $rate == 4000 && $endpoint == 172.22.61.20 && $ip == 10.101.* ]] || exit 7
    case "$key:$direction:$port" in u00-ul:ul:5201|u00-dl:dl:5203|u01-ul:ul:5202|u01-dl:dl:5204) ;; *) exit 7;; esac
    duration=10
  fi
  keys+=("$key"); endpoints+=("$endpoint"); ports+=("$port"); ips+=("$ip")
  tuns+=("$tun"); directions+=("$direction"); rates+=("$rate")
  durations+=("$duration")
done < <(printf '%s' "$manifest" | base64 --decode)
(( ${#keys[@]} >= 1 && ${#keys[@]} <= 100 )) || exit 7
if [[ ${durations[0]} == 10 ]]; then printf 'v2\n' > "$directory/audit-v2"; fi
printf '%s\n' "${keys[@]}" > "$directory/keys"
: > "$directory/children"
[[ $role != client || $epoch == 0 ]] || exit 8
# Child expands these expressions in its own process, not in the parent.
# shellcheck disable=SC2016
child='set -u; directory=$1; key=$2; role=$3; shift 3
owner_live() {
  local value tail recorded_pid recorded_start extra
  local -a fields
  read -r recorded_pid recorded_start extra < "$directory/owner" || return 1
  [[ $recorded_pid == "$owner_pid" && $recorded_start == "$owner_start" && -z $extra ]] || return 1
  IFS= read -r value < "/proc/$owner_pid/stat" || return 1
  tail=${value##*) }; read -ra fields <<< "$tail"
  [[ ${fields[0]} != Z && ${fields[0]} != X && ${fields[19]} == "$owner_start" ]]
}
if [[ $role == client ]]; then
  read -r owner_pid owner_start < "$directory/owner" || exit 4
  read -r value < /proc/$$/stat; tail=${value##*) }; read -ra fields <<< "$tail"
  printf "%s %s %s\n" "$$" "${fields[19]}" "${fields[2]}" > "$directory/$key.armed"
  until [[ -f $directory/release ]]; do
    [[ ! -e $directory/cancelling && ! -e $directory/closed && $SECONDS -lt 20 ]] || exit 4
    owner_live || exit 4
    sleep 0.05
  done
  read -r epoch < "$directory/release"
  [[ $epoch =~ ^[0-9]+$ ]] || exit 8
  now=$EPOCHSECONDS
  (( epoch >= now + 2 && epoch <= now + 10 )) || exit 8
  while (( EPOCHSECONDS < epoch )); do
    [[ ! -e $directory/cancelling && ! -e $directory/closed && $SECONDS -lt 24 ]] || exit 4
    owner_live || exit 4
    sleep 0.02
  done
  (( EPOCHSECONDS <= epoch )) || exit 8
  [[ ! -e $directory/cancelling && ! -e $directory/closed ]] || exit 4
  owner_live || exit 4
fi
started=$(date +%s.%N)
# Read/check and command execution are not atomic with supervisor death.
if [[ $role == client ]]; then owner_live || exit 4; fi
"$@" > "$directory/$key.json" 2> "$directory/$key.err"; status=$?; finished=$(date +%s.%N); printf "%s %s %s\n" "$started" "$finished" "$status" > "$directory/$key.meta"'
for index in "${!keys[@]}"; do
  key=${keys[$index]}; port=${ports[$index]}; endpoint=${endpoints[$index]}
  if [[ $role == server ]]; then
    hexport=$(printf '%04X' "$port")
    if awk -v p=":$hexport" '$2 ~ p"$" && $4=="0A" {found=1} END {exit !found}' /proc/net/tcp; then exit 9; fi
    command=(iperf3 -s -1 -B "$endpoint" -p "$port" -J)
  else
    command=(iperf3 -c "$endpoint" -p "$port" -u -b "$((${rates[$index]} * 1000))" -l 1200 -t "${durations[$index]}" -B "${ips[$index]}" --bind-dev "${tuns[$index]}" -J --get-server-output)
    [[ ${directions[$index]} != dl ]] || command+=(-R)
  fi
  setsid timeout --signal=TERM --kill-after=2 30 bash -c "$child" batch-child "$directory" "$key" "$role" "${command[@]}" &
  pid=$!; pids+=("$pid"); starts+=("$(start_time "$pid")")
  printf '%s %s %s\n' "$key" "$pid" "${starts[-1]}" >> "$directory/children"
done
if [[ $role == server ]]; then
  for ((attempt=0;attempt<50;attempt++)); do
    ready=1
    for port in "${ports[@]}"; do
      hexport=$(printf '%04X' "$port")
      awk -v p=":$hexport" '$2 ~ p"$" && $4=="0A" {found=1} END {exit !found}' /proc/net/tcp || ready=0
    done
    (( ready == 0 )) || break
    sleep 0.1
  done
  (( ready == 1 )) || exit 10
  printf 'ready\n' > "$directory/ready"
else
  for ((attempt=0;attempt<80;attempt++)); do
    ready=1
    for key in "${keys[@]}"; do [[ -f $directory/$key.armed ]] || ready=0; done
    (( ready == 0 )) || break
    sleep 0.05
  done
  (( ready == 1 )) || exit 10
  printf 'ready\n' > "$directory/ready"
fi
for pid in "${pids[@]}"; do wait "$pid" || true; done
for key in "${keys[@]}"; do
  [[ -f $directory/$key.meta && -f $directory/$key.json ]] || exit 11
  (( $(wc -c < "$directory/$key.json") <= 1048576 )) || exit 11
  read -r started finished status < "$directory/$key.meta"
  printf 'BATCHv1\t%s\t%s\t%s\t%s\t' "$key" "$started" "$finished" "$status"
  base64 -w0 "$directory/$key.json"
  printf '\n'
done
'''


_LEGACY_TUN_CHECK = '^uesimtun[0-9]+$'
_PINNED_PORT_GUARD = r'[[ $port =~ ^52[0-9][0-9]$ && $ip =~ ^10\.10[1-4]\.[0-7]\.[0-9]{1,3}$ ]] || exit 7'
_SHARD_PORT_GUARD = r'[[ $port =~ ^(5[2-9]|6[01])[0-9][0-9]$ && $ip =~ ^10\.10[1-4]\.[0-7]\.[0-9]{1,3}$ ]] || exit 7'
_PINNED_PROFILE_GUARD = '''  duration=5
  [[ -z $extra ]] || exit 7
  if [[ -n $profile ]]; then
    [[ $profile == audio-1mbps-embb-bidir10s-v2 && $rate == 4000 && $endpoint == 172.22.61.20 && $ip == 10.101.* ]] || exit 7
    case "$key:$direction:$port" in u00-ul:ul:5201|u00-dl:dl:5203|u01-ul:ul:5202|u01-dl:dl:5204) ;; *) exit 7;; esac
    duration=10
  fi'''
_SHARD_PROFILE_GUARD = '''  [[ $profile == round-500-bidir10s-v1 && -z $extra ]] || exit 7
  duration=10'''


def _fixed_worker_variant(*replacements):
    """Derive reviewed fixed scripts without changing the pinned legacy bytes."""
    script = WORKER_SCRIPT
    for old, new in replacements:
        if script.count(old) != 1:
            raise RuntimeError('Pinned worker source for fixed profile changed')
        script = script.replace(old, new)
    return script


FREE_RAN_WORKER_SCRIPT = _fixed_worker_variant((_LEGACY_TUN_CHECK, '^ueTun[0-9]+$'))
SHARD_WORKER_SCRIPT = _fixed_worker_variant((_PINNED_PORT_GUARD, _SHARD_PORT_GUARD),
                                            (_PINNED_PROFILE_GUARD, _SHARD_PROFILE_GUARD))
FREE_RAN_SHARD_WORKER_SCRIPT = _fixed_worker_variant((_PINNED_PORT_GUARD, _SHARD_PORT_GUARD),
    (_PINNED_PROFILE_GUARD, _SHARD_PROFILE_GUARD), (_LEGACY_TUN_CHECK, '^ueTun[0-9]+$'))


def worker_command(role, token, jobs=(), *, epoch=0, profile=LEGACY_PROFILE):
    """Only fixed shell code plus validated argv; never eval/interpolate inputs."""
    v2=_profile(profile)
    if v2:
        from backend.onprem.scenarios.commissioning_traffic import validate_jobs
        validate_jobs(jobs,partial=True)
    elif any(j.duration != (10 if profile == SHARD_PROFILE else 5) for j in jobs):
        raise PolicyBlocked('Worker duration does not match profile')
    _text(token, r'[a-f0-9]{32}', 'worker token')
    if role not in ('server', 'client', 'ready', 'client_ready', 'release', 'cancel', 'status') or type(epoch) is not int or epoch < 0:
        raise PolicyBlocked('Invalid worker mode or schedule')
    if role=='status' and (not v2 or not jobs or epoch!=0):
        raise PolicyBlocked('Readonly status requires exact v2 manifest')
    if role in ('server', 'client', 'client_ready', 'release') and (not jobs or len(jobs) > 100):
        raise PolicyBlocked('Empty or oversized worker group')
    families = {('free-ran-ue' if re.fullmatch(r'ueTun[0-9]+', j.tun) else 'ueransim') for j in jobs}
    if len(families) > 1:
        raise PolicyBlocked('Mixed RAN TUN families cannot share a worker group')
    script = ((FREE_RAN_SHARD_WORKER_SCRIPT if families == {'free-ran-ue'} else SHARD_WORKER_SCRIPT)
              if profile == SHARD_PROFILE else
              (FREE_RAN_WORKER_SCRIPT if families == {'free-ran-ue'} else WORKER_SCRIPT))
    suffix='\t'+profile if profile != LEGACY_PROFILE else ''
    manifest = ''.join(f'{j.key}\t{j.endpoint}\t{j.port}\t{j.ue_ip}\t{j.tun}\t{j.direction}\t{j.offered_kbps}{suffix}\n'
                       for j in jobs)
    return ['bash', '-c', script, 'cityverse-batch', role, token, str(epoch),
            base64.b64encode(manifest.encode()).decode()]


def parse_worker_output(output, expected_keys):
    records = {}
    for line in output.splitlines():
        fields = line.split('\t')
        if len(fields) != 6 or fields[0] != 'BATCHv1' or fields[1] not in expected_keys or fields[1] in records:
            raise PolicyBlocked('Malformed, foreign or duplicate worker output')
        try:
            raw = base64.b64decode(fields[5], validate=True)
            if len(raw) > 1_048_576:
                raise ValueError('Oversized worker record')
            records[fields[1]] = {'startedAt': float(fields[2]), 'finishedAt': float(fields[3]),
                                  'exit': int(fields[4]), 'report': json.loads(raw)}
        except (ValueError, TypeError) as exc:
            raise PolicyBlocked('Invalid actual worker record') from exc
    if set(records) != set(expected_keys):
        raise PolicyBlocked('Incomplete worker result set')
    return records


class BatchTraffic:
    """Execution coordinator with mandatory external ownership/native fences.

    `execute(pod, uid, argv, timeout)` MUST UID-fence the exact pinned traffic
    container before and after remote execution. `fence()` is called on every
    operation (including cleanup); `native_guard(jobs)` compares ALL immutable
    identities, including distinct NAS session ID/PFCP SEID, full SMF context ref, DNN/S-NSSAI and
    UPF observer epoch, against fresh trusted native snapshots. Same-IP/TUN
    reconnects must fail. No default unfenced transport or opt-in exists.
    """
    def __init__(self, *, execute, fence, native_guard, failure_reporter=None, diagnostic_reporter=None, clock=time.time, sleep=time.sleep,
                 monotonic=time.monotonic, cancelled=lambda: False, cleanup_observer=None, operation_observer=None):
        if not all(callable(v) for v in (execute, fence, native_guard, clock, sleep, monotonic, cancelled)):
            raise PolicyBlocked('Explicit batch ownership guards are mandatory')
        self.execute, self.fence, self.native_guard = execute, fence, native_guard
        self.failure_reporter = failure_reporter
        self.diagnostic_reporter = diagnostic_reporter
        self.clock, self.sleep = clock, sleep
        self.monotonic, self.cancelled = monotonic, cancelled
        if cleanup_observer is not None and not callable(cleanup_observer):
            raise PolicyBlocked('Invalid cleanup lifecycle observer')
        self.cleanup_observer = cleanup_observer
        if operation_observer is not None and not callable(operation_observer):
            raise PolicyBlocked('Invalid operation lifecycle observer')
        self.operation_observer = operation_observer
        self._operation_used = False

    def _cancel_all(self, identities, token, *, profile=LEGACY_PROFILE):
        """Bounded parallel exact-owner cancellation; drain every submitted call."""
        def cancel(identity):
            if self.fence() is not True:
                raise PolicyBlocked('Recovery ownership fence rejected operation')
            self.execute(*identity, worker_command('cancel', token, profile=profile), 38)
        errors = []
        # Four slice UE workers plus four N6 workers can finish in one wave.
        # Keep a fixed cap even when recovery receives a larger identity set.
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [(identity, pool.submit(cancel, identity)) for identity in sorted(set(identities))]
            for identity, future in futures:
                try:
                    future.result()
                except Exception:
                    errors.append(identity)
        return errors

    @staticmethod
    def _worker_output(future, identity, role, keys, deadline):
        """Preserve bounded wait/parse diagnostics without recording output/secrets."""
        started = time.monotonic()
        budget = max(0, deadline - started)
        substage = 'wait'
        try:
            output = future.result(timeout=budget)
            substage = 'parse'
            return parse_worker_output(output, keys)
        except Exception as exc:
            # Do not replace the original error or its transport diagnostic.
            category = ('timeout' if isinstance(exc, TimeoutError) else
                        'blocked' if isinstance(exc, PolicyBlocked) else
                        'invalid_value' if isinstance(exc, ValueError) else 'other')
            exc.worker_diagnostic = {
                'kind': 'worker_result', 'role': role, 'pod': identity[0],
                'podUid': identity[1], 'jobKeys': sorted(keys),
                'substage': substage, 'errorCategory': category,
                'elapsedSeconds': max(0, time.monotonic() - started),
                'budgetSeconds': budget,
            }
            raise

    def _catch_up(self, records):
        """Wait at most one monotonic second; never rewrite remote evidence.

        Native nodes may be slightly ahead of the observer. This is not an
        acceptance tolerance: reduction still requires zero future timestamps.
        """
        values=[row.get(k) for row in records.values() for k in ('finishedAt','receiverFinishedAt')]
        now=self.clock()
        if not values or any(type(v) not in (int,float) or not math.isfinite(v) or v < 0 for v in [now,*values]):
            raise BatchBlocked('batch.worker_timestamp_invalid','Invalid clock catch-up timestamp')
        latest=max(values)
        if latest-now > 1:
            raise BatchBlocked('batch.window_unverified','Future worker evidence exceeds bounded clock catch-up')
        deadline=self.monotonic()+1
        while now < latest:
            remaining=deadline-self.monotonic()
            if remaining <= 0 or self.cancelled() or self.fence() is not True:
                raise BatchBlocked('batch.window_unverified','Clock catch-up expired or ownership changed')
            self.sleep(min(.02,remaining,latest-now))
            now=self.clock()
            if not math.isfinite(now) or now < 0 or self.monotonic() > deadline:
                raise BatchBlocked('batch.window_unverified','Clock catch-up clock or deadline invalid')

    def recover(self, bindings, *, token, profile=LEGACY_PROFILE):
        """Cancel a caller-journaled token after restart; never create workers.

        Requires the same external ownership and Pod-UID fenced transport.
        A pre-ready orphan without complete child identities fails closed.
        """
        jobs = build_jobs(bindings)
        _text(token, r'[a-f0-9]{32}', 'durable recovery token')
        identities = {(j.ue_pod, j.ue_uid) for j in jobs} | {(j.receiver_pod, j.receiver_uid) for j in jobs}
        if self._cancel_all(identities, token, profile=profile):
            raise BatchBlocked('batch.cleanup_unverified', 'Batch cleanup remains unverified')
        return {'token': token, 'cleanupVerified': True}

    def _wait_ready(self, groups, workers, run, role, deadline):
        """Parallel control probes; one unchanged absolute preparation budget.

        A separate fixed-size pool avoids starvation behind long worker futures.
        Drain in-flight probes before cleanup; a late READY is never accepted.
        The supplied run/execute retains each Pod's ownership and UID fences.
        """
        pending = set(groups)
        abort = Event()
        def probe(identity):
            if abort.is_set() or self.cancelled() or time.monotonic() >= deadline:
                raise BatchBlocked('batch.receiver_readiness_failed', 'Readiness cancelled or expired')
            group = groups[identity] if role == 'client_ready' else ()
            try:
                return run(identity, role, group, deadline=deadline).strip()
            except Exception:
                abort.set()  # Stop queued probes even before the owner drains futures.
                raise
        with ThreadPoolExecutor(max_workers=4) as pool:
            try:
                while pending and time.monotonic() < deadline:
                    futures = {identity: pool.submit(probe, identity) for identity in sorted(pending)}
                    for identity, future in futures.items():
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise BatchBlocked('batch.receiver_readiness_failed', 'Readiness deadline exceeded')
                        try:
                            state = future.result(timeout=remaining)
                        except TimeoutError as exc:
                            raise BatchBlocked('batch.receiver_readiness_failed', 'Readiness deadline exceeded') from exc
                        if self.cancelled() or time.monotonic() >= deadline:
                            raise BatchBlocked('batch.receiver_readiness_failed', 'Readiness cancelled or expired')
                        if state == 'READY':
                            pending.remove(identity)
                        elif state != 'PENDING' or workers[identity].done():
                            raise BatchBlocked('batch.receiver_readiness_failed', 'Worker failed before readiness')
                    if pending:
                        self.sleep(min(0.1, max(0, deadline-time.monotonic())))
                if pending:
                    raise BatchBlocked('batch.receiver_readiness_failed', 'Readiness deadline exceeded')
            finally:
                abort.set()

    def sample(self, bindings, *, token, reserve, aggregate_kbps=10_000, offered_by_supi=None,
               profile=LEGACY_PROFILE, shard_index=0):
        if self.operation_observer is not None:
            if self._operation_used:
                raise PolicyBlocked('Observed batch operation cannot be replayed')
            self._operation_used = True
        jobs = build_jobs(bindings, aggregate_kbps=aggregate_kbps, offered_by_supi=offered_by_supi,
                          profile=profile, shard_index=shard_index)
        extra_duration=5 if profile in (COMMISSIONING_PROFILE, SHARD_PROFILE) else 0
        if extra_duration and not all(callable(value) for value in (self.diagnostic_reporter,self.failure_reporter)):
            raise PolicyBlocked('Commissioning requires explicit durable receipt and failure reporters')
        _text(token, r'[a-f0-9]{32}', 'durable worker token')
        if not callable(reserve) or reserve(token, jobs) is not True:
            raise PolicyBlocked('Exact batch token/job intent must be durably reserved before execution')
        servers, clients = {}, {}
        for job in jobs:
            servers.setdefault((job.receiver_pod, job.receiver_uid), []).append(job)
            clients.setdefault((job.ue_pod, job.ue_uid), []).append(job)
        records, cleanup_errors = {}, []
        spans = _BatchSpans(self.monotonic)
        phase = 'native_preflight'
        def checkpoint():
            # Unvalidated diagnostics, NOT effect evidence. Original worker
            # times/JSON survive finally even when freshness reduction rejects.
            now = self.clock()
            diagnostics = {'observerNow': now if math.isfinite(now) else None}
            diagnostics['phaseSpans'] = spans.snapshot()
            for name in ('startedAt', 'finishedAt', 'receiverStartedAt', 'receiverFinishedAt'):
                values = [r[name] for r in records.values() if type(r.get(name)) in (int, float) and math.isfinite(r[name])]
                diagnostics[name + 'Min'] = min(values) if values else None
                diagnostics[name + 'Max'] = max(values) if values else None
            if self.diagnostic_reporter is not None and self.diagnostic_reporter(token, phase, records, diagnostics) is not True:
                raise BatchBlocked('batch.failure_persistence_failed', 'Batch diagnostic receipt could not be persisted')
        def report_failure(exc):
            try:
                checkpoint()
            except Exception:
                # Keep the causal failure; persistence failure is additional
                # fail-closed diagnostic state, never a reason to skip cleanup.
                exc.diagnostic_persistence_failed = True
            code = getattr(exc, 'code', 'batch.worker_failed')
            if code not in BATCH_ERROR_CODES:
                code = 'batch.worker_failed'
            exits = [{k: row[k] for k in ('clientExit', 'serverExit')
                      if type(row.get(k)) is int} | {'key': key} for key, row in records.items()]
            diagnostic = getattr(exc, 'transport_diagnostic', None)
            if isinstance(diagnostic, dict):
                exits.append(diagnostic)
            worker_diagnostic = getattr(exc, 'worker_diagnostic', None)
            if isinstance(worker_diagnostic, dict):
                exits.append(worker_diagnostic)
            try:
                if self.failure_reporter is not None and self.failure_reporter(token, phase, code, exits) is not True:
                    exc.diagnostic_persistence_failed = True
            except Exception:
                exc.diagnostic_persistence_failed = True
        def operation(event, code=None):
            if self.operation_observer is not None and self.operation_observer(
                    event, token, jobs, self.clock(), self.monotonic(), code) is not True:
                raise BatchBlocked('batch.failure_persistence_failed', 'Operation lifecycle unavailable')

        # Only this synchronous branch can certify that no executor or execute
        # call ever existed. A missing/failed start is NOT inferred from empty
        # raw records. The observer must durably finish before any work path.
        operation('started')
        try:
            if self.fence() is not True or self.native_guard(jobs) is not True:
                exc = BatchBlocked('batch.native_binding_changed', 'Fresh complete native binding required')
                if self.operation_observer is None:
                    report_failure(exc)  # Preserve legacy diagnostics exactly.
                raise exc
        except BaseException as exc:
            if self.operation_observer is not None:
                code = getattr(exc, 'code', 'batch.worker_failed')
                if type(code) is not str or code not in BATCH_ERROR_CODES:
                    code = 'batch.worker_failed'
                try:
                    operation('ended_no_dispatch', code)
                except BaseException:
                    try: exc.diagnostic_persistence_failed = True
                    except BaseException: pass
            raise  # Never substitute a persistence failure for this exception.

        transport_deadline = time.monotonic() + 38
        # Earliest server child retains its original 30-second lifetime.
        # Admission below derives release slack from a common epoch, actual
        # 5/10-second duration and two-second tail, without extending this cap.
        child_deadline = time.monotonic() + 30
        def run(identity, role, group=(), epoch=0, deadline=None):
            if self.fence() is not True:
                raise PolicyBlocked('Batch ownership fence rejected operation')
            remaining = min(transport_deadline, deadline if deadline is not None else transport_deadline) - time.monotonic()
            if remaining <= 0:
                raise BatchBlocked('batch.receiver_readiness_failed', 'Batch stage deadline expired')
            return self.execute(*identity, worker_command(role, token, group, epoch=epoch,profile=profile), min(38, remaining))

        operation('dispatch_possible')
        executor = ThreadPoolExecutor(max_workers=len(servers)+len(clients))
        cleanup_pool = cleanup_future = None
        cleanup_done = False
        causal_error = None

        def cleanup():
            # Exactly this token; both sweeps and the real worker join remain
            # one indivisible lifecycle, even if an observer fails.
            def observe_cleanup(event):
                if self.cleanup_observer is not None:
                    try:
                        self.cleanup_observer(event, self.clock())
                    except Exception:
                        cleanup_errors.append('cleanup_observer_failed')
            observe_cleanup('sweep1_begin')
            try:
                with spans.measure('cancel_sweep1'):
                    cleanup_errors.extend(self._cancel_all(set(servers) | set(clients), token, profile=profile))
            except Exception:
                cleanup_errors.append('sweep1_failed')
            observe_cleanup('sweep1_end')
            try:
                with spans.measure('worker_join'):
                    executor.shutdown(wait=True, cancel_futures=True)
                observe_cleanup('workers_joined')
            except Exception:
                cleanup_errors.append('workers_join_failed')
            observe_cleanup('sweep2_begin')
            try:
                with spans.measure('cancel_sweep2'):
                    cleanup_errors.extend(self._cancel_all(set(servers) | set(clients), token, profile=profile))
            except Exception:
                cleanup_errors.append('sweep2_failed')
            observe_cleanup('sweep2_end')

        def timed_cleanup():
            with spans.measure('cleanup'):
                cleanup()

        def finish_cleanup():
            nonlocal cleanup_done
            if cleanup_done:
                return
            try:
                if cleanup_future is None:
                    timed_cleanup()
                else:
                    try:
                        cleanup_future.result()
                    except Exception:
                        cleanup_errors.append('cleanup_future_failed')
            finally:
                if cleanup_pool is not None:
                    try:
                        cleanup_pool.shutdown(wait=True, cancel_futures=True)
                    except Exception:
                        cleanup_errors.append('cleanup_pool_join_failed')
                cleanup_done = True

        try:
            phase = 'receiver_prepare'
            server_futures = {identity: executor.submit(run, identity, 'server', group)
                              for identity, group in servers.items()}
            # Poll only owned readiness files, never connect to one-shot listeners.
            deadline = min(time.monotonic() + 8, child_deadline - 15-extra_duration)
            self._wait_ready(servers, server_futures, run, 'ready', deadline)
            phase = 'client_measurement'
            client_futures = {identity: executor.submit(run, identity, 'client', group)
                              for identity, group in clients.items()}
            # Readiness is exact-token + manifest + live PID/start identities;
            # children do not start measurement until the separate release.
            preparation_deadline = min(time.monotonic() + 8, child_deadline - 15-extra_duration)
            self._wait_ready(clients, client_futures, run, 'client_ready', preparation_deadline)
            mono_before = time.monotonic()
            scheduled_at = self.clock()
            mono_after = time.monotonic()
            epoch, release_deadline = release_schedule(wall=scheduled_at,
                mono_before=mono_before, mono_after=mono_after,
                child_deadline=child_deadline, transport_deadline=transport_deadline,
                duration=5+extra_duration)
            # Separate control executor: worker futures occupy their slots.
            with ThreadPoolExecutor(max_workers=len(clients)) as release_pool:
                released = list(release_pool.map(
                    lambda identity: run(identity, 'release', clients[identity], epoch, release_deadline).strip(), clients))
            if any(value != 'RELEASED' for value in released):
                raise BatchBlocked('batch.receiver_readiness_failed', 'Client release was not confirmed')
            for identity, future in client_futures.items():
                group = clients[identity]
                actual = self._worker_output(future, identity, 'client', {j.key for j in group}, transport_deadline)
                for job in group:
                    item = actual[job.key]
                    records[job.key] = dict(job=job, client=item['report'], clientExit=item['exit'],
                                            startedAt=item['startedAt'], finishedAt=item['finishedAt'])
            for identity, future in server_futures.items():
                actual = self._worker_output(future, identity, 'server', {j.key for j in servers[identity]}, transport_deadline)
                for key, item in actual.items():
                    records[key].update(server=item['report'], serverExit=item['exit'],
                                        receiverStartedAt=item['startedAt'], receiverFinishedAt=item['finishedAt'])
            phase = 'native_postflight'
            with spans.measure('immutable_checkpoint'):
                checkpoint()
            self._catch_up(records)
            if profile == LEGACY_PROFILE:
                # Every paired output is already collected and durably offered
                # to the diagnostic reporter. Exact traffic-file cancellation
                # cannot alter the independently observed UE/PDU identity.
                # V2 stays sequential: its observer changes journal budgets.
                cleanup_pool = ThreadPoolExecutor(max_workers=1)
                cleanup_future = cleanup_pool.submit(timed_cleanup)
            with spans.measure('native_postflight'):
                if self.fence() is not True or self.native_guard(jobs) is not True:
                    raise BatchBlocked('batch.native_binding_changed', 'Native binding changed during actual batch traffic')
            if cleanup_future is not None:
                finish_cleanup()
            if not cleanup_errors:
                phase = 'evidence_reduce'
                checkpoint()
                with spans.measure('initial_reduce'):
                    samples = reduce_evidence(jobs, records, now=self.clock(),profile=profile)
        except Exception as exc:
            # Paired raw evidence is immutable before parallel cancellation;
            # earlier failures still record diagnostics before fallback cleanup.
            causal_error = exc
            report_failure(exc)
            raise
        finally:
            finish_cleanup()
            if causal_error is not None and cleanup_errors:
                # Preserve the original native/worker error AND closure doubt.
                causal_error.cleanup_errors = tuple(cleanup_errors)
        if cleanup_errors:
            phase = 'cleanup'
            exc = BatchBlocked('batch.cleanup_unverified', 'Batch cleanup remains unverified')
            report_failure(exc)
            raise exc
        try:
            phase = 'final_freshness'
            checkpoint()
            samples = reduce_evidence(jobs, records, now=self.clock(),profile=profile)
        except Exception as exc:
            report_failure(exc)
            raise
        return {'samples': samples, 'rawRecords': records, 'token': token,
                'observedAt': min(s['finishedAt'] for s in samples), 'cleanupVerified': True}
