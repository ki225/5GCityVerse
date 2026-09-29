"""Offline batch planning and evidence reduction for real pinned-sidecar traffic.

This module does not enable the scenario gate or claim a 50-UE capability.
Each UE needs two real overlapping five-second UDP measurements. Aggregate
offered load is a calibrated lab workload, not a radio/SLA capacity claim.
"""
from dataclasses import dataclass
import base64
from concurrent.futures import ThreadPoolExecutor
import ipaddress
import json
import math
import re
import time

from backend.onprem_policy import PolicyBlocked
from backend.onprem_policy_traffic import receiver_summary, sender_summary


_POOLS = {name: ipaddress.ip_network(f"10.{101+i}.0.0/21")
          for i, name in enumerate(("embb", "urllc", "mmtc", "v2x"))}
_ENDPOINTS = {name: f"172.22.{61+i}.20" for i, name in enumerate(_POOLS)}
# Fixed kubeadm runtime N6 addresses: renderer configures MASQUERADE from each
# UE pool via its n6 interface. Independently verified deployed Pod annotations
# and commands; never learn an accepted peer from the iperf report itself.
_SNAT_PEERS = {name: f"172.22.{61+i}.10" for i, name in enumerate(_POOLS)}
_NSSAI = {'embb': (1, '000001'), 'urllc': (2, '000002'), 'mmtc': (3, '000004'), 'v2x': (4, '000005')}
_UUID = r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'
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


def build_jobs(bindings, *, aggregate_kbps=10_000, offered_by_supi=None):
    """Compile immutable, shell-safe jobs; no resource/Pod ownership inference.

    Caller must supply exact observed resource identities, then fence them
    before every remote operation. No caller-supplied commands are accepted.
    """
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
            tun = _text(binding['tun'], r'uesimtun[0-9]+', 'TUN')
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
                                     direction, 5200 + index * 2 + offset, ue_rate,
                                     session_id, pfcp_seid, sm_context_ref, binding['dnn'], binding['sst'], binding['sd'],
                                     binding['upf'], upf_epoch))
        except (KeyError, TypeError, ValueError) as exc:
            raise PolicyBlocked("Incomplete or malformed batch binding") from exc
    if len(generations) != 1:
        raise PolicyBlocked("Mixed batch generations are forbidden")
    return tuple(jobs)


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


def reduce_evidence(jobs, records, *, now, maximum_age=15):
    """Verify every actual client+receiver record, never fill missing samples.

    Records contain worker wall-clock start/end timestamps, not host exec
    launch times. Caller additionally needs native and resource ownership
    guards before/after execution; this reducer alone is not a live gate.
    """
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
        if not 4 <= finish-start <= 8 or not 0 <= now-finish < maximum_age or start > now:
            raise BatchBlocked('batch.window_unverified', "Incomplete, future or stale batch window")
        receiver_start, receiver_finish = record.get('receiverStartedAt'), record.get('receiverFinishedAt')
        if any(type(t) not in (int, float) or not math.isfinite(t) for t in (receiver_start, receiver_finish)):
            raise BatchBlocked('batch.receiver_timestamp_invalid', 'Missing actual receiver worker timestamps')
        if (not 4 <= receiver_finish-receiver_start <= 32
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
        if not 4 <= received['seconds'] <= 7 or not 4 <= sent['seconds'] <= 7:
            raise BatchBlocked('batch.window_unverified', "Truncated actual measurement duration")
        if not 0.8 * job.offered_kbps * 1000 <= sent['bits_per_second'] <= 1.2 * job.offered_kbps * 1000:
            raise BatchBlocked('batch.offered_load_mismatch', "Actual offered workload differs from calibration")
        starts.append(start)
        finishes.append(min(finish, receiver_finish))
        samples.append({'job': job, 'startedAt': start, 'finishedAt': min(finish, receiver_finish),
                        'receiverStartedAt': receiver_start, 'receiverFinishedAt': receiver_finish,
                        'receivedMbps': received['bits_per_second'] / 1_000_000,
                        'offeredObservedMbps': sent['bits_per_second'] / 1_000_000,
                        'packets': received['packets'], 'lostPackets': received['lost_packets'],
                        'client': client, 'server': server})
    if min(finishes) - max(starts) < 4 or now - min(finishes) >= maximum_age:
        raise BatchBlocked('batch.window_unverified', "Batch windows did not overlap or remain jointly fresh")
    return tuple(samples)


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
[[ $role == server || $role == client || $role == ready || $role == client_ready || $role == release || $role == cancel ]] || exit 2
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
  sleep 2.2
  while read -r key pid started; do
    if [[ -e /proc/$pid/stat ]]; then
      [[ $(start_time "$pid") == "$started" ]] || exit 4
      [[ $(awk '{print $3}' "/proc/$pid/stat") == Z ]] || exit 4
    fi
    group_absent "$pid" || exit 4
  done < "$directory/children"
  # This atomic marker is written only after every recorded PGID is absent.
  # Keep it permanently for this Pod lifetime; never reopen a used token.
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
  mkdir "$directory/closed"
  for index in "${keys[@]}"; do
    rm -f -- "$directory/$index.json" "$directory/$index.meta" "$directory/$index.err"
  done
  rm -f -- "$directory/ready" "$directory/owner" "$directory/children" "$directory/keys"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
while IFS=$'\t' read -r key endpoint port ip tun direction rate; do
  [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && $endpoint =~ ^172\.22\.6[1-4]\.20$ ]] || exit 7
  [[ $port =~ ^52[0-9][0-9]$ && $ip =~ ^10\.10[1-4]\.[0-7]\.[0-9]{1,3}$ ]] || exit 7
  [[ $tun =~ ^uesimtun[0-9]+$ && $direction =~ ^(ul|dl)$ && $rate =~ ^[0-9]+$ ]] || exit 7
  (( rate >= 1 && rate <= 10000 )) || exit 7
  keys+=("$key"); endpoints+=("$endpoint"); ports+=("$port"); ips+=("$ip")
  tuns+=("$tun"); directions+=("$direction"); rates+=("$rate")
done < <(printf '%s' "$manifest" | base64 --decode)
(( ${#keys[@]} >= 1 && ${#keys[@]} <= 100 )) || exit 7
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
    command=(iperf3 -c "$endpoint" -p "$port" -u -b "$((${rates[$index]} * 1000))" -l 1200 -t 5 -B "${ips[$index]}" --bind-dev "${tuns[$index]}" -J --get-server-output)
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


def worker_command(role, token, jobs=(), *, epoch=0):
    """Only fixed shell code plus validated argv; never eval/interpolate inputs."""
    _text(token, r'[a-f0-9]{32}', 'worker token')
    if role not in ('server', 'client', 'ready', 'client_ready', 'release', 'cancel') or type(epoch) is not int or epoch < 0:
        raise PolicyBlocked('Invalid worker mode or schedule')
    if role in ('server', 'client', 'client_ready', 'release') and (not jobs or len(jobs) > 100):
        raise PolicyBlocked('Empty or oversized worker group')
    manifest = ''.join(f'{j.key}\t{j.endpoint}\t{j.port}\t{j.ue_ip}\t{j.tun}\t{j.direction}\t{j.offered_kbps}\n'
                       for j in jobs)
    return ['bash', '-c', WORKER_SCRIPT, 'cityverse-batch', role, token, str(epoch),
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
                 monotonic=time.monotonic, cancelled=lambda: False):
        if not all(callable(v) for v in (execute, fence, native_guard, clock, sleep, monotonic, cancelled)):
            raise PolicyBlocked('Explicit batch ownership guards are mandatory')
        self.execute, self.fence, self.native_guard = execute, fence, native_guard
        self.failure_reporter = failure_reporter
        self.diagnostic_reporter = diagnostic_reporter
        self.clock, self.sleep = clock, sleep
        self.monotonic, self.cancelled = monotonic, cancelled

    def _cancel_all(self, identities, token):
        """Bounded parallel exact-owner cancellation; drain every submitted call."""
        def cancel(identity):
            if self.fence() is not True:
                raise PolicyBlocked('Recovery ownership fence rejected operation')
            self.execute(*identity, worker_command('cancel', token), 38)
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

    def recover(self, bindings, *, token):
        """Cancel a caller-journaled token after restart; never create workers.

        Requires the same external ownership and Pod-UID fenced transport.
        A pre-ready orphan without complete child identities fails closed.
        """
        jobs = build_jobs(bindings)
        _text(token, r'[a-f0-9]{32}', 'durable recovery token')
        identities = {(j.ue_pod, j.ue_uid) for j in jobs} | {(j.receiver_pod, j.receiver_uid) for j in jobs}
        if self._cancel_all(identities, token):
            raise BatchBlocked('batch.cleanup_unverified', 'Batch cleanup remains unverified')
        return {'token': token, 'cleanupVerified': True}

    def sample(self, bindings, *, token, reserve, aggregate_kbps=10_000, offered_by_supi=None):
        jobs = build_jobs(bindings, aggregate_kbps=aggregate_kbps, offered_by_supi=offered_by_supi)
        _text(token, r'[a-f0-9]{32}', 'durable worker token')
        if not callable(reserve) or reserve(token, jobs) is not True:
            raise PolicyBlocked('Exact batch token/job intent must be durably reserved before execution')
        servers, clients = {}, {}
        for job in jobs:
            servers.setdefault((job.receiver_pod, job.receiver_uid), []).append(job)
            clients.setdefault((job.ue_pod, job.ue_uid), []).append(job)
        records, cleanup_errors = {}, []
        phase = 'native_preflight'
        def checkpoint():
            # Unvalidated diagnostics, NOT effect evidence. Original worker
            # times/JSON survive finally even when freshness reduction rejects.
            now = self.clock()
            diagnostics = {'observerNow': now if math.isfinite(now) else None}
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
            try:
                if self.failure_reporter is not None and self.failure_reporter(token, phase, code, exits) is not True:
                    exc.diagnostic_persistence_failed = True
            except Exception:
                exc.diagnostic_persistence_failed = True
        if self.fence() is not True or self.native_guard(jobs) is not True:
            exc = BatchBlocked('batch.native_binding_changed', 'Fresh complete native binding required')
            report_failure(exc)
            raise exc

        transport_deadline = time.monotonic() + 38
        # Earliest server child retains its original 30-second lifetime.
        # Reserve 2 seconds for release transport + 6-second epoch lead + 5
        # seconds measurement and 2 seconds result completion.
        child_deadline = time.monotonic() + 30
        def run(identity, role, group=(), epoch=0, deadline=None):
            if self.fence() is not True:
                raise PolicyBlocked('Batch ownership fence rejected operation')
            remaining = min(transport_deadline, deadline if deadline is not None else transport_deadline) - time.monotonic()
            if remaining <= 0:
                raise BatchBlocked('batch.receiver_readiness_failed', 'Batch stage deadline expired')
            return self.execute(*identity, worker_command(role, token, group, epoch=epoch), min(38, remaining))

        executor = ThreadPoolExecutor(max_workers=len(servers)+len(clients))
        try:
            phase = 'receiver_prepare'
            server_futures = {identity: executor.submit(run, identity, 'server', group)
                              for identity, group in servers.items()}
            # Poll only owned readiness files, never connect to one-shot listeners.
            deadline = min(time.monotonic() + 8, child_deadline - 15)
            pending = set(servers)
            while pending and time.monotonic() < deadline:
                for identity in tuple(pending):
                    state = run(identity, 'ready', deadline=deadline).strip()
                    if state == 'READY':
                        pending.remove(identity)
                    elif state != 'PENDING' or server_futures[identity].done():
                        raise BatchBlocked('batch.receiver_readiness_failed', 'Receiver worker failed before readiness')
                if pending:
                    self.sleep(0.1)
            if pending:
                raise BatchBlocked('batch.receiver_readiness_failed', 'Batch receiver readiness deadline exceeded')
            phase = 'client_measurement'
            client_futures = {identity: executor.submit(run, identity, 'client', group)
                              for identity, group in clients.items()}
            # Readiness is exact-token + manifest + live PID/start identities;
            # children do not start measurement until the separate release.
            preparation_deadline = min(time.monotonic() + 8, child_deadline - 15)
            pending = set(clients)
            while pending and time.monotonic() < preparation_deadline:
                for identity in tuple(pending):
                    state = run(identity, 'client_ready', clients[identity], deadline=preparation_deadline).strip()
                    if state == 'READY':
                        pending.remove(identity)
                    elif state != 'PENDING' or client_futures[identity].done():
                        raise BatchBlocked('batch.receiver_readiness_failed', 'Client preparation failed before release')
                if pending:
                    self.sleep(0.1)
            if pending or time.monotonic() >= preparation_deadline:
                raise BatchBlocked('batch.receiver_readiness_failed', 'Client preparation deadline exceeded')
            scheduled_at = self.clock()
            epoch = math.ceil(scheduled_at) + 5
            release_deadline = min(child_deadline - 13,
                                   time.monotonic() + max(0, epoch - scheduled_at - 2))
            # Separate control executor: worker futures occupy their slots.
            with ThreadPoolExecutor(max_workers=len(clients)) as release_pool:
                released = list(release_pool.map(
                    lambda identity: run(identity, 'release', clients[identity], epoch, release_deadline).strip(), clients))
            if any(value != 'RELEASED' for value in released):
                raise BatchBlocked('batch.receiver_readiness_failed', 'Client release was not confirmed')
            for identity, future in client_futures.items():
                group = clients[identity]
                actual = parse_worker_output(future.result(timeout=max(0, transport_deadline-time.monotonic())), {j.key for j in group})
                for job in group:
                    item = actual[job.key]
                    records[job.key] = dict(job=job, client=item['report'], clientExit=item['exit'],
                                            startedAt=item['startedAt'], finishedAt=item['finishedAt'])
            for identity, future in server_futures.items():
                actual = parse_worker_output(future.result(timeout=max(0, transport_deadline-time.monotonic())), {j.key for j in servers[identity]})
                for key, item in actual.items():
                    records[key].update(server=item['report'], serverExit=item['exit'],
                                        receiverStartedAt=item['startedAt'], receiverFinishedAt=item['finishedAt'])
            phase = 'native_postflight'
            checkpoint()
            self._catch_up(records)
            if self.fence() is not True or self.native_guard(jobs) is not True:
                raise BatchBlocked('batch.native_binding_changed', 'Native binding changed during actual batch traffic')
            phase = 'evidence_reduce'
            checkpoint()
            samples = reduce_evidence(jobs, records, now=self.clock())
        except Exception as exc:
            # This receipt precedes local finally/cancel, so failure categories
            # and actual process exits survive deletion of worker working files.
            report_failure(exc)
            raise
        finally:
            # Exactly this token's worker identity; no pkill, label-wide delete,
            # wildcard process kill, or cleanup inside a replacement Pod.
            cleanup_errors.extend(self._cancel_all(set(servers) | set(clients), token))
            executor.shutdown(wait=True, cancel_futures=True)
            # A transport could have been between its preflight and remote
            # launch during the first cancellation. Join all futures, then
            # recheck the exact token on every Pod before claiming cleanup.
            cleanup_errors.extend(self._cancel_all(set(servers) | set(clients), token))
        if cleanup_errors:
            phase = 'cleanup'
            exc = BatchBlocked('batch.cleanup_unverified', 'Batch cleanup remains unverified')
            report_failure(exc)
            raise exc
        try:
            phase = 'final_freshness'
            checkpoint()
            samples = reduce_evidence(jobs, records, now=self.clock())
        except Exception as exc:
            report_failure(exc)
            raise
        return {'samples': samples, 'rawRecords': records, 'token': token,
                'observedAt': min(s['finishedAt'] for s in samples), 'cleanupVerified': True}
