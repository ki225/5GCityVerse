"""Physical-only recovery primitives. No journal writes or live entry point.

Input provenance is the trusted local maintenance runner, NOT caller JSON.
These pure checks authenticate no remote observation by themselves. A reviewed
transport must supply complete raw readbacks, original identities and handoff.
Historical dispatch remains unknown. This is not ABSENTv2 or workers_joined.
"""
from dataclasses import dataclass
from dataclasses import asdict
from copy import deepcopy
import base64
import hashlib
import json
import math
import re
import time

EXECUTION_APPROVED = False
ACTION = 'maintenance-baseline-arm148'
ROUND = '4fd9f637-55fc-4acb-b87e-470a4068d70c'
TOKEN = '75d642de332a3f57b14558ca8270d7b2'
PARENT = '60b8e63e341525adff45bc337b927eccbb19b7e209bb190580c645f81e0a7eb0'
TRAFFIC = 'ab74c44a10014ffe84b99105ec3bc63219c8862338236fb1770fb386b5d4e1bc'
WORKER = 'c7fcf4c02aa8639138449d1b00240eb2e689e2a807db587f21a74f570ba4ef78'
IMAGE = 'networkstatic/iperf3@sha256:c1e4a239a83d1d60975bce1c9b7661af5517e362bf335f66a2c5b6adaeb4f19f'
PINS = {
    'cv-ue-g174-0': ('fbbe1bcd-38b2-48be-8836-cf43cce5c16d', '6f8b40e65f11246b7fb5a1d0febd02515c35a6deece1ef7c0d88311487b2f153', 0),
    'n6-embb-76b7d9f4bd-6wqkt': ('b2de45f8-4a2b-4897-af75-5a8d2ddda1c6', 'bfc81b516ed41b8754b6a35a362b6ae731dfb0e29220917eaaf383e828fbeba7', 1337),
}
PORTS = frozenset((5201, 5202, 5203, 5204))
RETIRED_UE = 'cv-ue-g174-0'
LIVE_N6 = 'n6-embb-76b7d9f4bd-6wqkt'
RETIRE_HISTORY_SHA = '122b799d8b05c3dfe58faaa3721870cc6dadaf3d67e554ab28319bc5a25db806'
RETIRE_COLLECTOR_SHA = '510272998aec489869c882ddac60ad783127424be80fe59dfd7ba48f60204689'
RETIRE_NODE = {'name':'cv5g-ran','uid':'e211700e-cecb-4f8e-b32e-add56961dd82',
    'bootId':'be208714-2132-4c9b-87bc-afc58b372ed9','machineId':'98a672bea6694f4abe6d73b5e1787b9a'}


class PhysicalClosureBlocked(ValueError):
    pass


def need(value):
    if not value:
        raise PhysicalClosureBlocked('operator.physical_only_unverified')


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def strict_json(raw):
    need(type(raw) is bytes and len(raw) <= 16384)
    def pairs(items):
        result = {}
        for key, value in items:
            need(key not in result)
            result[key] = value
        return result
    try:
        return json.loads(raw.decode('utf-8'), object_pairs_hook=pairs,
                          parse_constant=lambda _: need(False))
    except (UnicodeError, json.JSONDecodeError):
        raise PhysicalClosureBlocked('operator.physical_only_unverified') from None


def exact(value, expected):
    need(canonical(value) == canonical(expected))


def finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def fresh(stamp, now):
    need(finite(now) and finite(stamp) and 0 <= now-stamp <= 15)


def sha(value):
    need(type(value) is str and re.fullmatch('[0-9a-f]{64}', value))


def uuid(value):
    need(type(value) is str and re.fullmatch('[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', value))


@dataclass(frozen=True)
class Scope:
    """Exact reviewed operation, never a browser-selected scope."""
    plan_sha256: str
    jobs_sha256: str
    inventory_sha256: str
    action: str = ACTION
    round_id: str = ROUND
    generation: int = 174
    token: str = TOKEN
    parent_fingerprint: str = PARENT
    traffic_fingerprint: str = TRAFFIC
    worker_sha256: str = WORKER

    def validate(self):
        exact([self.action, self.round_id, self.generation, self.token,
               self.parent_fingerprint, self.traffic_fingerprint, self.worker_sha256],
              [ACTION, ROUND, 174, TOKEN, PARENT, TRAFFIC, WORKER])
        for value in (self.plan_sha256, self.jobs_sha256, self.inventory_sha256):
            sha(value)


def validate_pin(pin):
    need(type(pin) is dict and set(pin) == {
        'namespace', 'pod', 'podUid', 'container', 'containerId', 'restartCount',
        'image', 'nodeUid', 'bootId', 'netns', 'pidns', 'uid'})
    need(pin['pod'] in PINS)
    pod_uid, cid, uid = PINS[pin['pod']]
    exact([pin['namespace'], pin['podUid'], pin['container'], pin['containerId'],
           pin['restartCount'], pin['image'], pin['uid']],
          ['free5gc-onprem', pod_uid, 'traffic', 'containerd://'+cid, 0, IMAGE, uid])
    uuid(pin['nodeUid']); uuid(pin['bootId'])
    for key, prefix in (('netns', 'net'), ('pidns', 'pid')):
        need(type(pin[key]) is str and re.fullmatch(prefix+r':\[[1-9][0-9]*\]', pin[key]))


def barrier_bytes(scope, pin):
    """Deterministic intended bytes, NOT evidence that they were published."""
    scope.validate(); validate_pin(pin)
    return (canonical({'schema': 'operator-no-launch-barrier/v1',
        'actionId': scope.action, 'roundId': scope.round_id, 'generation': scope.generation,
        'token': scope.token, 'planSha256': scope.plan_sha256,
        'jobsSha256': scope.jobs_sha256, 'workerSha256': scope.worker_sha256,
        'trafficFingerprint': scope.traffic_fingerprint, 'pin': pin,
        'historicalDispatch': 'unknown'})+'\n').encode()


# Render-only fixed producer. No generic command/path/port input and no signals,
# removal, worker invocation or journal writes. Actual dispatch is NOT wired.
BARRIER_SCRIPT = r'''set -euo pipefail
[[ $# == 9 ]] || exit 2
operation=$1 token=$2 plan=$3 payload=$4 uid=$5 boot=$6 netns=$7 pidns=$8 mode=$9
[[ $operation == install || $operation == read ]] || exit 2
[[ $token =~ ^[a-f0-9]{32}$ && $plan =~ ^[a-f0-9]{64}$ && $uid =~ ^[0-9]+$ && $mode == physical-only-v1 ]] || exit 2
[[ ${#payload} -le 21848 && $payload =~ ^[A-Za-z0-9+/]+={0,2}$ ]] || exit 2
for tool in base64 stat readlink sync ln mkdir chmod id date sha256sum; do command -v "$tool" >/dev/null || exit 5; done
[[ ! -L /tmp && -d /tmp ]] || exit 4
tmp_identity=$(stat -c '%d:%i' /tmp)
identity() {
  [[ ! -L /tmp && -d /tmp && $(stat -c '%d:%i' /tmp) == "$tmp_identity" && $(id -u) == "$uid" &&
     $(< /proc/sys/kernel/random/boot_id) == "$boot" &&
     $(readlink /proc/self/ns/net) == "$netns" && $(readlink /proc/self/ns/pid) == "$pidns" ]]
}
identity || exit 4
started=$(date +%s.%N)
stage=/tmp/cityverse-operator-barrier-$token-$plan
target=/tmp/cityverse-batch-$token
source=$stage/receipt
expected=$(printf '%s' "$payload" | base64 --decode | sha256sum); expected=${expected%% *}
[[ $expected =~ ^[a-f0-9]{64}$ ]] || exit 4
if [[ $operation == install ]]; then
  # Existing target of ANY kind, including dangling symlink, is never modified.
  [[ ! -e $target && ! -L $target ]] || exit 4
  mkdir -m 700 -- "$stage" || exit 4
  [[ ! -L $stage && $(stat -c '%u:%a:%F' "$stage") == "$uid:700:directory" ]] || exit 4
  # Fresh exclusive directory is the authority for this one regular source.
  # No noclobber fallback and no preexisting receipt can be reused.
  [[ ! -e $source && ! -L $source ]] || exit 4
  (umask 077; printf '%s' "$payload" | base64 --decode > "$source")
  chmod 400 -- "$source"
  [[ ! -L $source && $(stat -c '%u:%a:%h:%F' "$source") == "$uid:400:1:regular file" ]] || exit 4
  actual=$(sha256sum "$source"); actual=${actual%% *}; [[ $actual == "$expected" ]] || exit 4
  sync -- "$source"
  sync -- "$stage"
  identity || exit 4
  # GNU -T plus absence of -f/-b preserves atomic no-replace semantics.
  ln -T -- "$source" "$target" || exit 4
  sync -- /tmp
fi
identity || exit 4
[[ -d $stage && ! -L $stage && $(stat -c '%u:%a:%F' "$stage") == "$uid:700:directory" ]] || exit 4
for path in "$source" "$target"; do
  [[ -f $path && ! -L $path && $(stat -c '%u:%a:%h:%F' "$path") == "$uid:400:2:regular file" ]] || exit 4
  actual=$(sha256sum "$path"); actual=${actual%% *}; [[ $actual == "$expected" ]] || exit 4
done
source_stat=$(stat -c '%d %i %f %u %h %s' "$source")
target_stat=$(stat -c '%d %i %f %u %h %s' "$target")
[[ $source_stat == "$target_stat" ]] || exit 4
identity || exit 4
printf 'BARRIERv1\n%s\n%s\n%s\n%s\n%s\n' "$payload" "$source_stat" "$target_stat" "$started" "$(date +%s.%N)"
'''


def barrier_command(scope, pin, *, operation='install'):
    """Prepare argv only. No transport; actual execution approval stays OFF."""
    scope.validate(); validate_pin(pin)
    need(operation in ('install', 'read'))
    payload = base64.b64encode(barrier_bytes(scope, pin)).decode()
    return ['bash', '-c', BARRIER_SCRIPT, 'operator-fixed-barrier', operation,
            scope.token, scope.plan_sha256, payload, str(pin['uid']), pin['bootId'],
            pin['netns'], pin['pidns'], 'physical-only-v1']


def parse_barrier_output(stdout, before_pin, after_pin):
    """Does not imply handoff, physical absence or durable journal closure."""
    need(type(stdout) is str and len(stdout.encode()) <= 24000)
    lines = stdout.splitlines(); need(len(lines) == 6 and lines[0] == 'BARRIERv1')
    try:
        raw = base64.b64decode(lines[1], validate=True)
        stats = []
        for line in lines[2:4]:
            fields = line.split(); need(len(fields) == 6)
            need(all(re.fullmatch('[0-9]+', fields[i]) for i in (0,1,3,4,5))
                 and re.fullmatch('[0-9a-f]+', fields[2]))
            stats.append(dict(zip(('device','inode','mode','uid','nlink','size'),
                (int(fields[0]),int(fields[1]),int(fields[2],16),int(fields[3]),int(fields[4]),int(fields[5])))))
        need(all(re.fullmatch(r'[0-9]+\.[0-9]+',v) for v in lines[4:6]))
        started,stamp = map(float,lines[4:6]); need(finite(stamp) and finite(started) and started<=stamp)
    except (ValueError, TypeError):
        raise PhysicalClosureBlocked('operator.physical_only_unverified') from None
    return {'beforePin':before_pin,'afterPin':after_pin,'startedAt':started,'observedAt':stamp,
            'bytes':raw,'stageLstat':stats[0],'lstat':stats[1]}


# The original barrier read is repeated before EACH sweep; it performs no write.
# Process arguments are inspected in the container but never printed. The only
# derived label reports an exact-token/path match from this fixed producer.
ABSENCE_SCRIPT = r'''
[[ $operation == read ]] || exit 2
for tool in cat base64 readlink date; do command -v "$tool" >/dev/null || exit 5; done
IFS= read -r self_stat < /proc/$$/stat
self_tail=${self_stat##*) }; read -ra self_fields <<< "$self_tail"
printf 'SWEEPv1 %s %s %s\n' "$$" "${self_fields[19]}" "$(date +%s.%N)"
count=0
for procdir in /proc/[0-9]*; do
  [[ -d $procdir ]] || continue
  proc_pid=${procdir#/proc/}
  [[ $proc_pid =~ ^[1-9][0-9]*$ ]] || exit 4
  IFS= read -r raw < "$procdir/stat" || { [[ ! -e $procdir ]] && continue; exit 4; }
  [[ ${#raw} -le 8192 ]] || exit 4
  tail=${raw##*) }; read -ra fields <<< "$tail"
  (( ${#fields[@]} >= 20 )) || exit 4
  [[ ${fields[2]} =~ ^[0-9]+$ && ${fields[19]} =~ ^[0-9]+$ ]] || exit 4
  command_class=OTHER
  [[ -r $procdir/cmdline ]] || { [[ ! -e $procdir ]] && continue; exit 4; }
  while IFS= read -r -d '' arg; do
    [[ $arg != *"$token"* ]] || command_class=TOKEN
  done < "$procdir/cmdline"
  [[ -r $procdir/fd && -x $procdir/fd ]] || { [[ ! -e $procdir ]] && continue; exit 4; }
  for descriptor in "$procdir"/fd/*; do
    [[ -L $descriptor ]] || continue
    value=$(readlink "$descriptor") || { [[ ! -L $descriptor && ! -e $descriptor ]] && continue; exit 4; }
    # Do not emit unrelated file paths or process arguments.
    if [[ $value == socket:* ]]; then
      [[ $value =~ ^socket:\[[0-9]+\]$ ]] || exit 4
    fi
  done
  IFS= read -r after_stat < "$procdir/stat" || { [[ ! -e $procdir ]] && continue; exit 4; }
  after_tail=${after_stat##*) }; read -ra after_fields <<< "$after_tail"
  [[ ${after_fields[19]} == "${fields[19]}" ]] || exit 4
  printf 'PROC %s %s %s\n' "$proc_pid" "$command_class" "$(printf '%s' "$raw" | base64 -w0)"
  ((count+=1)); (( count<=2048 )) || exit 4
done
for family in tcp tcp6 udp udp6; do
  raw=$(cat "/proc/net/$family") || exit 4
  [[ ${#raw} -le 1048576 ]] || exit 4
  printf 'NET %s %s\n' "$family" "$(printf '%s\n' "$raw" | base64 -w0)"
done
identity || exit 4
printf 'ENDSWEEP %s %s\n' "$count" "$(date +%s.%N)"
'''


def absence_command(scope, pin):
    command = barrier_command(scope, pin, operation='read')
    command[2] = BARRIER_SCRIPT + ABSENCE_SCRIPT
    return command


def parse_sweep_output(stdout, before_pin, after_pin):
    need(type(stdout) is str and len(stdout.encode()) <= 8*1024*1024)
    lines = stdout.splitlines(); need(len(lines) >= 13)
    barrier = parse_barrier_output('\n'.join(lines[:6])+'\n',before_pin,after_pin)
    header = lines[6].split(); end = lines[-1].split()
    need(len(header)==4 and header[0]=='SWEEPv1' and len(end)==3 and end[0]=='ENDSWEEP')
    need(all(re.fullmatch('[1-9][0-9]*',v) for v in header[1:3])
         and re.fullmatch('[0-9]+',end[1]))
    need(all(re.fullmatch(r'[0-9]+\.[0-9]+',v) for v in (header[3],end[2])))
    processes = []; tables = {}
    for line in lines[7:-1]:
        parts=line.split();need(bool(parts))
        try:
            if parts[0]=='PROC':
                need(len(parts)==4 and re.fullmatch('[1-9][0-9]*',parts[1]) and parts[2] in ('TOKEN','OTHER'))
                processes.append({'pid':int(parts[1]),'tokenClass':parts[2],
                                  'stat':base64.b64decode(parts[3],validate=True).decode('utf-8')})
            elif parts[0]=='NET':
                need(len(parts)==3 and parts[1] in ('tcp','tcp6','udp','udp6') and parts[1] not in tables)
                tables[parts[1]]=base64.b64decode(parts[2],validate=True).decode('utf-8')
            else:need(False)
        except (UnicodeError,ValueError):
            raise PhysicalClosureBlocked('operator.physical_only_unverified') from None
    need(len(processes)==int(end[1]) and len(processes)<=2048 and set(tables)=={'tcp','tcp6','udp','udp6'})
    return {'barrier':barrier,'collectorPid':int(header[1]),'collectorStart':int(header[2]),
            'startedAt':float(header[3]),'finishedAt':float(end[2]),'processes':processes,'tables':tables}


def validate_sweep(scope, pin, sweep, *, now):
    need(type(sweep) is dict and set(sweep)=={'barrier','collectorPid','collectorStart',
        'startedAt','finishedAt','processes','tables'})
    barrier=validate_barrier_readback(scope,pin,sweep['barrier'],now=now)
    fresh(sweep['startedAt'],now);fresh(sweep['finishedAt'],now)
    need(sweep['barrier']['observedAt']<=sweep['startedAt']<=sweep['finishedAt'])
    need(type(sweep['collectorPid']) is int and sweep['collectorPid']>0
         and type(sweep['collectorStart']) is int and sweep['collectorStart']>0)
    rows=sweep['processes'];need(type(rows) is list and 1<=len(rows)<=2048)
    seen=set();collector=False
    for row in rows:
        need(type(row) is dict and set(row)=={'pid','tokenClass','stat'}
             and type(row['pid']) is int and row['pid']>0 and row['pid'] not in seen)
        seen.add(row['pid']);need(type(row['stat']) is str and len(row['stat'])<=8192)
        match=re.fullmatch(r'([1-9][0-9]*) \((.*)\) (.+)',row['stat'])
        need(match is not None and int(match[1])==row['pid'])
        fields=match[3].split();need(len(fields)>=20)
        need(re.fullmatch('[0-9]+',fields[2]) and re.fullmatch('[0-9]+',fields[19]))
        need(fields[0] in ('R','S','D','T','t','I'))  # Z/X/unknown always block.
        need(row['tokenClass'] in ('TOKEN','OTHER'))
        if row['pid']==sweep['collectorPid']:
            need(int(fields[19])==sweep['collectorStart']);collector=True
        else:
            need(row['tokenClass']=='OTHER' and match[2] not in ('iperf3','iperf','timeout','setsid'))
    need(collector and type(sweep['tables']) is dict and set(sweep['tables'])=={'tcp','tcp6','udp','udp6'})
    for family,raw in sweep['tables'].items():socket_table_absent(raw,family)
    return {'observedAt':barrier['observedAt'],'barrierSha256':barrier['barrierSha256']}


def validate_current_absence(scope, pin, sweeps, expected_owner, handoff, *, now):
    """Physical-only evidence validation; does NOT release any ownership row."""
    validate_handoff(scope,expected_owner,handoff,now=now)
    result=_container_fields(scope,pin,sweeps,handoff,now=now)
    need(handoff['fence'].held())
    return result


def _container_fields(scope,pin,sweeps,handoff,*,now):
    need(type(sweeps) is list and len(sweeps)==2)
    proofs=[validate_sweep(scope,pin,s,now=now) for s in sweeps]
    need(sweeps[0]['finishedAt'] <= sweeps[1]['startedAt'])
    exact(proofs[0]['barrierSha256'],proofs[1]['barrierSha256'])
    return {'source':'operator-current-container-physical-only/v1','actionId':scope.action,
            'token':scope.token,'planSha256':scope.plan_sha256,'pinSha256':digest(pin),
            'observedAt':min(handoff['observedAt'],handoff['absence']['observedAt'],*(p['observedAt'] for p in proofs)),
            'historicalDispatch':'unknown','workersJoinedClaimed':False,
            'measurementAccepted':False,'effectVerified':False,
            'policyRestorationClaimed':False,'capabilityEnabled':False}


def install_intent_bytes(scope, pin, owner, created_at):
    """Intended bytes only, never a claim of durable publication."""
    scope.validate();validate_pin(pin);need(finite(created_at))
    return (canonical({'source':'operator-barrier-install-intent/v1',
        'scopeSha256':digest(scope.__dict__),'pinSha256':digest(pin),
        'owner':owner,'createdAt':created_at,'operation':'install'})+'\n').encode()


def validate_install_ack(scope, pin, ack, owner, handoff, current_read, *, now):
    """Historical successful install transcript, NOT a fresh read substitute.

    Trusted transport must capture exact argv/result and fsynced local intent.
    This pure function cannot attest who supplied JSON or whether local disk was
    synced; it validates the immutable contract only, not operator authority.
    """
    validate_handoff(scope,owner,handoff,now=now)
    return _install_ack_fields(scope,pin,ack,owner,handoff,current_read,now=now)


def _install_ack_fields(scope,pin,ack,owner,handoff,current_read,*,now):
    need(type(ack) is dict and set(ack)=={'source','intentBytes','intentSha256',
        'commandSha256','returnCode','stdout','stdoutSha256','beforePin','afterPin',
        'hostStartedAt','hostReceivedAt'})
    exact(ack['source'],'trusted-fixed-barrier-install/v1')
    need(type(ack['returnCode']) is int and ack['returnCode']==0)
    exact(ack['commandSha256'],digest(barrier_command(scope,pin,operation='install')))
    exact(ack['beforePin'],pin);exact(ack['afterPin'],pin)
    raw=ack['intentBytes'];intent=strict_json(raw)
    need(type(intent) is dict and 'createdAt' in intent and finite(intent['createdAt']))
    exact(raw.decode(),install_intent_bytes(scope,pin,owner,intent['createdAt']).decode())
    exact(ack['intentSha256'],hashlib.sha256(raw).hexdigest())
    need(type(ack['stdout']) is str)
    exact(ack['stdoutSha256'],hashlib.sha256(ack['stdout'].encode()).hexdigest())
    parsed=parse_barrier_output(ack['stdout'],ack['beforePin'],ack['afterPin'])
    # Internal historical remote duration, not a claim of current freshness.
    historical=validate_barrier_readback(scope,pin,parsed,now=parsed['observedAt'])
    current=validate_barrier_readback(scope,pin,current_read,now=now)
    exact(historical['barrierSha256'],current['barrierSha256'])
    exact(parsed['lstat'],current_read['lstat'])
    exact(parsed['stageLstat'],current_read['stageLstat'])
    need(parsed['observedAt']<=current_read['startedAt'])  # same pinned remote clock
    need(finite(ack['hostStartedAt']) and finite(ack['hostReceivedAt'])
         and handoff['exit']['reapedAt']<=handoff['fenceAcquiredAt']<=intent['createdAt']
         <=ack['hostStartedAt']<=ack['hostReceivedAt']<=handoff['absence']['observedAt']<=now)
    need(ack['hostReceivedAt']-ack['hostStartedAt']<=15)
    return {'source':'validated-original-install-ack/v1','commandSha256':ack['commandSha256'],
            'intentSha256':ack['intentSha256'],'stdoutSha256':ack['stdoutSha256'],
            'barrierSha256':historical['barrierSha256'],'hostStartedAt':ack['hostStartedAt'],
            'hostReceivedAt':ack['hostReceivedAt'],'remoteStartedAt':parsed['startedAt'],
            'remoteFinishedAt':parsed['observedAt']}


def _retirement_stamps(retired):
    need(type(retired) is dict and type(retired.get('observations')) is list and len(retired['observations'])==1)
    row=retired['observations'][0];node=row['nodeReadback']
    return [row['hostStartedAt'],row['hostReceivedAt'],node['startedAt'],node['finishedAt'],
            node['before']['observedAt'],node['after']['observedAt'],
            *(s['observedAt'] for s in node['sweeps'])]


def _retirement_inventory(value,cid,uid):
    need(type(value) is dict and set(value)=={'commands','tasks','containerIds','relatedContainers',
        'relatedSandboxes','criAvailable','containerCount','sandboxCount','containerdMetadata','observedAt'})
    # CRI CLI is absent on this exact node. Actual containerd is authoritative;
    # unavailable CRI counts MUST remain null, never fabricated zero.
    need(value['criAvailable'] is False and value['containerCount'] is None and value['sandboxCount'] is None)
    exact(value['relatedContainers'],[]);exact(value['relatedSandboxes'],[])
    exact(value['commands'],[
        {'argv':['ctr','--address','/run/containerd/containerd.sock','-n','k8s.io','tasks','list'],'returnCode':0,'stderrEmpty':True},
        {'argv':['ctr','--address','/run/containerd/containerd.sock','-n','k8s.io','containers','list','--quiet'],'returnCode':0,'stderrEmpty':True}])
    ids=value['containerIds'];need(type(ids) is list and 1<=len(ids)<=100 and len(set(ids))==len(ids))
    for ident in ids:sha(ident)
    need(cid not in ids)
    tasks=value['tasks'];need(type(tasks) is list and len(tasks)<=100)
    seen=set()
    for task in tasks:
        need(type(task) is list and len(task)==3 and all(type(x) is str for x in task))
        sha(task[0]);need(task[0] not in seen and task[0]!=cid and re.fullmatch('[1-9][0-9]*',task[1]))
        need(task[2] in ('RUNNING','STOPPED','PAUSED','CREATED','PAUSING','UNKNOWN'));seen.add(task[0])
    metadata=value['containerdMetadata'];need(type(metadata) is list and len(metadata)==len(ids))
    seen=set()
    for row in metadata:
        need(type(row) is dict and set(row)=={'id','kind','podUid','podName','namespace','containerName'})
        need(row['id'] in ids and row['id'] not in seen and row['kind'] in ('container','sandbox'))
        need(row['podUid']!=uid and row['podName']!=RETIRED_UE)
        need(all(v is None or type(v) is str for v in row.values()));seen.add(row['id'])
    exact(sorted(seen),sorted(ids))


def validate_retired_ue(scope,expected_ue_pin,retired_ue,handoff,*,now):
    """Trusted fixed producer raw transcript; not proof of kernel namespace destruction.

    Historical original identity and current runtime/thread absence are distinct.
    No UE barrier, current running UE pin, joined workers, or dispatch-history claim.
    """
    scope.validate();validate_pin(expected_ue_pin);exact(expected_ue_pin['pod'],RETIRED_UE)
    need(type(retired_ue) is dict and set(retired_ue)=={'source','historicalBytes','historicalSha256','observations'})
    exact(retired_ue['source'],'trusted-retired-ue/v1')
    raw=retired_ue['historicalBytes'];need(type(raw) is bytes)
    exact(hashlib.sha256(raw).hexdigest(),RETIRE_HISTORY_SHA);exact(retired_ue['historicalSha256'],RETIRE_HISTORY_SHA)
    history=strict_json(raw)
    need(history['source']=='readonly-exact148-proc-permission-preflight/v1' and history['mutationsPerformed'] is False)
    old=[r for r in history['observations'] if r['identity']['pod']==RETIRED_UE];need(len(old)==1)
    old=old[0];need(old['identityUnchanged'] is True and type(old['exitCode']) is int and old['exitCode']==0 and old['stderrPresent'] is False)
    identity=old['identity'];lines=old['output'].splitlines();need(len(lines)==6)
    need(lines[0]=='UID 0' and lines[4]=='TOKEN_KIND absent' and re.fullmatch(r'PASS processes=[1-9][0-9]* fds=[0-9]+ tables=4',lines[5]))
    exact([identity['uid'],identity['containerId'],identity['container'],identity['restarts'],identity['imageId'].removeprefix('docker.io/')],
          [expected_ue_pin['podUid'],expected_ue_pin['containerId'],'traffic',0,IMAGE])
    exact(identity['node'],'cv5g-ran')
    exact([lines[1],lines[2],lines[3]],['BOOT '+expected_ue_pin['bootId'],'NETNS '+expected_ue_pin['netns'],'PIDNS '+expected_ue_pin['pidns']])
    exact([expected_ue_pin['nodeUid'],expected_ue_pin['bootId']],[RETIRE_NODE['uid'],RETIRE_NODE['bootId']])
    samples=retired_ue['observations'];need(type(samples) is list and len(samples)==1)
    sample=samples[0]
    need(type(sample) is dict and set(sample)=={'hostStartedAt','hostReceivedAt','kubernetesBefore','nodeReadback','kubernetesAfter','collectorSha256'})
    exact(sample['collectorSha256'],RETIRE_COLLECTOR_SHA)
    for stamp in _retirement_stamps(retired_ue):fresh(stamp,now)
    need(handoff['fenceAcquiredAt']<=sample['hostStartedAt']<=sample['hostReceivedAt']<=handoff['absence']['observedAt'])
    for key in ('kubernetesBefore','kubernetesAfter'):
        item=sample[key];need(type(item) is dict and set(item)=={'ueGet','node'})
        exact(item['node'],RETIRE_NODE)
        exact(item['ueGet'],{'returnCode':1,'stdout':'','stderr':'Error from server (NotFound): pods "'+RETIRED_UE+'" not found\n'})
    node=sample['nodeReadback'];need(type(node) is dict and set(node)=={'host','startedAt','finishedAt','bootId',
        'expectedContainerId','expectedPodUid','originalNamespaces','before','sweeps','after',
        'historicalPidMappingAvailable','pluginInventory','sandboxInventory'})
    cid=PINS[RETIRED_UE][1];uid=PINS[RETIRED_UE][0]
    exact([node['host'],node['bootId'],node['expectedContainerId'],node['expectedPodUid'],node['historicalPidMappingAvailable']],
          ['cv5g-ran',RETIRE_NODE['bootId'],cid,uid,False])
    exact(node['originalNamespaces'],{'net':expected_ue_pin['netns'],'pid':expected_ue_pin['pidns']})
    for key in ('before','after'):_retirement_inventory(node[key],cid,uid)
    sweeps=node['sweeps'];need(type(sweeps) is list and len(sweeps)==2)
    need(node['startedAt']<=node['before']['observedAt']<=sweeps[0]['observedAt']
         <=sweeps[1]['observedAt']<=node['after']['observedAt']<=node['finishedAt'])
    for sweep in sweeps:
        need(type(sweep) is dict and set(sweep)=={'namespaceMatches','cgroupMatches','namespaceFdMatches','errors',
            'processCount','threadCount','zombieCount','fdCount','vanishedThreads','vanishedProcesses','namedNamespaces','observedAt'})
        for key in ('namespaceMatches','cgroupMatches','namespaceFdMatches','errors','vanishedThreads','vanishedProcesses'):exact(sweep[key],[])
        for key in ('processCount','threadCount','zombieCount','fdCount'):need(type(sweep[key]) is int and 0<=sweep[key]<=1000000)
        need(0<sweep['processCount']<=sweep['threadCount'] and sweep['zombieCount']<=sweep['threadCount'])
        need(type(sweep['namedNamespaces']) is list and len(sweep['namedNamespaces'])<=1000)
        # Empty namespace bindmounts alone do not execute or recreate an oldCID.
        for ns in sweep['namedNamespaces']:
            need(type(ns) is dict and set(ns)=={'name','inode','device','originalMatch'} and type(ns['name']) is str
                 and type(ns['inode']) is int and ns['inode']>0 and type(ns['device']) is int and ns['device']>=0 and type(ns['originalMatch']) is bool)
    for key,argv in (('pluginInventory',['ctr','--address','/run/containerd/containerd.sock','plugins','list']),
                     ('sandboxInventory',['ctr','--address','/run/containerd/containerd.sock','-n','k8s.io','sandboxes','list'])):
        result=node[key];need(type(result) is dict and set(result)=={'argv','returnCode','stdout','stderr'})
        exact(result['argv'],argv);exact(result['returnCode'],0);exact(result['stderr'],'')
        need(type(result['stdout']) is str and len(result['stdout'].encode())<=4*1024*1024)
    plugins=[line.split() for line in node['pluginInventory']['stdout'].splitlines()]
    for kind,name in (('io.containerd.runtime.v2','task'),('io.containerd.cri.v1','runtime'),('io.containerd.grpc.v1','cri')):
        matches=[r for r in plugins if len(r)>=2 and r[:2]==[kind,name]]
        need(len(matches)==1 and matches[0][-1]=='ok')
    boxes=node['sandboxInventory']['stdout'].splitlines();need(boxes and boxes[0].split()==['ID','CREATED','RUNTIME'])
    before_meta={r['id']:r for r in node['before']['containerdMetadata']};after_meta={r['id']:r for r in node['after']['containerdMetadata']}
    box_ids=[]
    for line in boxes[1:]:
        fields=line.split();need(len(fields)>=3);ident=fields[0];sha(ident);need(ident not in box_ids)
        need(ident in before_meta and ident in after_meta and before_meta[ident]['kind']==after_meta[ident]['kind']=='sandbox');box_ids.append(ident)
    return {'source':'operator-current-retired-ue/v1','actionId':scope.action,'planSha256':scope.plan_sha256,
        'historicalPinSha256':digest(expected_ue_pin),'historicalSha256':RETIRE_HISTORY_SHA,
        'collectorSha256':RETIRE_COLLECTOR_SHA,'observedAt':min(_retirement_stamps(retired_ue)),
        'namespaceDestructionClaimed':False,'historicalDispatch':'unknown','measurementAccepted':False,'capabilityEnabled':False}


def validate_all_absence(scope, expected_pins, observations, expected_owner, handoff, *, now, install_acks=None, retired_ue=None):
    """Both original execution containers required; no global inventory claim."""
    validate_handoff(scope,expected_owner,handoff,now=now)
    result=_all_absence_fields(scope,expected_pins,observations,expected_owner,
                              handoff,now=now,install_acks=install_acks,retired_ue=retired_ue)
    need(handoff['fence'].held())
    return result


def _all_absence_fields(scope,expected_pins,observations,expected_owner,handoff,*,now,install_acks,retired_ue=None):
    _handoff_fields(scope,expected_owner,{k:v for k,v in handoff.items() if k!='fence'},now=now)
    live=set(PINS) if retired_ue is None else {LIVE_N6}
    need(type(expected_pins) is dict and set(expected_pins)==set(PINS)
         and type(observations) is dict and set(observations)==live
         and type(install_acks) is dict and set(install_acks)==live)
    proofs=[];publications=[]
    if retired_ue is not None:
        proofs.append(validate_retired_ue(scope,expected_pins[RETIRED_UE],retired_ue,handoff,now=now))
    for name in sorted(live):
        pin=expected_pins[name];need(pin.get('pod')==name)
        proofs.append(_container_fields(scope,pin,observations[name],handoff,now=now))
        publications.append(_install_ack_fields(scope,pin,install_acks[name],expected_owner,handoff,
                                                 observations[name][0]['barrier'],now=now))
    return {'source':('operator-current-execution-pins-physical-only/v1' if retired_ue is None
                     else 'operator-retired-ue-live-n6-physical-only/v1'),
            'scope':'exact-original-two-execution-containers','actionId':scope.action,
            'planSha256':scope.plan_sha256,'proofs':proofs,'installAcks':publications,
            'observedAt':min(p['observedAt'] for p in proofs),
            'historicalDispatch':'unknown','measurementAccepted':False,
            'capabilityEnabled':False,'journalTransitionCommitted':False}


def mature_then_validate_all(scope, expected_pins, observations, expected_owner, handoff, *,
                             deadline, final_identity_check, clock=time.time,
                             monotonic=time.monotonic, sleep=time.sleep, install_acks=None, retired_ue=None):
    """At most one <=1s wait inside an EXISTING original monotonic deadline.

    Original remote stamps never change. The trusted caller must supply the
    deadline fixed before collection and re-read exact Pod/container/node pins
    plus the original owner/fence after waiting. No caller JSON can select this
    callback or authenticate observations. Failure or unavailable identity stops.
    """
    scope.validate()
    live=set(PINS) if retired_ue is None else {LIVE_N6}
    need(type(expected_pins) is dict and set(expected_pins)==set(PINS)
         and type(observations) is dict and set(observations)==live)
    for name in PINS:
        validate_pin(expected_pins[name]);need(expected_pins[name]['pod']==name)
        if name in live:need(type(observations[name]) is list and len(observations[name])==2)
    need(finite(deadline) and callable(final_identity_check))
    def stable_bytes():
        def encode(value):
            need(type(value) is bytes)
            return {'rawBytesBase64':base64.b64encode(value).decode()}
        return json.dumps([expected_pins,observations,install_acks,retired_ue,expected_owner,handoff['exit'],
                           handoff['absence'],handoff['fenceAcquiredAt'],handoff['observedAt']],
                          sort_keys=True,separators=(',',':'),allow_nan=False,default=encode)
    try:original_bytes=stable_bytes()
    except (ValueError,TypeError):raise PhysicalClosureBlocked('operator.physical_only_unverified') from None
    start_wall=clock();start_mono=monotonic()
    need(finite(start_wall) and finite(start_mono) and deadline>start_mono)
    # ReapedAt is historical provenance; do not delay on it or impose age15.
    stamps=[handoff['observedAt'],handoff['absence']['observedAt']]
    if retired_ue is not None:stamps.extend(_retirement_stamps(retired_ue))
    for name in live:
        for sweep in observations[name]:
            stamps.extend((sweep['barrier']['startedAt'],sweep['barrier']['observedAt'],
                           sweep['startedAt'],sweep['finishedAt']))
    need(all(finite(stamp) and -1<=start_wall-stamp<=15 for stamp in stamps))
    delay=max(0.,max(stamps)-start_wall)
    need(delay<=1 and start_mono+delay<deadline)
    if delay:sleep(delay)
    after_wall=clock();after_mono=monotonic()
    need(finite(after_wall) and finite(after_mono) and start_mono<=after_mono<deadline
         and abs((after_wall-start_wall)-(after_mono-start_mono))<=.05)
    # Recheck even when no wait was required; callbacks may perform bounded I/O.
    need(final_identity_check(expected_pins,expected_owner) is True)
    need(stable_bytes()==original_bytes)
    end_wall=clock();end_mono=monotonic()
    need(finite(end_wall) and finite(end_mono) and after_mono<=end_mono<deadline
         and abs((end_wall-start_wall)-(end_mono-start_mono))<=.05)
    need(all(0<=end_wall-stamp<=15 for stamp in stamps))
    return validate_all_absence(scope,expected_pins,observations,expected_owner,handoff,now=end_wall,install_acks=install_acks,retired_ue=retired_ue)


def validate_barrier_readback(scope, expected_pin, observation, *, now):
    """Raw file metadata/bytes from a trusted fenced transport, not absent=true."""
    scope.validate(); validate_pin(expected_pin)
    need(type(observation) is dict and set(observation) == {
        'beforePin', 'afterPin', 'startedAt', 'observedAt', 'bytes', 'lstat', 'stageLstat'})
    exact(observation['beforePin'], expected_pin); exact(observation['afterPin'], expected_pin)
    fresh(observation['startedAt'], now); fresh(observation['observedAt'], now)
    need(observation['startedAt'] <= observation['observedAt'])
    raw = observation['bytes']
    need(type(raw) is bytes and raw == barrier_bytes(scope, expected_pin))
    exact(strict_json(raw), strict_json(barrier_bytes(scope, expected_pin)))
    stats = []
    for key in ('lstat', 'stageLstat'):
        row = observation[key]
        need(type(row) is dict and set(row) == {'device', 'inode', 'mode', 'uid', 'nlink', 'size'})
        need(all(type(row[k]) is int for k in row))
        need(row['device'] >= 0 and row['inode'] > 0)
        exact([row['mode'], row['uid'], row['nlink'], row['size']],
              [0o100400, expected_pin['uid'], 2, len(raw)])
        stats.append(row)
    exact(stats[0], stats[1])
    return {'barrierSha256': hashlib.sha256(raw).hexdigest(),
            'observedAt': observation['startedAt'], 'pinSha256': digest(expected_pin)}


def socket_table_absent(raw, family):
    """Complete kernel table; callers must obtain all four families per sweep."""
    need(family in ('tcp', 'tcp6', 'udp', 'udp6') and type(raw) is str
         and len(raw.encode()) <= 1024*1024)
    lines = raw.splitlines(); need(bool(lines))
    header = lines[0].split()
    need(len(header) >= 4 and header[:2] == ['sl', 'local_address']
         and header[2] in ('rem_address', 'remote_address') and header[3] == 'st')
    width = 32 if family.endswith('6') else 8
    seen = set()
    for line in lines[1:]:
        row = line.split(); need(len(row) >= 10)
        need(re.fullmatch('[0-9]+:', row[0]) and row[0] not in seen); seen.add(row[0])
        for field in row[1:3]:
            need(re.fullmatch('[0-9A-F]{'+str(width)+'}:[0-9A-F]{4}', field))
        need(re.fullmatch('[0-9A-F]{8}:[0-9A-F]{8}', row[4])
             and re.fullmatch('[0-9A-F]{2}:[0-9A-F]+', row[5])
             and re.fullmatch('[0-9A-F]{8}', row[6])
             and all(re.fullmatch('[0-9]+', value) for value in row[7:10]))
        need(row[3] in ({'01', '02', '03', '04', '05', '06', '07', '08', '09', '0A', '0B', '0C'}
                       if family.startswith('tcp') else {'01', '07'}))
        if any(int(value.rsplit(':', 1)[1], 16) in PORTS for value in row[1:3]):
            need(family.startswith('tcp') and row[3] == '06' and int(row[9]) == 0)


def validate_handoff(scope, expected_owner, proof, *, now):
    """Validate trusted supervisor observations; no external JSON admission API.

    A producer must actually reap/observe the exact original process, enumerate
    descendants and acquire the original OS fence. This module does none of it.
    """
    need(type(proof) is dict and 'fence' in proof)
    _handoff_fields(scope,expected_owner,{k:v for k,v in proof.items() if k!='fence'},now=now)
    need(isinstance(proof['fence'], HeldFence) and proof['fence'].scope == scope
         and proof['fence'].held())


def _handoff_fields(scope,expected_owner,proof,*,now):
    scope.validate()
    need(type(expected_owner) is dict and set(expected_owner) == {'pid', 'startedAt', 'commandSha256'})
    need(type(expected_owner['pid']) is int and expected_owner['pid'] > 0
         and finite(expected_owner['startedAt']))
    sha(expected_owner['commandSha256'])
    need(type(proof) is dict and set(proof) == {
        'source', 'scopeSha256', 'originalOwner', 'exit', 'absence',
        'fenceAcquiredAt', 'observedAt'})
    exact(proof['source'], 'trusted-exact-owner-handoff/v1')
    exact(proof['scopeSha256'], digest(scope.__dict__))
    exact(proof['originalOwner'], expected_owner)
    exit_row = proof['exit']
    need(type(exit_row) is dict and set(exit_row) == {'pid', 'startedAt', 'returnCode', 'reapedAt'})
    exact([exit_row['pid'], exit_row['startedAt']], [expected_owner['pid'], expected_owner['startedAt']])
    need(type(exit_row['returnCode']) is int and finite(exit_row['reapedAt']))
    absence=proof['absence']
    need(type(absence) is dict and set(absence)=={'observedAt','remainingProcesses'})
    exact(absence['remainingProcesses'], [])
    fresh(absence['observedAt'],now)
    need(finite(proof['fenceAcquiredAt']) and expected_owner['startedAt']<=exit_row['reapedAt']
         <=proof['fenceAcquiredAt']<=absence['observedAt']<=proof['observedAt'])
    fresh(proof['observedAt'], now)


@dataclass(frozen=True)
class HeldFence:
    """Internal adapter boundary; callback must inspect a real owned OS handle."""
    scope: Scope
    check: object

    def held(self):
        return callable(self.check) and self.check() is True


def _pack(value):
    if type(value) is bytes:
        return {'$rawBytes':base64.b64encode(value).decode()}
    if type(value) is dict:
        need('$rawBytes' not in value and all(type(k) is str for k in value))
        return {k:_pack(v) for k,v in value.items()}
    if type(value) is list:return [_pack(v) for v in value]
    need(value is None or type(value) in (str,bool,int,float))
    if type(value) is float:need(finite(value))
    return value


def _unpack(value):
    if type(value) is dict:
        if '$rawBytes' in value:
            need(set(value)=={'$rawBytes'} and type(value['$rawBytes']) is str)
            try:
                raw=base64.b64decode(value['$rawBytes'],validate=True)
                need(base64.b64encode(raw).decode()==value['$rawBytes'])
                return raw
            except ValueError:raise PhysicalClosureBlocked('operator.physical_only_unverified') from None
        return {k:_unpack(v) for k,v in value.items()}
    if type(value) is list:return [_unpack(v) for v in value]
    need(value is None or type(value) in (str,bool,int,float))
    if type(value) is float:need(finite(value))
    return value


class PreparedOperatorClosure:
    """Internal producer result retaining REAL fence, never a JSON admission API.

    No network or SQL side effect. Construction and each commit-time use require
    the real HeldFence and complete fresh original physical inputs. Historical
    export strips only the callable; validators never recreate a fake lock.
    """
    __slots__=('_scope','_pins','_observations','_owner','_handoff','_acks','_retired')

    def __init__(self,scope,pins,observations,owner,handoff,install_acks,*,now,retired_ue=None):
        validate_all_absence(scope,pins,observations,owner,handoff,now=now,install_acks=install_acks,retired_ue=retired_ue)
        self._scope=scope;self._pins=deepcopy(pins);self._observations=deepcopy(observations)
        self._owner=deepcopy(owner);self._acks=deepcopy(install_acks)
        self._retired=deepcopy(retired_ue)
        self._handoff={**deepcopy({k:v for k,v in handoff.items() if k!='fence'}),'fence':handoff['fence']}

    def current(self,now):
        need(type(self) is PreparedOperatorClosure)
        proof=validate_all_absence(self._scope,self._pins,self._observations,self._owner,
            self._handoff,now=now,install_acks=self._acks,retired_ue=self._retired)
        evidence=_pack({'scope':asdict(self._scope),'pins':self._pins,'observations':self._observations,
            'owner':self._owner,'handoff':{k:v for k,v in self._handoff.items() if k!='fence'},
            'installAcks':self._acks})
        if self._retired is not None:evidence['retiredUe']=_pack(self._retired)
        return {'source':'operator-physical-durable/v1','evidence':evidence,
                'evidenceSha256':digest(evidence),'physical':proof}


def validate_historical_physical(receipt,*,released_at):
    """Pure stored-time consistency, NOT current OS-fence/physical proof."""
    need(type(receipt) is dict and set(receipt)=={'source','evidence','evidenceSha256','physical'}
         and receipt['source']=='operator-physical-durable/v1' and finite(released_at))
    exact(receipt['evidenceSha256'],digest(receipt['evidence']))
    data=_unpack(receipt['evidence'])
    required={'scope','pins','observations','owner','handoff','installAcks'}
    need(type(data) is dict and set(data) in (required,required|{'retiredUe'}))
    if 'retiredUe' in data:need(data['retiredUe'] is not None)
    scope=Scope(**data['scope']);scope.validate()
    need('fence' not in data['handoff'])
    proof=_all_absence_fields(scope,data['pins'],data['observations'],data['owner'],data['handoff'],
                             now=released_at,install_acks=data['installAcks'],retired_ue=data.get('retiredUe'))
    exact(proof,receipt['physical'])
    return scope,data


def plan_only():
    return {'executionApproved': False, 'liveEntryAvailable': False,
            'historicalDispatch': 'unknown', 'journalTransitionImplemented': False,
            'physicalAbsenceVerified': False}


if __name__ == '__main__':
    print(json.dumps(plan_only(), sort_keys=True))
