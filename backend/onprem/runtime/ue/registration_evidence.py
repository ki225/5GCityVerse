"""Read AMF, RAN and SMF evidence for resident registrations."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
import math
import re
import subprocess
import time
from uuid import UUID

from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
from backend.onprem.domain.evidence.registration import fail, strict_json
from backend.onprem.domain.evidence.registration import registration_source_identity

PATHS = {'amf': '/namf-oam/v1/registered-ue-context', 'gnb': '/api/gnb/info',
         'smf': '/nsmf-oam/v1/sm-contexts'}
MEMBERSHIP_PATHS = {'amf': '/namf-oam/v1/ue-membership', 'gnb': '/api/gnb/ue-membership'}
PROCESS_PROBE = 'readlink /proc/1/exe; cat /proc/1/stat; cat /proc/sys/kernel/random/boot_id'

# Loopback HTTP/1.0 GET for the pinned gNB evidence sidecar. The sidecar runs
# under a 100m CPU limit; importing urllib.request (ssl, http.client, email)
# costs ~0.7 s CPU and 5-8 s wall under CFS throttling, holding one of the four
# shared native-read seats. socket/sys/time only, run with `python -S`.
# Fail closed: status must be 200, no transfer coding, Content-Length (when
# sent) must match, body bounded by 8 MiB, one overall deadline per call.
_LOOPBACK_GET = r'''import socket,sys,time
LIMIT=8*1024*1024
def get(url,cutoff):
 prefix='http://127.0.0.1:'
 if not url.startswith(prefix): raise ValueError('Loopback URL required')
 port,slash,path=url[len(prefix):].partition('/')
 if not slash or not port.isdigit(): raise ValueError('Loopback URL invalid')
 remaining=cutoff-time.monotonic()
 if remaining<=0: raise TimeoutError('Original deadline expired')
 with socket.create_connection(('127.0.0.1',int(port)),timeout=remaining) as s:
  s.sendall(('GET /%s HTTP/1.0\r\nHost: 127.0.0.1:%s\r\nConnection: close\r\n\r\n'%(path,port)).encode('ascii'))
  data=bytearray()
  while True:
   remaining=cutoff-time.monotonic()
   if remaining<=0: raise TimeoutError('Original deadline expired')
   s.settimeout(remaining)
   chunk=s.recv(65536)
   if not chunk: break
   data+=chunk
   if len(data)>LIMIT+65536: raise ValueError('Native response oversized')
 head,sep,body=bytes(data).partition(b'\r\n\r\n')
 lines=head.split(b'\r\n')
 status=lines[0].split(b' ',2)
 if not sep or len(status)<2 or status[0] not in (b'HTTP/1.0',b'HTTP/1.1') or status[1]!=b'200':
  raise ValueError('Native HTTP status not OK')
 headers={}
 for line in lines[1:]:
  name,colon,value=line.partition(b':')
  if not colon: raise ValueError('Native HTTP header malformed')
  headers[name.strip().lower()]=value.strip()
 if b'transfer-encoding' in headers: raise ValueError('Native HTTP framing unsupported')
 if b'content-length' in headers and headers[b'content-length']!=str(len(body)).encode('ascii'):
  raise ValueError('Native HTTP body truncated')
 if len(body)>LIMIT: raise ValueError('Native response oversized')
 return body
'''
LOOPBACK_SINGLE_SCRIPT = _LOOPBACK_GET + '''cutoff=time.monotonic()+float(sys.argv[2])
sys.stdout.buffer.write(get(sys.argv[1],cutoff))'''
LOOPBACK_PAIR_SCRIPT = _LOOPBACK_GET + '''cutoff=time.monotonic()+float(sys.argv[3])
bodies=[get(url,cutoff) for url in sys.argv[1:3]]
sys.stdout.buffer.write(b'['+b','.join(bodies)+b']')'''

# AMF's approved OCI image runs tini as PID 1. Select the actual commissioned
# executable, never the supervisor, and close its unique process incarnation.
SUPERVISED_PROCESS_PROBE = '''expected=$1
select_process() {
 found=
 for entry in /proc/[0-9]*; do
  actual=$(readlink "$entry/exe" 2>/dev/null) || continue
  [ "$actual" = "$expected" ] || continue
  [ -z "$found" ] || return 1
  found=${entry##*/}
 done
 [ -n "$found" ] || return 1
 printf '%s' "$found"
}
start_tick() {
 tail=${1##*) }
 set -- $tail
 [ "$#" -ge 20 ] || return 1
 shift 19
 case "$1" in ''|*[!0-9]*) return 1;; esac
 [ "$1" -gt 0 ] || return 1
 printf '%s' "$1"
}
pid=$(select_process)
exe=$(readlink "/proc/$pid/exe")
stat=$(cat "/proc/$pid/stat")
boot=$(cat /proc/sys/kernel/random/boot_id)
[ "${stat%% *}" = "$pid" ]
tick=$(start_tick "$stat")
closing_pid=$(select_process)
closing_exe=$(readlink "/proc/$closing_pid/exe")
closing_stat=$(cat "/proc/$closing_pid/stat")
closing_boot=$(cat /proc/sys/kernel/random/boot_id)
[ "$pid" = "$closing_pid" ]
[ "$exe" = "$expected" ]
[ "$closing_exe" = "$expected" ]
[ "${closing_stat%% *}" = "$pid" ]
[ "$tick" = "$(start_tick "$closing_stat")" ]
[ "$boot" = "$closing_boot" ]
printf '%s\\n%s\\n%s\\n' "$exe" "$stat" "$boot"'''


def bounded_native_reads(values, operation, deadline, budget):
    """Issue at most four read leaves; fail/stop admission, then drain.

    This is a caller-side coordinator, never the shared native-read pool:
    read_runner still supplies that pool's typed, four-I/O global bound.
    No context is copied and every future is joined before returning.
    """
    from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
    values = tuple(values)
    budget(deadline)
    if not values:
        return ()
    results = [None] * len(values)
    remaining = iter(enumerate(values))
    pending = {}
    with ThreadPoolExecutor(max_workers=min(4, len(values))) as pool:
        def fill():
            while len(pending) < 4:
                budget(deadline)
                try:
                    index, value = next(remaining)
                except StopIteration:
                    return
                pending[pool.submit(operation, value)] = index
        try:
            fill()
            while pending:
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    results[pending.pop(future)] = future.result()
                budget(deadline)
                fill()
        finally:
            for future in pending:
                future.cancel()
            # Executor exit waits for actual running native readers, even
            # on cancellation; no enclosing observation slot is released early.
    return tuple(results)


class RegistrationEvidenceTransport:
    def __init__(self, driver, configuration, *, monotonic=time.monotonic, clock=time.time):
        if (driver.context, driver.namespace) != (configuration.context, configuration.namespace):
            raise ValueError('Native driver differs from commissioned evidence scope')
        self.driver, self.config = driver, configuration
        self.monotonic, self.clock = monotonic, clock

    def budget(self, deadline):
        if type(deadline) not in (int, float) or not math.isfinite(deadline):
            raise EvidenceIntegrityFault('invalid_read_deadline')
        remaining = deadline - self.monotonic()
        if remaining <= 0:
            fail('read_deadline_expired')
        return min(remaining, self.config.request_timeout_seconds)

    def run(self, kind, args, *, deadline, response_count=1):
        if type(response_count) is not int or response_count not in (1, 2):
            raise ValueError('One native response or the fixed gNB response pair required')
        budget = self.budget(deadline)
        argv = ['kubectl', '--context', self.config.context, '--namespace', self.config.namespace,
                '--request-timeout=' + str(budget) + 's', *args]
        try:
            result = self.driver.read_runner(kind)(argv, input=None, text=True, capture_output=True,
                                                  check=False, timeout=budget)
        except (OSError, subprocess.TimeoutExpired):
            fail('native_read_transport_unavailable')
        self.budget(deadline)
        output_limit = 8 * 1024 * 1024 if response_count == 1 else 2 * 8 * 1024 * 1024 + 3
        if result.returncode or not isinstance(result.stdout, str) or len(result.stdout.encode()) > output_limit:
            fail('native_read_unavailable_or_oversized')
        return result.stdout

    def pods(self, *, deadline, absent_smfs=()):
        value = strict_json(self.run(KubeadmReadKind.METADATA, ['get', 'pods', '-o', 'json'], deadline=deadline))
        if (type(value) is not dict or type(value.get('items')) is not list
                or type(value.get('metadata', {})) is not dict
                or value.get('metadata', {}).get('continue', '') not in ('', None)
                or type(value.get('metadata', {}).get('remainingItemCount', 0)) is not int
                or value.get('metadata', {}).get('remainingItemCount', 0) != 0):
            fail('partial_namespace_inventory')
        by_name = {}
        for pod in value['items']:
            if type(pod) is not dict or type(pod.get('metadata')) is not dict:
                raise EvidenceIntegrityFault('malformed_namespace_inventory')
            meta = pod['metadata']
            if meta.get('namespace') != self.config.namespace or not isinstance(meta.get('name'), str) or meta['name'] in by_name:
                raise EvidenceIntegrityFault('foreign_or_duplicate_namespace_pod')
            by_name[meta['name']] = pod
        actual = {name for name, pod in by_name.items()
                  if pod['metadata'].get('labels', {}).get(self.config.smf_label_key) == self.config.smf_label_value}
        if (not set(absent_smfs) <= {target.pod_name for target in self.config.smfs}
                or actual != {target.pod_name for target in self.config.smfs} - set(absent_smfs)):
            fail('incomplete_commissioned_smf_membership')
        return by_name

    def identity(self, pod, target):
        if target.pod_name is None:
            raise EvidenceConflict('native_source_not_bound')
        try:
            return registration_source_identity(pod,target,namespace=self.config.namespace)
        except EvidenceUnavailable:
            fail('native_pod_identity_unavailable')

    @staticmethod
    def membership(pods):
        """Exact namespace Pod membership, including nonready/unrelated Pods.

        This is only a namespace fence, not proof that no jobs/processes exist.
        """
        rows = []
        for name, pod in pods.items():
            uid = pod.get('metadata', {}).get('uid')
            if type(uid) is not str or not uid or uid.strip() != uid:
                fail('namespace_pod_identity_unavailable')
            rows.append((name, uid))
        if len({uid for _, uid in rows}) != len(rows):
            raise EvidenceIntegrityFault('duplicate_namespace_pod_identity')
        return tuple(sorted(rows))

    def read(self, target, *, deadline, membership=False):
        if target.pod_name is None:
            raise EvidenceConflict('native_source_not_bound')
        paths = MEMBERSHIP_PATHS if membership else PATHS
        path = f'/api/v1/namespaces/{self.config.namespace}/pods/{target.pod_name}:{target.port}/proxy{paths[target.role]}'
        at = self.clock()
        if target.read_container is not None:
            # Preserve the original HTTP bytes and limit before JSON parsing.
            # No shell interpolation, proxy rewriting, or response substitution.
            args = ['exec', target.pod_name, '-c', target.read_container, '--',
                'python', '-S', '-c', LOOPBACK_SINGLE_SCRIPT,
                f'http://127.0.0.1:{target.port}{paths[target.role]}', str(self.budget(deadline))]
        else:
            args = ['get', '--raw', path]
        value = strict_json(self.run(KubeadmReadKind.NATIVE_PROBE, args, deadline=deadline))
        return value, at, self.clock()

    def read_gnb_pair(self, target, *, deadline):
        """Two fixed HTTP reads, one pinned sidecar exec and Python startup.

        The original native timeout bounds startup and both reads. Each HTTP
        body retains its original 8 MiB bound; framing adds exactly three bytes.
        JSON and all membership/identity qualification remain on the caller.
        """
        if target.role != 'gnb' or target.pod_name is None or target.read_container is None:
            raise EvidenceConflict('native_source_not_bound')
        at = self.clock()
        budget = self.budget(deadline)
        args = ['exec', target.pod_name, '-c', target.read_container, '--',
                'python', '-S', '-c', LOOPBACK_PAIR_SCRIPT,
                f'http://127.0.0.1:{target.port}{MEMBERSHIP_PATHS["gnb"]}',
                f'http://127.0.0.1:{target.port}{PATHS["gnb"]}', str(budget)]
        values = strict_json(self.run(KubeadmReadKind.NATIVE_PROBE, args, deadline=deadline, response_count=2))
        if type(values) is not list or len(values) != 2:
            raise EvidenceIntegrityFault('native_pair_response_malformed')
        received = self.clock()
        return tuple((value, at, received) for value in values)

    def process(self, target, *, deadline):
        if target.pod_name is None:
            raise EvidenceConflict('native_source_not_bound')
        if target.role == 'smf':
            raise ValueError('SMF process identity comes from its atomic BootEpoch')
        supervised = target.role == 'amf'
        command = (['sh', '-ec', SUPERVISED_PROCESS_PROBE, 'process-probe', target.process_executable]
                   if supervised else ['sh', '-ec', PROCESS_PROBE])
        raw = self.run(KubeadmReadKind.PROCESS, ['exec', target.pod_name, '-c', target.container,
                       '--', *command], deadline=deadline)
        lines = raw.strip().splitlines()
        try:
            if len(lines) != 3 or lines[0] != target.process_executable:
                raise EvidenceConflict('native_process_executable_mismatch')
            # /proc/stat comm may contain spaces and parentheses; tail starts at state.
            match = re.fullmatch(r'([1-9][0-9]*) \(.*\) (.*)', lines[1])
            fields = match.group(2).split() if match else []
            if len(fields) < 20 or not fields[19].isdigit() or int(fields[19]) <= 0 or str(UUID(lines[2])) != lines[2]:
                fail('native_process_epoch_unavailable')
            if not supervised and match.group(1) != '1':
                fail('native_process_epoch_unavailable')
            return lines[2] + (':' + match.group(1) if supervised else '') + ':' + fields[19] + ':' + lines[0]
        except (ValueError, TypeError):
            fail('native_process_epoch_unavailable')

from backend.onprem.core.time_codec import iso_datetime
from dataclasses import asdict

from backend.onprem.domain.evidence.registration import (BINARY, CAPABILITY, MAX_REQUESTED_SLICES, SOCKET, RegistrationCorroboration,
    RegistrationOnlyProfile, native_snapshot, nssai_authorization_ready)
from backend.onprem.domain.evidence.registration import (
    RegistrationPopulationEvidence,
    RegistrationEvidence,
    RegistrationEvidenceConfig,
    RegistrationSourceReceipt,
    RegistrationEvidenceUnavailable,
    digest,
)
from backend.onprem.runtime.ue.population import _PopulationRegistrationObservationMixin


# The managed process initializes at revision 1 and advances at NAS begin
# and successful completion. Session operations use subsequent revisions.
_INITIAL_REGISTRATION_REVISION = 3


class RegistrationEvidenceReader(
    _PopulationRegistrationObservationMixin,
):
    def __init__(self, driver, configuration, *, registration_profile=None, clock=time.time, monotonic=time.monotonic):
        profile = registration_profile if registration_profile is not None else getattr(driver, 'registration_profile', None)
        if (type(configuration) is not RegistrationEvidenceConfig
                or profile is not None and type(profile) is not RegistrationOnlyProfile
                or not callable(getattr(driver, 'read_runner', None))):
            raise ValueError('Commissioned registration driver and typed evidence configuration required')
        # A plain typed read driver needs neither resident mutation capabilities
        # nor fake artifact/prepare callbacks. Do not install mutation ports on it.
        from backend.onprem.runtime.ue.registration_driver import RegistrationTransport
        self.registration_profile = profile
        # A zero-UE infrastructure census has no UE-control authorization. Its
        # only usable entry point is the separately fenced phase reader below.
        self.registration_control = RegistrationTransport(driver, profile) if profile is not None else None
        source = getattr(driver, 'gnb_topology_reader', None)
        topology = source() if source else getattr(driver, 'gnb_topology', None)
        if topology is not None:
            configuration = topology.evidence_config(configuration, driver.read_pods())
        self.driver, self.config = driver, configuration
        self.clock, self.monotonic = clock, monotonic
        self.transport = RegistrationEvidenceTransport(driver, configuration, clock=clock, monotonic=monotonic)

    def _validate_observed_at(self, observed_at):
        import math
        now = self.clock()
        if (any(type(n) not in (int, float) or not math.isfinite(n) for n in (observed_at, now))
                or observed_at > now):
            raise EvidenceIntegrityFault('source_clock_invalid')

    def _source_receipt(self, **values):
        return RegistrationSourceReceipt(**values)

    def _corroboration(self, *values):
        return RegistrationCorroboration(*values)

    def _population_frame(self, *values):
        return RegistrationPopulationEvidence(*values)

    def _physical_current(self, proof):
        self._validate_observed_at(proof.observed_at)
        return True

    def _native(self, name, supi, pods, deadline, *, require_registered=True):
        if self.registration_profile is None or self.registration_control is None:
            raise EvidenceIntegrityFault('native_ue_registration_profile_required')
        identity = self.registration_control.identity(pods.get(name, {}), supi, expected_name=name)
        raw = self._native_status_read(name, deadline)
        return self._native_projection(raw, supi, identity, require_registered=require_registered)

    def _native_status_read(self, name, deadline):
        """Fixed native READ leaf; no Pod/profile qualification or SQLite."""
        budget_ms = int(self.transport.budget(deadline) * 1000)
        if budget_ms < 1:
            fail('read_deadline_expired')
        return self.transport.run(KubeadmReadKind.NATIVE_PROBE,
            ['exec', name, '-c', 'ue', '--', BINARY, 'ue-control', 'status', '--socket', SOCKET,
             '--timeout-ms', str(budget_ms)], deadline=deadline)

    def _native_projection(self, raw, supi, identity, *, require_registered):
        value = native_snapshot(raw, supi=supi, services=self.registration_profile.services(supi))
        if require_registered and value['registrationState'] != 'registered':
            fail('native_ue_not_registered')
        return value, identity

    def _bounded_native_reads(self, values, operation, deadline):
        return bounded_native_reads(values, operation, deadline, self.transport.budget)

    def _population_native_batch(self, bindings, pods, deadline):
        """Qualify captured identities and returned bytes on this caller thread."""
        identities, rows, readable = {}, {}, []
        for name, supi in bindings:
            try:
                identities[supi] = self.registration_control.identity(pods.get(name, {}), supi, expected_name=name)
            except EvidenceUnavailable:
                rows[supi] = (None, 'native_ue_identity_unavailable')
            except (KeyError, TypeError, ValueError, AttributeError):
                rows[supi] = (None, 'native_ue_projection_malformed')
            else:
                readable.append((name, supi))
        raw = self._bounded_native_reads(readable, lambda row: self._native_status_read(row[0], deadline), deadline)
        for (_, supi), body in zip(readable, raw):
            try:
                rows[supi] = (self._native_projection(body, supi, identities[supi],
                    require_registered=not self.config.membership_census), None)
            except RegistrationEvidenceUnavailable as exc:
                rows[supi] = (None, exc.reason)
            except EvidenceUnavailable:
                rows[supi] = (None, 'native_ue_identity_unavailable')
            except (KeyError, TypeError, ValueError, AttributeError):
                rows[supi] = (None, 'native_ue_projection_malformed')
        return rows

    def _amf(self, value, supi):
        # Pinned AMF returns null for an empty pool; absence cannot prove a UE
        # deregistered because the Range endpoint is not a complete atomic cut.
        if value is None:
            fail('amf_registration_missing')
        if type(value) is not list or len(value) > 100000:
            raise EvidenceIntegrityFault('amf_context_schema_invalid')
        seen = set()
        selected = None
        for row in value:
            if (type(row) is not dict or not isinstance(row.get('Supi'), str)
                    or not re.fullmatch(r'imsi-[0-9]{15}', row['Supi'])
                    or row.get('AccessType') != '3GPP_ACCESS' or row['Supi'] in seen):
                raise EvidenceIntegrityFault('amf_context_identity_invalid')
            seen.add(row['Supi'])
            if row['Supi'] == supi:
                selected = row
        if selected is None:
            fail('amf_registration_missing')
        if selected.get('CmState') not in {'CONNECTED', 'IDLE'}:
            fail('amf_ue_connection_not_current')
        if (any(not isinstance(selected.get(k), str) or not selected[k] for k in ('Mcc', 'Mnc', 'Tac', 'Guti'))
                or selected['Mcc'] + selected['Mnc'] != self.config.plmn):
            fail('amf_registration_scope_or_projection_incomplete')
        if 'PduSessions' not in selected:
            fail('amf_session_projection_missing')
        sessions = selected['PduSessions']
        if sessions is not None and type(sessions) is not list:
            raise EvidenceIntegrityFault('amf_session_projection_invalid')
        return selected

    def _ran(self, value, supi, target=None):
        if type(value) is not dict or type(value.get('gnbInfo')) is not dict:
            raise EvidenceIntegrityFault('ran_context_schema_invalid')
        info = value['gnbInfo']
        gnb_id, gnb_name = self.config.gnb_scope(target)
        if (info.get('gnbId') != gnb_id or info.get('gnbName') != gnb_name
                or info.get('plmnId') != self.config.plmn or type(info.get('ranUeList')) is not list
                or len(info['ranUeList']) > 100000):
            raise EvidenceIntegrityFault('ran_native_identity_invalid')
        seen = set()
        for row in info['ranUeList']:
            if type(row) is not dict or not isinstance(row.get('imsi'), str) or not re.fullmatch(r'(?:imsi-)?[0-9]{15}', row['imsi']):
                raise EvidenceIntegrityFault('ran_context_identity_invalid')
            canonical = 'imsi-' + row['imsi'].removeprefix('imsi-')
            if canonical in seen:
                raise EvidenceIntegrityFault('ran_context_identity_duplicate')
            seen.add(canonical)
        if supi not in seen:
            fail('ran_registration_missing')
        return (info['gnbId'], info['gnbName'], info['plmnId'], tuple(sorted(seen)))

    def _smf(self, value):
        if (type(value) is not dict or set(value) != {'SchemaVersion', 'InventoryComplete', 'Consistency',
                'Count', 'Contexts', 'BootEpoch', 'ObservedAt'} or value.get('SchemaVersion') != 'cityverse.smf-oam/v2'
                or value.get('InventoryComplete') is not True
                or value.get('Consistency') != 'atomic-membership-and-projection'
                or type(value.get('Count')) is not int or value['Count'] < 0
                or type(value.get('Contexts')) is not list or value['Count'] != len(value['Contexts'])
                or value['Count'] > 100000):
            fail('complete_atomic_smf_context_census_unavailable')
        try:
            epoch = UUID(value['BootEpoch'])
            if epoch.version != 4 or str(epoch) != value['BootEpoch']:
                raise EvidenceIntegrityFault('smf_process_epoch_invalid')
            stamp = value['ObservedAt']
            if not isinstance(stamp, str) or not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z', stamp):
                raise EvidenceIntegrityFault('smf_source_timestamp_invalid')
            observed = iso_datetime(stamp).timestamp()
        except (ValueError, KeyError, TypeError):
            fail('smf_process_epoch_or_clock_unavailable')
        self._validate_observed_at(observed)
        seen, identities = set(), set()
        required = {'SmContextRef', 'Supi', 'PDUSessionID', 'Dnn', 'Sst', 'Sd', 'AnType', 'PDUAddress', 'UpCnxState'}
        for row in value['Contexts']:
            if (type(row) is not dict or not required <= set(row) or not set(row) <= required | {'SessionRule', 'Tunnel'}
                    or any(type(row[k]) is not str for k in required)
                    or any(type(row[k]) is not dict for k in ('SessionRule', 'Tunnel') if k in row)
                    or not isinstance(row['Supi'], str) or not re.fullmatch(r'imsi-[0-9]{15}', row['Supi'])
                    or not isinstance(row['SmContextRef'], str) or not row['SmContextRef']
                    or not isinstance(row['PDUSessionID'], str) or not re.fullmatch(r'[0-9]+', row['PDUSessionID'])
                    or not 1 <= int(row['PDUSessionID']) <= 15 or row['SmContextRef'] in seen
                    or (row['Supi'], row['PDUSessionID']) in identities):
                # An uninitialized/inflight context is not proof of zero.
                raise EvidenceIntegrityFault('smf_context_projection_incomplete_or_duplicate')
            seen.add(row['SmContextRef']); identities.add((row['Supi'], row['PDUSessionID']))
        canonical = sorted(value['Contexts'], key=lambda r: r['SmContextRef'])
        return epoch.hex, observed, canonical

    def _membership(self, target, value):
        """Validate the native atomic membership cut, not a positive OAM list."""
        fields = {'SchemaVersion', 'Complete', 'Consistency', 'BootEpoch', 'Revision',
                  'ObservedAt', 'Scope', 'Members', 'InflightCount', 'MemberCount', 'ContextCount'}
        scope = {'AccessType': '3GPP_ACCESS', 'Plmn': self.config.plmn}
        if target.role == 'gnb':
            gnb_id, gnb_name = self.config.gnb_scope(target)
            scope.update(GnbId=gnb_id, GnbName=gnb_name)
        schema = 'cityverse.' + ('amf' if target.role == 'amf' else 'ran') + '-membership/v1'
        if (type(value) is not dict or set(value) != fields or value['SchemaVersion'] != schema
                or value['Complete'] is not True or value['Consistency'] != 'atomic-membership'
                or value['Scope'] != scope or type(value['Revision']) is not int or value['Revision'] < 0
                or type(value['InflightCount']) is not int or value['InflightCount'] < 0
                or value['InflightCount'] != 0
                or type(value['MemberCount']) is not int or type(value['ContextCount']) is not int
                or type(value['Members']) is not list or len(value['Members']) > 100000
                or value['MemberCount'] != len(value['Members']) or value['ContextCount'] != value['MemberCount']
                or any(type(s) is not str or not re.fullmatch(r'imsi-[0-9]{15}', s) for s in value['Members'])
                or value['Members'] != sorted(value['Members'])
                or len(set(value['Members'])) != len(value['Members'])):
            fail('atomic_registration_membership_unavailable')
        try:
            epoch = UUID(value['BootEpoch'])
            if epoch.version != 4 or str(epoch) != value['BootEpoch']:
                raise ValueError()
            stamp = value['ObservedAt']
            if type(stamp) is not str or not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z', stamp):
                raise ValueError()
            observed = iso_datetime(stamp).timestamp()
        except (ValueError, TypeError, AttributeError):
            raise EvidenceIntegrityFault('registration_membership_epoch_or_clock_invalid')
        self._validate_observed_at(observed)
        return dict(value, Members=sorted(value['Members']), ObservedAt=None), observed

    def observe(self, name, supi, *, deadline):
        """Synchronous production read port; caller may run it in asyncio.to_thread.

        Success proves positive per-UE registration plus a complete commissioned
        SMF census. Missing evidence raises a bounded reason, never an empty proof.
        """
        try:
            return self._observe(name, supi, deadline=deadline)
        except RegistrationEvidenceUnavailable:
            raise
        except EvidenceUnavailable:
            fail('native_ue_or_source_evidence_unavailable')
        except (KeyError, TypeError, ValueError, AttributeError):
            raise EvidenceIntegrityFault('native_source_projection_malformed')

    def _observe(self, name, supi, *, deadline):
        started_at = self.clock()
        pods = self.transport.pods(deadline=deadline)
        native, ue_identity = self._native(name, supi, pods, deadline)
        identities, processes, captures, receipts = {}, {}, {}, []
        for target in self.config.targets:
            identities[target.logical_id] = self.transport.identity(pods.get(target.pod_name, {}), target)
            if target.role != 'smf':
                processes[target.logical_id] = self.transport.process(target, deadline=deadline)
        for phase in ('opening', 'closing'):
            phase_values = {}
            for target in self.config.targets:
                value, request_at, received_at = self.transport.read(target, deadline=deadline)
                observed_at = request_at
                if target.role == 'amf':
                    projection = self._amf(value, supi)
                elif target.role == 'gnb':
                    try:
                        projection = self._ran(value, supi, target)
                    except RegistrationEvidenceUnavailable as exc:
                        # With several deployed gNBs the UE is absent from all but one.
                        if not self.config.additional_gnbs or exc.reason != 'ran_registration_missing':
                            raise
                        projection = None
                else:
                    epoch, observed_at, projection = self._smf(value)
                    if phase == 'closing' and processes.get(target.logical_id) != epoch:
                        fail('smf_process_restarted_during_census')
                    processes[target.logical_id] = epoch
                self._validate_observed_at(observed_at)
                phase_values[target.logical_id] = projection
                receipts.append(self._source_receipt(
                    source={'amf': 'free5gc-v4.2.2:registered-ue-context', 'gnb': 'free-ran-ue:api/gnb/info',
                            'smf': 'cityverse.smf-oam/v2:all-contexts'}[target.role],
                    target_id=target.logical_id, pod_identity=identities[target.logical_id],
                    process_incarnation=processes[target.logical_id], observed_at=observed_at, received_at=received_at,
                    body_sha256=digest(value)))
            captures[phase] = phase_values
        if captures['opening'] != captures['closing']:
            fail('native_membership_or_projection_changed')
        serving = [t.logical_id for t in self.config.gnb_targets if captures['closing'][t.logical_id] is not None]
        if not serving:
            fail('ran_registration_missing')
        if len(serving) != 1:
            raise EvidenceIntegrityFault('ran_registration_ambiguous')
        closing = self.transport.pods(deadline=deadline)
        for target in self.config.targets:
            if self.transport.identity(closing.get(target.pod_name, {}), target) != identities[target.logical_id]:
                fail('native_pod_or_container_restarted')
            if target.role != 'smf' and self.transport.process(target, deadline=deadline) != processes[target.logical_id]:
                fail('native_process_restarted')
        native_close, close_ue_identity = self._native(name, supi, closing, deadline)
        if ue_identity != close_ue_identity or native != native_close:
            fail('native_ue_incarnation_or_state_changed')
        final_pods = self.transport.pods(deadline=deadline)
        if self.registration_control.identity(final_pods.get(name, {}), supi, expected_name=name) != ue_identity:
            fail('native_ue_pod_changed_at_closing_fence')
        for target in self.config.targets:
            if self.transport.identity(final_pods.get(target.pod_name, {}), target) != identities[target.logical_id]:
                fail('native_source_changed_at_closing_fence')
        self.transport.budget(deadline)
        self._validate_observed_at(started_at)
        for receipt in receipts:
            self._validate_observed_at(receipt.observed_at)
        contexts = [r for target in self.config.smfs for r in captures['closing'][target.logical_id]]
        if len({(r['Supi'], r['PDUSessionID']) for r in contexts}) != len(contexts):
            raise EvidenceIntegrityFault('duplicate_session_across_smf_instances')
        ue_contexts = tuple(row for row in contexts if row['Supi'] == supi)
        counts = len(ue_contexts)
        # AMF reporting a session absent from the complete SMF snapshot is not zero.
        if len(captures['closing'][self.config.amf.logical_id]['PduSessions'] or []) != counts:
            raise EvidenceUnavailable('amf_smf_session_projection_disagrees')
        refs = {role: 'sha256:' + digest([asdict(r) for r in receipts if r.target_id in
                {t.logical_id for t in self.config.targets if t.role == role}]) for role in ('amf', 'gnb', 'smf')}
        observed = min(started_at, *(r.observed_at for r in receipts))
        proof = self._corroboration(supi, native['incarnation'], observed, True, True, counts,
            refs['amf'], refs['gnb'], refs['smf'], self.registration_profile.services(supi))
        reference = 'sha256:' + digest(dict(config=asdict(self.config), native=native, ueIdentity=ue_identity,
                                           sources=[asdict(r) for r in receipts]))
        return RegistrationEvidence(proof, native, ue_identity, reference, tuple(receipts), len(contexts), serving[0],
                                    ue_contexts)

    def _registration_bindings(self, bindings):
        if (type(bindings) not in (tuple, list) or len(bindings) > 100000
                or any(type(row) not in (tuple, list) or len(row) != 2
                       or type(row[0]) is not str or not re.fullmatch(r'cv-ue-g[1-9][0-9]*-[0-9]+', row[0])
                       or type(row[1]) is not str or not re.fullmatch(r'imsi-[0-9]{15}', row[1]) for row in bindings)):
            raise EvidenceIntegrityFault('population_binding_invalid')
        normalized = tuple(sorted(tuple(row) for row in bindings))
        if (len({name for name, _ in normalized}) != len(normalized)
                or len({supi for _, supi in normalized}) != len(normalized)):
            raise EvidenceConflict('population_roster_differs_from_profile')
        return normalized

    def observe_registration_batch(self, bindings, *, roster, deadline, checkpoints=None):
        """Bracket selected UE probes with shared native sources and roster checks."""
        try:
            if self.registration_profile is None or not self.config.membership_census:
                raise EvidenceIntegrityFault('native_batch_registration_sources_required')
            bindings = self._registration_bindings(bindings)
            roster = self._registration_bindings(roster)
            if (not bindings or not set(bindings) <= set(roster)
                    or {supi for _, supi in roster} != {supi for supi, _ in self.registration_profile.authorizations}):
                raise EvidenceConflict('population_roster_differs_from_profile')
            return self._observe_population(bindings, deadline, roster=roster, checkpoints=checkpoints)
        except RegistrationEvidenceUnavailable:
            raise
        except EvidenceUnavailable:
            fail('native_population_or_source_evidence_unavailable')
        except (KeyError, TypeError, ValueError, AttributeError):
            raise EvidenceIntegrityFault('native_population_projection_malformed')

    def observe_native_registration_batch(self, targets, *, deadline):
        """Observe local NAS completion on the committed Pods for slot release."""
        metadata = getattr(self.transport.driver, '_metadata_pod_reader', None)

        def capture_pods():
            if len(targets) == 1 and metadata is not None:
                # Slot release is scoped to a single committed Pod. The final
                # registration observation still checks namespace membership.
                name = targets[0][0]
                return {name: metadata.pod(name, deadline=deadline)}
            return self.transport.pods(deadline=deadline)

        opening = capture_pods()

        def read(target):
            name, supi, uid = target
            pod = opening.get(name, {})
            if pod.get('metadata', {}).get('uid') != uid:
                return None
            try:
                identity = self.registration_control.identity(pod, supi, expected_name=name)
                raw = self._native_status_read(name, deadline)
                if len(raw.encode()) > 131072:
                    return None
                value = strict_json(raw)
                if (type(value) is not dict or value.get('schemaVersion') != 'cityverse.ue-control/v1'
                        or value.get('capability') != CAPABILITY or value.get('supi') != supi
                        or value.get('registrationState') != 'registered'
                        or type(value.get('incarnation')) is not str
                        or not re.fullmatch(r'[0-9a-f]{32}', value['incarnation'])
                        or type(value.get('revision')) is not int or value['revision'] < 1):
                    return None
                return identity, value
            except (EvidenceUnavailable, TypeError, ValueError):
                return None

        reads = self._bounded_native_reads(targets, read, deadline)
        closing = capture_pods()
        result = {}
        for (name, supi, uid), observed in zip(targets, reads):
            if observed is None:
                old = self._resident_pod_state(name, supi, opening.get(name))
                current = self._resident_pod_state(name, supi, closing.get(name))
                if old == current and current is not None and current[0] == uid and current[1] in {'Failed', 'Succeeded'}:
                    result[name] = dict(state='failed', pod_uid=uid,
                                        evidence_ref='sha256:' + digest(dict(pod=name, terminal=current)))
                continue
            identity, value = observed
            try:
                current = self.registration_control.identity(closing.get(name, {}), supi, expected_name=name)
            except (EvidenceUnavailable, TypeError, ValueError):
                continue
            if current == identity and current[1] == uid:
                details = {field: value[field] for field in ('incarnation', 'revision')}
                for field in ('requestedNssai', 'allowedNssai'):
                    slices = value.get(field)
                    if (type(slices) is list and len(slices) <= MAX_REQUESTED_SLICES
                            and all(type(row) is dict and set(row) == {'sst', 'sd'}
                                    and type(row['sst']) is int and 0 <= row['sst'] <= 255
                                    and type(row['sd']) is str and re.fullmatch(r'[0-9a-f]{6}', row['sd'])
                                    for row in slices)):
                        details[field] = slices
                # The managed container registers once at startup (revision 3).
                # Bind reusable negotiation evidence to that exact container.
                if (value['revision'] == _INITIAL_REGISTRATION_REVISION and value.get('sessionState') == 'absent'
                        and nssai_authorization_ready(value, services=self.registration_profile.services(supi))):
                    details['pod_identity'] = list(identity)
                result[name] = dict(state='registered', pod_uid=uid,
                                    evidence_ref='sha256:' + digest(dict(pod=identity, native=value)),
                                    native_details=details)
        return result

    def _reuse_registration_checkpoints(self, bindings, checkpoints, pods, projections, members):
        reused = {}
        for name, supi in bindings:
            checkpoint = checkpoints.get(supi)
            if checkpoint is None:
                continue
            details, ref = checkpoint
            amf, amf_error = projections[self.config.amf.logical_id][supi]
            serving, ran_error = self._serving_gnb(projections, supi)
            if (details.get('revision') != _INITIAL_REGISTRATION_REVISION or not ref or amf_error or ran_error
                    or amf['CmState'] != 'CONNECTED' or amf['PduSessions']
                    or any(supi not in members[key]['Members']
                           for key in ('amf', self._member_key(serving)) if key in members)
                    or any(row['Supi'] == supi for target in self.config.smfs
                           for row in projections[target.logical_id])):
                continue
            pod = pods.get(name, {})
            if pod.get('spec', {}).get('restartPolicy') != 'Never':
                continue
            try:
                current = self.registration_control.identity(pod, supi, expected_name=name)
            except EvidenceUnavailable:
                continue
            if list(current) != details.get('pod_identity'):
                continue
            services = self.registration_profile.services(supi)
            native = dict(incarnation=details.get('incarnation'), revision=details['revision'],
                registrationState='registered', sliceAuthorizationVerified=True,
                authorizedServices=[asdict(service) for service in services],
                requestedNssai=details.get('requestedNssai'), allowedNssai=details.get('allowedNssai'))
            if nssai_authorization_ready(native, services=services):
                reused[supi] = ((native, current), None)
        return reused
