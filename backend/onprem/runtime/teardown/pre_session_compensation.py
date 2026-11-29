"""Compensate owned allocations without an established network session."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, is_fresh
from backend.onprem.domain.evidence.ue import never_started_pod as pending
from backend.onprem.runtime.teardown.recovery import RecoveryKind
from backend.onprem.runtime.teardown.recovery import read_journal as read_record
from backend.onprem.storage.core import sql_runtime as runtime_sql
from backend.onprem.storage.core.connection import open_db
from backend.onprem.storage.ue import records as state_records
from copy import deepcopy
import json
import math
import os
from pathlib import Path
import selectors
import stat
import subprocess
import time

from backend.onprem.domain.evidence.teardown import authority, native_zero, sha


UNSTARTED_TABLE = 'ue_unstarted_cancellation'
UNSTARTED_SOURCE = 'owned-never-started-allocation-cancel/v1'








def cri_list(binding, command, *, deadline):
    """Bounded fixed-argv all-state CRI inventory, with no inspect/env output."""
    if command not in ('pods', 'ps') or os.name != 'posix':
        raise EvidenceUnavailable('Explicit same-node CRI inventory is unavailable')
    tool, sock = Path(binding.crictl_path), Path('/run/containerd/containerd.sock')
    if (tool.is_symlink() or not tool.is_file() or tool.stat().st_uid != 0
            or tool.stat().st_mode & 0o022 or not os.access(tool, os.X_OK)
            or sock.is_symlink() or not sock.exists() or not stat.S_ISSOCK(sock.stat().st_mode)
            or sock.stat().st_uid != 0 or sock.stat().st_mode & 0o002):
        raise EvidenceIntegrityFault('Commissioned same-node CRI transport is unsafe')
    argv = [str(tool), '--runtime-endpoint', binding.runtime_endpoint, command]
    if command == 'ps':
        argv.append('-a')
    argv += ['-o', 'json']
    child = None
    try:
        child = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL, close_fds=True, env={'PATH': os.defpath})
        raw = bytearray()
        with selectors.DefaultSelector() as poll:
            os.set_blocking(child.stdout.fileno(), False)
            poll.register(child.stdout, selectors.EVENT_READ)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not poll.select(remaining):
                    raise TimeoutError()
                block = os.read(child.stdout.fileno(), min(16384, 4194305-len(raw)))
                if not block:
                    break
                raw.extend(block)
                if len(raw) > 4194304:
                    raise ValueError()
        remaining = deadline - time.monotonic()
        if remaining <= 0 or child.wait(timeout=remaining) != 0:
            raise ValueError()
        value = json.loads(raw)
        field = 'items' if command == 'pods' else 'containers'
        if not isinstance(value, dict) or not isinstance(value.get(field), list) or len(value[field]) > 10000:
            raise ValueError()
        return value[field]
    except Exception as error:
        if isinstance(error, (EvidenceConflict, EvidenceIntegrityFault)):
            raise
        raise EvidenceUnavailable('Complete bounded CRI all-state inventory unavailable') from None
    finally:
        if child is not None:
            if child.poll() is None:
                child.kill()
            try:
                child.wait(timeout=1)
            finally:
                child.stdout.close()


def cri_absence(source, pins, *, read=cri_list):
    reader = source.host_process_reader
    if reader is None:
        raise EvidenceIntegrityFault('Commissioned same-node CRI identity reader is required')
    binding = reader.binding
    if any(p['node'] != binding.node_name for p in pins):
        raise EvidenceConflict('Unstarted cohort is outside commissioned same-node CRI scope')
    deadline, opening = time.monotonic()+8, time.time()
    boot = reader._node(deadline=deadline)
    try:
        local_boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        hostname = os.uname().nodename
    except Exception as error:
        if isinstance(error, (EvidenceConflict, EvidenceIntegrityFault)):
            raise
        raise EvidenceUnavailable('Same host runtime identity unavailable') from None
    if boot != local_boot or hostname != binding.node_name:
        raise EvidenceConflict('CRI inventory is not on the exact commissioned native Node')
    first = read(binding, 'pods', deadline=deadline)
    containers = read(binding, 'ps', deadline=deadline)
    last = read(binding, 'pods', deadline=deadline)
    uids = {p['uid'] for p in pins}
    names = {(p['namespace'], p['name']) for p in pins}
    for row in [*first, *last]:
        metadata, labels = row.get('metadata', {}), row.get('labels', {})
        if (not isinstance(row.get('id'), str) or not row['id'] or not metadata.get('uid')
                or not metadata.get('namespace') or not metadata.get('name')):
            raise EvidenceIntegrityFault('Incomplete CRI sandbox identity')
        if (metadata['uid'] in uids or (metadata['namespace'], metadata['name']) in names
                or labels.get('io.kubernetes.pod.uid') in uids):
            raise EvidenceConflict('Unstarted cohort has native CRI sandbox history')
    for row in containers:
        labels = row.get('labels', {})
        if (not row.get('id') or not isinstance(labels, dict)
                or not labels.get('io.kubernetes.pod.uid') or not labels.get('io.kubernetes.pod.namespace')
                or not labels.get('io.kubernetes.pod.name')):
            raise EvidenceIntegrityFault('Incomplete CRI all-state container identity')
        if (labels['io.kubernetes.pod.uid'] in uids
                or (labels['io.kubernetes.pod.namespace'], labels['io.kubernetes.pod.name']) in names):
            raise EvidenceConflict('Unstarted cohort has native container execution history')
    if boot != reader._node(deadline=deadline) or time.monotonic() > deadline:
        raise EvidenceUnavailable('Native Node changed during CRI cancellation census')
    return {'source': 'same-node-cri-all-state-zero/v1', 'observed_at': opening,
            'closed_at': time.time(), 'node_uid': binding.node_uid, 'boot_id': boot,
            'pod_uids': sorted(uids)}


class UnstartedCancellation:
    recovery_kind = RecoveryKind.UNSTARTED
    source = UNSTARTED_SOURCE

    def validate_pod(self, pod):
        return pending(pod)

    def __init__(self, resources, adapter, snapshot, *, cri_reader=None):
        self.resources, self.adapter, self.snapshot = resources, adapter, deepcopy(snapshot)
        self.controller = resources.controller
        self.store, self.driver = self.controller.store, self.controller.driver
        self.cri_reader = cri_reader or cri_absence

    def authority(self):
        from backend.onprem.domain.scenarios.lifecycle import read_cleanup
        from backend.onprem.runtime.policy.absence import pre_established_device_actions
        from backend.onprem.domain.scenarios.readiness import (
            ServiceIntentTrafficLease,
            IntentTrafficDrainPermit,
        )
        owner = self.adapter.authority
        raw = owner.ledger.leases.intent_traffic_drain_authority(self.snapshot['roundId'])
        if (not raw or type(raw.get('lease')) is not ServiceIntentTrafficLease
                or type(raw.get('permit')) is not IntentTrafficDrainPermit):
            raise EvidenceUnavailable('Typed current unstarted cancellation authority unavailable')
        lease, permit = raw['lease'], raw['permit']
        permit.validate(lease, time.time())
        current = read_cleanup(owner.ledger)
        if (any(current.get(k) != self.snapshot.get(k) for k in ('roundId', 'requestId', 'generation'))
                or current.get('stage') != 'cleaning' or current.get('strategy') != 'none'
                or current.get('fleetLease') or current.get('connectivityEvidence') is not None
                or current.get('perUe') != []
                or not pre_established_device_actions(current)):
            raise EvidenceConflict('Exact never-connected owned round is required')
        traffic = owner.repository.current_intent_traffic(lease.intent_id, lease.owner_id)
        operation = owner.repository.operation(permit.release_operation_id, lease.owner_id)
        if (not traffic or traffic.get('receipt', {}).get('service_intent_traffic_lease') != lease.to_dict()
                or operation.get('intent_id') != lease.intent_id or operation.get('revision') != lease.intent_revision
                or operation.get('kind') != 'release' or operation.get('status') not in {'running', 'recovery_required'}
                or operation.get('policy_restoration_complete') is not True
                or operation.get('admissions_closed') is not True or operation.get('receipts')
                or operation.get('release_purpose', 'full_release') != 'full_release'
                or owner.repository.other_current_policy_sessions(lease.intent_id)):
            raise EvidenceUnavailable('Current owner policy and release fences are incomplete')
        with open_db(owner.repository.path, mode='ro', timeout=3) as db:
            row = state_records.execute(db, runtime_sql.Query.SELECT_LEASES_CHECK, ('intent:'+lease.intent_id,)).fetchone()
        if row != (permit.release_operation_id,):
            raise EvidenceConflict('Unstarted cancellation lost its exact resource lease')
        original = self.store.read_generation(current['generation'])
        if original is None:
            raise EvidenceUnavailable('Original cancellation allocation unavailable')
        digest = authority(lease, permit, current['generation'], original['allocation'], current, time.time())
        live = self.store.current()
        with self.store.connect() as db:
            record = read_record(db, kind=self.recovery_kind)
        if live['generation'] != original['generation']:
            if (not record or record.get('state') != 'completed' or record.get('zero_generation') != live['generation']
                    or record['binding']['allocation_sha256'] != digest or live['allocation'] or any(live['desired'].values())):
                raise EvidenceConflict('Unstarted cancellation generation changed')
        elif sha(live['allocation']) != digest:
            raise EvidenceConflict('Current allocation identity changed')
        binding = {'source': self.source, 'round_id': current['roundId'], 'generation': original['generation'],
                   'allocation_sha256': digest, 'lease': lease.to_dict(),
                   'release_operation_id': permit.release_operation_id}
        if record and record.get('state') == 'completed' and record.get('binding') != binding:
            record = None  # A different completed historical command grants nothing.
        if record and record.get('state') != 'completed' and record.get('binding') != binding:
            raise EvidenceConflict('Foreign pending unstarted cancellation')
        return binding, original, record

    def cohort(self, original, record=None):
        from backend.onprem.domain.city.population import shards
        from backend.onprem.domain.evidence.identity import sealed_container_fields
        if getattr(self.driver, 'backend', None) != 'free-ran-ue' or self.driver.device_profile is None:
            raise EvidenceIntegrityFault('Only the current typed FreeRAN device driver may cancel an unstarted allocation')
        expected = {}
        for index, unit in enumerate(shards(original['allocation'], self.driver.batch_size)):
            manifest = self.driver.pod_manifest(original['generation'], unit.get('podIndex', index), unit)
            expected[manifest['metadata']['name']] = manifest
        values = self.driver.read_pods()
        if (not isinstance(values, dict) or not isinstance(values.get('items'), list)
                or values.get('metadata', {}).get('continue') or len(values['items']) > 4096):
            raise EvidenceUnavailable('Complete unstarted Pod inventory required')
        pods = [p for p in values['items'] if p.get('metadata', {}).get('labels', {}).get('cityverse.io/managed-by') == 'onprem-ue-controller']
        names = {p.get('metadata', {}).get('name') for p in pods}
        if len(names) != len(pods) or names-set(expected):
            raise EvidenceConflict('Foreign native UE Pod blocks unstarted cancellation')
        pins = record['pods'] if record else []
        if record is None and names != set(expected):
            raise EvidenceIntegrityFault('Missing unjournalled Pod is not never-started proof')
        pin_by_name = {p['name']: p for p in pins}
        if record and set(pin_by_name) != set(expected):
            raise EvidenceConflict('Durable cancellation cohort changed')
        observed = []
        for pod in pods:
            meta, spec = pod['metadata'], pod['spec']
            reference = expected[meta['name']]
            if (meta.get('namespace') != self.driver.namespace
                    or any(meta.get('labels', {}).get(k) != v for k, v in reference['metadata']['labels'].items())
                    or any(meta.get('annotations', {}).get(k) != v for k, v in reference['metadata'].get('annotations', {}).items())
                    or any(spec.get(k) != reference['spec'].get(k) for k in ('volumes', 'nodeSelector', 'securityContext'))
                    or any(spec.get(k) for k in ('hostNetwork', 'hostPID', 'hostIPC', 'shareProcessNamespace'))):
                raise EvidenceConflict('Unstarted Pod current launch ownership differs')
            for field in ('containers', 'initContainers'):
                wanted = {c['name']: c for c in reference['spec'].get(field, [])}
                actual = {c['name']: c for c in spec.get(field, [])}
                if (len(actual) != len(spec.get(field, [])) or set(actual) != set(wanted)
                        or any(not sealed_container_fields(actual[n], c,
                            ('image', 'command', 'args', 'env', 'envFrom', 'volumeMounts', 'securityContext'))
                            for n, c in wanted.items())):
                    raise EvidenceConflict('Unstarted container launch contract differs')
            uid, _ = self.validate_pod(pod)
            pin = {'name': meta['name'], 'uid': uid, 'namespace': meta['namespace'], 'node': spec['nodeName']}
            if record and pin_by_name.get(meta['name']) != pin:
                raise EvidenceConflict('Unstarted Pod UID/Node changed')
            observed.append(pin)
        return pods, sorted(pins or observed, key=lambda p: p['name'])

    def native(self, original, pins, *, after=0):
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=4) as pool:
            live_generation = self.store.current()['generation']
            evidence = pool.submit(self.controller.adapter.observe_release, live_generation)
            ran = pool.submit(self.resources._ran_context_proof)
            quiet = pool.submit(self.resources.policy_quiet)
            cri = pool.submit(self.cri_reader, self.adapter.source, pins)
            proof_clock = native_zero(evidence.result(), live_generation, original['allocation'])
            ran_proof, is_quiet, cri_proof = ran.result(), quiet.result(), cri.result()
        if is_quiet is not True or not ran_proof['observed']:
            raise EvidenceUnavailable('Independent policy/RAN quiescence is required')
        for at in [proof_clock, *ran_proof['observed'], cri_proof['observed_at'], cri_proof['closed_at']]:
            if (type(at) not in (int, float) or not math.isfinite(at)
                    or at < after-.000001 or not is_fresh(at, time.time(), EVIDENCE_WINDOW)):
                raise EvidenceUnavailable('Unstarted cancellation evidence expired')
        if (cri_proof.get('source') != 'same-node-cri-all-state-zero/v1'
                or cri_proof.get('pod_uids') != sorted(p['uid'] for p in pins)):
            raise EvidenceConflict('Exact all-state CRI cancellation scope is required')
        return min(proof_clock, *ran_proof['observed'], cri_proof['observed_at'])

    def inspect(self):
        binding, original, record = self.authority()
        pods, pins = self.cohort(original, record)
        self.native(original, pins)
        closing, closing_pins = self.cohort(original, record)
        if pins != closing_pins or [(p['metadata']['uid'], p['metadata']['resourceVersion']) for p in pods] != [
                (p['metadata']['uid'], p['metadata']['resourceVersion']) for p in closing]:
            raise EvidenceUnavailable('Unstarted Pod changed during cancellation observation')
        self.authority()
        return binding, original, record, closing, pins

    def cancel(self, lease, permit, admission_guard):
        binding, original, record, pods, pins = self.inspect()
        if binding['lease'] != lease.to_dict() or binding['release_operation_id'] != permit.release_operation_id:
            raise EvidenceConflict('Foreign requested cancellation owner')
        if record and record.get('state') == 'completed':
            if pods:
                raise EvidenceConflict('Completed cancellation Pod reappeared')
            return self.store.current()['result']
        admission_guard()
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            state_records.execute(db, runtime_sql.Query.CREATE_UE_UNSTARTED_CANCELLATION_CANCEL)
            live = self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if live['generation'] != original['generation'] or sha(live['allocation']) != binding['allocation_sha256']:
                raise EvidenceConflict('Cancellation reservation generation CAS changed')
            if record is None:
                record = {'source': UNSTARTED_SOURCE, 'binding': binding, 'pods': pins, 'state': 'deleting'}
                state_records.execute(db, runtime_sql.Query.INSERT_UE_UNSTARTED_CANCELLATION_CANCEL, (json.dumps(record),))
            elif read_record(db, kind=RecoveryKind.UNSTARTED) != record:
                raise EvidenceConflict('Cancellation reservation journal changed')
        # Re-read a complete cohort/native census before each dispatch. The
        # conditional DELETE fences both replacement UID and same-UID status RV.
        for pin in pins:
            self.authority()
            current, _ = self.cohort(original, record)
            self.native(original, pins)
            matches = [p for p in current if p['metadata']['name'] == pin['name']]
            if not matches:
                continue  # Only an already journalled exact UID may be absent.
            pod = self.driver.read_pod(pin['name'])
            pending(pod)
            if (pod['metadata']['uid'] != pin['uid'] or pod != matches[0]):
                raise EvidenceConflict('Unstarted Pod changed immediately before DELETE')
            admission_guard()
            self.authority()
            self.driver.delete_unstarted_owned_pod(pod)
        # Do not infer absence from DELETE ACK. A visible terminating Pod or
        # any CRI history keeps the durable cancellation pending for recovery.
        closing, _ = self.cohort(original, record)
        if closing:
            raise EvidenceUnavailable('Unstarted cancellation awaits actual Pod absence')
        proof_clock = self.native(original, pins, after=time.time())
        if self.cohort(original, record)[0]:
            raise EvidenceConflict('Cancelled Pod reappeared after native readback')
        admission_guard()
        self.authority()
        from backend.onprem.domain.evidence.ue import blank_status
        from backend.onprem.core.settings import SLICES
        from backend.onprem.storage.ue.generations import HeldUERepository
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self.store._assert_recovery_clear(db, require_fresh=True)
            HeldUERepository.assert_no_held(db)
            PopulationTransitionJournal.assert_no_pending(db, allow_stop=True)
            live = self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if (live['generation'] != original['generation'] or sha(live['allocation']) != binding['allocation_sha256']
                    or read_record(db, kind=RecoveryKind.UNSTARTED) != record or not is_fresh(proof_clock, time.time(), EVIDENCE_WINDOW)):
                raise EvidenceConflict('Cancellation final generation/journal CAS changed')
            counts = dict.fromkeys(SLICES, 0)
            cursor = state_records.execute(db, runtime_sql.Query.INSERT_GENERATIONS_COMPENSATE, (json.dumps(counts), '[]', time.time(), '{}'))
            result = blank_status(cursor.lastrowid, counts)
            state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_STOP, (json.dumps(result), cursor.lastrowid))
            record = dict(record, state='completed', zero_generation=cursor.lastrowid,
                native_cri_absence_observed_at=proof_clock, receipt_kind='unstarted_allocation_cancelled')
            state_records.execute(db, runtime_sql.Query.UPDATE_UE_UNSTARTED_CANCELLATION_CANCEL, (json.dumps(record),))
        self.controller.verifier.reset()
        return result

from backend.onprem.domain.evidence.ue import native_ue_container as container, stopped_native_ue_pod as stopped_pod


TABLE = 'ue_unestablished_compensation'
SOURCE = 'owned-unestablished-process-compensation/v1'










class UnestablishedCompensation(UnstartedCancellation):
    """Reuse exact read-only owner/launch checks, not never-started evidence."""
    recovery_kind = RecoveryKind.UNESTABLISHED
    source = SOURCE
    POD_WAIT_SECONDS = 8
    COHORT_WAIT_SECONDS = 20

    def wait_stopped(self, pod, process, deadline):
        cutoff = min(deadline, time.monotonic()+self.POD_WAIT_SECONDS)
        while time.monotonic() < cutoff:
            try:
                current = self.driver.read_unestablished_pod(pod['metadata']['name'], deadline=cutoff)
                row = container(current)
                if (current['metadata']['uid'] != pod['metadata']['uid']
                        or current['metadata'].get('namespace') != pod['metadata'].get('namespace')
                        or current['spec'].get('nodeName') != pod['spec'].get('nodeName')
                        or row['containerID'] != process['container_id'] or row['imageID'] != process['image_id']):
                    raise EvidenceUnavailable('Termination readback changed UE incarnation')
                self.validate_pod(current)
                if 'terminated' in row['state']:
                    return stopped_pod(current)
            except (TimeoutError, OSError, subprocess.TimeoutExpired):
                raise EvidenceUnavailable('Compensation termination readback unavailable') from None
            time.sleep(min(.1, max(0, cutoff-time.monotonic())))
        raise EvidenceUnavailable('Uncertain TERM awaits process readback; signal is not resent')

    def validate_pod(self, pod):
        row = container(pod)
        digest = self.driver.image.split('@')[-1]
        if row['imageID'].split('@')[-1].removeprefix('docker-pullable://').removeprefix('containerd://') != digest:
            raise EvidenceConflict('Running UE immutable image differs from trusted driver pin')
        return pod['metadata']['uid'], pod['metadata']['resourceVersion']

    def quiet(self, original, *, after=0):
        from backend.onprem.core.time_codec import seconds
        evidence = self.controller.adapter.observe_release(original['generation'])
        at = native_zero(evidence, original['generation'], original['allocation'])
        ran = self.resources._ran_context_proof()
        pcf = self.resources.pcf_absence(self.snapshot)
        if (not ran.get('observed') or self.resources.policy_quiet() is not True
                or self.resources._traffic_absent(self.resources._pods()) is not True
                or not isinstance(pcf, dict) or pcf.get('source') != 'native-pcf-known-round'
                or pcf.get('available') is not True or pcf.get('knownRoundAbsent') is not True
                or pcf.get('nativeAbsenceObserved') is not True
                or pcf.get('globalSmInventoryComplete') is not False):
            raise EvidenceUnavailable('Independent network/policy/traffic absence required')
        # The PCF reader independently binds its known original scope. Verify
        # that binding here too; never accept merely an arbitrary zero response.
        from backend.onprem.runtime.policy.absence import PcfRoundAbsence
        expected = PcfRoundAbsence(self.driver, None,
            generation_reader=self.store.read_generation)._allocation_scope(self.snapshot)
        if (pcf.get('scope') != expected or pcf.get('amQueries') != len({r['supi'] for r in expected['bindings']})
                or pcf.get('knownSmQueries') != len(expected['bindings'])):
            raise EvidenceConflict('Compensation PCF original cohort scope differs')
        clocks = [at, *ran['observed'], seconds(pcf.get('observedAt'))]
        if any(type(t) not in (int, float) or not math.isfinite(t) or t < after-.000001
               or not is_fresh(t, time.time(), EVIDENCE_WINDOW) for t in clocks):
            raise EvidenceUnavailable('Compensation absence evidence is stale')
        return min(clocks)

    def inspect(self):
        binding, original, record = self.authority()
        pods, pins = self.cohort(original, record)
        if original.get('lastEstablishedAt') or any(original['result'].get(k, 0) for k in ('registered', 'pduEstablished', 'trafficVerified')):
            raise EvidenceConflict('Established allocation requires normal native drain')
        if record is None and (not pods or any(p['metadata'].get('deletionTimestamp')
                or 'running' not in container(p)['state'] for p in pods)):
            raise EvidenceConflict('Initial compensation requires actual running owned UE processes')
        self.quiet(original)
        self.authority()
        return binding, original, record, pods, pins

    def _save(self, record, original, expected=None):
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            state_records.execute(db, runtime_sql.Query.CREATE_UE_UNESTABLISHED_COMPENSATION_SAVE)
            live = self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if (live['generation'] != original['generation'] or sha(live['allocation']) != record['binding']['allocation_sha256']
                    or read_record(db, kind=RecoveryKind.UNESTABLISHED) != expected):
                raise EvidenceConflict('Compensation journal/generation CAS changed')
            state_records.execute(db, runtime_sql.Query.INSERT_UE_UNESTABLISHED_COMPENSATION_SAVE, (json.dumps(record),))

    def compensate(self, lease, permit, guard):
        deadline = time.monotonic()+self.COHORT_WAIT_SECONDS
        binding, original, record, pods, pins = self.inspect()
        if binding['lease'] != lease.to_dict() or binding['release_operation_id'] != permit.release_operation_id:
            raise EvidenceConflict('Foreign requested compensation')
        if record and record['state'] == 'completed':
            if pods:
                raise EvidenceConflict('Completed compensation cohort reappeared')
            return self.store.current()['result']
        if record is None:
            processes = {p['metadata']['name']: {'identity': self.driver.unestablished_process(p),
                'container_id': container(p)['containerID'], 'image_id': container(p)['imageID'], 'signal_reserved': False} for p in pods}
            record = {'source': SOURCE, 'binding': binding, 'pods': pins, 'processes': processes, 'state': 'stopping'}
            guard(); self.authority(); self._save(record, original)
        for pin in pins:
            current, _ = self.cohort(original, record)
            matches = [p for p in current if p['metadata']['name'] == pin['name']]
            process = record['processes'][pin['name']]
            if not matches:
                if record['state'] != 'deleting':
                    raise EvidenceConflict('Process disappeared before terminal readback')
                continue
            pod = matches[0]; ue = container(pod)
            if ue['containerID'] != process['container_id'] or ue['imageID'] != process['image_id']:
                raise EvidenceConflict('Compensation UE container changed')
            if 'running' in ue['state']:
                if time.monotonic() >= deadline:
                    raise EvidenceUnavailable('Compensation cohort termination deadline exceeded')
                if not process['signal_reserved']:
                    self.quiet(original); guard(); self.authority()
                    if time.monotonic() >= deadline:
                        raise EvidenceUnavailable('Compensation cohort termination deadline exceeded')
                    # Network observation is not part of a process dispatch's
                    # eight-second budget. Start that budget only after fresh
                    # guards, before durably reserving this one signal.
                    pod_deadline = min(deadline, time.monotonic()+self.POD_WAIT_SECONDS)
                    next_record = json.loads(json.dumps(record)); next_record['processes'][pin['name']]['signal_reserved'] = True
                    self._save(next_record, original, record); record = next_record
                    try:
                        self.driver.signal_unestablished_process(pod, process['identity'], deadline=pod_deadline)
                    except (TimeoutError, OSError, subprocess.TimeoutExpired):
                        pass  # Uncertain dispatch: only bounded readback follows.
                else:
                    pod_deadline = min(deadline, time.monotonic()+self.POD_WAIT_SECONDS)
                # ACK is never termination proof. Subsequent calls also only
                # read a previously reserved signal; none may resend it.
                self.wait_stopped(pod, process, pod_deadline)
            else:
                stopped_pod(pod)
        # Every UE PID1 is now truly terminated under Never before any deletion.
        cutoff = time.time(); self.quiet(original, after=cutoff)
        if record['state'] != 'deleting':
            next_record = dict(record, state='deleting'); self._save(next_record, original, record); record = next_record
        for pod in self.cohort(original, record)[0]:
            stopped_pod(pod); guard(); self.authority()
            self.driver.delete_stopped_unestablished_pod(pod)
        if self.cohort(original, record)[0]:
            raise EvidenceUnavailable('Compensation awaits actual Pod absence')
        cri_absence(self.adapter.source, pins)
        proof = self.quiet(original, after=time.time())
        if self.cohort(original, record)[0]:
            raise EvidenceConflict('Compensation cohort reappeared after native proof')
        cri_absence(self.adapter.source, pins)
        guard(); self.authority()
        from backend.onprem.domain.evidence.ue import blank_status
        from backend.onprem.core.settings import SLICES
        from backend.onprem.storage.ue.generations import HeldUERepository
        from backend.onprem.storage.ue.population import PopulationTransitionJournal
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self.store._assert_recovery_clear(db, require_fresh=True)
            HeldUERepository.assert_no_held(db); PopulationTransitionJournal.assert_no_pending(db, allow_stop=True)
            live = self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if (live['generation'] != original['generation'] or sha(live['allocation']) != binding['allocation_sha256']
                    or read_record(db, kind=RecoveryKind.UNESTABLISHED) != record or not is_fresh(proof, time.time(), EVIDENCE_WINDOW)):
                raise EvidenceConflict('Final compensation generation/journal CAS changed')
            counts = dict.fromkeys(SLICES, 0)
            cur = state_records.execute(db, runtime_sql.Query.INSERT_GENERATIONS_COMPENSATE, (json.dumps(counts), '[]', time.time(), '{}'))
            result = blank_status(cur.lastrowid, counts)
            state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_STOP, (json.dumps(result), cur.lastrowid))
            record = dict(record, state='completed', zero_generation=cur.lastrowid,
                receipt_kind='unestablished_process_compensated', native_absence_observed_at=proof,
                native_release_verified=False)
            state_records.execute(db, runtime_sql.Query.UPDATE_UE_UNESTABLISHED_COMPENSATION_COMPENSATE, (json.dumps(record),))
        self.controller.verifier.reset()
        return result
