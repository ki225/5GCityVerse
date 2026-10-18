"""Offline production-provider contracts; no cluster or capability claims."""
import asyncio
import base64
import hashlib
import base64
from copy import deepcopy
from dataclasses import asdict, replace
import json
import math
import subprocess
from threading import Barrier, Event, Lock
import time
from types import SimpleNamespace

import pytest

from backend.onprem.policy.errors import PolicyBlocked

from backend.onprem.traffic.protocol import (SHARD_DURATION_SECONDS, SHARD_PROFILE, build_jobs,
                                                    detached_worker_command, release_schedule, worker_command)
from backend.onprem.runtime.kubeadm import (TRAFFIC_CLIENT_MEMORY_LIMIT, TRAFFIC_IMAGE,
                                            TRAFFIC_RECEIVER_MEMORY_LIMIT)
from backend.onprem.traffic.batch import (DETACHED_RESERVATION_SCHEMA, NativeBatchSnapshotBlocked,
    DETACHED_ADMISSION_SECONDS, DETACHED_CLIENT_CHILD_SECONDS, DETACHED_SERVER_CHILD_SECONDS,
    DETACHED_TRANSPORT_SECONDS, NativeRoundBatch, detached_job_rows, detached_manifest_sha256, parse_detached_response,
    validate_detached_reservation, _ReceiverStartupSlots, _DetachedIdentityObservations)
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from backend.onprem.runtime.round_resources import NativeRoundResources, action
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.scenarios.contracts import RoundConflict
from backend.onprem.runtime.ue import EvidenceVerifier, GenerationStore, timestamp, seconds
from test.subsystems.onprem.native_round_fixtures import rendered_n6_pods
from test.subsystems.onprem.test_onprem_ue import counts, evidence
from test.subsystems.onprem.test_onprem_batch_traffic import binding as traffic_binding, evidence as traffic_evidence
from test.subsystems.onprem.test_onprem_round_runtime import request, DeadlineClock


def set_iperf_start(report, started):
    """Align synthetic iperf JSON with its enclosing synthetic worker clock."""
    milliseconds = math.ceil(started * 1000)
    report["start"]["timestamp"].update(
        timesecs=milliseconds // 1000, timemillisecs=milliseconds)


def detached_reservation_fixture():
    jobs = build_jobs([traffic_binding(0), traffic_binding(1)], aggregate_kbps=200,
                      offered_by_supi={traffic_binding(0)['supi']: 100, traffic_binding(1)['supi']: 100},
                      profile=SHARD_PROFILE, shard_index=2)
    origin = 1234.5
    roles = []
    identities = sorted({('server', j.receiver_pod, j.receiver_uid) for j in jobs} |
                        {('client', j.ue_pod, j.ue_uid) for j in jobs})
    for index, (role, pod, uid) in enumerate(identities):
        roles.append({'role': role, 'namespace': 'free5gc-onprem', 'pod': pod, 'podUid': uid,
                      'containerID': 'containerd://' + f'{index + 1:064x}', 'restartCount': 0,
                      'bootId': '01234567-89ab-cdef-0123-456789abcdef',
                      'netns': f'net:[4026532{index + 100:03d}]'})
    value = {'schemaVersion': DETACHED_RESERVATION_SCHEMA, 'profile': SHARD_PROFILE,
             'roundId': '00000000-0000-0000-0000-000000000099', 'generation': 32,
             'shardIndex': 2, 'shardCount': 5, 'token': 'a' * 32,
             'manifestSha256': detached_manifest_sha256(jobs),
             'jobs': detached_job_rows(jobs),
             'createdMonotonic': origin, 'admissionDeadline': origin + DETACHED_ADMISSION_SECONDS,
             'clientChildDeadline': origin + DETACHED_CLIENT_CHILD_SECONDS,
             'serverChildDeadline': origin + DETACHED_SERVER_CHILD_SECONDS,
             'transportDeadline': origin + DETACHED_TRANSPORT_SECONDS, 'clockSource': 'CLOCK_BOOTTIME',
             'clockBootId': '01234567-89ab-cdef-0123-456789abcdef', 'roles': roles}
    return jobs, value


def test_detached_wire_parser_accepts_only_exact_bounded_control_receipts():
    token, digest, boot, netns = 'a' * 32, 'b' * 64, '01234567-89ab-cdef-0123-456789abcdef', 'net:[4026532999]'
    started = parse_detached_response(
        'start', f'STARTEDv1 {token} {digest} 101 202 101 {boot} {netns}\n', token=token)
    assert started['supervisorPid'] == 101 and started['supervisorStarttime'] == 202
    status = parse_detached_response(
        'status', f'STATUSv1 {token} ARMED {digest} 101 202 101 {boot} {netns} -\n', token=token)
    assert status['state'] == 'ARMED' and status['releaseEpoch'] is None
    released = parse_detached_response(
        'release', f'RELEASEDv1 {token} {digest} 7\n', token=token, epoch=7)
    assert released['releaseEpoch'] == 7
    absent = parse_detached_response(
        'cancel', f'ABSENTv2 {token} {digest} {"c" * 64}\n', token=token)
    assert absent['closureDigest'] == 'c' * 64
    batch_output = 'BATCHv1\tu00-ul\t1\t2\tok\t{}\n'
    seal_digest = hashlib.sha256(batch_output.encode()).hexdigest()
    sealed = parse_detached_response(
        'collect', f'SEALEDv1 {token} {digest} {seal_digest} 1\n{batch_output}', token=token)
    assert sealed['count'] == 1 and sealed['batchOutput'].startswith('BATCHv1\t')

    invalid = (
        ('status', f'STATUSv1 {token} READY {digest} 101 202 101 {boot} {netns} -\n', 0),
        ('release', f'RELEASEDv1 {token} {digest} 8\n', 7),
        ('collect', f'SEALEDv1 {token} {digest} {"d" * 64} 2\nBATCHv1\tone\n', 0),
        ('cancel', f'ABSENTv2 {"f" * 32} {digest} {"c" * 64}\n', 0),
    )
    for action_name, raw, epoch in invalid:
        with pytest.raises(RoundRuntimeBlocked, match='response is invalid'):
            parse_detached_response(action_name, raw, token=token, epoch=epoch)


def test_detached_reservation_binds_exact_manifest_roles_container_epochs_and_deadlines():
    jobs, value = detached_reservation_fixture()
    assert validate_detached_reservation(value, round_id=value['roundId'], generation=32,
                                         shard_index=2, shard_count=5, token='a' * 32, jobs=jobs)
    for path, replacement in (
            (('manifestSha256',), '0' * 64), (('admissionDeadline',), value['admissionDeadline'] + .001),
            (('clientChildDeadline',), value['clientChildDeadline'] + .001),
            (('serverChildDeadline',), value['serverChildDeadline'] + .001),
            (('transportDeadline',), value['transportDeadline'] + .001),
            (('jobs', 0, 'port'), value['jobs'][0]['port'] + 1),
            (('roles', 0, 'podUid'), 'foreign'), (('roles', 0, 'containerID'), 'containerd://short'),
            (('roles', 0, 'restartCount'), True), (('roles', 0, 'bootId'), 'foreign'),
            (('roles', 0, 'netns'), 'net:[0]')):
        changed = deepcopy(value)
        if len(path) == 1:
            changed[path[0]] = replacement
        else:
            changed[path[0]][path[1]][path[2]] = replacement
        assert not validate_detached_reservation(changed, round_id=value['roundId'], generation=32,
                                                 shard_index=2, shard_count=5, token='a' * 32, jobs=jobs)


def test_detached_deadlines_admit_measured_five_shard_readiness_with_fixed_margin():
    origin, wall = 1000.0, 2000.1
    epoch, dispatch_deadline = release_schedule(
        wall=wall, mono_before=origin + 23, mono_after=origin + 23,
        child_deadline=origin + DETACHED_CLIENT_CHILD_SECONDS,
        transport_deadline=origin + DETACHED_TRANSPORT_SECONDS,
        duration=SHARD_DURATION_SECONDS)
    lead = epoch - wall
    assert 7 <= lead < 8
    assert origin + 23 + lead + SHARD_DURATION_SECONDS + 2 <= origin + 51
    assert origin + DETACHED_CLIENT_CHILD_SECONDS - (
        origin + 23 + lead + SHARD_DURATION_SECONDS + 2) >= 7
    assert dispatch_deadline > origin + 23


def test_detached_deadlines_still_reject_late_readiness_before_release():
    origin, wall = 1000.0, 2000.1
    with pytest.raises(PolicyBlocked, match='Insufficient original child completion budget'):
        release_schedule(
            wall=wall, mono_before=origin + 37, mono_after=origin + 37,
            child_deadline=origin + DETACHED_CLIENT_CHILD_SECONDS,
            transport_deadline=origin + DETACHED_TRANSPORT_SECONDS,
            duration=SHARD_DURATION_SECONDS)


def test_detached_reservation_rejects_missing_duplicate_and_foreign_role_identity():
    jobs, value = detached_reservation_fixture()
    for roles in (value['roles'][:-1], [value['roles'][0], value['roles'][0]],
                  [{**value['roles'][0], 'role': 'server'}, *value['roles'][1:]]):
        changed = {**value, 'roles': deepcopy(roles)}
        assert not validate_detached_reservation(changed, round_id=value['roundId'], generation=32,
                                                 shard_index=2, shard_count=5, token='a' * 32, jobs=jobs)


def test_detached_reservation_rejects_clock_source_or_cross_boot_deadlines():
    jobs, value = detached_reservation_fixture()
    wrong_clock = {**deepcopy(value), 'clockSource': 'CLOCK_MONOTONIC'}
    assert not validate_detached_reservation(wrong_clock, round_id=value['roundId'], generation=32,
                                             shard_index=2, shard_count=5, token='a' * 32, jobs=jobs)


@pytest.mark.parametrize('legacy', ((47, 40, 48, 52), (52, 58, 63, 68)))
def test_detached_legacy_fixed_deadlines_remain_valid_for_exact_recovery(legacy):
    jobs, value = detached_reservation_fixture()
    origin = value['createdMonotonic']
    admission, client, server, transport = legacy
    value.update(admissionDeadline=origin + admission, clientChildDeadline=origin + client,
                 serverChildDeadline=origin + server, transportDeadline=origin + transport)
    assert validate_detached_reservation(
        value, round_id=value['roundId'], generation=32, shard_index=2,
        shard_count=5, token='a' * 32, jobs=jobs)
    changed = deepcopy(value); changed['clientChildDeadline'] += .001
    assert not validate_detached_reservation(
        changed, round_id=value['roundId'], generation=32, shard_index=2,
        shard_count=5, token='a' * 32, jobs=jobs)
    wrong_provenance = {**deepcopy(value), 'clockBootId': 'ffffffff-ffff-ffff-ffff-ffffffffffff'}
    assert not validate_detached_reservation(wrong_provenance, round_id=value['roundId'], generation=32,
                                             shard_index=2, shard_count=5, token='a' * 32, jobs=jobs)
    cross_boot = deepcopy(value)
    cross_boot['roles'][-1]['bootId'] = 'ffffffff-ffff-ffff-ffff-ffffffffffff'
    assert not validate_detached_reservation(cross_boot, round_id=value['roundId'], generation=32,
                                             shard_index=2, shard_count=5, token='a' * 32, jobs=jobs)


def test_detached_boottime_fails_closed_when_platform_clock_is_unavailable(monkeypatch):
    import backend.onprem.traffic.batch as module
    monkeypatch.delattr(module.time, 'CLOCK_BOOTTIME', raising=False)
    with pytest.raises(RoundRuntimeBlocked, match='CLOCK_BOOTTIME is unavailable'):
        module.detached_boottime()


def test_detached_identity_is_short_pure_read_and_container_epoch_fenced(rig):
    rig.ue['status']['containerStatuses'][0].update(
        containerID='containerd://' + '1' * 64, restartCount=0)
    jobs = build_jobs(rig.provider._bindings(rig.snapshot))
    job = jobs[0]
    calls = []
    def identity(args, timeout):
        calls.append((args, timeout))
        return 'IDENTITYv1 01234567-89ab-cdef-0123-456789abcdef net:[4026532999]\n'
    rig.traffic._run = identity
    result = rig.provider._detached_identity(job.ue_pod, job.ue_uid, jobs, rig.snapshot)
    assert result['bootId'] == '01234567-89ab-cdef-0123-456789abcdef'
    assert result['netns'] == 'net:[4026532999]'
    assert result['containerID'].startswith('containerd://') and result['restartCount'] == 0
    assert calls[0][1] == 2 and calls[0][0][-7:-5] == ['bash', '-c']
    assert calls[0][0][-4] == 'cityverse-detached'
    assert calls[0][0][-3:] == ['identity', '-', '0']


def test_detached_identity_rejects_container_restart_between_fences(rig):
    rig.ue['status']['containerStatuses'][0].update(
        containerID='containerd://' + '1' * 64, restartCount=0)
    jobs = build_jobs(rig.provider._bindings(rig.snapshot)); job = jobs[0]
    original = rig.provider._pod; calls = [0]
    def changed(*args):
        pod = deepcopy(original(*args)); calls[0] += 1
        if calls[0] == 2:
            next(row for row in pod['status']['containerStatuses'] if row['name'] == 'traffic')['restartCount'] += 1
        return pod
    rig.provider._pod = changed
    rig.traffic._run = lambda *_args, **_kwargs: (
        'IDENTITYv1 01234567-89ab-cdef-0123-456789abcdef net:[4026532999]\n')
    with pytest.raises(RoundRuntimeBlocked, match='container epoch changed'):
        rig.provider._detached_identity(job.ue_pod, job.ue_uid, jobs, rig.snapshot)


def test_identity_window_three_roles_across_five_shards_probe_only_once_with_fresh_jobs(rig, monkeypatch):
    from backend.onprem.traffic.protocol import build_shards
    bindings = []
    for i in range(100):
        row = traffic_binding(i)
        row.update(generation=32, ip=f'10.101.{i // 254}.{i % 254 + 1}', pod=f'cv-ue-g32-{i // 50}',
                   podUid=f'00000000-0000-0000-0000-{i // 50 + 1:012d}', tun=f'uesimtun{i % 50}')
        bindings.append(row)
    snapshot = {'roundId': '00000000-0000-0000-0000-000000000099', 'generation': 32}
    shards = build_shards(bindings, round_id=snapshot['roundId'], generation=32, aggregate_kbps=10000,
                          offered_by_supi={b['supi']: 100 for b in bindings})
    monkeypatch.setattr(rig.provider, '_owned', lambda _: True)
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 1000.)
    fenced, execs = [], []
    def pod(name, uid, jobs):
        fenced.append((name, tuple(j.key for j in jobs)))
        return {'status': {'containerStatuses': [{'name': 'traffic', 'containerID': 'containerd://' + '1'*64,
                                                 'restartCount': 0, 'ready': True}]}}
    monkeypatch.setattr(rig.provider, '_pod', pod)
    def run(args, timeout):
        assert timeout == 2
        execs.append(args[1])
        return 'IDENTITYv1 01234567-89ab-cdef-0123-456789abcdef net:[4026532999]\n'
    rig.traffic._run = run
    window = _DetachedIdentityObservations(rig.provider, snapshot, lambda: False)
    reservations = [rig.provider._build_detached_reservation(
        jobs, snapshot, token=f'{i+1:032x}', shard_index=i, shard_count=5, identity_observations=window)
        for i, jobs in enumerate(shards)]
    assert len(execs) == 3 and len(set(execs)) == 3
    assert len(fenced) == 18  # Initial 3 x pre/post, then fresh 3 x 4 shard fences.
    for jobs in shards:
        assert len([keys for _, keys in fenced if keys == tuple(j.key for j in jobs)]) >= 3
    assert all(r['jobs'] == detached_job_rows(jobs) for r, jobs in zip(reservations, shards))
    assert all(r['admissionDeadline'] == 1052. for r in reservations)


def _identity_window_client(rig):
    rig.ue['status']['containerStatuses'][0].update(containerID='containerd://' + '1'*64, restartCount=0)
    jobs = build_jobs(rig.provider._bindings(rig.snapshot))
    job = jobs[0]
    calls = []
    def run(args, timeout):
        assert timeout == 2
        calls.append(args[1])
        return 'IDENTITYv1 01234567-89ab-cdef-0123-456789abcdef net:[4026532999]\n'
    rig.traffic._run = run
    return jobs, ('client', job.ue_pod, job.ue_uid), calls


@pytest.mark.parametrize('fault', ['containerID', 'restartCount', 'uid', 'ready', 'image', 'jobs',
                                  'namespace', 'missing_containerID', 'missing_restartCount'])
def test_identity_window_reuse_rejects_changed_epoch_pod_and_shard_ownership(rig, monkeypatch, fault):
    jobs, identity, calls = _identity_window_client(rig)
    window = _DetachedIdentityObservations(rig.provider, rig.snapshot, lambda: False)
    window.observe(identity, jobs, rig.snapshot, 0)
    changed = deepcopy(rig.ue)
    if fault == 'containerID': changed['status']['containerStatuses'][0]['containerID'] = 'containerd://' + '2'*64
    elif fault == 'restartCount': changed['status']['containerStatuses'][0]['restartCount'] += 1
    elif fault == 'uid': changed['metadata']['uid'] = '00000000-0000-0000-0000-000000000999'
    elif fault == 'ready': changed['status']['containerStatuses'][0]['ready'] = False
    elif fault == 'image': changed['spec']['containers'][1]['image'] = 'untrusted:latest'
    elif fault == 'jobs': changed['metadata']['annotations']['cityverse.io/supis'] = '[]'
    elif fault == 'namespace': changed['metadata']['namespace'] = 'another-namespace'
    elif fault == 'missing_containerID': del changed['status']['containerStatuses'][0]['containerID']
    elif fault == 'missing_restartCount': del changed['status']['containerStatuses'][0]['restartCount']
    monkeypatch.setattr(rig.traffic, 'pod', lambda *_: deepcopy(changed))
    with pytest.raises(RoundRuntimeBlocked):
        window.observe(identity, jobs, rig.snapshot, 1)
    assert len(calls) == 1  # Changed epoch/ownership is never refreshed by another exec.


def test_identity_window_failed_first_probe_is_not_cached_and_logs_safe_correlation(rig, caplog):
    jobs, identity, calls = _identity_window_client(rig)
    run = rig.traffic._run
    def fail(*args, **kwargs):
        assert kwargs['timeout'] == 2
        raise subprocess.TimeoutExpired(['PRIVATE-COMMAND'], 2, output='PRIVATE-OUTPUT', stderr='PRIVATE-STDERR')
    rig.traffic._run = fail
    window = _DetachedIdentityObservations(rig.provider, rig.snapshot, lambda: False)
    with pytest.raises(RoundRuntimeBlocked, match='identity probe failed'):
        window.observe(identity, jobs, rig.snapshot, 1)
    for field in [f'window={window.window}', 'role=client', 'shard=1', f'podUid={identity[2]}',
                  'observedAt=', 'elapsedSeconds=', 'execTimeoutSeconds=2', 'errorType=TimeoutExpired']:
        assert field in caplog.text
    assert 'PRIVATE-' not in caplog.text
    assert all(job.supi not in caplog.text for job in jobs)
    rig.traffic._run = run
    window.observe(identity, jobs, rig.snapshot, 2)
    assert len(calls) == 1  # This explicit next observation must execute, not use a failed entry.


@pytest.mark.parametrize('fault', ['round', 'generation', 'window', 'cancelled', 'ownership'])
def test_identity_window_never_shares_scope_or_bypasses_cancel_and_ownership(rig, monkeypatch, fault):
    jobs, identity, calls = _identity_window_client(rig)
    cancelled = [False]
    window = _DetachedIdentityObservations(rig.provider, rig.snapshot, lambda: cancelled[0])
    first = window.observe(identity, jobs, rig.snapshot, 0)
    first['bootId'] = 'mutated-result-does-not-change-cache'
    snapshot = deepcopy(rig.snapshot)
    if fault == 'round': snapshot['roundId'] = '00000000-0000-0000-0000-000000000999'
    elif fault == 'generation': snapshot['generation'] += 1
    elif fault == 'window':
        second = _DetachedIdentityObservations(rig.provider, snapshot, lambda: False)
        assert second.window != window.window
        second.observe(identity, jobs, snapshot, 0)
        assert len(calls) == 2
        return
    elif fault == 'cancelled': cancelled[0] = True
    elif fault == 'ownership': monkeypatch.setattr(rig.provider, '_owned', lambda _: False)
    with pytest.raises(RoundRuntimeBlocked, match='window ownership changed or cancelled'):
        window.observe(identity, jobs, snapshot, 1)
    assert len(calls) == 1


@pytest.mark.parametrize('kind', ['timeout', 'nonzero', 'transport'])
def test_detached_identity_failure_logs_only_safe_type_and_timing(rig, caplog, kind):
    rig.ue['status']['containerStatuses'][0].update(
        containerID='containerd://' + '1' * 64, restartCount=0)
    jobs = build_jobs(rig.provider._bindings(rig.snapshot))
    job = jobs[0]
    from backend.onprem.runtime.errors import LocalKubernetesError
    errors = {
        'timeout': subprocess.TimeoutExpired(['private-worker-command'], 2,
                    output='private-output', stderr='private-stderr'),
        'nonzero': subprocess.CalledProcessError(7, ['private-worker-command'],
                    output='private-output', stderr='private-stderr'),
        'transport': LocalKubernetesError('private-transport-detail')}
    def fail(*args, **kwargs):
        assert kwargs['timeout'] == 2
        raise errors[kind]
    rig.traffic._run = fail
    with pytest.raises(RoundRuntimeBlocked, match='Detached identity probe failed'):
        rig.provider._detached_identity(job.ue_pod, job.ue_uid, jobs, rig.snapshot)
    assert 'phase=exec' in caplog.text and 'elapsedSeconds=' in caplog.text
    assert 'errorType=' + type(errors[kind]).__name__ in caplog.text
    assert 'private-' not in caplog.text


def test_detached_command_selects_one_of_multiple_client_pod_epochs():
    _, base = detached_reservation_fixture()
    second = {**base['roles'][0], 'pod': 'cv-ue-g32-9',
              'podUid': '00000000-0000-0000-0000-000000000199',
              'containerID': 'containerd://' + '9' * 64}
    second['role'] = 'client'
    # Ensure the fixture also contains a client row independent of sort order.
    first_client = next(row for row in base['roles'] if row['role'] == 'client')
    base['roles'].append(second)
    base['jobs'][0].update(uePod=second['pod'], ueUid=second['podUid'])
    selected = NativeRoundBatch._selected_detached_reservation(
        base, role='client', pod_uid=second['podUid'])
    command = detached_worker_command('status', selected)
    assert command[-3] == 'status' and command[-1] == '0'
    assert selected['selectedPodUid'] == second['podUid']
    assert selected['selectedBootId'] == second['bootId']
    with pytest.raises(RoundRuntimeBlocked, match='ambiguous'):
        NativeRoundBatch._selected_detached_reservation(
            base, role='client', pod_uid='00000000-0000-0000-0000-000000000299')
    assert first_client['podUid'] != second['podUid']


def test_detached_recovery_never_replays_start_or_release(rig):
    with pytest.raises(RoundRuntimeBlocked, match='cannot be replayed'):
        rig.provider._detached_control('start', {}, (), rig.snapshot,
                                       role='client', name='pod', uid='uid', recovery=True)
    with pytest.raises(RoundRuntimeBlocked, match='cannot be replayed'):
        rig.provider._detached_control('release', {}, (), rig.snapshot,
                                       role='client', name='pod', uid='uid', recovery=True)


def _detached_recovery_control_fixture(rig, monkeypatch):
    jobs, reservation = detached_reservation_fixture()
    record = {'id': 'detached-action-2', 'kind': 'traffic_window', 'mode': 'batch',
              'executionMode': 'detached-shard-v1', 'detachedReservation': reservation,
              'shardIndex': 2, 'shardCount': 5, 'token': reservation['token']}
    snapshot = {'roundId': reservation['roundId'], 'generation': reservation['generation'],
                'stage': 'cleaning', 'actions': [deepcopy(record)]}
    current = deepcopy(snapshot)
    monkeypatch.setattr(rig.ledger, 'batch_control', lambda: deepcopy(current))
    # Recovery is deliberately independent of active-generation and policy admission.
    monkeypatch.setattr(rig.resources, 'current_generation', lambda: {'generation': 999})
    rig.resources.policy_quiet = lambda: False
    selected = next(row for row in reservation['roles'] if row['role'] == 'server')
    epoch = [selected['containerID'], selected['restartCount']]
    monkeypatch.setattr(rig.provider, '_pod', lambda *_: {
        'status': {'containerStatuses': [{'name': 'traffic', 'ready': True,
                                         'containerID': epoch[0], 'restartCount': epoch[1]}]}})
    calls = []
    def run(_args, timeout):
        calls.append(timeout)
        return f'ABSENTv2 {record["token"]} {"d" * 64} {"c" * 64}\n'
    rig.resources.traffic._run = run
    return jobs, reservation, record, snapshot, current, selected, epoch, calls


def _evicted_terminal_pod(rig, selected, jobs):
    owned = [job for job in jobs if job.ue_uid == selected['podUid']]
    return {
        'metadata': {'name': selected['pod'], 'uid': selected['podUid'],
                     'namespace': 'free5gc-onprem',
                     'labels': {'cityverse.io/managed-by': 'onprem-ue-controller',
                                'cityverse.io/generation': str(owned[0].generation)},
                     'annotations': {'cityverse.io/supis': json.dumps([job.supi for job in owned])}},
        'spec': {'containers': [
            {'name': 'ue', 'image': rig.resources.controller.driver.image},
            {'name': 'traffic', 'image': TRAFFIC_IMAGE}]},
        'status': {'phase': 'Failed', 'reason': 'Evicted',
                   'message': 'Usage of EmptyDir volume "traffic-tmp" exceeds the limit "16Mi". ',
                   'conditions': [
                       {'type': 'PodReadyToStartContainers', 'status': 'False'},
                       {'type': 'Ready', 'status': 'False'},
                       {'type': 'ContainersReady', 'status': 'False'}],
                   'containerStatuses': [
                       {'name': 'ue', 'ready': False, 'started': False, 'containerID': None,
                        'restartCount': 1, 'state': {'terminated': {'reason': 'ContainerStatusUnknown'}}},
                       {'name': 'traffic', 'ready': False, 'started': False, 'containerID': None,
                        'restartCount': selected['restartCount'] + 1,
                        'state': {'terminated': {'reason': 'ContainerStatusUnknown'}}}]}}


def test_detached_recovery_cancel_accepts_only_exact_evicted_client_terminal_absence(rig, monkeypatch):
    jobs, _reservation, record, snapshot, _current, _selected, _epoch, calls = (
        _detached_recovery_control_fixture(rig, monkeypatch))
    selected = next(row for row in record['detachedReservation']['roles'] if row['role'] == 'client')
    pod = _evicted_terminal_pod(rig, selected, jobs)
    monkeypatch.setattr(rig.resources.traffic, 'pod', lambda *_: deepcopy(pod))
    def failed_pod(*_args):
        raise RoundRuntimeBlocked('Batch Pod UID, readiness, namespace or pinned image changed')
    monkeypatch.setattr(rig.provider, '_pod', failed_pod)
    result = rig.provider._detached_control(
        'cancel', record, jobs, snapshot, role='client', name=selected['pod'],
        uid=selected['podUid'], recovery=True)
    assert result['terminalAbsence']['kind'] == 'kubernetes-terminal-pod-absence-v1'
    assert result['terminalAbsence']['podSandboxReady'] is False
    assert len(result['closureDigest']) == 64 and calls == []


@pytest.mark.parametrize('fault', ['uid', 'running_unready', 'reason', 'nonterminated', 'active_role'])
def test_detached_evicted_terminal_absence_rejects_nonexact_or_active_roles(rig, monkeypatch, fault):
    jobs, _reservation, record, snapshot, _current, _selected, _epoch, _calls = (
        _detached_recovery_control_fixture(rig, monkeypatch))
    selected = next(row for row in record['detachedReservation']['roles'] if row['role'] == 'client')
    pod = _evicted_terminal_pod(rig, selected, jobs)
    role = 'client'
    if fault == 'uid':
        pod['metadata']['uid'] = 'ffffffff-ffff-ffff-ffff-ffffffffffff'
    elif fault == 'running_unready':
        pod['status']['phase'] = 'Running'
    elif fault == 'reason':
        pod['status']['reason'] = 'NodeLost'
    elif fault == 'nonterminated':
        pod['status']['containerStatuses'][1]['state'] = {'running': {}}
    else:
        role = 'server'
    monkeypatch.setattr(rig.resources.traffic, 'pod', lambda *_: deepcopy(pod))
    with pytest.raises(RoundRuntimeBlocked):
        rig.provider._evicted_client_terminal_closure(
            record, jobs, snapshot, role=role, name=selected['pod'], uid=selected['podUid'])


def test_detached_recovery_cancel_uses_exact_durable_fence_when_active_owner_is_gone(rig, monkeypatch):
    jobs, _reservation, record, snapshot, _current, selected, _epoch, calls = (
        _detached_recovery_control_fixture(rig, monkeypatch))
    assert rig.provider._owned(snapshot) is False
    result = rig.provider._detached_control(
        'cancel', record, jobs, snapshot, role='server', name=selected['pod'],
        uid=selected['podUid'], recovery=True)
    assert result['closureDigest'] == 'c' * 64 and calls == [5]


@pytest.mark.parametrize('legacy', ((47, 40, 48, 52), (52, 58, 63, 68)))
def test_detached_recovery_cancel_accepts_exact_legacy_deadline_reservation(rig, monkeypatch, legacy):
    jobs, _reservation, record, snapshot, current, selected, _epoch, calls = (
        _detached_recovery_control_fixture(rig, monkeypatch))
    for target in (record['detachedReservation'],
                   snapshot['actions'][0]['detachedReservation'],
                   current['actions'][0]['detachedReservation']):
        origin = target['createdMonotonic']
        admission, client, server, transport = legacy
        target.update(admissionDeadline=origin + admission, clientChildDeadline=origin + client,
                      serverChildDeadline=origin + server, transportDeadline=origin + transport)
    result = rig.provider._detached_control(
        'cancel', record, jobs, snapshot, role='server', name=selected['pod'],
        uid=selected['podUid'], recovery=True)
    assert result['closureDigest'] == 'c' * 64 and calls == [5]


@pytest.mark.parametrize('fault', ['token', 'reservation', 'pod_epoch', 'round', 'generation'])
def test_detached_recovery_cancel_rejects_changed_durable_or_container_identity(
        rig, monkeypatch, fault):
    jobs, _reservation, record, snapshot, current, selected, epoch, calls = (
        _detached_recovery_control_fixture(rig, monkeypatch))
    if fault == 'token':
        current['actions'][0]['token'] = 'b' * 32
    elif fault == 'reservation':
        current['actions'][0]['detachedReservation']['manifestSha256'] = '0' * 64
    elif fault == 'pod_epoch':
        epoch[1] += 1
    elif fault == 'round':
        current['roundId'] = 'ffffffff-ffff-ffff-ffff-ffffffffffff'
    else:
        current['generation'] += 1
    with pytest.raises(RoundRuntimeBlocked, match='ownership changed|container epoch changed'):
        rig.provider._detached_control(
            'cancel', record, jobs, snapshot, role='server', name=selected['pod'],
            uid=selected['podUid'], recovery=True)
    assert not calls


def test_detached_shard_uses_common_future_epoch_collects_exact_roles_and_closes(rig, monkeypatch):
    jobs, reservation = detached_reservation_fixture()
    jobs = tuple(replace(job, generation=rig.snapshot['generation']) for job in jobs)
    reservation = dict(reservation, roundId=rig.snapshot['roundId'], generation=rig.snapshot['generation'],
                       jobs=detached_job_rows(jobs), manifestSha256=detached_manifest_sha256(jobs))
    record = {'executionMode': 'detached-shard-v1', 'detachedReservation': reservation,
              'roundId': reservation['roundId'], 'generation': reservation['generation'], 'shardIndex': 2,
              'shardCount': 5, 'token': reservation['token']}
    released, cancelled = [], []
    monkeypatch.setattr('backend.onprem.traffic.batch.time.time', lambda: 2000.1)
    monkeypatch.setattr('backend.onprem.traffic.batch.time.monotonic', lambda: 1200.0)
    monkeypatch.setattr('backend.onprem.traffic.batch.time.sleep', lambda _: None)
    def control(action_name, _record, selected_jobs, _snapshot, *, role, name, uid, epoch=0, recovery=False):
        digest = 'd' * 64
        if action_name == 'start':
            selected = next(row for row in reservation['roles'] if row['role'] == role and row['podUid'] == uid)
            return {'bootId': selected['bootId'], 'netns': selected['netns']}
        if action_name == 'status':
            return {'state': 'SEALED' if released else ('LISTENING' if role == 'server' else 'ARMED'),
                    'releaseEpoch': released[0] if released else None}
        if action_name == 'release':
            released.append(epoch)
            return {'releaseEpoch': epoch}
        if action_name == 'collect':
            owned = [job for job in selected_jobs
                     if (job.receiver_uid if role == 'server' else job.ue_uid) == uid]
            lines = []
            for job in owned:
                payload = base64.b64encode(b'{}').decode()
                lines.append(f'BATCHv1\t{job.key}\t2007.0\t2025.0\t0\t{payload}')
            return {'count': len(owned), 'batchOutput': '\n'.join(lines) + '\n',
                    'stateDigest': digest, 'sealDigest': 'e' * 64}
        if action_name == 'cancel':
            cancelled.append((role, uid)); return {'closureDigest': 'f' * 64}
        raise AssertionError(action_name)
    rig.provider._detached_control = control
    rig.provider._owned = lambda _: True
    rig.provider._native_guard = lambda *_args, **_kwargs: True
    rig.provider._diagnostic_reporter = lambda *_: (lambda *_args: True)
    rig.provider._failure_reporter = lambda *_: (lambda *_args: True)
    monkeypatch.setattr('backend.onprem.traffic.batch.reduce_evidence', lambda *_args, **_kwargs: [])
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 1200.0)
    result = rig.provider._run_detached_shard(
        record, jobs, rig.snapshot, lambda: False, lambda **_: (2008, 1300))
    assert len(set(released)) == 1 and released[0] == 2008
    assert len(released) == sum(row['role'] == 'client' for row in reservation['roles'])
    assert set(result['rawRecords']) == {job.key for job in jobs}
    assert all(row['clientExit'] == row['serverExit'] == 0 for row in result['rawRecords'].values())
    assert len(cancelled) == len(reservation['roles']) and result['cleanupVerified'] is True


def test_detached_shard_failure_still_cancels_every_started_role(rig, monkeypatch):
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 1200.0)
    jobs, reservation = detached_reservation_fixture()
    jobs = tuple(replace(job, generation=rig.snapshot['generation']) for job in jobs)
    reservation = dict(reservation, roundId=rig.snapshot['roundId'], generation=rig.snapshot['generation'],
                       jobs=detached_job_rows(jobs), manifestSha256=detached_manifest_sha256(jobs))
    record = {'executionMode': 'detached-shard-v1', 'detachedReservation': reservation,
              'roundId': reservation['roundId'], 'generation': reservation['generation'], 'shardIndex': 2,
              'shardCount': 5, 'token': reservation['token']}
    cancelled = []
    def control(action_name, *_args, role, uid, **_kwargs):
        if action_name == 'start':
            selected = next(row for row in reservation['roles'] if row['role'] == role and row['podUid'] == uid)
            return {'bootId': selected['bootId'], 'netns': selected['netns']}
        if action_name == 'status': return {'state': 'FAILED', 'releaseEpoch': None}
        if action_name == 'cancel': cancelled.append((role, uid)); return {'closureDigest': 'f' * 64}
        raise AssertionError(action_name)
    rig.provider._detached_control = control
    rig.provider._owned = lambda _: True
    rig.provider._native_guard = lambda *_args, **_kwargs: True
    rig.provider._diagnostic_reporter = lambda *_: (lambda *_args: True)
    rig.provider._failure_reporter = lambda *_: (lambda *_args: True)
    with pytest.raises(RoundRuntimeBlocked, match='did not arm'):
        rig.provider._run_detached_shard(
            record, jobs, rig.snapshot, lambda: False, lambda **_: (2008, 1300))
    assert len(cancelled) == len(reservation['roles'])


def test_detached_partial_start_creates_closure_for_every_reserved_role(rig, monkeypatch):
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 1200.0)
    jobs, reservation = detached_reservation_fixture()
    jobs = tuple(replace(job, generation=rig.snapshot['generation']) for job in jobs)
    reservation = dict(reservation, roundId=rig.snapshot['roundId'], generation=rig.snapshot['generation'],
                       jobs=detached_job_rows(jobs), manifestSha256=detached_manifest_sha256(jobs))
    record = {'executionMode': 'detached-shard-v1', 'detachedReservation': reservation,
              'roundId': reservation['roundId'], 'generation': reservation['generation'], 'shardIndex': 2,
              'shardCount': 5, 'token': reservation['token']}
    cancelled, starts = [], []
    def control(action_name, *_args, role, uid, **_kwargs):
        if action_name == 'start':
            starts.append((role, uid))
            if len(starts) == 2:
                raise RoundRuntimeBlocked('simulated start crash')
            selected = next(row for row in reservation['roles'] if row['role'] == role and row['podUid'] == uid)
            return {'bootId': selected['bootId'], 'netns': selected['netns']}
        if action_name == 'cancel':
            cancelled.append((role, uid)); return {'closureDigest': 'f' * 64}
        raise AssertionError(action_name)
    rig.provider._detached_control = control
    rig.provider._owned = lambda _: True
    rig.provider._native_guard = lambda *_args, **_kwargs: True
    rig.provider._diagnostic_reporter = lambda *_: (lambda *_args: True)
    rig.provider._failure_reporter = lambda *_: (lambda *_args: True)
    with pytest.raises(RoundRuntimeBlocked, match='simulated start crash'):
        rig.provider._run_detached_shard(
            record, jobs, rig.snapshot, lambda: False, lambda **_: (2008, 1300))
    assert set(cancelled) == {(row['role'], row['podUid']) for row in reservation['roles']}


def test_detached_reservation_builder_observes_every_role_before_fixed_deadlines(rig, monkeypatch):
    from backend.onprem.traffic.tuning import TUNED_SCHEMA, DEFAULT_TUNING
    jobs = build_jobs(rig.provider._bindings(rig.snapshot), profile=SHARD_PROFILE, shard_index=0)
    observed = []
    def identity(name, uid, _jobs, snapshot):
        assert snapshot is rig.snapshot
        observed.append((name, uid))
        suffix = len(observed)
        return {'containerID': 'containerd://' + f'{suffix:064x}', 'restartCount': 0,
                'bootId': '00000000-0000-0000-0000-000000000001',
                'netns': f'net:[{4026532000 + suffix}]'}
    rig.provider._detached_identity = identity
    import backend.onprem.traffic.batch as module
    monkeypatch.setattr(module, 'detached_boottime', lambda: 500.0)
    value = rig.provider._build_detached_reservation(
        jobs, rig.snapshot, token='b' * 32, shard_index=0, shard_count=5)
    expected = {(j.receiver_pod, j.receiver_uid) for j in jobs} | {(j.ue_pod, j.ue_uid) for j in jobs}
    assert set(observed) == expected
    assert value['createdMonotonic'] == 500 and value['admissionDeadline'] == 552
    assert value['clientChildDeadline'] == 564 and value['serverChildDeadline'] == 568
    assert value['transportDeadline'] == 573 and value['jobs'] == detached_job_rows(jobs)
    assert value['schemaVersion'] == TUNED_SCHEMA and value['trafficTuning'] == DEFAULT_TUNING
    assert value['manifestSha256'] == detached_manifest_sha256(jobs, DEFAULT_TUNING)
    frozen_gsro = value['trafficTuning']['udpGsro']
    rig.provider.traffic_tuning['udpGsro'] = not frozen_gsro
    assert value['trafficTuning']['udpGsro'] is frozen_gsro  # No alias into live settings.


@pytest.mark.parametrize('tamper', ['gsro', 'buffer', 'digest', 'missing', 'extra'])
def test_tuned_reservation_rejects_manifest_or_setting_tampering(tamper):
    from backend.onprem.traffic.tuning import TUNED_SCHEMA, DEFAULT_TUNING
    jobs, value = detached_reservation_fixture()
    value.update(schemaVersion=TUNED_SCHEMA, trafficTuning=dict(DEFAULT_TUNING),
                 manifestSha256=detached_manifest_sha256(jobs, DEFAULT_TUNING))
    args = dict(round_id=value['roundId'], generation=32, shard_index=2,
                shard_count=5, token=value['token'], jobs=jobs)
    assert validate_detached_reservation(value, **args)
    if tamper == 'gsro': value['trafficTuning']['udpGsro'] = not value['trafficTuning']['udpGsro']
    elif tamper == 'buffer': value['trafficTuning']['socketBufferBytes'] = 65536
    elif tamper == 'digest': value['manifestSha256'] = detached_manifest_sha256(jobs)
    elif tamper == 'missing': del value['trafficTuning']
    else: value['trafficTuning']['unknown'] = 1
    assert not validate_detached_reservation(value, **args)


@pytest.mark.parametrize('fault', [None, 'restart', 'digest', 'timeout'])
def test_tuned_capability_has_exact_digest_short_bound_and_epoch_fences(rig, monkeypatch, fault):
    from backend.onprem.traffic.tuning import TUNED_SCHEMA, DEFAULT_TUNING
    jobs, base = detached_reservation_fixture()
    base.update(schemaVersion=TUNED_SCHEMA, trafficTuning=dict(DEFAULT_TUNING),
                manifestSha256=detached_manifest_sha256(jobs, DEFAULT_TUNING))
    selected = next(row for row in base['roles'] if row['role'] == 'client')
    record = {'executionMode': 'detached-shard-v1', 'detachedReservation': base,
              'shardIndex': 2, 'shardCount': 5, 'token': base['token']}
    snap = {'roundId': base['roundId'], 'generation': 32}
    monkeypatch.setattr(rig.provider, '_owned', lambda _: True)
    count = [0]
    def pod(*_):
        count[0] += 1
        return {'status': {'containerStatuses': [{'name': 'traffic', 'ready': True,
            'containerID': selected['containerID'],
            'restartCount': 1 if fault == 'restart' and count[0] == 2 else 0}]}}
    monkeypatch.setattr(rig.provider, '_pod', pod)
    def run(args, timeout):
        assert timeout == 2 and args[-3] == 'capability'
        if fault == 'timeout': raise subprocess.TimeoutExpired('private', 2)
        digest = hashlib.sha256(base64.b64decode(args[-2])).hexdigest()
        return f'CAPABLEv1 {base["token"]} {"0"*64 if fault == "digest" else digest}\n'
    rig.resources.traffic._run = run
    call = lambda: rig.provider._detached_control('capability', record, jobs, snap,
        role='client', name=selected['pod'], uid=selected['podUid'])
    if fault:
        with pytest.raises(RoundRuntimeBlocked): call()
    else:
        assert call()['token'] == base['token'] and count[0] == 2


@pytest.mark.parametrize('fault', [None, 'epoch', 'different_tuning', 'unsupported', 'host', 'cancelled'])
def test_tuning_preflight_covers_mixed_receivers_deduplicates_exact_roles_and_drains(rig, monkeypatch, fault):
    from dataclasses import replace
    from backend.onprem.traffic.tuning import TUNED_SCHEMA, DEFAULT_TUNING
    jobs, base = detached_reservation_fixture()
    reserved = []
    for index, name in enumerate(('embb', 'urllc', 'mmtc', 'v2x')):
        value = deepcopy(base)
        server = next(row for row in value['roles'] if row['role'] == 'server')
        server.update(pod=f'n6-{name}-fixed-pod', podUid=f'00000000-0000-0000-0000-{100+index:012d}',
                      containerID='containerd://' + f'{100+index:064x}', netns=f'net:[{4026533000+index}]')
        shard_jobs = [replace(job, receiver_pod=server['pod'], receiver_uid=server['podUid'],
                             endpoint=f'172.22.{61+index}.20', ue_ip=f'10.{101+index}.0.2') for job in jobs]
        tuning = dict(DEFAULT_TUNING)
        if fault == 'different_tuning' and index == 3: tuning['udpGsro'] = not DEFAULT_TUNING['udpGsro']
        value.update(schemaVersion=TUNED_SCHEMA, trafficTuning=tuning, shardIndex=index,
                     shardCount=4, jobs=detached_job_rows(shard_jobs),
                     manifestSha256=detached_manifest_sha256(shard_jobs, tuning))
        reserved.append(({'detachedReservation': value}, shard_jobs))
    if fault == 'epoch':
        next(row for row in reserved[-1][0]['detachedReservation']['roles']
             if row['role'] == 'client')['restartCount'] += 1
    calls, finished = [], []
    def probe(action, record, jobs, snapshot, *, role, name, uid):
        assert action == 'capability'  # Never start or release in preflight.
        key = (role, uid, record['detachedReservation']['trafficTuning']['udpGsro'])
        calls.append(key)
        if fault == 'unsupported' and role == 'server' and name.startswith('n6-embb-'):
            raise RoundRuntimeBlocked('unsupported binary')
        time.sleep(.02)
        finished.append(key)
        return {}
    def host(_):
        if fault == 'host': raise PolicyBlocked('unsupported socket')
    monkeypatch.setattr(rig.provider, '_owned', lambda _: True)
    monkeypatch.setattr(rig.provider, '_detached_control', probe)
    monkeypatch.setattr('backend.onprem.traffic.batch.verify_host_socket_tuning', host)
    call = lambda: rig.provider._preflight_detached_tuning(reserved, rig.snapshot, lambda: fault == 'cancelled')
    if fault in {'epoch', 'unsupported', 'host', 'cancelled'}:
        with pytest.raises((RoundRuntimeBlocked, PolicyBlocked)): call()
        if fault == 'unsupported':
            # pool.map may cancel a queued pure-read probe after one fails;
            # every probe that actually began must finish before return.
            failed_uid = '00000000-0000-0000-0000-000000000100'
            assert any(role == 'server' and uid == failed_uid for role, uid, _ in calls)
            assert sorted(finished) == sorted(key for key in calls
                if not (key[0] == 'server' and key[1] == failed_uid))
        else: assert not calls
    else:
        call()
        assert len(calls) == len(finished) == (6 if fault == 'different_tuning' else 5)
        assert len({uid for role, uid, _ in calls if role == 'server'}) == 4


@pytest.mark.parametrize(('role', 'expected_timeout'), [('server', 10), ('client', 8)])
def test_detached_start_transport_uses_role_bound_without_extending_deadline(
        rig, monkeypatch, role, expected_timeout):
    jobs, reservation = detached_reservation_fixture()
    selected = next(row for row in reservation['roles'] if row['role'] == role)
    snapshot = {'roundId': reservation['roundId'], 'generation': reservation['generation']}
    record = {'executionMode': 'detached-shard-v1', 'detachedReservation': reservation,
              'roundId': reservation['roundId'], 'generation': reservation['generation'],
              'shardIndex': reservation['shardIndex'], 'shardCount': reservation['shardCount'],
              'token': reservation['token']}
    traffic_epoch = (selected['containerID'], selected['restartCount'])
    monkeypatch.setattr(rig.provider, '_owned', lambda _: True)
    monkeypatch.setattr(rig.provider, '_pod', lambda *_: {
        'status': {'containerStatuses': [{'name': 'traffic', 'ready': True,
                                         'containerID': traffic_epoch[0],
                                         'restartCount': traffic_epoch[1]}]}})
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime',
                        lambda: reservation['createdMonotonic'] + 1)
    calls = []
    def run(_args, timeout):
        calls.append(timeout)
        return (f'STARTEDv1 {reservation["token"]} {"d" * 64} 101 202 101 '
                f'{selected["bootId"]} {selected["netns"]}\n')
    rig.resources.traffic._run = run
    result = rig.provider._detached_control(
        'start', record, jobs, snapshot, role=role, name=selected['pod'], uid=selected['podUid'])
    assert calls == [expected_timeout] and result['supervisorPid'] == 101


@pytest.mark.parametrize('substage', ['preflight_pod', 'exec', 'postflight_pod'])
def test_detached_control_policy_blocked_is_typed_without_remote_details(
        rig, monkeypatch, substage):
    jobs, reservation = detached_reservation_fixture()
    selected = next(row for row in reservation['roles'] if row['role'] == 'server')
    snapshot = {'roundId': reservation['roundId'], 'generation': reservation['generation']}
    record = {'executionMode': 'detached-shard-v1', 'detachedReservation': reservation,
              'shardIndex': 2, 'shardCount': 5, 'token': reservation['token']}
    epoch = (selected['containerID'], selected['restartCount'])
    monkeypatch.setattr(rig.provider, '_owned', lambda _: True)
    calls = [0]
    def pod(*_args):
        calls[0] += 1
        if ((substage == 'preflight_pod' and calls[0] == 1)
                or (substage == 'postflight_pod' and calls[0] == 2)):
            raise PolicyBlocked('SECRET remote pod detail token=' + reservation['token'])
        return {'status': {'containerStatuses': [{'name': 'traffic', 'ready': True,
                                                  'containerID': epoch[0], 'restartCount': epoch[1]}]}}
    monkeypatch.setattr(rig.provider, '_pod', pod)
    def run(*_args, **_kwargs):
        if substage == 'exec':
            raise PolicyBlocked('SECRET kubectl stderr token=' + reservation['token'])
        return (f'STATUSv1 {reservation["token"]} LISTENING {"d" * 64} 101 202 101 '
                f'{selected["bootId"]} {selected["netns"]} -\n')
    rig.resources.traffic._run = run
    with pytest.raises(RoundRuntimeBlocked, match='Detached control command failed') as caught:
        rig.provider._detached_control(
            'status', record, jobs, snapshot, role='server', name=selected['pod'],
            uid=selected['podUid'])
    assert caught.value.code == 'batch.detached_control_failed'
    assert caught.value.detached_diagnostic == {
        'kind': 'detached_control', 'role': 'server', 'action': 'status',
        'substage': substage, 'errorCategory': 'nonzero' if substage == 'exec' else 'blocked'}
    assert 'SECRET' not in json.dumps(caught.value.detached_diagnostic)
    assert reservation['token'] not in json.dumps(caught.value.detached_diagnostic)


def test_detached_typed_control_diagnostic_is_durable(rig):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    token = 'a' * 32
    rig.reserve(token, bindings, [asdict(job) for job in jobs],
                {job.supi: job.offered_kbps for job in jobs}, 10000)
    diagnostic = {'kind': 'detached_control', 'role': 'client', 'action': 'release',
                  'substage': 'exec', 'errorCategory': 'nonzero'}
    assert rig.provider._failure_reporter(rig.snapshot)(
        token, 'client_measurement', 'batch.detached_control_failed', [diagnostic]) is True
    receipt = next(row for row in rig.ledger.current()['actions']
                   if row.get('kind') == 'traffic_failure')
    assert receipt['code'] == 'batch.detached_control_failed'
    assert receipt['phase'] == 'client_measurement' and receipt['workerExits'] == [diagnostic]


@pytest.mark.parametrize('fault', ['extra', 'nonfinite', 'unknown_reason'])
def test_release_budget_failure_reporter_rejects_unbounded_or_unrecognized_fields(rig, fault):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    token = 'a' * 32
    rig.reserve(token, bindings, [asdict(job) for job in jobs],
                {job.supi: job.offered_kbps for job in jobs}, 10000)
    diagnostic = {'kind': 'release_budget', 'reasonCode': 'insufficient_child_completion',
                  'observerMonotonic': 1033., 'childDeadline': 1058., 'transportDeadline': 1068.,
                  'requiredSeconds': 27., 'remainingSeconds': 25.}
    if fault == 'extra': diagnostic['rawCommand'] = 'PRIVATE'
    elif fault == 'nonfinite': diagnostic['requiredSeconds'] = float('nan')
    else: diagnostic['reasonCode'] = 'PRIVATE'
    assert rig.provider._failure_reporter(rig.snapshot)(
        token, 'client_measurement', 'batch.receiver_readiness_failed', [diagnostic]) is False
    assert not any(a.get('kind') == 'traffic_failure' for a in rig.ledger.current()['actions'])


def test_detached_cancel_failure_preserves_primary_and_records_secondary_cleanup(rig, monkeypatch):
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 1200.0)
    jobs, reservation = detached_reservation_fixture()
    jobs = tuple(replace(job, generation=rig.snapshot['generation']) for job in jobs)
    reservation = dict(reservation, roundId=rig.snapshot['roundId'], generation=rig.snapshot['generation'],
                       jobs=detached_job_rows(jobs), manifestSha256=detached_manifest_sha256(jobs))
    record = {'executionMode': 'detached-shard-v1', 'detachedReservation': reservation,
              'shardIndex': 2, 'shardCount': 5, 'token': reservation['token']}
    failures = []
    def control(action_name, *_args, role, **_kwargs):
        if action_name == 'start':
            selected = next(row for row in reservation['roles'] if row['role'] == role)
            return {'bootId': selected['bootId'], 'netns': selected['netns']}
        failure = RoundRuntimeBlocked('typed primary' if action_name == 'status' else 'typed cancel')
        failure.code = 'batch.detached_control_failed'
        failure.detached_diagnostic = {'kind': 'detached_control', 'role': role,
            'action': action_name, 'substage': 'exec', 'errorCategory': 'nonzero'}
        raise failure
    rig.provider._detached_control = control
    rig.provider._owned = lambda _: True
    rig.provider._native_guard = lambda *_args, **_kwargs: True
    rig.provider._diagnostic_reporter = lambda *_: (lambda *_args: True)
    rig.provider._failure_reporter = lambda *_: (
        lambda _token, phase, code, rows: failures.append((phase, code, rows)) or True)
    with pytest.raises(RoundRuntimeBlocked, match='typed primary') as caught:
        rig.provider._run_detached_shard(record, jobs, rig.snapshot, lambda: False,
                                         lambda **_: (2008, 1300))
    assert caught.value.detached_diagnostic['action'] == 'status'
    assert [(phase, code) for phase, code, _ in failures] == [
        ('receiver_prepare', 'batch.detached_control_failed'),
        ('cleanup', 'batch.cleanup_unverified')]
    assert failures[1][2][0]['action'] == 'cancel'


def test_receiver_startup_serializes_same_uid_without_replaying_dispatch(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 100.0)
    slots = _ReceiverStartupSlots(['receiver'])
    held, waiting, release = Event(), Event(), Event()
    dispatched, active, maximum = [], [0], [0]
    lock = Lock()
    reservation = dict(admissionDeadline=152., serverChildDeadline=168., transportDeadline=173.)
    def dispatch(index):
        with lock:
            dispatched.append(index)
            active[0] += 1
            maximum[0] = max(maximum[0], active[0])
        if index == 0:
            held.set()
            assert release.wait(3)
        with lock:
            active[0] -= 1
        return index
    def run(index):
        return slots.run('receiver', reservation, cancelled=lambda: False,
                         owned=lambda: waiting.set() or True if index else True,
                         dispatch=lambda: dispatch(index))
    with ThreadPoolExecutor(max_workers=5) as pool:
        first = pool.submit(run, 0)
        try:
            assert held.wait(3)
            rest = [pool.submit(run, i) for i in range(1, 5)]
            assert waiting.wait(3)
            assert dispatched == [0]
        finally:
            release.set()
        assert first.result(timeout=3) == 0
        assert [f.result(timeout=3) for f in rest] == [1, 2, 3, 4]
    assert maximum == [1] and sorted(dispatched) == list(range(5))


def test_receiver_startup_different_uids_prepare_in_parallel(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 100.0)
    slots = _ReceiverStartupSlots(['a', 'b'])
    overlap = Barrier(2)
    reservation = dict(admissionDeadline=152., serverChildDeadline=168., transportDeadline=173.)
    def run(uid):
        def dispatch():
            overlap.wait(timeout=3)
            return uid
        return slots.run(uid, reservation, cancelled=lambda: False, owned=lambda: True, dispatch=dispatch)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(run, uid) for uid in ('a', 'b')]
        assert [f.result(timeout=4) for f in futures] == ['a', 'b']


@pytest.mark.parametrize('change', ['cancel', 'ownership', 'admissionDeadline',
                                     'serverChildDeadline', 'transportDeadline'])
def test_receiver_startup_wait_rejects_cancellation_ownership_and_each_deadline(monkeypatch, change):
    from concurrent.futures import ThreadPoolExecutor
    clock, cancelled, owned = [100.0], [False], [True]
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: clock[0])
    slots = _ReceiverStartupSlots(['receiver'])
    held, release, waiting = Event(), Event(), Event()
    dispatched = []
    reservation = dict(admissionDeadline=152., serverChildDeadline=168., transportDeadline=173.)
    # Independently exercise each bound, including malformed ordering: no limit is ignored.
    if change.endswith('Deadline'):
        reservation[change] = 101.
    frozen = deepcopy(reservation)
    def first_dispatch():
        held.set()
        assert release.wait(3)
    def wait_owned():
        waiting.set()
        return owned[0]
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(slots.run, 'receiver', frozen, cancelled=lambda: False,
                            owned=lambda: True, dispatch=first_dispatch)
        try:
            assert held.wait(3)
            second = pool.submit(slots.run, 'receiver', reservation,
                                 cancelled=lambda: cancelled[0], owned=wait_owned,
                                 dispatch=lambda: dispatched.append(True))
            assert waiting.wait(3)
            if change == 'cancel': cancelled[0] = True
            elif change == 'ownership': owned[0] = False
            else: clock[0] = 101.
            with pytest.raises(RoundRuntimeBlocked, match='cancelled|deadline expired'):
                second.result(timeout=3)
            assert not dispatched
        finally:
            release.set()
        first.result(timeout=3)
    assert reservation == frozen  # Waiting never renews an immutable deadline.


@pytest.mark.parametrize('fault', ['dispatch', 'after_acquire'])
def test_receiver_startup_releases_slot_after_dispatch_or_guard_exception(monkeypatch, fault):
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 100.0)
    slots = _ReceiverStartupSlots(['receiver'])
    reservation = dict(admissionDeadline=152., serverChildDeadline=168., transportDeadline=173.)
    guards = [0]
    def owned():
        guards[0] += 1
        if fault == 'after_acquire' and guards[0] == 2:
            raise RuntimeError('guard failed')
        return True
    def fail():
        raise RuntimeError('dispatch failed')
    with pytest.raises(RuntimeError, match='failed'):
        slots.run('receiver', reservation, cancelled=lambda: False, owned=owned, dispatch=fail)
    assert slots.run('receiver', reservation, cancelled=lambda: False,
                     owned=lambda: True, dispatch=lambda: 'next') == 'next'


def test_receiver_startup_rechecks_container_epoch_after_queue_wait(rig, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    jobs, reservation, record, snapshot, _, selected, epoch, calls = (
        _detached_recovery_control_fixture(rig, monkeypatch))
    monkeypatch.setattr(rig.provider, '_owned', lambda _: True)
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: 1200.)
    slots = _ReceiverStartupSlots([selected['podUid']])
    held, release, waiting = Event(), Event(), Event()
    def holder():
        held.set()
        assert release.wait(3)
    def dispatch():
        return rig.provider._detached_control('start', record, jobs, snapshot, role='server',
                                              name=selected['pod'], uid=selected['podUid'])
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(slots.run, selected['podUid'], reservation, cancelled=lambda: False,
                            owned=lambda: True, dispatch=holder)
        try:
            assert held.wait(3)
            second = pool.submit(slots.run, selected['podUid'], reservation, cancelled=lambda: False,
                                 owned=lambda: waiting.set() or True, dispatch=dispatch)
            assert waiting.wait(3)
            epoch[1] += 1
        finally:
            release.set()
        first.result(timeout=3)
        with pytest.raises(RoundRuntimeBlocked, match='container epoch changed'):
            second.result(timeout=3)
    assert calls == []  # Changed receiver is fenced before any remote start.


@pytest.fixture
def rig(tmp_path):
    store = GenerationStore(tmp_path / "ue.db")
    generation, _ = store.request(counts())
    epoch = "00000000-0000-0000-0000-000000000001:net:[4026532325]:6:00000000-0000-0000-0000-000000000002"
    uid = "00000000-0000-0000-0000-000000000003"
    pods = rendered_n6_pods()
    for index, pod in enumerate(pods):
        pod["metadata"]["uid"] = f"00000000-0000-0000-0000-{index+10:012d}"
        pod["metadata"]["name"] = "n6-" + list(counts())[index] + "-abcde-abcde"
        traffic = next(c for c in pod["spec"]["containers"] if c["name"] == "traffic")
        traffic["resources"] = {"limits": {"memory": TRAFFIC_RECEIVER_MEMORY_LIMIT}}
    ue = {"metadata": {"name": "cv-ue-g1-0", "uid": uid, "namespace": "free5gc-onprem",
                       "labels": {"cityverse.io/managed-by": "onprem-ue-controller", "cityverse.io/generation": "1"},
                       "annotations": {"cityverse.io/supis": json.dumps([generation["allocation"][0]["supi"]])}},
          "spec": {"containers": [{"name": "ue", "image": "ue@sha256:" + "a"*64},
                                  {"name": "traffic", "image": TRAFFIC_IMAGE,
                                   "resources": {"limits": {"memory": TRAFFIC_CLIENT_MEMORY_LIMIT}}}]}}
    pods.append(ue)
    for pod in pods:
        pod["status"] = {"phase": "Running", "containerStatuses": [{"name": "traffic", "ready": True, "state": {"running": {}}}]}
    mutation = {}
    def native(_generation):
        data = evidence(generation, time.time())
        data["sources"]["upf"]["epoch"] = json.dumps(dict.fromkeys(counts(), epoch))
        row = data["ues"][0]
        row["smf"]["smContextRef"] = "urn:uuid:00000000-0000-0000-0000-000000000004"
        row["upf"]["pfcpSeid"] = "123"
        row["ue"]["podUid"] = row["traffic"]["podUid"] = uid
        for section, fields in mutation.items():
            row[section].update(fields)
        return data
    def status():
        return EvidenceVerifier(stable_seconds=0).evaluate(generation, native(1))
    driver = SimpleNamespace(namespace="free5gc-onprem", image="ue@sha256:" + "a"*64,
                             kubectl=lambda *a: {"items": deepcopy(pods)})
    controller = SimpleNamespace(driver=driver, store=store, status=status, adapter=SimpleNamespace(observe=native))
    ledger = RoundLedger(tmp_path / "rounds.db")
    current = ledger.reserve(request(), baseline_verified=True, capabilities={"start": True})
    owner = status()["perUe"][0]
    snapshot = ledger.update(current["roundId"], current["sequence"], {"generation": 1, "stage": "verifying_connectivity",
        "perUe": [{k: owner[k] for k in ("supi", "slice", "sessionId", "podUid", "upf", "smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")} |
                  {"scenario": "baseline", "ueIp": owner["ip"], "tun": owner["interface"]}]})
    calls, fences = [], []
    measured_at = time.time() - .25
    fault = {"raise": False, "block": None}
    def pod(name, expected_uid):
        found = next(p for p in pods if p["metadata"]["name"] == name)
        assert found["metadata"]["uid"] == expected_uid
        fences.append((name, expected_uid))
        return deepcopy(found)
    def run(args, timeout):
        argv = args[5:]
        role = argv[4]
        records = ledger.current()["actions"]
        assert any(r.get("mode") == "batch" for r in records)  # Every exec follows durable write.
        record = next(a for a in records if a.get("token") == argv[5])
        calls.append((args[1], role, record["token"]))
        if fault["raise"]:
            raise TimeoutError("unknown native exec outcome")
        if role in ("ready", "client_ready"):
            return "READY\n"
        if role == "release":
            return "RELEASED\n"
        if role == "cancel":
            return ""
        if fault["block"] is not None:
            fault["block"].wait(timeout=5)
        jobs = build_jobs(record["bindings"], aggregate_kbps=record["aggregateKbps"], offered_by_supi=record["offeredBySupi"])
        lines = []
        for job in jobs:
            expected_pod = job.receiver_pod if role == "server" else job.ue_pod
            if expected_pod != args[1]:
                continue
            report = traffic_evidence(job)["server" if role == "server" else "client"]
            if role == "client":
                set_iperf_start(report, measured_at - 5)
            encoded = base64.b64encode(json.dumps(report).encode()).decode()
            lines.append(f"BATCHv1\t{job.key}\t{measured_at-5}\t{measured_at}\t0\t{encoded}")
        return "\n".join(lines)
    traffic = SimpleNamespace(pod=pod, _run=run)
    resources = NativeRoundResources(controller, traffic, policy_quiet=lambda: True)
    provider = NativeRoundBatch(resources, ledger, enabled=True)
    resources.batch = provider
    worker = NativeRoundCoordinator(ledger, resources, poll_seconds=.001, monotonic=DeadlineClock(), cleanup_timeout=.3)
    def reserve(token, bindings, jobs, rates, budget, *, workload=None):
        worker._action(action("traffic_window", mode="batch", token=token, bindings=bindings,
                              jobs=jobs, offeredBySupi=rates, aggregateKbps=budget, cleanupVerified=False,
                              **({"workload": workload} if workload is not None else {})))
        return True
    return SimpleNamespace(**locals())


def test_real_provider_journals_before_exec_and_preserves_measurement_age(rig):
    asyncio.run(rig.worker._measure("measuring_baseline"))
    result = rig.ledger.current()
    assert result["actions"][-1]["cleanupVerified"] is True
    assert len(result["actions"][-1]["jobs"]) == 2
    assert result["actions"][-1]["jobs"][0]["session_id"] == "1"
    assert result["actions"][-1]["jobs"][0]["pfcp_seid"] == "123"
    assert len(result["measurements"]) == 1
    assert result["measurements"][0]["receivedUplinkMbps"] == 1
    assert result["measurements"][0]["receivedDownlinkMbps"] == 1
    assert abs(seconds(result["observedAt"]) - rig.measured_at) < .00001
    assert len(rig.fences) == len(rig.calls) * 2


@pytest.mark.parametrize("role", ["client", "receiver"])
def test_batch_preflight_rejects_undersized_traffic_container(rig, role):
    jobs = build_jobs(rig.provider._bindings(rig.ledger.current()))
    job = jobs[0]
    name, uid = ((job.ue_pod, job.ue_uid) if role == "client"
                 else (job.receiver_pod, job.receiver_uid))
    pod = next(item for item in rig.pods if item["metadata"]["name"] == name)
    traffic = next(c for c in pod["spec"]["containers"] if c["name"] == "traffic")
    traffic["resources"]["limits"]["memory"] = "128Mi"
    with pytest.raises(RoundRuntimeBlocked, match="memory capacity"):
        rig.provider._pod(name, uid, jobs)


@pytest.mark.parametrize('count', [100, 500])
@pytest.mark.parametrize('fail_shard', [False, True])
def test_sharded_provider_drains_every_reserved_worker_and_aggregates_only_complete_round(
        monkeypatch, count, fail_shard):
    from test.subsystems.onprem.test_onprem_batch_traffic import binding as batch_binding
    from backend.onprem.traffic.protocol import build_shards
    from backend.onprem.traffic.workload import workload_metadata
    from threading import Lock
    bindings = []
    for index in range(count):
        row = batch_binding(index)
        row['ip'] = f'10.101.{index // 254}.{index % 254 + 1}'
        if count == 100:
            pod_index = index // 50
            row.update(pod=f'cv-ue-g18-{pod_index}',
                       podUid=f'00000000-0000-0000-0000-{pod_index + 1:012d}',
                       tun=f'uesimtun{index % 50}')
        bindings.append(row)
    owners = [{'supi': row['supi'], 'slice': 'embb', 'scenario': 'baseline',
               **({'podUid': row['podUid']} if count == 100 else {})}
              for row in bindings]
    snapshot = {'roundId': 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'generation': 18,
                'stage': 'measuring_baseline', 'perUe': owners, 'actions': [], 'strategy': 'none'}
    workload = workload_metadata(owners)
    rates = {row['supi']: row['appliedKbps'] for row in workload['perUe']}
    shards = build_shards(bindings, round_id=snapshot['roundId'], generation=18,
                          aggregate_kbps=workload['appliedUplinkKbps'], offered_by_supi=rates)
    if count == 100:
        assert len(shards) == 5
        for shard in shards:
            assert len(shard) == 40
            clients = {}
            for job in shard:
                clients.setdefault((job.ue_pod, job.ue_uid), set()).add(job.supi)
            assert sorted(map(len, clients.values())) == [10, 10]
    recorded, calls, diagnostics, failures = [], [], [], []
    lock = Lock()
    ledger = SimpleNamespace(current=lambda: {'actions': recorded})
    provider = NativeRoundBatch(SimpleNamespace(), ledger, enabled=True)
    monkeypatch.setattr(provider, '_bindings', lambda _: bindings)
    monkeypatch.setattr(provider, '_owned', lambda _: True)
    monkeypatch.setattr(provider, '_native_guard', lambda *a, **k: True)
    monkeypatch.setattr(provider, '_diagnostic_reporter',
                        lambda *a: lambda *args: diagnostics.append(args) or True)
    monkeypatch.setattr(provider, '_failure_reporter',
                        lambda *a: lambda *args: failures.append(args) or True)
    def transport(jobs, snapshot, cancelled, *, shard):
        lookup = {job.key: job for job in jobs}
        shard_index = (jobs[0].port - 5200) // 100
        def execute(pod, uid, argv, timeout):
            role, token = argv[4:6]
            with lock: calls.append((shard_index, role, token))
            if role == 'cancel': return ''
            if role in ('ready', 'client_ready'): return 'READY\n'
            if role == 'release': return 'RELEASED\n'
            if fail_shard and shard_index == 1 and role == 'client':
                raise TimeoutError('injected shard failure')
            manifest = base64.b64decode(argv[7]).decode()
            selected = [lookup[line.split('\t')[0]] for line in manifest.splitlines()]
            lines = []
            for job in selected:
                report = traffic_evidence(job)['client' if role == 'client' else 'server']
                sender = report.get('end', {}).get('sum_sent')
                received = report.get('end', {}).get('sum_received')
                if sender: sender['seconds'] = SHARD_DURATION_SECONDS
                if received: received['seconds'] = SHARD_DURATION_SECONDS
                now = base_time
                start = now - (SHARD_DURATION_SECONDS + (1 if role == 'client' else 2))
                finish = now - (1 if role == 'client' else .9)
                if role == 'client':
                    set_iperf_start(report, start)
                lines.append(f'BATCHv1\t{job.key}\t{start}\t{finish}\t0\t'
                             + base64.b64encode(json.dumps(report).encode()).decode())
            return '\n'.join(lines)
        return execute
    monkeypatch.setattr(provider, '_transport', transport)
    def reserve_shard(token, rows, jobs, selected_rates, budget, *, workload, shard_index, shard_count):
        assert jobs == [asdict(job) for job in shards[shard_index]]
        assert budget == sum(selected_rates.values())
        with lock:
            recorded.append({'id': str(shard_index), 'kind': 'traffic_window', 'token': token,
                             'jobs': jobs, 'shardIndex': shard_index, 'shardCount': shard_count})
        return True
    base_time = time.time()
    if fail_shard:
        with pytest.raises(TimeoutError, match='injected shard failure'):
            provider._sample_shards(snapshot, reserve_shard, lambda: False)
        assert failures
    else:
        result = provider._sample_shards(snapshot, reserve_shard, lambda: False)
        assert len(result['jobs']) == len(result['reports']) == 2 * count
        assert result['aggregate']['flowCount'] == 2 * count
        assert result['aggregate']['effectiveFinishedAt'] - result['aggregate']['effectiveStartedAt'] >= 8
        assert len(result['shardActionIds']) == len(shards)
        assert all(row['cleanupVerified'] is True for row in result['shardReceipts'])
    assert len(recorded) == len(shards)
    assert {index for index, role, _ in calls if role == 'cancel'} == set(range(len(shards)))
    assert len({token for _, role, token in calls if role == 'cancel'}) == len(shards)


@pytest.mark.parametrize('tuned', [False, True])
@pytest.mark.parametrize('failure', [None, 'partial_start', 'collect', 'unsupported',
                                     'collect_policy_cleanup', 'cancel_policy_cleanup',
                                     'slow_postflight', 'expired_postflight', 'release_budget'])
def test_detached_five_shard_real_ledger_publication_and_recovery(monkeypatch, tmp_path, failure, tuned):
    from backend.onprem.traffic.tuning import TUNED_SCHEMA, DEFAULT_TUNING
    if failure == 'unsupported' and not tuned:
        pytest.skip('Historical v1 has no offload request or capability contract')
    monkeypatch.setattr('backend.onprem.traffic.batch.verify_host_socket_tuning', lambda _: None)
    from test.subsystems.onprem.test_onprem_batch_traffic import binding as batch_binding
    from backend.onprem.traffic.workload import workload_metadata
    bindings = []
    for index in range(100):
        row = batch_binding(index)
        row.update(generation=32, ip=f'10.101.{index // 254}.{index % 254 + 1}', pod=f'cv-ue-g32-{index // 50}',
                   podUid=f'00000000-0000-0000-0000-{index // 50 + 1:012d}', tun=f'uesimtun{index % 50}')
        bindings.append(row)
    owners = [{key: row[key] for key in ('supi', 'slice', 'podUid', 'tun', 'sessionId', 'pfcpSeid',
                                         'smContextRef', 'dnn', 'sst', 'sd', 'upf', 'upfEpoch')}
              | {'scenario': 'baseline', 'ueIp': row['ip']} for row in bindings]
    ledger = RoundLedger(tmp_path / 'detached-rounds.db')
    current = ledger.reserve(request(), baseline_verified=True, capabilities={'start': True})
    snapshot = ledger.update(current['roundId'], current['sequence'], {
        'generation': 32, 'stage': 'measuring_baseline', 'perUe': owners})
    resources = SimpleNamespace(batch=None)
    provider = NativeRoundBatch(resources, ledger, enabled=True, detached=True)
    resources.batch = provider
    coordinator = NativeRoundCoordinator(ledger, resources, poll_seconds=.001,
                                         monotonic=DeadlineClock(), cleanup_timeout=.3)
    monkeypatch.setattr(provider, '_bindings', lambda _: bindings)
    monkeypatch.setattr(provider, '_owned', lambda _: True)
    guards = []
    clock = time.time()
    observer_clock = [clock]
    postflight_barrier = Barrier(5)
    def native_guard(jobs, *_args, **_kwargs):
        guards.append(len(jobs))
        if failure in {'slow_postflight', 'expired_postflight'} and len(guards) > 5:
            # Every shard must finish acquisition before the shared clock
            # advances for postflight I/O; avoid scheduler-dependent tests.
            postflight_barrier.wait(timeout=5)
            observer_clock[0] = clock + (24 if failure == 'slow_postflight' else 40)
        return True
    monkeypatch.setattr(provider, '_native_guard', native_guard)
    if failure in {'slow_postflight', 'expired_postflight'}:
        monkeypatch.setattr('backend.onprem.traffic.batch.time.time', lambda: observer_clock[0])
    boottime = [1000.0]
    monkeypatch.setattr('backend.onprem.traffic.batch.detached_boottime', lambda: boottime[0])
    def reservation(jobs, snap, *, token, shard_index, shard_count, identity_observations=None):
        identities = sorted({('server', j.receiver_pod, j.receiver_uid) for j in jobs} |
                            {('client', j.ue_pod, j.ue_uid) for j in jobs})
        roles = [{'role': role, 'namespace': 'free5gc-onprem', 'pod': pod, 'podUid': uid,
                  'containerID': 'containerd://' + f'{i + 1:064x}', 'restartCount': 0,
                  'bootId': '01234567-89ab-cdef-0123-456789abcdef',
                  'netns': f'net:[{4026532000 + i}]'} for i, (role, pod, uid) in enumerate(identities)]
        return {'schemaVersion': TUNED_SCHEMA if tuned else DETACHED_RESERVATION_SCHEMA, 'profile': SHARD_PROFILE,
                'roundId': snap['roundId'], 'generation': 32, 'shardIndex': shard_index,
                'shardCount': shard_count, 'token': token,
                'manifestSha256': detached_manifest_sha256(jobs, DEFAULT_TUNING if tuned else None),
                **({'trafficTuning': dict(DEFAULT_TUNING)} if tuned else {}),
                'jobs': detached_job_rows(jobs), 'createdMonotonic': 1000.0,
                'admissionDeadline': 1052.0, 'clientChildDeadline': 1058.0,
                'serverChildDeadline': 1063.0, 'transportDeadline': 1068.0,
                'clockSource': 'CLOCK_BOOTTIME', 'clockBootId': roles[0]['bootId'], 'roles': roles}
    monkeypatch.setattr(provider, '_build_detached_reservation', reservation)
    released, closed, failed_once = {}, set(), [False]
    startup_lock = Lock()
    injected_count, finished_shards = [0], set()
    def claim_failure(eligible):
        # Multiple role/shard threads can race to inject the first failure.
        with startup_lock:
            if eligible and not failed_once[0]:
                failed_once[0] = True
                injected_count[0] += 1
                return True
        return False
    run_shard = provider._run_detached_shard
    def tracked_shard(record, *args, **kwargs):
        try:
            return run_shard(record, *args, **kwargs)
        finally:
            with startup_lock:
                finished_shards.add(record['shardIndex'])
    monkeypatch.setattr(provider, '_run_detached_shard', tracked_shard)
    active_servers, maximum_servers, started_roles = {}, {}, set()
    def control(action_name, record, jobs, _snapshot, *, role, name, uid, epoch=0, recovery=False):
        identity = (record['token'], role, uid)
        selected = next(row for row in record['detachedReservation']['roles']
                        if row['role'] == role and row['podUid'] == uid)
        if action_name == 'capability':
            assert not started_roles and not released
            if failure == 'unsupported':
                raise RoundRuntimeBlocked('injected detached unsupported binary')
            return {}
        if action_name == 'start':
            if claim_failure(failure in {'partial_start', 'collect_policy_cleanup', 'cancel_policy_cleanup'}):
                raise RoundRuntimeBlocked('injected detached start crash')
            if role == 'server':
                with startup_lock:
                    active_servers[uid] = active_servers.get(uid, 0) + 1
                    maximum_servers[uid] = max(maximum_servers.get(uid, 0), active_servers[uid])
            try:
                time.sleep(record['shardIndex'] * .01)
                with startup_lock:
                    assert identity not in started_roles
                    started_roles.add(identity)
            finally:
                if role == 'server':
                    with startup_lock:
                        active_servers[uid] -= 1
            return {'bootId': selected['bootId'], 'netns': selected['netns']}
        if action_name == 'status':
            if failure == 'release_budget' and not recovery:
                boottime[0] = 1033.0  # Only 25s remain; original lead+18s+tail needs >=27s.
            if recovery and failure == 'collect_policy_cleanup':
                return {'state': 'SEALED', 'releaseEpoch': None}
            if recovery and record['token'] not in released:
                raise RoundRuntimeBlocked('absent before tombstone')
            return {'state': 'SEALED' if record['token'] in released else
                    ('LISTENING' if role == 'server' else 'ARMED'),
                    'releaseEpoch': epoch if record['token'] in released and role == 'client' else None}
        if action_name == 'release':
            assert len(started_roles) == 15  # Five shards x two clients + one server.
            released.setdefault(record['token'], epoch)
            assert released[record['token']] == epoch
            return {'releaseEpoch': epoch}
        if action_name == 'collect':
            if recovery and failure == 'collect_policy_cleanup':
                raise PolicyBlocked('Scoped traffic command failed; no retry')
            if claim_failure(failure == 'collect'):
                raise RoundRuntimeBlocked('injected detached collect failure')
            owned = [job for job in jobs if (job.receiver_uid if role == 'server' else job.ue_uid) == uid]
            lines = []
            for job in owned:
                report = traffic_evidence(job)['server' if role == 'server' else 'client']
                if tuned:
                    report.setdefault('start', {}).update(sock_bufsize=1048576,
                        sndbuf_actual=2097152, rcvbuf_actual=2097152)
                sender, received = report.get('end', {}).get('sum_sent'), report.get('end', {}).get('sum_received')
                if sender: sender['seconds'] = SHARD_DURATION_SECONDS
                if received: received['seconds'] = SHARD_DURATION_SECONDS
                report.setdefault('start', {}).setdefault('timestamp', {})
                set_iperf_start(report, clock - 20)
                report['start'].setdefault('test_start', {}).update(protocol='UDP', num_streams=1,
                    omit=0, bidir=0, reverse=int(job.direction == 'dl'))
                for summary in (sender, received):
                    if summary is not None: summary.update(start=0, end=summary['seconds'])
                payload = base64.b64encode(json.dumps(report).encode()).decode()
                # Timestamp fixture rounds upward to milliseconds. Leave a
                # real wrapper tail so its18s local phase fits that envelope.
                lines.append(f'BATCHv1\t{job.key}\t{clock-20}\t{clock-1.99}\t0\t{payload}')
            return {'count': len(owned), 'batchOutput': '\n'.join(lines) + '\n'}
        if action_name == 'cancel':
            if recovery and failure == 'cancel_policy_cleanup':
                raise PolicyBlocked('Scoped traffic command failed; no retry')
            closed.add(identity); return {'closureDigest': 'f' * 64}
        raise AssertionError(action_name)
    monkeypatch.setattr(provider, '_detached_control', control)
    if failure in {None, 'slow_postflight'}:
        asyncio.run(coordinator._measure_batch_shards('measuring_baseline', snapshot))
        final = ledger.current()
        assert len(final['measurements']) == 100
        windows = [row for row in final['actions'] if row.get('kind') == 'traffic_window']
        assert all(row['cleanupVerified'] is True and row.get('accepted') is True
                   and row.get('effectVerified') is True for row in windows)
        assert all([point['phase'] for point in row['workerDiagnostics']['checkpoints']]
                   == ['native_postflight', 'evidence_reduce', 'final_freshness'] for row in windows)
        aggregate = next(row for row in final['actions'] if row.get('kind') == 'traffic_aggregate')
        assert aggregate['effectVerified'] is True
        assert aggregate['requested'] is False and aggregate['installed'] is False
        assert aggregate['effectiveFinishedAt'] - aggregate['effectiveStartedAt'] >= 8
        assert len(released) == 5 and len(set(released.values())) == 1
        assert len(guards) == 10 and len(closed) == 15
        assert len(started_roles) == 15 and set(maximum_servers.values()) == {1}
        assert len(windows) == 5
    elif failure == 'release_budget':
        with pytest.raises(PolicyBlocked) as caught:
            asyncio.run(coordinator._measure_batch_shards('measuring_baseline', snapshot))
        assert caught.value.code == 'batch.receiver_readiness_failed'
        # A fresh SQLite-backed reader proves the diagnostic survives the real
        # provider failure reporter, coordinator and durable action schema.
        saved = RoundLedger(tmp_path / 'detached-rounds.db').current()
        failures = [a for a in saved['actions'] if a.get('kind') == 'traffic_failure'
                    and a.get('phase') == 'client_measurement']
        assert len(failures) == 5 and not released
        for failure_row in failures:
            assert failure_row['code'] == 'batch.receiver_readiness_failed'
            budget = next(r for r in failure_row['workerExits'] if r.get('kind') == 'release_budget')
            assert budget['reasonCode'] == 'insufficient_child_completion'
            assert budget['observerMonotonic'] == 1033.
            assert budget['childDeadline'] == 1058. and budget['remainingSeconds'] == 25.
            assert 27 <= budget['requiredSeconds'] <= 28
            timing = next(r for r in failure_row['workerExits'] if r.get('kind') == 'detached_preparation_timing')
            assert len(timing['controlTimings']) == 6
            assert all(r['dispatched'] and r['accepted'] for r in timing['controlTimings'])
            assert timing['nativePreflightSeconds'] <= timing['allStartsAfterSeconds'] <= timing['allStatusesAfterSeconds']
        assert not saved.get('measurements')
        provider._cleanup(saved)
        assert all(a['cleanupVerified'] for a in ledger.current()['actions'] if a['kind']=='traffic_window')
    elif failure == 'expired_postflight':
        with pytest.raises(PolicyBlocked, match='stale batch window|jointly fresh'):
            asyncio.run(coordinator._measure_batch_shards('measuring_baseline', snapshot))
        assert not ledger.current().get('measurements')
        provider._cleanup(ledger.current())
        assert all(row['cleanupVerified'] is True for row in ledger.current()['actions']
                   if row.get('kind') == 'traffic_window')
    else:
        with pytest.raises((RoundRuntimeBlocked, PolicyBlocked),
                           match='injected detached|Shard readiness failed before common release|startup cancelled'):
            asyncio.run(coordinator._measure_batch_shards('measuring_baseline', snapshot))
        assert finished_shards == (set() if failure == 'unsupported' else set(range(5)))
        assert injected_count[0] == (1 if failure in {
            'partial_start', 'collect_policy_cleanup', 'cancel_policy_cleanup', 'collect'} else 0)
        failed = ledger.current()
        assert not failed.get('measurements')
        if failure == 'cancel_policy_cleanup':
            with pytest.raises(PolicyBlocked, match='Scoped traffic command failed'):
                provider._cleanup(failed)
            assert any(row.get('cleanupVerified') is not True for row in ledger.current()['actions']
                       if row.get('kind') == 'traffic_window')
            return
        provider._cleanup(failed)
        final = ledger.current()
        windows = [row for row in final['actions'] if row.get('kind') == 'traffic_window']
        assert all(row['cleanupVerified'] is True and row.get('accepted') is not True
                   and row.get('effectVerified') is not True for row in windows)
        if failure == 'collect_policy_cleanup':
            assert len(closed) == 15
        if failure == 'unsupported':
            assert not started_roles and not released
            assert len(closed) == 15
        else:
            assert any(row.get('workerDiagnostics', {}).get('checkpoints') for row in windows)


def test_shard_original_failure_precedes_cancellation_and_drains_workers(monkeypatch, tmp_path):
    bindings = []
    for index in range(100):
        row = traffic_binding(index)
        row.update(generation=32, ip=f'10.101.0.{index + 1}', pod=f'cv-ue-g32-{index // 50}',
                   podUid=f'00000000-0000-0000-0000-{index // 50 + 1:012d}', tun=f'uesimtun{index % 50}')
        bindings.append(row)
    ledger = RoundLedger(tmp_path / 'ordered-failure.db')
    current = ledger.reserve(request(), baseline_verified=True, capabilities={'start': True})
    snapshot = ledger.update(current['roundId'], current['sequence'], {
        'generation': 32, 'stage': 'measuring_baseline',
        'perUe': [dict(row, scenario='baseline') for row in bindings]})
    resources = SimpleNamespace(batch=None)
    provider = NativeRoundBatch(resources, ledger, enabled=True, detached=True)
    resources.batch = provider
    monkeypatch.setattr(provider, '_bindings', lambda _: bindings)
    monkeypatch.setattr(provider, '_build_detached_reservation', lambda *a, **k: {})
    monkeypatch.setattr(provider, '_preflight_detached_tuning', lambda *a: None)
    arrived, exited, lock = Barrier(5), set(), Lock()
    original = RoundRuntimeBlocked('original high-index failure')
    def run(record, jobs, snap, cancelled, schedule, *, startup_slots, startup_cancelled):
        index = record['shardIndex']
        try:
            arrived.wait(timeout=5)
            if index == 4:
                raise original
            # Wait for the production abort notification, which must follow
            # publication of original; index zero then fails second.
            deadline = time.monotonic() + 5
            while not startup_cancelled() and time.monotonic() < deadline:
                time.sleep(.001)
            assert startup_cancelled()
            raise RoundRuntimeBlocked('secondary barrier cancellation')
        finally:
            with lock:
                exited.add(index)
    monkeypatch.setattr(provider, '_run_detached_shard', run)
    coordinator = NativeRoundCoordinator(ledger, resources)
    with pytest.raises(RoundRuntimeBlocked) as caught:
        asyncio.run(coordinator._measure_batch_shards('measuring_baseline', snapshot))
    assert caught.value is original
    assert exited == set(range(5))
    assert not ledger.current()['measurements']


def _worker_result_fixture(rig, role):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    token = 'a' * 32
    rig.reserve(token, bindings, [asdict(j) for j in jobs],
                {j.supi: j.offered_kbps for j in jobs}, 10000)
    first = jobs[0]
    pod, uid = ((first.ue_pod, first.ue_uid) if role == 'client'
                else (first.receiver_pod, first.receiver_uid))
    return token, {'kind': 'worker_result', 'role': role, 'pod': pod, 'podUid': uid,
                   'jobKeys': sorted(j.key for j in jobs), 'substage': 'wait',
                   'errorCategory': 'timeout', 'elapsedSeconds': 40., 'budgetSeconds': 38.}


@pytest.mark.parametrize('role', ['client', 'server'])
def test_worker_result_failure_diagnostic_binds_exact_native_group(rig, role):
    token, diagnostic = _worker_result_fixture(rig, role)
    assert rig.provider._failure_reporter(rig.snapshot)(
        token, 'client_measurement', 'batch.worker_failed', [diagnostic]) is True
    receipt = rig.ledger.current()['actions'][-1]
    assert receipt['kind'] == 'traffic_failure'
    assert receipt['workerExits'] == [diagnostic]
    assert receipt.get('effectVerified') is not True


@pytest.mark.parametrize('fault', ['pod', 'uid', 'missing_key', 'duplicate_key', 'foreign_key',
                                  'negative', 'nan', 'infinity', 'bool', 'over_budget', 'raw', 'role'])
def test_worker_result_failure_diagnostic_rejects_forged_or_invalid_values(rig, fault):
    token, diagnostic = _worker_result_fixture(rig, 'client')
    if fault == 'pod': diagnostic['pod'] = 'foreign-pod'
    elif fault == 'uid': diagnostic['podUid'] = 'foreign-uid'
    elif fault == 'missing_key': diagnostic['jobKeys'].pop()
    elif fault == 'duplicate_key': diagnostic['jobKeys'].append(diagnostic['jobKeys'][0])
    elif fault == 'foreign_key': diagnostic['jobKeys'][0] = 'foreign-key'
    elif fault == 'negative': diagnostic['elapsedSeconds'] = -1
    elif fault == 'nan': diagnostic['elapsedSeconds'] = float('nan')
    elif fault == 'infinity': diagnostic['budgetSeconds'] = float('inf')
    elif fault == 'bool': diagnostic['budgetSeconds'] = True
    elif fault == 'over_budget': diagnostic['budgetSeconds'] = 39
    elif fault == 'raw': diagnostic['raw'] = 'must not persist'
    elif fault == 'role': diagnostic['role'] = 'cancel'
    assert rig.provider._failure_reporter(rig.snapshot)(
        token, 'client_measurement', 'batch.worker_failed', [diagnostic]) is False
    assert not any(a.get('kind') == 'traffic_failure' for a in rig.ledger.current()['actions'])


def test_original_worker_diagnostics_persist_before_first_cleanup_and_never_validate(rig):
    original = rig.traffic._run
    def run(args, timeout):
        if args[9] == 'cancel':
            window = next(a for a in rig.ledger.current()['actions'] if a.get('kind')=='traffic_window')
            diagnostics=window['workerDiagnostics']
            assert diagnostics['validated'] is False and diagnostics['effectVerified'] is False
            assert len(diagnostics['rawRecords'])==2
            assert window['effectVerified'] is False
        return original(args, timeout)
    rig.traffic._run=run
    asyncio.run(rig.worker._measure('measuring_baseline'))
    window=next(a for a in rig.ledger.current()['actions'] if a.get('kind')=='traffic_window')
    assert [p['phase'] for p in window['workerDiagnostics']['checkpoints']]==[
        'native_postflight','evidence_reduce','final_freshness']
    from backend.onprem.scenarios.presentation import project_round_summary
    assert 'workerDiagnostics' not in json.dumps(project_round_summary(rig.ledger.current()))


def test_diagnostic_reporter_rejects_unknown_owner_and_oversized_report(rig):
    bindings=rig.provider._bindings(rig.snapshot)
    jobs=build_jobs(bindings)
    reporter=rig.provider._diagnostic_reporter(rig.snapshot,jobs)
    numbers={'observerNow':106} | {n+s:105 for n in
        ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt') for s in ('Min','Max')}
    records={j.key:traffic_evidence(j) for j in jobs}
    assert reporter('a'*32,'native_postflight',records,numbers) is False
    records[jobs[0].key]['client']['oversized']='x'*(128*1024)
    assert reporter('a'*32,'native_postflight',records,numbers) is False


@pytest.mark.parametrize('poison', [float('nan'), float('inf'), float('-inf')])
def test_nested_nonfinite_raw_diagnostic_never_writes_and_cleanup_still_drains(rig, poison):
    original = rig.traffic._run
    def run(args, timeout):
        output = original(args, timeout)
        if args[9] not in {'client', 'server'}:
            return output
        lines=[]
        for line in output.splitlines():
            fields=line.split('\t')
            report=json.loads(base64.b64decode(fields[-1]))
            report['nestedDiagnostic']={'value':poison}
            fields[-1]=base64.b64encode(json.dumps(report).encode()).decode()
            lines.append('\t'.join(fields))
        return '\n'.join(lines)
    rig.traffic._run=run
    with pytest.raises(ValueError, match='Out of range float') as error:
        asyncio.run(rig.worker._measure('measuring_baseline'))
    assert error.value.diagnostic_persistence_failed is True
    windows=[a for a in rig.ledger.current()['actions'] if a.get('kind')=='traffic_window']
    assert len(windows)==1 and 'workerDiagnostics' not in windows[0]
    assert windows[0]['effectVerified'] is False
    assert sum(role=='cancel' for _,role,_ in rig.calls)==4


@pytest.mark.parametrize("section,field,value", [("smf", "smContextRef", "urn:uuid:00000000-0000-0000-0000-000000000099"),
                                                 ("upf", "pfcpSeid", "124")])
def test_same_ip_reconnect_fails_native_guard(rig, section, field, value):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    rig.mutation[section] = {field: value}
    assert rig.provider._native_guard(jobs, rig.snapshot) is False
    with pytest.raises(RoundRuntimeBlocked, match="immutable PDU"):
        rig.provider._bindings(rig.snapshot)


def test_native_guard_singleflights_simultaneous_shards(rig):
    from concurrent.futures import ThreadPoolExecutor
    jobs = build_jobs(rig.provider._bindings(rig.snapshot))
    original = rig.controller.adapter.observe
    entered, release = Event(), Event()
    calls = []
    lock = Lock()
    def observe(generation):
        with lock:
            calls.append(generation)
        entered.set()
        assert release.wait(2)
        return original(generation)
    rig.controller.adapter.observe = observe
    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = [pool.submit(rig.provider._native_guard, jobs, rig.snapshot) for _ in range(5)]
        assert entered.wait(1)
        time.sleep(.05)
        assert calls == [rig.snapshot["generation"]]
        release.set()
        assert [future.result(timeout=2) for future in futures] == [True] * 5
    assert calls == [rig.snapshot["generation"]]


def test_native_guard_cache_is_invalidated_by_stage_and_short_ttl(rig, monkeypatch):
    import backend.onprem.traffic.batch as module
    jobs = build_jobs(rig.provider._bindings(rig.snapshot))
    original = rig.controller.adapter.observe
    calls = []
    now = [100.0]
    monkeypatch.setattr(module.time, "monotonic", lambda: now[0])
    rig.controller.adapter.observe = lambda generation: calls.append(generation) or original(generation)

    assert rig.provider._native_guard(jobs, rig.snapshot) is True
    now[0] += .5
    assert rig.provider._native_guard(jobs, rig.snapshot) is True
    assert len(calls) == 1

    current = rig.ledger.batch_control()
    staged = deepcopy(rig.snapshot)
    staged["stage"] = "measuring_result"
    live = deepcopy(current)
    live["stage"] = staged["stage"]
    monkeypatch.setattr(rig.ledger, "batch_control", lambda: deepcopy(live))
    assert rig.provider._native_guard(jobs, staged) is True
    assert len(calls) == 2

    now[0] += rig.provider._NATIVE_GUARD_TTL_SECONDS + .01
    assert rig.provider._native_guard(jobs, staged) is True
    assert len(calls) == 3


def test_native_guard_failed_refresh_never_reuses_stale_success(rig, monkeypatch):
    import backend.onprem.traffic.batch as module
    jobs = build_jobs(rig.provider._bindings(rig.snapshot))
    original = rig.controller.adapter.observe
    now = [200.0]
    calls = []
    fail = [False]
    monkeypatch.setattr(module.time, "monotonic", lambda: now[0])
    def observe(generation):
        calls.append(generation)
        if fail[0]:
            raise TimeoutError("injected native observation failure")
        return original(generation)
    rig.controller.adapter.observe = observe

    assert rig.provider._native_guard(jobs, rig.snapshot) is True
    now[0] += rig.provider._NATIVE_GUARD_TTL_SECONDS + .01
    fail[0] = True
    assert rig.provider._native_guard(jobs, rig.snapshot) is False
    assert rig.provider._native_guard(jobs, rig.snapshot) is False
    assert len(calls) == 2

    now[0] += rig.provider._NATIVE_GUARD_TTL_SECONDS + .01
    fail[0] = False
    assert rig.provider._native_guard(jobs, rig.snapshot) is True
    assert len(calls) == 3


def test_stale_native_batch_snapshot_reports_failed_conjunct(rig, monkeypatch):
    import backend.onprem.traffic.batch as module
    now = 2000.0
    stale = timestamp(now - 15.25)
    status = rig.resources.status()
    status.update(generation=rig.snapshot["generation"], status="established", observedAt=stale)
    rig.controller.status = lambda: deepcopy(status)
    monkeypatch.setattr(module.time, "time", lambda: now)
    with pytest.raises(NativeBatchSnapshotBlocked, match="Fresh native batch snapshot required") as caught:
        rig.provider._require_snapshot(rig.snapshot, status)
    diagnostic = caught.value.nativeSnapshotDiagnostic
    assert diagnostic["failedConjuncts"] == ["freshness"]
    assert diagnostic["expectedGeneration"] == diagnostic["observedGeneration"] == rig.snapshot["generation"]
    assert diagnostic["status"] == "established"
    assert diagnostic["observedAt"] == stale
    assert diagnostic["ageSeconds"] == pytest.approx(15.25)
    assert diagnostic["freshnessMaxSeconds"] == 15


@pytest.mark.parametrize("error,code", [
    ("Last observation expired", "last_observation_expired"),
    ("Runtime or identity evidence adapter is unavailable; no completion inferred", "adapter_unavailable"),
    ("Native evidence snapshot exceeded freshness deadline", "evidence_snapshot_deadline"),
    ("Native evidence unavailable: phase=native_oam; errorType=TimeoutExpired",
     "native_evidence_unavailable.native_oam.TimeoutExpired"),
    ("Native evidence unavailable: phase=arbitrary; errorType=TimeoutExpired", "unclassified"),
    ("Native evidence unavailable: phase=native_oam; errorType=SecretException", "unclassified"),
    ("Native evidence unavailable: phase=native_oam; errorType=TimeoutExpired\nsecret", "unclassified"),
    ("callback=https://private.invalid/?token=secret", "unclassified"),
    ({"token": "secret"}, "unclassified"),
])
def test_native_snapshot_block_persists_safe_status_reason_without_dispatch(rig, error, code):
    status = rig.resources.status()
    status.update(status="verification_unavailable", observedAt=None, errors=[error])
    rig.controller.status = lambda: deepcopy(status)
    with pytest.raises(NativeBatchSnapshotBlocked) as caught:
        rig.provider._require_snapshot(rig.snapshot, status)
    diagnostic = caught.value.nativeSnapshotDiagnostic
    assert diagnostic["statusErrorCodes"] == [code]
    assert diagnostic["statusErrorCount"] == 1
    assert diagnostic["statusErrorsTruncated"] is False
    assert diagnostic["failedConjuncts"] == ["freshness", "status"]
    assert diagnostic["freshnessMaxSeconds"] == 15
    assert "secret" not in json.dumps(diagnostic)
    assert not rig.calls


def test_status_diagnostic_caps_and_malformed_list():
    from backend.onprem.traffic.batch import status_error_diagnostic
    result = status_error_diagnostic(["Last observation expired"] * 100)
    assert result == {"statusErrorCodes": ["last_observation_expired"] * 8,
                      "statusErrorCount": 100, "statusErrorsTruncated": True}
    assert status_error_diagnostic(["x" * 10000])["statusErrorCodes"] == ["unclassified"]
    for value in (None, "secret", {"token": "secret"}, True):
        result = status_error_diagnostic(value)
        assert result["statusErrorCodes"] == ["malformed_error_list"]
        assert result["statusErrorCount"] is None and "secret" not in json.dumps(result)
    assert status_error_diagnostic([])["statusErrorCodes"] == []


def test_bindings_reads_native_once_without_reading_or_promoting_controller_cache(rig):
    stale_cache = {"generation": 1, "status": "verification_unavailable", "observedAt": None,
                   "errors": ["Last observation expired"]}
    original = deepcopy(stale_cache)
    rig.controller.status = lambda: (_ for _ in ()).throw(AssertionError("polling cache must not be read"))
    source = rig.controller.adapter.observe
    observed = []
    def once(generation):
        value = source(generation)
        observed.append((generation, deepcopy(value)))
        return value
    rig.controller.adapter.observe = once
    bindings = rig.provider._bindings(rig.snapshot)
    assert len(observed) == 1 and observed[0][0] == 1
    assert bindings[0]["supi"] == rig.snapshot["perUe"][0]["supi"]
    assert stale_cache == original and not rig.calls


@pytest.mark.parametrize("fault", ["stale", "future", "foreign_generation", "missing_source", "malformed"])
def test_bindings_actual_unknown_source_blocks_without_cached_fallback(rig, fault):
    raw = rig.controller.adapter.observe(1)
    if fault == "stale": raw["observedAt"] = timestamp(time.time()-16)
    elif fault == "future": raw["observedAt"] = timestamp(time.time()+2)
    elif fault == "foreign_generation": raw["generation"] = 2
    elif fault == "missing_source": raw["sources"]["upf"]["available"] = False
    else: raw = None
    calls=[]
    rig.controller.adapter.observe=lambda generation:(calls.append(generation),deepcopy(raw))[1]
    with pytest.raises(NativeBatchSnapshotBlocked):rig.provider._bindings(rig.snapshot)
    assert calls == [1] and not rig.calls


def test_bindings_actual_adapter_exception_is_safe_unavailable(rig):
    def unavailable(generation):raise TimeoutError("secret-url?token=private")
    rig.controller.adapter.observe=unavailable
    with pytest.raises(NativeBatchSnapshotBlocked) as caught:rig.provider._bindings(rig.snapshot)
    diag=caught.value.nativeSnapshotDiagnostic
    assert diag["statusErrorCodes"]==["native_evidence_unavailable.native_sources.TimeoutError"]
    assert "secret" not in json.dumps(diag) and not rig.calls


@pytest.mark.parametrize("when", ["before", "after_native", "after_pods"])
def test_bindings_preserves_policy_ownership_fence_around_reads(rig,when):
    quiet=[when!="before"];observed=[]
    rig.resources.policy_quiet=lambda:quiet[0]
    source=rig.controller.adapter.observe;pods=rig.resources._pods
    def observe(generation):
        observed.append(generation);raw=source(generation)
        if when=="after_native":quiet[0]=False
        return raw
    def podread():
        value=pods()
        if when=="after_pods":quiet[0]=False
        return value
    rig.controller.adapter.observe=observe;rig.resources._pods=podread
    with pytest.raises(RoundRuntimeBlocked):rig.provider._bindings(rig.snapshot)
    assert len(observed)==(0 if when=="before" else 1) and not rig.calls


@pytest.mark.parametrize("fault", ["snapshot_age", "individual_source_age", "generation"])
def test_bindings_post_pod_fence_uses_original_source_times_and_generation(rig,monkeypatch,fault):
    import backend.onprem.traffic.batch as module
    now=[time.time()];raw=rig.controller.adapter.observe(1)
    # Test-only generation creation pin allows a legitimately older source.
    generation=rig.resources.current_generation();generation["created"]=now[0]-100
    rig.resources.current_generation=lambda:deepcopy(generation)
    if fault=="individual_source_age":raw["sources"]["upf"]["observedAt"]=timestamp(now[0]-14)
    original=deepcopy(raw);observed=[]
    rig.controller.adapter.observe=lambda actual:(observed.append(actual),raw)[1]
    pods=rig.resources._pods
    def slowpods():
        value=pods()
        if fault=="generation":generation["generation"]=2
        else:now[0]+=16 if fault=="snapshot_age" else 2
        return value
    rig.resources._pods=slowpods;monkeypatch.setattr(module.time,"time",lambda:now[0])
    with pytest.raises(NativeBatchSnapshotBlocked):rig.provider._bindings(rig.snapshot)
    assert raw==original and observed==[1] and not rig.calls


@pytest.mark.parametrize("fault", ["namespace", "unpinned", "not_ready", "uid", "generation", "supi"])
def test_exec_fences_pod_identity_image_and_ownership(rig, fault):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    token = "a" * 32
    rig.reserve(token, bindings, [asdict(j) for j in jobs], {jobs[0].supi: 10000}, 10000)
    if fault == "namespace": rig.ue["metadata"]["namespace"] = "other"
    if fault == "unpinned": rig.ue["spec"]["containers"][1]["image"] = "latest"
    if fault == "not_ready": rig.ue["status"]["containerStatuses"][0]["ready"] = False
    if fault == "uid": rig.ue["metadata"]["uid"] = "replacement"
    if fault == "generation": rig.ue["metadata"]["labels"]["cityverse.io/generation"] = "2"
    if fault == "supi": rig.ue["metadata"]["annotations"]["cityverse.io/supis"] = "[]"
    with pytest.raises((RoundRuntimeBlocked, AssertionError)):
        rig.provider._transport(jobs, rig.snapshot)(jobs[0].ue_pod, jobs[0].ue_uid, worker_command("cancel", token), 38)
    assert not rig.calls


def test_modified_shell_or_unjournaled_token_starts_nothing(rig):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    execute = rig.provider._transport(jobs, rig.snapshot)
    command = worker_command("cancel", "a" * 32)
    with pytest.raises(RoundRuntimeBlocked): execute(jobs[0].ue_pod, jobs[0].ue_uid, command, 38)
    rig.reserve("a" * 32, bindings, [asdict(j) for j in jobs], {jobs[0].supi: 10000}, 10000)
    command[2] += "\nprintf injected"
    with pytest.raises(RoundRuntimeBlocked): execute(jobs[0].ue_pod, jobs[0].ue_uid, command, 38)
    assert not rig.calls


@pytest.mark.parametrize("fault", ["cleaning", "finished", "cleaned"])
@pytest.mark.parametrize("role", ["client", "client_ready", "release"])
def test_late_launch_cannot_reuse_closed_batch_reservation(rig, fault, role):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    rig.reserve("a"*32, bindings, [asdict(j) for j in jobs], {jobs[0].supi: 10000}, 10000)
    current = rig.ledger.current()
    actions = deepcopy(current["actions"])
    actions[0]["stage"] = "measuring_baseline"
    if fault == "cleaned": actions[0]["cleanupVerified"] = True
    patch = {"actions": actions, "stage": "cleaning" if fault == "cleaning" else "measuring_baseline"}
    if fault == "finished": patch["executionOutcome"] = "failed"
    rig.ledger.update(current["roundId"], current["sequence"], patch)
    with pytest.raises(RoundRuntimeBlocked, match="reservation"):
        rig.provider._transport(jobs, rig.snapshot)(jobs[0].ue_pod, jobs[0].ue_uid, worker_command(role, "a"*32, jobs, epoch=1), 38)
    assert not rig.calls


@pytest.mark.parametrize("timeout", [True, False, 0, -1, 39, float('nan'), float('inf'), '2'])
def test_barrier_transport_rejects_invalid_remaining_timeout(rig, timeout):
    bindings=rig.provider._bindings(rig.snapshot)
    jobs=build_jobs(bindings)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],{jobs[0].supi:10000},10000)
    with pytest.raises(RoundRuntimeBlocked):
        rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,worker_command('cancel','a'*32),timeout)
    assert not rig.calls


@pytest.mark.parametrize('role',['client_ready','release'])
def test_barrier_transport_rejects_partial_manifest(rig,role):
    from backend.onprem.traffic.workload import applied_rates, workload_metadata
    bindings=rig.provider._bindings(rig.snapshot)
    workload=workload_metadata(rig.snapshot['perUe'])
    rates=applied_rates(workload)
    budget=workload['appliedUplinkKbps']
    jobs=build_jobs(bindings,aggregate_kbps=budget,offered_by_supi=rates)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],rates,budget,workload=workload)
    current=rig.ledger.current()
    actions=deepcopy(current['actions']);actions[0]['stage']='measuring_baseline'
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'stage':'measuring_baseline'})
    with pytest.raises(RoundRuntimeBlocked,match='validated job manifest'):
        rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,worker_command(role,'a'*32,jobs[:1],epoch=1),2)
    assert not rig.calls


@pytest.mark.parametrize('slow_stage',['before_preflight_read','after_dispatch','after_postflight_read'])
def test_barrier_transport_deadline_includes_noninterruptible_fences(rig,slow_stage,monkeypatch):
    from backend.onprem.traffic.workload import applied_rates, workload_metadata
    bindings=rig.provider._bindings(rig.snapshot)
    workload=workload_metadata(rig.snapshot['perUe']);rates=applied_rates(workload)
    budget=workload['appliedUplinkKbps'];jobs=build_jobs(bindings,aggregate_kbps=budget,offered_by_supi=rates)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],rates,budget,workload=workload)
    current=rig.ledger.current();actions=deepcopy(current['actions']);actions[0]['stage']='measuring_baseline'
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'stage':'measuring_baseline'})
    pod,run=rig.provider._pod,rig.traffic._run
    calls={'pod':0}
    clock=[100.0]
    import backend.onprem.traffic.batch as module
    monkeypatch.setattr(module,'time',SimpleNamespace(monotonic=lambda:clock[0],time=time.time))
    def fence(kind,original,*args):
        calls[kind]+=1
        stage = ('before_preflight_read' if kind == 'pod' and calls[kind] == 1 else
                 'after_postflight_read')
        if slow_stage == stage:
            clock[0]+=.03
        return original(*args)
    def run_with_delay(args, timeout):
        result = run(args, timeout)
        if slow_stage == 'after_dispatch':
            clock[0]+=.03
        return result
    rig.provider._pod=lambda *a: fence('pod',pod,*a)
    rig.traffic._run=run_with_delay
    with pytest.raises(RoundRuntimeBlocked,match='deadline expired'):
        rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,
            worker_command('release','a'*32,jobs,epoch=int(time.time())+5),.02)
    assert bool(rig.calls) == (slow_stage != 'before_preflight_read')


def test_transport_deadline_failure_persists_typed_diagnostic(rig,monkeypatch):
    from backend.onprem.traffic.workload import applied_rates, workload_metadata
    bindings=rig.provider._bindings(rig.snapshot)
    workload=workload_metadata(rig.snapshot['perUe']);rates=applied_rates(workload)
    budget=workload['appliedUplinkKbps'];jobs=build_jobs(bindings,aggregate_kbps=budget,offered_by_supi=rates)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],rates,budget,workload=workload)
    current=rig.ledger.current();actions=deepcopy(current['actions']);actions[0]['stage']='measuring_baseline'
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'stage':'measuring_baseline'})
    clock=[100.0]
    import backend.onprem.traffic.batch as module
    monkeypatch.setattr(module,'time',SimpleNamespace(monotonic=lambda:clock[0],time=time.time))
    original_pod=rig.provider._pod
    def slow_pod(*args):
        clock[0]+=.03
        return original_pod(*args)
    rig.provider._pod=slow_pod
    execute=rig.provider._transport(jobs,rig.snapshot)
    with pytest.raises(Exception,match='deadline expired') as caught:
        execute(jobs[0].ue_pod,jobs[0].ue_uid,worker_command('release','a'*32,jobs,epoch=int(time.time())+5),.02)
    assert caught.value.code == 'batch.transport_deadline_expired'
    row=caught.value.transport_diagnostic
    assert row['role']=='release' and row['pod']==jobs[0].ue_pod and row['transportSubstage']=='after_preflight_read'
    assert row['elapsedSeconds'] > row['budgetSeconds'] and 'a'*32 not in json.dumps(row)


def test_transport_nonzero_is_typed_without_persisting_adapter_output(rig):
    from backend.onprem.runtime.errors import LocalKubernetesError
    from backend.onprem.traffic.workload import applied_rates, workload_metadata
    bindings = rig.provider._bindings(rig.snapshot)
    workload = workload_metadata(rig.snapshot['perUe'])
    rates = applied_rates(workload); budget = workload['appliedUplinkKbps']
    jobs = build_jobs(bindings, aggregate_kbps=budget, offered_by_supi=rates)
    rig.reserve('a' * 32, bindings, [asdict(j) for j in jobs], rates, budget, workload=workload)
    current = rig.ledger.current(); actions = deepcopy(current['actions']); actions[0]['stage'] = 'measuring_baseline'
    rig.ledger.update(current['roundId'], current['sequence'],
                      {'actions': actions, 'stage': 'measuring_baseline'})
    rig.traffic._run = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        LocalKubernetesError('SECRET kubectl stderr token=' + 'a' * 32))
    with pytest.raises(RoundRuntimeBlocked, match='transport command failed') as caught:
        rig.provider._transport(jobs, rig.snapshot)(
            jobs[0].receiver_pod, jobs[0].receiver_uid, worker_command('server', 'a' * 32, jobs), 8)
    row = caught.value.transport_diagnostic
    assert row['transportSubstage'] == 'dispatch_nonzero' and row['role'] == 'server'
    assert 'SECRET' not in json.dumps(row) and 'a' * 32 not in json.dumps(row)


def test_transport_timeout_failure_persists_ledger_receipt(rig):
    original = rig.traffic._run
    def timeout_release(args, timeout):
        role = args[9]
        if role == 'release':
            raise subprocess.TimeoutExpired(cmd=args, timeout=timeout)
        return original(args, timeout)
    rig.traffic._run = timeout_release
    with pytest.raises(RoundRuntimeBlocked, match='deadline expired'):
        asyncio.run(rig.worker._measure("measuring_baseline"))
    failures = [a for a in rig.ledger.current()['actions'] if a.get('kind') == 'traffic_failure']
    assert len(failures) == 1
    receipt = failures[0]
    assert receipt['phase'] == 'client_measurement' and receipt['code'] == 'batch.transport_deadline_expired'
    diagnostic = next(row for row in receipt['workerExits'] if row.get('kind') == 'transport')
    assert diagnostic['transportSubstage'] == 'dispatch' and diagnostic['role'] == 'release'
    assert 'token' not in receipt and 'a'*32 not in json.dumps(receipt)


def test_transport_invalid_command_is_not_labeled_as_dispatch(rig):
    bindings=rig.provider._bindings(rig.snapshot)
    jobs=build_jobs(bindings)
    rig.reserve('a'*32,bindings,[asdict(j) for j in jobs],{jobs[0].supi:10000},10000)
    current=rig.ledger.current();actions=deepcopy(current['actions']);actions[0]['stage']='measuring_baseline'
    rig.ledger.update(current['roundId'],current['sequence'],{'actions':actions,'stage':'measuring_baseline'})
    bad=worker_command('release','a'*32,jobs,epoch=1)
    bad[4]='debug'
    with pytest.raises(Exception,match='Invalid batch worker command') as caught:
        rig.provider._transport(jobs,rig.snapshot)(jobs[0].ue_pod,jobs[0].ue_uid,bad,2)
    assert caught.value.code == 'batch.transport_command_invalid'
    assert caught.value.transport_diagnostic['role']=='unknown'
    assert caught.value.transport_diagnostic['transportSubstage']=='command_validate'
    assert not rig.calls


def test_shard_transport_accepts_its_fixed_52_second_budget_only(rig):
    # The 18-second shard worker owns a 52-second transport lifetime.  This
    # checks the transport guard before any Pod or command is dispatched.
    shard = rig.provider._transport((), rig.snapshot, shard=True)
    with pytest.raises(RoundRuntimeBlocked, match='Batch round ownership changed'):
        shard('n6-embb', 'unused', [], 52)
    with pytest.raises(RoundRuntimeBlocked, match='validated job manifest'):
        shard('n6-embb', 'unused', [], 52.001)
    legacy = rig.provider._transport((), rig.snapshot)
    with pytest.raises(RoundRuntimeBlocked, match='validated job manifest'):
        legacy('n6-embb', 'unused', [], 52)
    assert not rig.calls


def test_failed_unknown_batch_stays_owned_until_exact_restart_recovery(rig):
    rig.fault["raise"] = True
    with pytest.raises(Exception): asyncio.run(rig.worker._measure("measuring_baseline"))
    current = rig.ledger.current()
    assert current["actions"][0]["cleanupVerified"] is False
    with pytest.raises(RoundConflict): rig.ledger.reserve(request(key="next"), baseline_verified=True, capabilities={"start": True})
    disabled = NativeRoundBatch(rig.resources, rig.ledger, enabled=False)
    with pytest.raises(Exception): asyncio.run(disabled.cleanup(current))
    assert rig.ledger.current()["actions"][0]["cleanupVerified"] is False
    rig.fault["raise"] = False
    rig.calls.clear()
    assert asyncio.run(disabled.cleanup(rig.ledger.current())) is True
    assert {call[1] for call in rig.calls} == {"cancel"}
    assert rig.ledger.current()["actions"][0]["cleanupVerified"] is True


def test_cancel_drains_inflight_batch_before_cleanup(rig):
    async def run():
        gate = Event()
        rig.fault["block"] = gate
        task = asyncio.create_task(rig.worker._measure("measuring_baseline"))
        for _ in range(100):
            if any(role == "client" for _, role, _ in rig.calls): break
            await asyncio.sleep(.01)
        assert any(role == "client" for _, role, _ in rig.calls)
        rig.worker._cancel.set()
        await asyncio.sleep(.02)
        assert not task.done()
        gate.set()
        with pytest.raises(RoundRuntimeBlocked, match="cancelled"): await task
        assert rig.ledger.current()["actions"][0]["cleanupVerified"] is False
        await rig.provider.cleanup(rig.ledger.current())
        assert rig.ledger.current()["actions"][0]["cleanupVerified"] is True
    asyncio.run(run())


def test_disabled_batch_cannot_execute_and_missing_recovery_provider_blocks(rig):
    rig.provider.enabled = False
    with pytest.raises(RoundRuntimeBlocked): asyncio.run(rig.provider.sample(rig.snapshot, rig.reserve))
    assert not rig.calls
    rig.worker._action(action("traffic_window", mode="batch", token="a"*32))
    rig.resources.batch = None
    with pytest.raises(RoundRuntimeBlocked): asyncio.run(rig.resources.prepare_cleanup(rig.ledger.current()))


def test_coordinator_startup_recovery_drains_batch_before_zero_with_flag_off(rig):
    async def run():
        rig.fault["raise"] = True
        with pytest.raises(Exception): await rig.worker._measure("measuring_baseline")
        rig.fault["raise"] = False
        rig.calls.clear()
        rig.resources.batch = NativeRoundBatch(rig.resources, rig.ledger, enabled=False)
        rig.resources._traffic_absent = lambda _: True
        async def stop(desired):
            assert rig.ledger.current()["actions"][0]["cleanupVerified"] is True
            assert {role for _, role, _ in rig.calls} == {"cancel"}
            result, _ = rig.store.request(desired)
            return {"generation": result["generation"]}
        async def released(_):
            return {**dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"), True),
                    "observedAt": timestamp()}
        rig.resources.request, rig.resources.release_proof = stop, released
        worker = NativeRoundCoordinator(rig.ledger, rig.resources, poll_seconds=.001, monotonic=DeadlineClock(), cleanup_timeout=.3)
        await worker.recover()
        await worker.wait()
        result = rig.ledger.current()
        assert result["stage"] == "completed" and result["executionOutcome"] == "failed"
        assert result["cleanupStatus"] == "verified"
    asyncio.run(run())


@pytest.mark.parametrize("stale", [False, True])
def test_legacy_49_coordinator_maps_all_98_windows_without_refreshing_old_evidence(tmp_path, stale):
    from test.subsystems.onprem.test_onprem_batch_traffic import binding
    from test.subsystems.onprem.test_onprem_round_runtime import Resources, window
    async def run():
        ledger = RoundLedger(tmp_path / "rounds.db")
        initial = ledger.reserve(request(49), baseline_verified=True, capabilities={"start": True})
        bindings = [binding(i) for i in range(49)]
        owners = [{"supi": b["supi"], "scenario": "baseline", "slice": "embb", "sessionId": b["sessionId"],
                   "podUid": b["podUid"], "ueIp": b["ip"], "tun": b["tun"], "upf": b["upf"]} |
                   {k: b[k] for k in ("smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")} for b in bindings]
        ledger.update(initial["roundId"], initial["sequence"], {"generation": 18, "stage": "verifying_connectivity", "perUe": owners})
        resources = Resources()
        finished = time.time() - (16 if stale else .5)
        class Provider:
            enabled = True
            async def sample(self, snapshot, reserve, **_kwargs):
                jobs = build_jobs(bindings)
                serialized = [asdict(j) for j in jobs]
                rates = {job.supi: job.offered_kbps for job in jobs[::2]}
                reserve("a"*32, bindings, serialized, rates, 10000)
                # Contract fixture must retain immutable raw before publishing;
                # it is not a live receiver/capacity attestation.
                raw = {job.key:{k:v for k,v in traffic_evidence(job).items() if k != 'job'} for job in jobs}
                timing = {'observerNow':time.time(), **{name+suffix:None for name in
                    ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt') for suffix in ('Min','Max')}}
                ledger.batch_checkpoint(snapshot['roundId'],snapshot['generation'],'a'*32,serialized,
                    'native_postflight',timing,raw=raw)
                reports = []
                by_supi = {o["supi"]: o for o in owners}
                for job in jobs:
                    reports.append(window({"binding": {**by_supi[job.supi], "ip": job.ue_ip, "generation": job.generation},
                        "direction": job.direction, "receiver_uid": job.receiver_uid, "endpoint": job.endpoint,
                        "port": job.port, "duration": 5,
                        "offered_mbps": job.offered_kbps / 1000}, finished=finished))
                return {"token": "a"*32, "jobs": serialized, "reports": reports, "cleanupVerified": True}
        resources.batch = Provider()
        worker = NativeRoundCoordinator(ledger, resources)  # Public admission remains one UE.
        assert worker.verified_max_ues == 1
        if stale:
            with pytest.raises(RoundRuntimeBlocked): await worker._measure("measuring_baseline")
            assert ledger.current()["measurements"] == []
        else:
            await worker._measure("measuring_baseline")
            result = ledger.current()
            assert len(result["measurements"]) == 49
            assert sum(len(r["windows"]) for r in result["measurements"]) == 98
            assert abs(seconds(result["observedAt"]) - finished) < .00001
    asyncio.run(run())


def test_cancel_during_prelaunch_native_guard_starts_no_new_worker(rig):
    original = rig.controller.adapter.observe
    reads = []
    def cancel_after_read(generation):
        value = original(generation)
        reads.append(generation)
        if len(reads) == 2:  # First read is now the pre-reservation binding snapshot.
            rig.worker._cancel.set()
        return value
    rig.controller.adapter.observe = cancel_after_read
    with pytest.raises(RoundRuntimeBlocked, match="cancelled"):
        asyncio.run(rig.worker._measure("measuring_baseline"))
    assert not any(role in {"server", "client"} for _, role, _ in rig.calls)
    assert rig.ledger.current()["actions"][0]["cleanupVerified"] is False


def test_cancel_during_binding_observation_never_reserves_or_dispatches(rig):
    original = rig.controller.adapter.observe
    def cancel_after_read(generation):
        value = original(generation)
        rig.worker._cancel.set()
        return value
    rig.controller.adapter.observe = cancel_after_read
    with pytest.raises(RoundRuntimeBlocked, match="cancelled"):
        asyncio.run(rig.worker._measure("measuring_baseline"))
    assert not rig.calls and rig.ledger.current()["actions"] == []


def test_reducer_failure_retains_durable_raw_before_cancel_and_failure_after_join(rig):
    original = rig.traffic._run
    cancelled = []
    def corrupt_server(args, timeout):
        output = original(args, timeout)
        if args[9] == "server":
            lines = []
            for line in output.splitlines():
                fields = line.split("\t")
                report = json.loads(base64.b64decode(fields[5]))
                report["start"]["connected"][0]["remote_host"] = "172.22.62.10"
                fields[5] = base64.b64encode(json.dumps(report).encode()).decode()
                lines.append("\t".join(fields))
            return "\n".join(lines)
        if args[9] == "cancel":
            window = next(a for a in rig.ledger.current()["actions"] if a.get("kind") == "traffic_window")
            diagnostics = window['workerDiagnostics']
            assert diagnostics['validated'] is False and diagnostics['effectVerified'] is False
            raw = diagnostics['rawRecords']
            assert len(raw) == 2
            assert all(r['clientExit'] == r['serverExit'] == 0 for r in raw.values())
            assert diagnostics['checkpoints'][0]['phase'] == 'native_postflight'
            cancelled.append(True)
        return output
    rig.traffic._run = corrupt_server
    with pytest.raises(Exception, match="receiver socket"):
        asyncio.run(rig.worker._measure("measuring_baseline"))
    assert len(cancelled) == 4
    receipt = next(a for a in rig.ledger.current()["actions"] if a.get("kind") == "traffic_failure")
    assert receipt["code"] == "batch.receiver_socket_identity_mismatch"
    assert receipt["phase"] == "evidence_reduce"
    assert len(receipt["workerExits"]) == 2
    assert all(r["clientExit"] == r["serverExit"] == 0 for r in receipt["workerExits"])
    assert "token" not in receipt and "stderr" not in receipt


def test_failure_receipt_rejects_foreign_token_raw_fields_and_round(rig):
    asyncio.run(rig.worker._measure("measuring_baseline"))
    window = rig.ledger.current()["actions"][0]
    persist = rig.provider._failure_reporter(rig.snapshot)
    assert persist("b"*32, "evidence_reduce", "batch.worker_failed", []) is False
    assert persist(window["token"], "evidence_reduce", "batch.worker_failed", [{"key":"u00-ul", "stderr":"secret"}]) is False
    assert persist(window["token"], "evidence_reduce", "untrusted", []) is False
    other = {**rig.snapshot, "generation":999}
    assert rig.provider._failure_reporter(other)(window["token"], "cleanup", "batch.worker_failed", []) is False


def test_failure_receipt_persists_transport_elapsed_beyond_exec_budget(rig):
    asyncio.run(rig.worker._measure("measuring_baseline"))
    window = rig.ledger.current()["actions"][0]
    row = {"kind": "transport", "role": "release", "pod": "cv-ue-g1-0",
           "transportSubstage": "after_preflight_read", "elapsedSeconds": 39.5, "budgetSeconds": 38}
    assert rig.provider._failure_reporter(rig.snapshot)(window["token"], "client_measurement",
                                                        "batch.transport_deadline_expired", [row]) is True
    receipt = [a for a in rig.ledger.current()["actions"] if a.get("kind") == "traffic_failure"][-1]
    assert receipt["workerExits"] == [row]


def test_shard_failure_receipt_accepts_profile_transport_budget_but_not_more(rig):
    bindings = rig.provider._bindings(rig.snapshot)
    jobs = build_jobs(bindings)
    token = 'a' * 32
    rig.worker._action(action("traffic_window", mode="batch", token=token,
                              bindings=bindings, jobs=[asdict(job) for job in jobs],
                              offeredBySupi={job.supi: job.offered_kbps for job in jobs},
                              aggregateKbps=10000, cleanupVerified=False,
                              shardIndex=0, shardCount=1))
    row = {"kind": "transport", "role": "client", "pod": "cv-ue-g1-0",
           "transportSubstage": "dispatch", "elapsedSeconds": 52.1,
           "budgetSeconds": 52}
    persist = rig.provider._failure_reporter(rig.snapshot)
    assert persist(token, "client_measurement", "batch.transport_deadline_expired", [row]) is True
    assert persist(token, "client_measurement", "batch.worker_failed",
                   [{**row, "budgetSeconds": 53}]) is False


def test_lease_selects_subset_from_whole_fleet_and_rejects_unleased_jobs(rig):
    owner = deepcopy(rig.provider._bindings(rig.snapshot)[0])
    identity = {key: owner[key] for key in ("supi", "slice", "generation", "podUid", "ip", "sessionId",
                                             "tun", "upf", "smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")}
    identity["interface"] = identity.pop("tun")
    lease = {"generation": 1, "fleetDigest": "a" * 64,
             "counts": {"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0},
             "supis": [owner["supi"]], "identities": [identity]}
    rig.snapshot = {**rig.snapshot, "fleetLease": lease}
    rig.ledger.batch_control = lambda: deepcopy(rig.snapshot)
    foreign = {**identity, "supi": "imsi-208930100009999", "podUid": "foreign", "ip": "10.101.0.99"}
    selected = rig.provider._selected_rows(rig.snapshot, [identity, foreign])
    assert [row["supi"] for row in selected] == lease["supis"]
    assert rig.provider._jobs_owned([SimpleNamespace(supi=owner["supi"])], rig.snapshot) is True
    assert rig.provider._jobs_owned([SimpleNamespace(supi=foreign["supi"])], rig.snapshot) is False
    stale = deepcopy(rig.snapshot)
    stale["fleetLease"]["fleetDigest"] = "b" * 64
    assert rig.provider._jobs_owned([SimpleNamespace(supi=owner["supi"])], stale) is False
