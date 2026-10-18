"""Portable synthetic lifecycle contracts; no private artifacts or live state."""
from copy import deepcopy
from dataclasses import asdict, replace
import hashlib
import json

import pytest

from backend.onprem.policy.errors import PolicyBlocked
from backend.onprem.evidence.batch_receipts import encoded, digest
from backend.onprem.capacity.performance import sharded_capacity_windows, audit_capacity
from backend.onprem.traffic.protocol import (BatchBlocked, BatchJob, DetachedReceiverContract,
    SHARD_PROFILE, aggregate_shards, detached_receiver_contract, reduce_evidence, validate_receiver_contract,
    detached_accounting_interval)
from backend.onprem.traffic.batch import (DETACHED_ADMISSION_SECONDS, DETACHED_CLIENT_CHILD_SECONDS,
    DETACHED_SERVER_CHILD_SECONDS, DETACHED_TRANSPORT_SECONDS, detached_job_rows, detached_manifest_sha256)
from backend.onprem.traffic.worker import SCHEMA
from backend.onprem.traffic.tuning import DEFAULT_TUNING, TUNED_SCHEMA
from test.subsystems.onprem.test_onprem_batch_traffic import round_shard_fixture
from test.subsystems.onprem.test_onprem_capacity_100_shards import shard_snapshot


BOOT = '01234567-89ab-cdef-0123-456789abcdef'


def reservation(jobs, *, round_id, generation, shard_index, shard_count, token, tuned=True):
    identities = sorted({('server', j.receiver_pod, j.receiver_uid) for j in jobs}
                        | {('client', j.ue_pod, j.ue_uid) for j in jobs})
    roles = [dict(role=role, namespace='free5gc-onprem', pod=pod, podUid=uid,
                  containerID='containerd://' + f'{i+1:064x}', restartCount=0,
                  bootId=BOOT, netns=f'net:[{4026532000+i}]') for i, (role, pod, uid) in enumerate(identities)]
    origin = 10.0
    value = dict(schemaVersion=TUNED_SCHEMA if tuned else SCHEMA, profile=SHARD_PROFILE,
        roundId=round_id, generation=generation, shardIndex=shard_index, shardCount=shard_count,
        token=token, manifestSha256=detached_manifest_sha256(jobs, DEFAULT_TUNING if tuned else None),
        jobs=detached_job_rows(jobs), roles=roles, clockSource='CLOCK_BOOTTIME', clockBootId=BOOT,
        createdMonotonic=origin, admissionDeadline=origin+DETACHED_ADMISSION_SECONDS,
        clientChildDeadline=origin+DETACHED_CLIENT_CHILD_SECONDS,
        serverChildDeadline=origin+DETACHED_SERVER_CHILD_SECONDS,
        transportDeadline=origin+DETACHED_TRANSPORT_SECONDS)
    if tuned: value['trafficTuning'] = dict(DEFAULT_TUNING)
    return value


def contract_for(jobs, round_id, index, token, *, count=5, tuned=True):
    value = reservation(jobs, round_id=round_id, generation=18, shard_index=index,
                        shard_count=count, token=token, tuned=tuned)
    return detached_receiver_contract(value, jobs, round_id=round_id, generation=18,
                                      shard_index=index, shard_count=count, token=token)


def fixture(tuned=True):
    shards, receipts, rid = round_shard_fixture(50)
    for index, (jobs, item) in enumerate(zip(shards, receipts)):
        item['receiverContract'] = contract_for(jobs, rid, index, item['token'], tuned=tuned)
        for record in item['records'].values():
            prepare_local_reports(record['client'], record['server'])
    return shards, receipts, rid


def prepare_local_reports(client, server):
    server['start']['timestamp'] = deepcopy(client['start']['timestamp'])
    for report in (client, server):
        report['start'].setdefault('test_start', {}).update(
            protocol='UDP', num_streams=1, omit=0, reverse=client['start']['test_start']['reverse'], bidir=0)
        for summary in report['end'].values():
            if isinstance(summary, dict) and 'seconds' in summary:
                summary.update(start=0, end=summary['seconds'])


@pytest.mark.parametrize('tuned', [False, True])
def test_long_receiver_requires_exact_frozen_detached_reservation(tuned):
    shards, receipts, _ = fixture(tuned)
    jobs, item = shards[0], receipts[0]
    record = item['records'][jobs[0].key]
    record['receiverStartedAt'] = record['receiverFinishedAt'] - 49.522625208
    with pytest.raises(BatchBlocked) as caught:
        reduce_evidence(jobs, item['records'], now=120, maximum_age=25, profile=SHARD_PROFILE)
    assert caught.value.code == 'batch.receiver_timestamp_invalid'
    for now, age in [(120, 25), (145, 35)]:
        samples = reduce_evidence(jobs, item['records'], now=now, maximum_age=age,
                                   profile=SHARD_PROFILE, receiver_contract=item['receiverContract'])
        assert all(r['receiverContractDigest'] == item['receiverContract'].sha256 for r in samples)


@pytest.mark.parametrize('fault', ['scalar', 'dict', 'digest', 'canonical', 'job', 'round', 'generation',
                                  'token', 'shard', 'deadline', 'unknown_schema', 'boolean_generation', 'job_generation'])
def test_forged_or_mismatched_contract_is_rejected(fault):
    shards, receipts, rid = fixture()
    jobs, item = shards[0], receipts[0]
    contract = item['receiverContract']
    if fault == 'scalar': contract = 68
    elif fault == 'dict': contract = dict(receiverMaximum=68)
    elif fault == 'digest': contract = replace(contract, sha256='f'*64)
    elif fault == 'canonical': contract = replace(contract, canonical=contract.canonical+' ')
    elif fault == 'job': jobs = (replace(jobs[0], pfcp_seid='999'), *jobs[1:])
    elif fault == 'job_generation': jobs = tuple(replace(j, generation=19) for j in jobs)
    else:
        body = json.loads(contract.canonical)
        if fault == 'round': body['roundId'] = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'
        if fault == 'generation': body['generation'] += 1
        if fault == 'token': body['token'] = 'f'*32
        if fault == 'shard': body['shardIndex'] = 1
        if fault == 'deadline': body['reservation']['serverChildDeadline'] += 1
        if fault == 'unknown_schema': body['reservation']['schemaVersion'] = 'unknown'
        if fault == 'boolean_generation': body['generation'] = True
        raw = json.dumps(body, sort_keys=True, separators=(',', ':'))
        contract = DetachedReceiverContract(raw, hashlib.sha256(raw.encode()).hexdigest())
    with pytest.raises(PolicyBlocked): validate_receiver_contract(contract, jobs)


@pytest.mark.parametrize('fault', ['missing', 'foreign', 'duplicate', 'wrong_mode'])
def test_aggregate_revalidates_every_contract_against_actual_shard_context(fault):
    shards, receipts, rid = fixture()
    if fault == 'missing': receipts[0].pop('receiverContract')
    if fault == 'foreign': receipts[0]['receiverContract'] = contract_for(
        shards[0], 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 0, receipts[0]['token'])
    if fault == 'duplicate': receipts[0]['receiverContract'] = receipts[1]['receiverContract']
    mode = 'attached' if fault == 'wrong_mode' else 'detached-shard-v1'
    with pytest.raises(PolicyBlocked):
        aggregate_shards(shards, receipts, round_id=rid, generation=18, now=120, execution_mode=mode)


def test_aggregate_preserves_long_bound_digest_and_all_flow_identity():
    shards, receipts, rid = fixture()
    for item in receipts:
        for record in item['records'].values():
            record['receiverStartedAt'] = record['receiverFinishedAt'] - 49.522625208
    output = aggregate_shards(shards, receipts, round_id=rid, generation=18, now=120,
                              execution_mode='detached-shard-v1')
    assert output['flowCount'] == 100 and output['effectiveFinishedAt'] - output['effectiveStartedAt'] >= 8
    assert {s['receiverContractDigest'] for s in output['samples']} == {
        r['receiverContract'].sha256 for r in receipts}


@pytest.mark.parametrize('fault', ['client124', 'server124', 'report_error', 'stale25', 'stale35', 'past68'])
def test_contract_never_repairs_real_failures_or_relaxes_freshness(fault):
    shards, receipts, _ = fixture()
    jobs, item = shards[0], receipts[0]
    record = item['records'][jobs[0].key]
    now, age = 120, 25
    if fault == 'client124': record['clientExit'] = 124
    if fault == 'server124': record['serverExit'] = 124
    if fault == 'report_error': record['server']['error'] = 'synthetic interrupted measurement'
    if fault == 'stale25': now = record['finishedAt'] + 25
    if fault == 'stale35': now, age = record['finishedAt'] + 35, 35
    if fault == 'past68': record['receiverStartedAt'] = record['receiverFinishedAt'] - 68.01
    with pytest.raises(PolicyBlocked):
        reduce_evidence(jobs, item['records'], now=now, maximum_age=age,
                        profile=SHARD_PROFILE, receiver_contract=item['receiverContract'])


def detached_snapshot():
    snapshot = shard_snapshot()
    for window in [a for a in snapshot['actions'] if a['kind'] == 'traffic_window']:
        jobs = tuple(BatchJob(**j) for j in window['jobs'])
        value = reservation(jobs, round_id=snapshot['roundId'], generation=18,
            shard_index=window['shardIndex'], shard_count=5, token=window['token'])
        contract = detached_receiver_contract(value, jobs, round_id=snapshot['roundId'],
            generation=18, shard_index=window['shardIndex'], shard_count=5, token=window['token'])
        window.update(executionMode='detached-shard-v1', detachedReservation=value)
        for report in window['reports']:
            report['receiverStartedAt'] = report['receiverFinishedAt'] - 54
            report['receiverContractDigest'] = contract.sha256
            report['clientFinishedAt'] = report['finishedAt']
            prepare_local_reports(report['client'], report['server'])
            job = next(j for j in jobs if j.direction == report['direction'] and j.port == report['port'])
            report['effectiveStartedAt'], report['effectiveFinishedAt'] = detached_accounting_interval(
                job, report['client'], report['server'], report['startedAt'], report['clientFinishedAt'],
                report['receiverStartedAt'], report['receiverFinishedAt'])
        window['workerDiagnostics'] = dict(rawRecords={job.key: dict(
            client=report['client'], server=report['server'], clientExit=0, serverExit=0,
            startedAt=report['startedAt'], finishedAt=report['clientFinishedAt'],
            receiverStartedAt=report['receiverStartedAt'], receiverFinishedAt=report['receiverFinishedAt'])
            for job, report in zip(jobs, window['reports'])})
    for aggregate in [a for a in snapshot['actions'] if a['kind'] == 'traffic_aggregate']:
        reports = [r for a in snapshot['actions'] if a['kind'] == 'traffic_window'
                   and a['stage'] == aggregate['stage'] for r in a['reports']]
        aggregate['effectiveStartedAt'] = max(r['effectiveStartedAt'] for r in reports)
        aggregate['effectiveFinishedAt'] = min(r['effectiveFinishedAt'] for r in reports)
    return snapshot


@pytest.mark.parametrize('fault', [None, 'missing_digest', 'forged_digest', 'missing_reservation',
    'deadline', 'foreign_job', 'forged_mode', 'attached_digest', 'missing_client_finish',
    'forged_client_finish', 'old_optimistic_interval', 'missing_server_clock'])
def test_persisted_two_stage_capacity_receipts_rebuild_the_same_contract(fault):
    snapshot = detached_snapshot()
    window = next(a for a in snapshot['actions'] if a['kind'] == 'traffic_window')
    if fault == 'missing_digest': window['reports'][0].pop('receiverContractDigest')
    if fault == 'forged_digest': window['reports'][0]['receiverContractDigest'] = 'f'*64
    if fault == 'missing_reservation': window.pop('detachedReservation')
    if fault == 'deadline': window['detachedReservation']['serverChildDeadline'] += 1
    if fault == 'foreign_job': window['detachedReservation']['jobs'][0]['ueUid'] = '0'*36
    if fault == 'forged_mode': window['executionMode'] = 'arbitrary'
    if fault == 'attached_digest':
        window.pop('executionMode'); window.pop('detachedReservation')
    if fault == 'missing_client_finish': window['reports'][0].pop('clientFinishedAt')
    if fault == 'forged_client_finish': window['reports'][0]['clientFinishedAt'] += 1
    if fault == 'old_optimistic_interval': window['reports'][0]['effectiveStartedAt'] = window['reports'][0]['startedAt']
    if fault == 'missing_server_clock': window['reports'][0]['server']['start'].pop('timestamp')
    if fault:
        with pytest.raises(ValueError): sharded_capacity_windows(snapshot)
    else:
        result = sharded_capacity_windows(snapshot)
        assert set(result) == {'measuring_baseline', 'measuring_result'}
        # A genuine attached snapshot retains its original acceptance path.
        assert set(sharded_capacity_windows(shard_snapshot())) == set(result)


@pytest.mark.parametrize('fault', ['missing_server_clock', 'foreign_server_clock', 'future_server_clock', 'missing_local_duration',
    'peer_fallback', 'omit', 'streams', 'duration_envelope', 'sender_flag', 'summary_start', 'summary_end'])
def test_detached_accounting_requires_both_own_clocks_and_explicit_local_duration(fault):
    shards, receipts, _ = fixture()
    jobs, item = shards[0], receipts[0]
    record = item['records'][jobs[0].key]
    server = record['server']
    key = 'sum_received' if jobs[0].direction == 'ul' else 'sum_sent'
    if fault == 'missing_server_clock': server['start'].pop('timestamp')
    if fault == 'foreign_server_clock': server['start']['timestamp'] = dict(timesecs=98, timemillisecs=98000)
    if fault == 'future_server_clock': server['start']['timestamp'] = dict(timesecs=119, timemillisecs=119000)
    if fault == 'missing_local_duration': server['end'].pop(key)
    if fault == 'peer_fallback': server['end']['sum'] = server['end'].pop(key)
    if fault == 'omit': server['start']['test_start']['omit'] = 1
    if fault == 'streams': server['start']['test_start']['num_streams'] = 2
    if fault == 'duration_envelope': server['start']['timestamp'] = dict(timesecs=101, timemillisecs=101000)
    if fault == 'sender_flag': server['end'][key]['sender'] = not server['end'][key]['sender']
    if fault == 'summary_start': server['end'][key]['start'] = 1
    if fault == 'summary_end': server['end'][key]['end'] += 1
    with pytest.raises(PolicyBlocked):
        reduce_evidence(jobs, item['records'], now=120, maximum_age=25, profile=SHARD_PROFILE,
                        receiver_contract=item['receiverContract'])


@pytest.mark.parametrize('finish,accepted', [(127.99999, True), (128, False), (128.001, False)])
def test_unknown_phase_start_uses_guaranteed_intersection_not_connection_plus_duration(finish, accepted):
    shards, receipts, _ = fixture()
    jobs, item = shards[0], receipts[0]
    for r in item['records'].values():
        r['finishedAt'] = r['receiverFinishedAt'] = finish
    # Possible local starts range from100 to F-18. Every such18s accounting
    # phase contains [F-18,118]. Old timestamp+18 arithmetic would claim18s.
    legacy = reduce_evidence(jobs, item['records'], now=130, maximum_age=25, profile=SHARD_PROFILE)
    assert legacy[0]['effectiveFinishedAt'] - legacy[0]['effectiveStartedAt'] == 18
    if accepted:
        samples = reduce_evidence(jobs, item['records'], now=130, maximum_age=25,
            profile=SHARD_PROFILE, receiver_contract=item['receiverContract'])
        assert 109.99999 < samples[0]['effectiveStartedAt'] < 110
        assert 117.99999 < samples[0]['effectiveFinishedAt'] < 118
        assert samples[0]['clientFinishedAt'] == finish
    else:
        with pytest.raises(BatchBlocked) as caught:
            reduce_evidence(jobs, item['records'], now=130, maximum_age=25,
                profile=SHARD_PROFILE, receiver_contract=item['receiverContract'])
        assert caught.value.code == 'batch.window_unverified'


def test_local_sender_duration_does_not_use_peer_receiver_duration():
    shards, receipts, _ = fixture()
    job = next(j for j in shards[0] if j.direction == 'ul')
    r = receipts[0]['records'][job.key]
    r['finishedAt'] = r['receiverFinishedAt'] = 119
    # Peer receiver duration20 must never replace this local sender18.
    r['client']['end']['sum_received'] = dict(sender=False, seconds=20, start=0, end=20)
    start, finish = detached_accounting_interval(job, r['client'], r['server'], 100, 119, 99, 119)
    assert 101 < start < 101.00001 and 117.99999 < finish < 118


@pytest.mark.parametrize('fault', [None, 'raw_clock', 'raw_exit124', 'raw_json', 'missing', 'both', 'bad_ref'])
def test_typed_compact_and_full_capacity_verifier_match_immutable_raw_provenance(fault):
    full = detached_snapshot()
    compact = deepcopy(full)
    for window in [a for a in compact['actions'] if a['kind'] == 'traffic_window']:
        diagnostic = window['workerDiagnostics']
        diagnostic['rawRecordsRef'] = dict(schema='cityverse.batch-raw/v1', sha256=digest(encoded(diagnostic.pop('rawRecords'))))
    full_windows, compact_windows = sharded_capacity_windows(full), sharded_capacity_windows(compact)
    assert {k: v[1:] for k, v in full_windows.items()} == {k: v[1:] for k, v in compact_windows.items()}
    assert audit_capacity(full) == audit_capacity(compact)
    window = next(a for a in compact['actions'] if a['kind'] == 'traffic_window')
    raw_window = next(a for a in full['actions'] if a['kind'] == 'traffic_window')
    raw = raw_window['workerDiagnostics']['rawRecords']
    key = next(iter(raw))
    if fault == 'raw_clock': raw[key]['finishedAt'] += 1
    if fault == 'raw_exit124': raw[key]['clientExit'] = 124
    if fault == 'raw_json': raw[key]['client']['syntheticUnexpectedMetadata'] = True
    if fault in {'raw_clock', 'raw_exit124', 'raw_json'}:
        window['workerDiagnostics']['rawRecordsRef']['sha256'] = digest(encoded(raw))
    if fault == 'missing': window.pop('workerDiagnostics')
    if fault == 'both': window['workerDiagnostics']['rawRecords'] = raw
    if fault == 'bad_ref': window['workerDiagnostics']['rawRecordsRef']['schema'] = 'unknown'
    if fault:
        with pytest.raises(ValueError): sharded_capacity_windows(compact)


@pytest.mark.parametrize('offset,accepted', [(.000456, True), (.0011, False)])
def test_millisecond_connection_floor_intersects_own_wrapper_only_within_quantization(offset, accepted):
    shards, receipts, _ = fixture()
    jobs, item = shards[0], receipts[0]
    for r in item['records'].values():
        r['startedAt'] = r['receiverStartedAt'] = 100 + offset
        r['finishedAt'] = r['receiverFinishedAt'] = 119
    with pytest.raises(BatchBlocked):
        reduce_evidence(jobs, item['records'], now=120, maximum_age=25, profile=SHARD_PROFILE)
    if accepted:
        samples = reduce_evidence(jobs, item['records'], now=120, maximum_age=25,
            profile=SHARD_PROFILE, receiver_contract=item['receiverContract'])
        assert all(16.99 < r['effectiveFinishedAt'] - r['effectiveStartedAt'] < 17 for r in samples)
    else:
        with pytest.raises(BatchBlocked):
            reduce_evidence(jobs, item['records'], now=120, maximum_age=25,
                profile=SHARD_PROFILE, receiver_contract=item['receiverContract'])


def test_persisted_capacity_uses_same_quantized_own_clock_envelope():
    snapshot = detached_snapshot()
    window = next(a for a in snapshot['actions'] if a['kind'] == 'traffic_window')
    job = BatchJob(**window['jobs'][0])
    report = window['reports'][0]
    raw = window['workerDiagnostics']['rawRecords'][job.key]
    # on_connect100.000800 floors to100.000; both wrappers began100.000456.
    for target in (report, raw):
        target['startedAt'] = target['receiverStartedAt'] = 100.000456
    assert set(sharded_capacity_windows(snapshot)) == {'measuring_baseline', 'measuring_result'}
