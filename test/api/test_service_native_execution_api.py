"""HTTP contracts exercise real workload/job/recovery code; external Pods are doubles."""
from copy import deepcopy
from dataclasses import asdict
from uuid import uuid4

import pytest

from backend.onprem.traffic.protocol import BatchTraffic, build_jobs, build_shards
from backend.onprem.traffic.workload import workload_metadata_for_snapshot, applied_rates, validate_record_workload
from backend.onprem.traffic.planning import rate_budget
from backend.onprem.evidence.sla import native_intervals
from backend.onprem.agents.contracts import ScenarioContract
from backend.onprem.agents.memory import ValidatedMemory
from test.api.service_sla_receipts import service_request, seed_service_window, persist, assessment


def test_http_demand_compiles_asymmetric_jobs_and_exact_cleanup_manifest(api, monkeypatch):
    monkeypatch.setenv('CITYVERSE_ONPREM_QOS_MAX_OFFERED_KBPS', '400000')
    body = service_request()
    body['serviceRequirements']['services']['concert']['traffic'].update(offeredUplinkMbpsPerUe=2, offeredDownlinkMbpsPerUe=4)
    snapshot = seed_service_window(api, body)
    owners = snapshot['perUe']
    for i, row in enumerate(owners):
        row.update(pfcpSeid=str(i + 1), smContextRef='urn:uuid:' + str(uuid4()), dnn='internet', sst=1, sd='000001')
    workload = workload_metadata_for_snapshot(snapshot)
    rates = applied_rates(workload)
    bindings = [{**r, 'ip': r['ueIp'], 'pod': 'cv-ue-g7-0', 'receiverPod': 'n6-embb-fixture-fixture', 'receiverUid': str(uuid4())} for r in owners]
    for row in bindings:
        row['receiverUid'] = bindings[0]['receiverUid']
    jobs = build_jobs(bindings, aggregate_kbps=rate_budget(rates), offered_by_supi=rates, traffic_mode='qos')
    assert {job.offered_kbps for job in jobs if job.direction == 'ul'} == {2000}
    assert {job.offered_kbps for job in jobs if job.direction == 'dl'} == {4000}
    record = dict(workload=workload, offeredBySupi=rates, aggregateKbps=8000, bindings=bindings)
    assert validate_record_workload(record, snapshot, allow_legacy=False) == workload
    shards = build_shards(bindings, round_id=snapshot['roundId'], generation=7, aggregate_kbps=8000, offered_by_supi=rates, traffic_mode='qos')
    assert sorted((j.supi, j.direction, j.offered_kbps) for shard in shards for j in shard) == sorted((j.supi, j.direction, j.offered_kbps) for j in jobs)
    commands = []
    traffic = BatchTraffic(execute=lambda *args: commands.append(args), fence=lambda: True, native_guard=lambda _: True)
    assert traffic.recover(bindings, token='a' * 32, jobs=[asdict(j) for j in jobs], traffic_mode='qos')['cleanupVerified']
    assert len(commands) == 2  # One exact UE Pod and its receiver; no broad deletion.
    snapshot['actions'][0]['workload'] = workload
    persist(api, snapshot)
    view = api.client.get('/api/onprem/scenario-rounds/current?view=summary').json()
    assert view['actions'][0]['workload']['appliedDownlinkKbps'] == 8000
    assert view['actions'][0]['workload']['perUe'][0]['appliedUplinkKbps'] == 2000
    assert view['resolvedRequirements']['revision'] == workload['serviceContractRevision']


def test_native_interval_extraction_and_packet_weighting_through_sla_api(api, monkeypatch):
    monkeypatch.setenv('CITYVERSE_ONPREM_QOS_MAX_OFFERED_KBPS', '400000')
    snapshot = seed_service_window(api, service_request(count=1))
    for report in snapshot['actions'][0]['reports']:
        origin = report['effectiveStartedAt']
        receiver = {'intervals': [{'sum': {'start': i, 'end': i + 1, 'bits_per_second': 1500000,
                     'packets': 1000 if report['direction'] == 'ul' else 10, 'lost_packets': 0 if report['direction'] == 'ul' else 1, 'sender': False}} for i in range(5)]}
        sender = {'intervals': [{'sum': {'start': i, 'end': i + 1, 'bits_per_second': 4000000, 'sender': True}} for i in range(5)]}
        client, server = (sender, receiver) if report['direction'] == 'ul' else (receiver, sender)
        client['start'] = {'timestamp': {'timemillisecs': int(origin * 1000)}}
        report['slaIntervals'] = native_intervals(client, server, report['direction'], started_at=origin, finished_at=origin + 5)
    persist(api, snapshot)
    row = assessment(api, snapshot)['latestWindow']['services'][0]['perUe'][0]
    assert row['status'] == 'met'  # 1 / 1010 packets, not an average of 0% and 10%.
    assert row['metrics']['lossPercent']['observedMean'] == pytest.approx(100 / 1010)
    # Changing clocks removes evidence, without synthesizing per-second means.
    client['start']['timestamp']['timemillisecs'] += 100000
    assert native_intervals(client, server, report['direction'], started_at=origin, finished_at=origin + 5) == []


def test_http_frozen_sla_versions_isolate_aggregate_agent_memory(api, tmp_path, monkeypatch):
    monkeypatch.setenv('CITYVERSE_ONPREM_QOS_MAX_OFFERED_KBPS', '400000')
    snapshot = seed_service_window(api, service_request())
    snapshot['sla'] = assessment(api, snapshot)
    contract = ScenarioContract(snapshot['roundId'], snapshot['allocation']['events'], 'receivedUplinkMbps', 'increase', 5, 5,
        {'profile': {'ul': 2000, 'dl': 2000}}, traffic_mode='qos', service_requirements_revision=snapshot['resolvedRequirements']['revision'])
    memory = ValidatedMemory(tmp_path / 'memory.sqlite3')
    memory.record(contract, 0, snapshot, None, 'no_op', None, 'external-model-fixture', now=1)
    lesson = memory.search(contract)[0]
    assert lesson['sla']['status'] == 'met'
    assert 'perUe' not in str(lesson) and 'imsi-' not in str(lesson) and 'ueRef' not in str(lesson)
    other = ScenarioContract(snapshot['roundId'], snapshot['allocation']['events'], 'receivedUplinkMbps', 'increase', 5, 5,
        {'profile': {'ul': 2000, 'dl': 2000}}, traffic_mode='qos', service_requirements_revision='f' * 64)
    assert memory.search(other) == []
    changed = deepcopy(snapshot)
    changed['sla']['revision'] = 'f' * 64
    with pytest.raises(ValueError, match='revision'):
        memory.record(contract, 1, changed, None, 'no_op', None, 'external-model-fixture', now=2)
    assert len(memory.recent(contract)) == 1  # Invalid summary rolls back the transaction.


def test_real_planner_tool_reads_http_sla_and_learning_uses_after_observation(api, tmp_path, monkeypatch):
    import json
    from types import SimpleNamespace
    from backend.onprem.agents.graph import LangGraphAgentLoop
    from backend.onprem.agents.persistence import GraphArtifacts
    monkeypatch.setenv('CITYVERSE_ONPREM_QOS_MAX_OFFERED_KBPS', '400000')
    before = seed_service_window(api, service_request())
    before['sla'] = assessment(api, before)
    for row in before['perUe']:
        row['eventId'] = row['scenario']
    revision = before['resolvedRequirements']['revision']
    contract = ScenarioContract(before['roundId'], before['allocation']['events'], 'receivedUplinkMbps', 'increase', 5, 5,
        {'profile': {'ul': 2000, 'dl': 2000}}, traffic_mode='qos', service_requirements_revision=revision)
    class Model:
        model = 'external-scripted-model-port'
        calls = 0
        def complete(self, **kwargs):
            self.calls += 1
            context = json.loads(kwargs['messages'][0]['content'])
            assert context['service_requirements_revision'] == revision
            assert context['service_requirements']['revision'] == revision and context['sla']['status'] == 'met'
            if self.calls == 1:
                name, arguments = 'get_traffic_demand', {}
            else:
                tool = next(m for m in kwargs['messages'] if m.get('type') == 'function_call_output')
                demand = json.loads(tool['output'])
                assert demand['demand_source'] == 'user-service-requirements'
                assert demand['service_requirements']['services']['concert']['offeredDownlinkKbpsPerUe'] == 2000
                name, arguments = 'propose_policy', dict(action='hold', group_id=None, profile_id=None, reason='Existing throughput meets user SLA')
            return dict(response_id='external-' + str(self.calls), calls=[dict(id='call-' + str(self.calls), name=name, arguments=arguments)])
    model = Model()
    memory = ValidatedMemory(tmp_path / 'graph-memory.sqlite3')
    loop = LangGraphAgentLoop(contract, SimpleNamespace(scenario_active=lambda: True), SimpleNamespace(), SimpleNamespace(), memory,
        {role: model for role in ('planner', 'executor', 'validator')}, checkpoint_path=tmp_path / 'checkpoint.sqlite3', artifacts_path=tmp_path / 'graph.sqlite3',
        observations=SimpleNamespace(tools=lambda: [], read=lambda _: {'status': 'not_configured'},
            resource_snapshot=lambda: {'status': 'not_configured', 'cpu': {'usage_cores': None},
                                      'memory': {'usage_bytes': None}}))
    loop.round_id, loop.generation = before['roundId'], before['generation']
    loop.artifacts = GraphArtifacts(loop.artifacts_path, f"{loop.round_id}:{loop.generation}")
    state = dict(cycle=0, before_ref=loop.artifacts.put('observation', before))
    state.update(loop._plan(state))
    state['validated_ref'] = loop.artifacts.put('validated', {'outcome': 'external-no-op-fixture'})
    assert model.calls == 2
    for report in before['actions'][0]['reports']:
        report['slaIntervals'] = []
    persist(api, before)
    after = deepcopy(before)
    after['sla'] = assessment(api, after)
    state['verification_ref'] = loop.artifacts.put('verdict', dict(outcome='no_op', improvement_percent=None,
        after_ref=loop.artifacts.put('observation', after)))
    loop._learn(state)
    assert memory.recent(contract)[0]['sla']['status'] == 'unknown'
    assert memory.recent(contract)[0]['outcome'] == 'no_op'
