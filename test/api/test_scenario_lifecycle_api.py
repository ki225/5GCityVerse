"""Exercise the real coordinator and ledger through HTTP with external ports replaced.

The network/model observations here are fixture data, not live E2E evidence.
"""
import asyncio
from ipaddress import ip_network
from types import SimpleNamespace
import time

import httpx
import pytest

from backend.onprem.capacity.admission import CalibrationAdmission
from backend.onprem.capacity.promotion import PROFILE_ID, PROMOTION_SCOPE, VerifiedCapacityGrant
from backend.onprem.runtime.topology import SLICES
from backend.onprem.runtime.ue import allocate, timestamp
from backend.onprem.scenarios.coordinator import NativeRoundCoordinator


class NetworkPort:
    concurrency = 4

    def __init__(self):
        self.generation = {"generation": 10, "desired": dict.fromkeys(SLICES, 0)}
        self.requests = []

    async def baseline(self):
        return True

    async def prepare_cleanup(self, _snapshot):
        return True

    async def request(self, counts):
        self.requests.append(dict(counts))
        self.generation = {"generation": self.generation["generation"] + 1, "desired": dict(counts)}
        return {"generation": self.generation["generation"]}

    def current_generation(self):
        return self.generation

    def status(self):
        rows = [{**row, "generation": self.generation["generation"], "registered": True,
                 "pduEstablished": True, "trafficVerified": True,
                 "ip": str(ip_network(SLICES[row["slice"]]["pool"])[i + 2]),
                 "sessionId": str(i + 1), "podUid": "fixture-pod-" + str(i),
                 "interface": "uesimtun" + str(i), "upf": "upf-" + row["slice"]}
                for i, row in enumerate(allocate(self.generation["desired"]))]
        return {"generation": self.generation["generation"], "status": "established",
                "observedAt": timestamp(), "stableSince": timestamp(time.time() - 61), "perUe": rows}

    async def traffic_jobs(self, snapshot):
        return [{"binding": {**row, "ip": row["ueIp"], "generation": snapshot["generation"]},
                 "direction": direction, "receiver_uid": "fixture-receiver", "endpoint": "172.22.61.20",
                 "port": 20000 + i * 2 + int(direction == "dl"), "duration": 5, "offered_mbps": 0.1}
                for i, row in enumerate(snapshot["perUe"]) for direction in ("ul", "dl")]

    async def sample(self, job):
        now = time.time()
        return {"source": "native-iperf3-receiver", "binding": job["binding"],
                "direction": job["direction"], "receiverPodUid": job["receiver_uid"],
                "endpoint": job["endpoint"], "port": job["port"], "durationSeconds": job["duration"],
                "offeredTargetMbps": job["offered_mbps"], "startedAt": now - 5, "finishedAt": now,
                "receivedMbps": 0.1, "offeredObservedMbps": 0.1,
                "receivedBytes": 62500, "packets": 100, "lostPackets": 0}

    async def release_proof(self, _snapshot):
        return {**dict.fromkeys(("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"), True),
                "observedAt": timestamp(), "scope": "fixture-known-round"}


class ModelLoopPort:
    def __init__(self, path, fail):
        self.journal_path = path
        self.fixture_config_sha256 = 'c' * 64
        self.fail = fail
        self.calls = 0
        self.adapter = SimpleNamespace(cleanup=lambda rid: {"roundId": rid, "cleanupVerified": True, "actions": []})

    def bind(self, reader):
        self.reader = reader

    def claim_constrained(self, _snapshot):
        return None

    async def run(self, _coordinator):
        self.calls += 1
        if self.fail:
            raise RuntimeError("Fixture model failure")
        return [], None


@pytest.mark.parametrize("model_fails", [False, True])
def test_real_coordinator_lifecycle_and_next_request_via_api(api, model_fails):
    async def exercise():
        network = NetworkPort()
        model = ModelLoopPort(api.context.settings.state_file.parent / "fixture-ai.sqlite3", model_fails)
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, "a" * 64, "b" * 64, "c" * 64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, network,
            verified_max_ues=100, capacity_grant=grant, capacity_grant_reader=lambda: grant,
            adaptive_runtime=model, calibration=CalibrationAdmission(),
            poll_seconds=0.005, setup_timeout=2, cleanup_timeout=2, result_seconds=0)
        api.context.round_coordinator = coordinator
        body = {"requestId": "first", "baselineUes": 0, "strategy": "ai",
                "events": {"concert": 2, "typhoon": 1, "accident": 0, "medical": 0, "iot_surge": 0}}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="http://fixture") as client:
            async def submit_and_read(expected_outcome):
                accepted = await client.post("/api/onprem/scenario-rounds", json=body)
                assert accepted.status_code == 202, accepted.text
                for _ in range(400):
                    current = (await client.get("/api/onprem/scenario-rounds/current")).json()
                    if current["stage"] == "completed":
                        break
                    await asyncio.sleep(0.005)
                assert current["stage"] == "completed", current
                assert current["executionOutcome"] == expected_outcome
                assert current["cleanupStatus"] == "verified"
                assert current["allocation"]["total"] == 3
                compact = await client.get("/api/onprem/scenario-rounds/current?view=summary")
                assert compact.status_code == 200
                assert compact.json()["roundId"] == accepted.json()["roundId"]
                return current["roundId"]

            try:
                first = await submit_and_read("failed" if model_fails else "passed")
                body["requestId"] = "second"
                model.fail = False
                second = await submit_and_read("passed")
                assert first != second
                assert model.calls == 2
                assert len(network.requests) == 4
                assert all(n == 0 for n in network.generation["desired"].values())
            finally:
                await coordinator.close()
    asyncio.run(exercise())


@pytest.mark.parametrize('fault,expected', [(None, 202), ('stale', 503), ('container_changed', 503)])
def test_ran_http_release_evidence_gates_admission_via_api(api, monkeypatch, fault, expected):
    """Exercise admission and real HTTP reads; Kubernetes is an external test port."""
    from copy import deepcopy
    from http.client import HTTPConnection
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import json
    from threading import Thread
    from backend.onprem.evidence import ran_http
    from backend.onprem.runtime.free_ran_ue import FreeRanKubeadmDriver

    names = list(SLICES)
    addresses = {'10.77.0.' + str(i + 2): name for i, name in enumerate(names)}
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            name = self.headers['X-Test-Slice']
            requests.append((self.path, name))
            body = json.dumps({'schemaVersion': 'cityverse.ran-evidence/v1', 'role': 'gnb',
                'observedAt': '2000-01-01T00:00:00Z' if fault == 'stale' else timestamp(),
                'info': {'gnbInfo': {'gnbName': 'cv-fru-' + name, 'plmnId': '20893',
                    'snssai': {'sst': str(SLICES[name]['sst']), 'sd': SLICES[name]['sd']},
                    'ranUeList': []}}}).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()

    class Connection(HTTPConnection):
        def __init__(self, host, port, timeout):
            assert port == 9083
            self.slice_name = addresses[host]
            super().__init__('127.0.0.1', server.server_port, timeout=timeout)

        def request(self, method, path, **kwargs):
            super().request(method, path, headers={'X-Test-Slice': self.slice_name}, **kwargs)

    monkeypatch.setattr(ran_http, 'HTTPConnection', Connection)
    monkeypatch.setenv('CITYVERSE_ONPREM_RAN_EVIDENCE_TRANSPORT', 'pod-http')
    monkeypatch.delenv('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', raising=False)

    def no_exec(*_args, **_kwargs):
        raise AssertionError('Pod HTTP admission must not execute a container process')

    driver = FreeRanKubeadmDriver('fixture-onprem', runner=no_exec)
    pods = [{'metadata': {'name': 'gnb-' + name + '-fixture', 'uid': name + '-uid',
                         'namespace': driver.namespace},
             'spec': {'containers': [{'name': 'gnb-' + name}]},
             'status': {'phase': 'Running', 'podIP': address, 'containerStatuses': [
                 {'name': 'gnb-' + name, 'containerID': 'containerd://fixture-' + name, 'restartCount': 0}]}}
            for address, name in addresses.items()]
    driver.read_pods = lambda: {'items': deepcopy(pods)}
    reads = {}

    def read_pod(name):
        reads[name] = reads.get(name, 0) + 1
        pod = deepcopy(next(p for p in pods if p['metadata']['name'] == name))
        if fault == 'container_changed' and name.startswith('gnb-embb-') and reads[name] >= 2:
            pod['status']['containerStatuses'][0]['restartCount'] = 1
        return pod

    driver.read_pod = read_pod

    class ReadContextNetwork(NetworkPort):
        async def baseline(self):
            proof = await asyncio.to_thread(driver.observe_gnb_contexts, parallel=True)
            return all(row['ueCount'] == 0 for row in proof['readouts'].values())

    async def exercise():
        network = ReadContextNetwork()
        model = ModelLoopPort(api.context.settings.state_file.parent / 'ran-api.sqlite3', False)
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a' * 64, 'b' * 64, 'c' * 64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, network,
            verified_max_ues=100, capacity_grant=grant, capacity_grant_reader=lambda: grant,
            adaptive_runtime=model, calibration=CalibrationAdmission(), poll_seconds=.005,
            setup_timeout=2, cleanup_timeout=2, result_seconds=0)
        api.context.round_coordinator = coordinator
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
                response = await client.post('/api/onprem/scenario-rounds', json={
                    'requestId': 'ran-http-admission', 'baselineUes': 0, 'strategy': 'ai',
                    'events': dict(concert=3, typhoon=0, accident=0, medical=0, iot_surge=0)})
                assert response.status_code == expected, response.text
                if expected == 202:
                    await coordinator.wait()
                    current = (await client.get('/api/onprem/scenario-rounds/current')).json()
                    assert current['executionOutcome'] == 'passed'
                    assert current['cleanupStatus'] == 'verified'
                else:
                    assert response.json()['error'] == 'RUNTIME_UNAVAILABLE'
                    assert network.requests == []
        finally:
            await coordinator.close()

    try:
        asyncio.run(exercise())
        observed = {name for path, name in requests if path == '/v1/evidence'}
        assert observed <= set(SLICES)
        if expected == 202:
            assert observed == set(SLICES)
        else:
            assert 'embb' in observed  # Rejection may stop peers before dispatch.
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.mark.parametrize('fault,expected', [(None, 202), ('partial_oam', 202), ('duplicate_oam', 503),
    ('upf_unavailable', 503), ('generation_changed', 503)])
def test_independent_native_reads_and_final_fences_via_admission_api(api, monkeypatch, fault, expected):
    """External source fixtures require a TUN read before kernel I/O completes."""
    from copy import deepcopy
    import json
    from threading import Event
    from backend.onprem.evidence.collector import NativeCollector

    monkeypatch.delenv('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', raising=False)
    monkeypatch.delenv('CITYVERSE_ONPREM_UE_READ_TRANSPORT', raising=False)
    started = Event()
    supi = 'imsi-208930100000001'
    pod = {'metadata': {'name': 'fixture-owned-pod', 'uid': 'fixture-owned-uid',
        'labels': {'cityverse.io/managed-by': 'onprem-ue-controller', 'cityverse.io/generation': '10'},
        'annotations': {'cityverse.io/supis': json.dumps([supi])}}}
    generation = {'generation': 10, 'allocation': [{'supi': supi, 'slice': 'embb'}]}
    pending_supi = 'imsi-208930100000002'
    if fault == 'partial_oam':
        pod['metadata']['annotations']['cityverse.io/supis'] = json.dumps([supi, pending_supi])
        generation['allocation'].append({'supi': pending_supi, 'slice': 'embb'})
    calls = []

    def current():
        calls.append('generation')
        value = deepcopy(generation)
        if fault == 'generation_changed' and len(calls) > 1:
            value['generation'] = 11
        return value

    def fetch(url):
        # This causal assertion fails with the old serial collection order;
        # there is no sleeps-based elapsed-time success threshold.
        if not started.wait(1):
            raise RuntimeError('Kernel fixture waited for independent TUN observation')
        name = url.split('/')[-3]
        return {'schemaVersion': 'cityverse.upf/v1', 'available': fault != 'upf_unavailable',
            'upf': 'upf-' + name, 'source': 'gtp5g-netlink', 'errors': [], 'epoch': 'fixture-' + name,
            'sessions': [], 'residuals': [], 'observedAt': timestamp()}

    class Prober:
        def probe_many(self, batches, *, cancel, deadline):
            assert len(batches) == 1 and batches[0][1][0]['supi'] == supi
            assert not cancel.is_set() and time.monotonic() < deadline
            started.set()
            return []  # Not establishment evidence; only the source-read barrier is under test.

    driver = SimpleNamespace(context='fixture-onprem', namespace='free5gc-onprem',
        backend='free-ran-ue', kubectl=lambda *_args: {'items': [deepcopy(pod)]})
    native_rows = [{'supi': supi, 'smf': {'established': True, 'sessionId': '1', 'ip': '10.101.0.2'}}]
    if fault == 'duplicate_oam':
        native_rows.append(deepcopy(native_rows[0]))
    native = SimpleNamespace(collect=lambda **_kwargs: {'sources': {}, 'ues': deepcopy(native_rows)})
    collector = NativeCollector(SimpleNamespace(current=current), driver, native,
        SimpleNamespace(collect=lambda: {}), {name: 'http://fixture/' + name for name in SLICES},
        prober=Prober(), fetch=fetch)
    monkeypatch.setattr(collector, '_gnb', lambda _pods: {})

    class NativeReadNetwork(NetworkPort):
        async def baseline(self):
            observed = await asyncio.to_thread(collector.observe, 10)
            if fault == 'partial_oam':
                pending = next(row for row in observed['ues'] if row['supi'] == pending_supi)
                assert pending['generation'] == 10
                assert not pending.get('smf', {}).get('established')
                assert not pending.get('amf', {}).get('registered')
            return True

    async def exercise():
        network = NativeReadNetwork()
        model = ModelLoopPort(api.context.settings.state_file.parent / 'native-read-api.sqlite3', False)
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a' * 64, 'b' * 64, 'c' * 64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, network,
            verified_max_ues=100, capacity_grant=grant, capacity_grant_reader=lambda: grant,
            adaptive_runtime=model, calibration=CalibrationAdmission(), poll_seconds=.005,
            setup_timeout=2, cleanup_timeout=2, result_seconds=0)
        api.context.round_coordinator = coordinator
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
                response = await client.post('/api/onprem/scenario-rounds', json={
                    'requestId': 'native-overlap-admission', 'baselineUes': 0, 'strategy': 'ai',
                    'events': dict(concert=3, typhoon=0, accident=0, medical=0, iot_surge=0)})
                assert response.status_code == expected, response.text
                if expected == 202:
                    await coordinator.wait()
                    snapshot = (await client.get('/api/onprem/scenario-rounds/current')).json()
                    assert snapshot['executionOutcome'] == 'passed'
                else:
                    assert response.json()['error'] == 'RUNTIME_UNAVAILABLE'
                    assert network.requests == []
                if fault != 'duplicate_oam':
                    assert started.is_set()
        finally:
            await coordinator.close()
    asyncio.run(exercise())


@pytest.mark.parametrize('fault', [None, 'stale', 'truncated_receiver', 'foreign_cookie',
    'phase_clock', 'phase_clock_invalid', 'phase_clock_outside', 'phase_clock_unknown',
    'phase_clock_wall_jump', 'phase_clock_stale', 'phase_clock_no_common', 'phase_clock_no_observer'])
def test_detached_local_accounting_gates_round_result_via_api(api, fault):
    """Synthetic external receipts exercise the real reducer through an API round."""
    from copy import deepcopy
    from uuid import uuid4
    from backend.onprem.traffic import batch, protocol

    class ReceiptValidator(ModelLoopPort):
        async def run(self, coordinator):
            snapshot = coordinator.ledger.current()
            gen, rid = snapshot['generation'], snapshot['roundId']
            uid, receiver_uid, boot = str(uuid4()), str(uuid4()), str(uuid4())
            jobs = protocol.build_jobs([dict(supi='imsi-208930100000001', slice='embb',
                ip='10.101.0.2', podUid=uid, receiverUid=receiver_uid, pod=f'cv-ue-g{gen}-0',
                receiverPod='n6-embb-fixture-fixture', tun='ueTun0', generation=gen, sessionId='1',
                pfcpSeid='1', smContextRef='urn:uuid:' + str(uuid4()),
                upfEpoch=boot + ':net:[123]:1:' + str(uuid4()),
                dnn='internet', sst=1, sd='000001', upf='upf-embb')],
                aggregate_kbps=200, profile=protocol.SHARD_PROFILE)
            token = uuid4().hex
            reservation = dict(schemaVersion=batch.DETACHED_RESERVATION_SCHEMA,
                profile=protocol.SHARD_PROFILE, roundId=rid, generation=gen,
                shardIndex=0, shardCount=2, token=token,
                manifestSha256=batch.detached_manifest_sha256(jobs), jobs=batch.detached_job_rows(jobs),
                createdMonotonic=100., admissionDeadline=100. + batch.DETACHED_ADMISSION_SECONDS,
                clientChildDeadline=100. + batch.DETACHED_CLIENT_CHILD_SECONDS,
                serverChildDeadline=100. + batch.DETACHED_SERVER_CHILD_SECONDS,
                transportDeadline=100. + batch.DETACHED_TRANSPORT_SECONDS,
                clockSource='CLOCK_BOOTTIME', clockBootId=boot, roles=[
                    dict(role=role, namespace='free5gc-onprem', pod=name, podUid=identity,
                         containerID='containerd://fixture-' + role, restartCount=0,
                         bootId=boot, netns='net:[123]')
                    for role, name, identity in [('client', jobs[0].ue_pod, uid),
                                                  ('server', jobs[0].receiver_pod, receiver_uid)]])
            contract = protocol.detached_receiver_contract(reservation, jobs,
                round_id=rid, generation=gen, shard_index=0, shard_count=2, token=token)
            base = int(time.time()) - 25
            records = {}
            for job in jobs:
                header = dict(timestamp=dict(timesecs=base + 4, timemillisecs=(base + 4) * 1000),
                    test_start=dict(protocol='UDP', reverse=int(job.direction == 'dl'),
                                    bidir=0, omit=0, num_streams=1), cookie='A' * 36)
                phase_clock = isinstance(fault, str) and fault.startswith('phase_clock')
                if phase_clock:
                    before = (170 if fault == 'phase_clock_outside' else 104) * 1_000_000
                    if fault == 'phase_clock_no_common' and job.direction == 'dl':
                        before += 11_000_000
                    header['accounting_timestamp'] = dict(schema='cityverse.iperf-accounting/v2',
                        clock='unknown' if fault == 'phase_clock_unknown' else 'CLOCK_BOOTTIME',
                        before_usec=before, after_usec=before + (-1 if fault == 'phase_clock_invalid' else 10))
                totals = {key: dict(sender=sending, seconds=18., start=0, end=18.,
                    bits_per_second=200000., bytes=450000, packets=375, lost_packets=0)
                    for key, sending in [('sum_sent', True), ('sum_received', False)]}
                client = dict(start={**deepcopy(header), 'connected': [dict(
                    local_host=job.ue_ip, remote_host=job.endpoint, remote_port=job.port)]}, end=deepcopy(totals))
                server = dict(start={**deepcopy(header), 'connected': [dict(
                    local_host=job.endpoint, remote_host=job.receiver_peer, local_port=job.port)]}, end=deepcopy(totals))
                if fault == 'foreign_cookie':
                    server['start']['cookie'] = 'B' * 36
                records[job.key] = dict(job=job, clientExit=0, serverExit=0,
                    startedAt=base + (6. if fault == 'phase_clock_wall_jump' else 3.),
                    finishedAt=base + (34. if phase_clock else 24.),
                    receiverStartedAt=base + (6. if fault == 'phase_clock_wall_jump' else 0.),
                    receiverFinishedAt=base + (32.5 if phase_clock else 20. if fault == 'truncated_receiver' else 22.5),
                    client=client, server=server)
            protocol.reduce_evidence(jobs, records, now=time.time() + (30 if fault == 'stale' else 10 if phase_clock else 0),
                profile=protocol.SHARD_PROFILE, receiver_contract=contract,
                observer_boottime=160 if fault == 'phase_clock_stale' else
                    None if fault == 'phase_clock_no_observer' or not phase_clock else 135)
            return [], None

    async def exercise():
        network = NetworkPort()
        model = ReceiptValidator(api.context.settings.state_file.parent / 'receipt-api.sqlite3', False)
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a' * 64, 'b' * 64, 'c' * 64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, network,
            verified_max_ues=100, capacity_grant=grant, capacity_grant_reader=lambda: grant,
            adaptive_runtime=model, calibration=CalibrationAdmission(), poll_seconds=.005,
            setup_timeout=2, cleanup_timeout=2, result_seconds=0)
        api.context.round_coordinator = coordinator
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
                response = await client.post('/api/onprem/scenario-rounds', json={
                    'requestId': 'receipt-window', 'baselineUes': 0, 'strategy': 'ai',
                    'events': dict(concert=1, typhoon=0, accident=0, medical=0, iot_surge=0)})
                assert response.status_code == 202, response.text
                await coordinator.wait()
                current = (await client.get('/api/onprem/scenario-rounds/current')).json()
                assert current['executionOutcome'] == ('passed' if fault in (None, 'phase_clock', 'phase_clock_wall_jump') else 'failed'), current['errors']
                assert current['cleanupStatus'] == 'verified'
        finally:
            await coordinator.close()
    asyncio.run(exercise())


@pytest.mark.parametrize('boot_clock,valid', [(600., True), (True, False), (None, False), (-1., False)])
def test_boot_clock_checkpoint_persistence_via_round_api(api, boot_clock, valid):
    """A diagnostic stays unvalidated when persisted and exposed through HTTP."""
    from uuid import uuid4
    from backend.onprem.scenarios.coordinator import action

    class CheckpointModel(ModelLoopPort):
        async def run(self, coordinator):
            token = uuid4().hex
            jobs = [{'key': 'fixture-only-flow'}]
            journal = action('traffic_window', mode='batch', token=token, jobs=jobs,
                cleanupVerified=True, stage=coordinator.ledger.current()['stage'])
            coordinator._action(journal)
            current = coordinator.ledger.current()
            diagnostics = {'observerNow': time.time(), 'observerBoottime': boot_clock,
                **{name + suffix: None for name in ('startedAt', 'finishedAt', 'receiverStartedAt', 'receiverFinishedAt')
                   for suffix in ('Min', 'Max')}}
            coordinator.ledger.batch_checkpoint(current['roundId'], current['generation'],
                token, jobs, 'native_postflight', diagnostics, raw={})
            return [], None

    async def exercise():
        model = CheckpointModel(api.context.settings.state_file.parent / 'checkpoint-api.sqlite3', False)
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a' * 64, 'b' * 64, 'c' * 64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, NetworkPort(),
            verified_max_ues=100, capacity_grant=grant, capacity_grant_reader=lambda: grant,
            adaptive_runtime=model, calibration=CalibrationAdmission(), poll_seconds=.005,
            setup_timeout=2, cleanup_timeout=2, result_seconds=0)
        api.context.round_coordinator = coordinator
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
                response = await client.post('/api/onprem/scenario-rounds', json={
                    'requestId': 'checkpoint-boot-clock', 'baselineUes': 0, 'strategy': 'ai',
                    'events': dict(concert=1, typhoon=0, accident=0, medical=0, iot_surge=0)})
                assert response.status_code == 202
                await coordinator.wait()
                current = (await client.get('/api/onprem/scenario-rounds/current')).json()
                assert current['executionOutcome'] == ('passed' if valid else 'failed'), current['errors']
                assert current['cleanupStatus'] == 'verified'
                if valid:
                    points = [a['workerDiagnostics'] for a in current['actions'] if a.get('token')]
                    assert len(points) == 1
                    assert points[0]['validated'] is False and points[0]['effectVerified'] is False
                    assert points[0]['checkpoints'][0]['observerBoottime'] == boot_clock
        finally:
            await coordinator.close()
    asyncio.run(exercise())


@pytest.mark.parametrize('fault,expected_intents', [(None, 2), ('duplicate', 1), ('generation', 0)])
def test_shard_launch_intents_preserve_prior_raw_without_hydration_via_api(api, monkeypatch, fault, expected_intents):
    """HTTP lifecycle with a transport outage after reservation; no native pass is claimed."""
    from uuid import uuid4
    from backend.onprem.evidence import batch_receipts
    from backend.onprem.scenarios.coordinator import action
    from backend.onprem.runtime.errors import RoundRuntimeBlocked

    class IntentModel(ModelLoopPort):
        async def run(self, coordinator):
            current = coordinator.ledger.current()
            old_token, old_jobs = uuid4().hex, [{'key': 'prior-fixture-flow'}]
            coordinator._action(action('traffic_window', mode='batch', token=old_token,
                jobs=old_jobs, cleanupVerified=True, stage=current['stage']))
            diagnostics = {'observerNow': time.time(), **{name + suffix: None for name in
                ('startedAt', 'finishedAt', 'receiverStartedAt', 'receiverFinishedAt') for suffix in ('Min', 'Max')}}
            coordinator.ledger.batch_checkpoint(current['roundId'], current['generation'], old_token,
                old_jobs, 'native_postflight', diagnostics, raw={'prior-fixture-flow': ['immutable diagnostic']})
            current = coordinator.ledger.current()
            if fault == 'generation':
                current['generation'] += 1

            class TransportPort:
                enabled = False

                async def sample_shards(self, snapshot, reserve, **_kwargs):
                    token = uuid4().hex
                    for index in range(2):
                        reserve(token if fault == 'duplicate' else uuid4().hex,
                            snapshot['perUe'][:1], [{'key': 'intent-' + str(index)}], {}, 0,
                            workload={}, shard_index=index, shard_count=2)
                    raise RoundRuntimeBlocked('Fixture transport unavailable after durable intents')

            coordinator.resources.batch = TransportPort()
            def forbidden_hydration(*_args):
                raise AssertionError('Launch reservation rehydrated prior raw evidence')
            # Only the launch critical section is compact. HTTP reads and later
            # acceptance retain the real hydrate/hash verification path.
            with monkeypatch.context() as scoped:
                scoped.setattr(batch_receipts, 'hydrate', forbidden_hydration)
                await coordinator._measure_batch_shards(current['stage'], current)

    async def exercise():
        model = IntentModel(api.context.settings.state_file.parent / 'intent-api.sqlite3', False)
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a' * 64, 'b' * 64, 'c' * 64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, NetworkPort(),
            verified_max_ues=100, capacity_grant=grant, capacity_grant_reader=lambda: grant,
            adaptive_runtime=model, calibration=CalibrationAdmission(), poll_seconds=.005,
            setup_timeout=2, cleanup_timeout=2, result_seconds=0)
        api.context.round_coordinator = coordinator
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
                response = await client.post('/api/onprem/scenario-rounds', json={
                    'requestId': 'compact-intent-' + str(fault), 'baselineUes': 0, 'strategy': 'ai',
                    'events': dict(concert=3, typhoon=0, accident=0, medical=0, iot_surge=0)})
                assert response.status_code == 202
                await coordinator.wait()
                current = (await client.get('/api/onprem/scenario-rounds/current')).json()
                assert current['executionOutcome'] == 'failed'
                assert current['cleanupStatus'] == 'verified'
                intents = [a for a in current['actions'] if 'shardIndex' in a]
                assert len(intents) == expected_intents
                assert all(a['accepted'] is False and a['effectVerified'] is False for a in intents)
                prior = next(a['workerDiagnostics'] for a in current['actions'] if a.get('workerDiagnostics'))
                assert prior['rawRecords'] == {'prior-fixture-flow': ['immutable diagnostic']}
                assert prior['validated'] is False
        finally:
            await coordinator.close()
    asyncio.run(exercise())


@pytest.mark.parametrize('ues,partial', [(3, False), (50, False), (50, True)])
def test_normal_track_claim_and_partial_registration_cancel_via_api(api, monkeypatch, ues, partial):
    """Only HTTP contracts are asserted; the network and LLM are test adapters."""
    import json
    import os
    from uuid import uuid4
    from backend.onprem.validation import normal

    monkeypatch.setattr(normal, '_OWNER_UID', os.geteuid() if hasattr(os, 'geteuid') else 0)

    class IdentityNetwork(NetworkPort):
        incomplete = partial

        def status(self):
            status = super().status()
            for index, row in enumerate(status['perUe']):
                row.update(smContextRef='fixture-context-' + str(index), pfcpSeid=str(index + 1),
                           dnn='internet', sst=1, sd='000001', upfEpoch='fixture-upf-epoch')
            if self.incomplete and status['perUe']:
                status['status'] = 'registering'
                status['perUe'][-1].update(registered=False, pduEstablished=False, trafficVerified=False)
            return status

    async def exercise():
        network = IdentityNetwork()
        model = ModelLoopPort(api.context.settings.state_file.parent / 'normal-ai.sqlite3', False)
        grant = VerifiedCapacityGrant(100, PROFILE_ID, PROMOTION_SCOPE, 'a' * 64, 'b' * 64, 'c' * 64)
        coordinator = NativeRoundCoordinator(api.context.round_ledger, network,
            verified_max_ues=100, capacity_grant=grant, capacity_grant_reader=lambda: grant,
            adaptive_runtime=model, calibration=CalibrationAdmission(),
            poll_seconds=0.005, setup_timeout=2, cleanup_timeout=10, result_seconds=0)
        api.context.round_coordinator = coordinator
        request_id = str(uuid4())
        events = dict(concert=ues, typhoon=0, accident=0, medical=0, iot_surge=0)
        # This is a private test fixture, not a live zero-capacity receipt.
        manifest = {'schema': normal.SCHEMA, 'purpose': normal.PURPOSE_NORMAL, 'track': 'normal',
                    'requestId': request_id, 'events': events, 'configSha256': model.fixture_config_sha256,
                    'workloadContractDigest': normal.workload_contract_digest(events),
                    'zeroSource': {'roundSha256': 'a' * 64, 'ueStatusSha256': 'b' * 64}}
        record = {'manifest': manifest, 'manifestDigest': normal._digest(manifest), 'state': 'armed', 'claim': None}
        with normal._db(normal.fixture_path(model.journal_path)) as database:
            database.execute('INSERT INTO fixture_arms VALUES (?,?)', (request_id, json.dumps(record)))
        body = {'requestId': request_id, 'baselineUes': 0, 'strategy': 'ai', 'events': events}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://fixture') as client:
            try:
                response = await client.post('/api/onprem/scenario-rounds', json=body)
                assert response.status_code == 202, response.text
                rid = response.json()['roundId']
                if partial:
                    for _ in range(200):
                        current = (await client.get('/api/onprem/scenario-rounds/current')).json()
                        if current.get('counts', {}).get('registered') == ues - 1:
                            break
                        await asyncio.sleep(0.005)
                    cancelled = await client.post('/api/onprem/scenario-rounds/' + rid + '/cancel')
                    assert cancelled.status_code == 202
                await coordinator.wait()
                current = (await client.get('/api/onprem/scenario-rounds/current')).json()
                assert current['cleanupStatus'] == 'verified'
                assert current['executionOutcome'] == ('cancelled' if partial else 'passed')
                claims = [a for a in current['actions'] if a['kind'] == 'scenario_validation_track']
                assert len(claims) == (0 if partial else 1)
                if partial:
                    assert not any(a['kind'] == 'adaptive_ai_outcomes' for a in current['actions'])
                else:
                    assert claims[0]['fixtureClaim']['track'] == 'normal'
                    assert sum(claims[0]['fixtureClaim']['events'].values()) == ues
                # A properly retired unused fixture must not poison the next API request.
                network.incomplete = False
                body['requestId'] = str(uuid4())
                accepted = await client.post('/api/onprem/scenario-rounds', json=body)
                assert accepted.status_code == 202, accepted.text
                await coordinator.wait()
                next_round = (await client.get('/api/onprem/scenario-rounds/current')).json()
                assert next_round['executionOutcome'] == 'passed'
                assert next_round['cleanupStatus'] == 'verified', next_round.get('errors')
            finally:
                await coordinator.close()
    asyncio.run(exercise())
