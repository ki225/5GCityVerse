"""Native coordinator/batching contracts; fixtures are not live UE evidence."""
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict
from copy import deepcopy
import ipaddress
import base64
import json
import re
from threading import Event, Lock
import time
from types import SimpleNamespace

import pytest

from backend.onprem.evidence.collector import (NativeCollector, NativeSubscriberReader,
    authoritative_inventory_options, verify_authoritative_smf_runtime)
from backend.onprem.runtime.kubeadm import KubeadmDriver
from backend.onprem.evidence.probe import TunProber
from backend.onprem.runtime.ue import BASE_IMSI, ENDPOINTS, EvidenceUnavailable, EvidenceVerifier, GenerationStore, SLICES, timestamp


def test_authoritative_inventory_supervisor_opt_in_is_exact_and_fail_closed():
    image = "docker.io/cityverse/free5gc-smf@sha256:" + "a" * 64
    origin = "http://smf.free5gc-onprem.svc:8000"
    disabled = authoritative_inventory_options({}, origin)
    assert disabled == {"authoritative_inventory": False, "inventory_token": ""}
    configured = {
        "CITYVERSE_ONPREM_SMF_INVENTORY_ENABLED": "true",
        "CITYVERSE_ONPREM_SMF_INVENTORY_IMAGE": image,
        "CITYVERSE_ONPREM_SMF_INVENTORY_URL": origin + "/nsmf-oam/v1/sm-contexts",
        "CITYVERSE_ONPREM_SMF_INVENTORY_TOKEN": "secret-from-supervisor",
    }
    assert authoritative_inventory_options(configured, origin) == {
        "authoritative_inventory": True, "inventory_token": "secret-from-supervisor", "inventory_image": image}
    for key, value in (
            ("CITYVERSE_ONPREM_SMF_INVENTORY_IMAGE", "sha256:" + "a" * 64),
            ("CITYVERSE_ONPREM_SMF_INVENTORY_URL", origin + "/wrong"),
            ("CITYVERSE_ONPREM_SMF_INVENTORY_TOKEN", "")):
        invalid = dict(configured); invalid[key] = value
        with pytest.raises(ValueError):
            authoritative_inventory_options(invalid, origin)


def test_authoritative_inventory_runtime_image_guard_is_read_only_and_exact():
    image = "docker.io/cityverse/free5gc-smf@sha256:" + "a" * 64
    class Driver:
        def __init__(self): self.calls = []
        def kubectl(self, *args):
            self.calls.append(args)
            if args[1] == "deployment":
                return {"spec": {"template": {"spec": {"containers": [{"name": "smf", "image": image}]}}}}
            return {"items": [{"metadata": {}, "spec": {"containers": [{"name": "smf", "image": image}]},
                "status": {"containerStatuses": [{"name": "smf", "ready": True,
                    "imageID": "docker-pullable://cityverse/free5gc-smf@sha256:" + "a" * 64}]}}]}
    driver = Driver()
    verify_authoritative_smf_runtime(driver, image)
    assert driver.calls == [("get", "deployment", "smf", "-o", "json"),
                            ("get", "pods", "-l", "app.kubernetes.io/name=smf", "-o", "json")]
    for fault in ("deployment", "pod", "imageID"):
        broken = Driver(); original = broken.kubectl
        def kubectl(*args, _fault=fault):
            value = original(*args)
            if _fault == "deployment" and args[1] == "deployment": value["spec"]["template"]["spec"]["containers"][0]["image"] = "wrong"
            if _fault == "pod" and args[1] == "pods": value["items"][0]["spec"]["containers"][0]["image"] = "wrong"
            if _fault == "imageID" and args[1] == "pods": value["items"][0]["status"]["containerStatuses"][0]["imageID"] = "wrong"
            return value
        broken.kubectl = kubectl
        with pytest.raises(ValueError): verify_authoritative_smf_runtime(broken, image)


def pod_batch(offset=0, count=50):
    supis = [f"imsi-{BASE_IMSI + index}" for index in range(offset, offset + count)]
    pod = {"metadata": {"name": f"ue-{offset}", "uid": f"uid-{offset}",
                        "labels": {"cityverse.io/managed-by": "onprem-ue-controller", "cityverse.io/generation": "1"},
                        "annotations": {"cityverse.io/supis": json.dumps(supis)}}}
    requests = [{"supi": supi, "smf": {"sessionId": "1", "established": True, "sst": 1, "sd": "000001", "dnn": "internet", "ip": str(ipaddress.ip_address("10.101.0.1") + offset + index)},
                 "endpoint": ENDPOINTS["embb"]} for index, supi in enumerate(supis)]
    return pod, requests


class BatchRunner:
    def __init__(self, batches):
        self.batches = {pod['metadata']['name']: rows for pod, rows in batches}
        self.calls = []
        self.active = self.maximum = 0
        self.lock = Lock()

    def __call__(self, args, **kwargs):
        with self.lock:
            self.calls.append(args)
            self.active += 1
            self.maximum = max(self.maximum, self.active)
        try:
            time.sleep(0.002)
            name = args[args.index('exec') + 1]
            rows = self.batches[name]
            if '__CITYVERSE_ADDR__' in args[-1]:
                addresses = [{'ifname': f'uesimtun{index}', 'addr_info': [{'local': row['smf']['ip']}]} for index, row in enumerate(rows)]
                sessions = []
                for row in rows:
                    session = {'PDU Session1': {'state': 'PS-ACTIVE', 'session-type': 'IPv4', 'apn': 'internet', 'address': row['smf']['ip'], 's-nssai': {'sst': 1, 'sd': 1}}}
                    sessions.append(row['supi'] + '\t' + base64.b64encode(json.dumps(session).encode()).decode())
                pings = '\n'.join(f"{row['supi']}\tuesimtun{index}\t0\t{int(time.time())}" for index, row in enumerate(rows))
                output = ('\n'.join(row['supi'] for row in rows) + '\n__CITYVERSE_ADDR__\n' + json.dumps(addresses)
                          + '\n__CITYVERSE_SESSIONS__\n' + '\n'.join(sessions) + '\n__CITYVERSE_PINGS__\n' + pings)
            else:
                output = '\n'.join(f"{row['supi']}\tuesimtun{index}\t0\t{int(time.time())}" for index, row in enumerate(rows))
            return SimpleNamespace(returncode=0, stdout=output)
        finally:
            with self.lock:
                self.active -= 1


def test_1000_ues_use_one_exec_per_pod_and_bounded_concurrency():
    batches = [pod_batch(offset) for offset in range(0, 1000, 50)]
    runner = BatchRunner(batches)
    rows = TunProber(KubeadmDriver('onprem-test'), runner=runner).probe_many(batches, workers=8)
    assert len(rows) == len({row['supi'] for row in rows}) == 1000
    assert len(runner.calls) == 20  # one identity/session/TUN probe per Pod
    assert 1 < runner.maximum <= 8
    assert all(row['traffic']['received'] == 1 and row['generation'] == 1 for row in rows)
    assert all(len(re.findall(r'\) &', args[-1])) <= 100 for args in runner.calls)
    assert all('__CITYVERSE_PINGS__' in args[-1] for args in runner.calls)


@pytest.mark.parametrize('fault', ['missing', 'duplicate', 'wrong_interface', 'stale', 'future'])
def test_probe_rejects_incomplete_or_mismatched_batch(fault):
    batch = pod_batch(count=2)
    fake = BatchRunner([batch])
    def runner(args, **kwargs):
        result = fake(args, **kwargs)
        head, raw = result.stdout.split('\n__CITYVERSE_PINGS__\n')
        lines = raw.splitlines()
        if fault == 'missing': lines.pop()
        if fault == 'duplicate': lines[1] = lines[0]
        if fault == 'wrong_interface': lines[0] = lines[0].replace('uesimtun0', 'eth0')
        if fault in ('stale', 'future'):
            fields = lines[0].split('\t'); fields[-1] = str(int(time.time()) + (-60 if fault == 'stale' else 60)); lines[0] = '\t'.join(fields)
        result.stdout = head + '\n__CITYVERSE_PINGS__\n' + '\n'.join(lines)
        return result
    with pytest.raises(EvidenceUnavailable):
        TunProber(KubeadmDriver('onprem-test'), runner=runner).probe_many([batch])


def test_cancelled_and_expired_batches_never_exec():
    batch = pod_batch(count=1)
    runner = BatchRunner([batch])
    prober = TunProber(KubeadmDriver('onprem-test'), runner=runner)
    event = Event(); event.set()
    with pytest.raises(EvidenceUnavailable):
        prober.probe_many([batch], cancel=event)
    with pytest.raises(EvidenceUnavailable):
        prober.probe_many([batch], deadline=time.monotonic() - 1)
    assert not runner.calls


def test_single_exec_fast_path_and_timeout_remain_fail_closed():
    batch = pod_batch(count=1)
    fast = BatchRunner([batch])
    rows = TunProber(KubeadmDriver('onprem-test'), runner=fast).probe_many(
        [batch], deadline=time.monotonic() + 1)
    assert len(rows) == 1 and len(fast.calls) == 1

    slow_base = BatchRunner([batch])
    def slow(args, **kwargs):
        time.sleep(0.1)
        return slow_base(args, **kwargs)
    with pytest.raises(EvidenceUnavailable, match='deadline'):
        TunProber(KubeadmDriver('onprem-test'), runner=slow).probe_many(
            [batch], deadline=time.monotonic() + 0.02)


def fixture_collector(tmp_path, count=1):
    store = GenerationStore(tmp_path / 'state.db')
    generation, _ = store.request(dict(embb=count, urllc=0, mmtc=0, v2x=0))
    batches = [pod_batch(offset=offset, count=min(50, count-offset)) for offset in range(0, count, 50)]
    pods = [pod for pod, _ in batches]
    requests = [row for _, rows in batches for row in rows]
    rows = [{'supi': item['supi'], 'amf': {'registered': True, 'observedAt': timestamp()},
             'smf': {**item['smf'], 'sessionCount': 1, 'sst': 1, 'sd': '000001', 'dnn': 'internet', 'observedAt': timestamp()}} for item in requests] if count else []
    native = SimpleNamespace(collect=lambda **kwargs: {'ues': deepcopy(rows), 'sources': {name: {'available': True, 'source': name, 'observedAt': timestamp()} for name in ('amf', 'smf')}})
    snapshots = {}
    for name in SLICES:
        snapshots[name] = {'schemaVersion': 'cityverse.upf/v1', 'available': True, 'source': 'gtp5g-netlink', 'upf': f'upf-{name}',
                           'observedAt': timestamp(), 'epoch': f'epoch-{name}', 'errors': [], 'residuals': [],
                           'sessions': [{'ip': row['smf']['ip'], 'upf': 'upf-embb', 'pfcpSeid': str(index+1), 'uplinkTeid': index+1, 'downlinkTeid': index+2, 'observedAt': timestamp()} for index, row in enumerate(rows)] if name == 'embb' else []}
    driver = SimpleNamespace(context='onprem-test', namespace='free5gc-onprem', kubectl=lambda *args: {'items': deepcopy(pods)})
    prober = TunProber(KubeadmDriver('onprem-test'), runner=BatchRunner(batches))
    collector = NativeCollector(store, driver, native, SimpleNamespace(collect=lambda: {'verifiedCount': 1000, 'credentialsMatched': True}),
                                {name: f'http://{name}' for name in SLICES}, prober=prober,
                                fetch=lambda url: deepcopy(snapshots[url.split('/')[2]]))
    return collector, generation, snapshots, pods


def test_native_timing_logs_only_slow_or_failure_without_private_values(tmp_path, caplog):
    collector, _, _, _ = fixture_collector(tmp_path)
    collector.observe(1)
    assert not [row for row in caplog.records if row.message.startswith('native_observation_timing ')]

    original = collector.native.collect
    def slow(**kwargs):
        time.sleep(0.51)
        return original(**kwargs)
    collector.native.collect = slow
    observed = collector.observe(1)
    rows = [json.loads(row.message.split(' ', 1)[1]) for row in caplog.records
            if row.message.startswith('native_observation_timing ')]
    assert len(rows) == 1 and rows[0]['outcome'] == 'complete'
    assert rows[0]['sourceMs']['native_oam']['state'] == 'complete'
    assert rows[0]['sourceMs']['native_oam']['elapsedMs'] >= 500
    assert rows[0]['sourceMs']['native_upf_embb']['state'] == 'complete'
    assert 'observationId' not in observed and 'sourceMs' not in observed
    assert rows[0]['wallTimeUnixMs'] > 0 and rows[0]['deadlineRemainingMs'] > 0

    secret = 'PRIVATE-SOURCE-DETAIL'
    def failed(**kwargs):
        raise RuntimeError(secret)
    collector.native.collect = failed
    with pytest.raises(EvidenceUnavailable):
        collector.observe(1)
    rows = [json.loads(row.message.split(' ', 1)[1]) for row in caplog.records
            if row.message.startswith('native_observation_timing ')]
    assert len(rows) == 2 and rows[1]['outcome'] == 'failed'
    assert rows[1]['errorType'] == 'UnexpectedError'
    assert rows[1]['sourceMs']['native_oam']['errorType'] == 'UnexpectedError'
    assert secret not in caplog.text


def test_native_coordinator_joins_actual_sources_and_can_bootstrap_empty_runtime(tmp_path):
    collector, generation, _, _ = fixture_collector(tmp_path)
    observed = collector.observe(1)
    assert observed['ues'][0]['upf']['sessionId'] == '1'
    assert observed['ues'][0]['smf']['upf'] == 'upf-embb'
    assert len(observed['sources']) == 5
    assert 'epoch-embb' in observed['sources']['upf']['epoch']
    assert EvidenceVerifier(stable_seconds=0).evaluate(generation, observed)['status'] == 'established'


def test_release_snapshot_does_not_require_disabled_ue_traffic_or_subscribers(tmp_path):
    collector, generation, dumps, _ = fixture_collector(tmp_path)
    def unavailable(*args, **kwargs):
        raise AssertionError('Release proof must not require traffic or subscriber reads')
    collector.prober.probe_many = unavailable
    collector.subscribers.collect = unavailable
    collector._gnb = unavailable
    dumps['v2x']['residuals'] = [{'pfcpSeid': '99', 'upf': 'upf-v2x'}]
    result = collector.observe_release(1)
    assert result['sources']['traffic']['available'] is False
    assert any(row['supi'].startswith('residual-upf-') for row in result['ues'])
    assert result['ues'][0]['smf']['established'] is True
    assert EvidenceVerifier(stable_seconds=0).evaluate(generation, result)['status'] != 'established'


def test_release_snapshot_preserves_uid_fence(tmp_path):
    collector, _, _, pods = fixture_collector(tmp_path)
    calls = 0
    def kubectl(*args):
        nonlocal calls
        calls += 1
        value = deepcopy(pods)
        if calls > 1:
            value[0]['metadata']['uid'] = 'replacement'
        return {'items': value}
    collector.driver.kubectl = kubectl
    with pytest.raises(EvidenceUnavailable):
        collector.observe_release(1)


def test_1000_native_join_keeps_every_supi_and_one_exec_per_pod(tmp_path):
    collector, generation, _, _ = fixture_collector(tmp_path, count=1000)
    observed = collector.observe(1)
    result = EvidenceVerifier(stable_seconds=0).evaluate(generation, observed)
    assert result['trafficVerified'] == result['registered'] == result['pduEstablished'] == 1000
    assert result['status'] == 'established'
    assert len(collector.prober.runner.calls) == 20


def test_native_empty_generation_zero_bootstrap_without_any_intent_or_mutation(tmp_path, monkeypatch):
    collector, _, dumps, _ = fixture_collector(tmp_path, count=0)
    collector.store = GenerationStore(tmp_path / 'empty.db')
    collector._gnb = lambda pods: {name: {'ngapAssociated': True, 'observedAt': timestamp()} for name in SLICES}
    original = collector.native.collect
    def incomplete(**kwargs):
        value = original(**kwargs)
        value['sources']['smf']['inventoryComplete'] = False
        return value
    collector.native.collect = incomplete
    observed = collector.observe(0)
    assert observed['generation'] == 0 and observed['ues'] == []
    assert observed['subscriberPool']['verifiedCount'] == 1000
    from backend.onprem.runtime.ue import UEController
    import asyncio
    monkeypatch.setenv('CITYVERSE_ONPREM_EVIDENCE_MODE', 'native')
    class NoMutations:
        def reconcile(self, *args): raise AssertionError('bootstrap must not mutate')
    controller = UEController(collector.store, adapter=collector, driver=NoMutations())
    controller.verifier = EvidenceVerifier(stable_seconds=0)
    for dump in dumps.values():
        dump['observedAt'] = timestamp()
    assert asyncio.run(controller.reconcile())['status'] == 'verification_unavailable'
    assert collector.store.current() is None


@pytest.mark.parametrize('fault', ['swapped_ip', 'wrong_session', 'extra_session', 'wrong_slice', 'wrong_dnn'])
def test_probe_requires_independent_per_supi_session(fault):
    batch = pod_batch(count=2)
    fake = BatchRunner([batch])
    def runner(args, **kwargs):
        result = fake(args, **kwargs)
        if '__CITYVERSE_ADDR__' in args[-1]:
            prefix, content = result.stdout.split('\n__CITYVERSE_SESSIONS__\n')
            records = [line.split('\t') for line in content.splitlines()]
            data = json.loads(base64.b64decode(records[0][1]))
            session = data['PDU Session1']
            if fault == 'swapped_ip': session['address'] = batch[1][1]['smf']['ip']
            if fault == 'wrong_session': data = {'PDU Session2': session}
            if fault == 'extra_session': data['PDU Session2'] = deepcopy(session)
            if fault == 'wrong_slice': session['s-nssai']['sd'] = 2
            if fault == 'wrong_dnn': session['apn'] = 'other'
            records[0][1] = base64.b64encode(json.dumps(data).encode()).decode()
            result.stdout = prefix + '\n__CITYVERSE_SESSIONS__\n' + '\n'.join('\t'.join(record) for record in records)
        return result
    with pytest.raises(EvidenceUnavailable):
        TunProber(KubeadmDriver('onprem-test'), runner=runner).probe_many([batch])
    assert len(fake.calls) == 1  # Never ping a TUN belonging to a different UE.


def test_native_oam_global_inventory_retains_unknown_amf_refs_across_restart(tmp_path):
    from backend.onprem.integrations.oam import NativeOamAdapter
    supi = f'imsi-{BASE_IMSI}'
    contexts = [{'Supi': supi, 'AccessType': '3GPP_ACCESS', 'PduSessions': [{'SmContextRef': 'ref1', 'PduSessionId': 1}]}]
    calls = []
    released = False
    context_row = {'SmContextRef': 'ref1', 'Supi': supi, 'PDUSessionID': '1',
                   'Sst': '1', 'Sd': '000001', 'Dnn': 'internet', 'AnType': '3GPP_ACCESS',
                   'PDUAddress': '10.101.0.1', 'UpCnxState': 'ACTIVATED'}
    def fetch(url):
        calls.append(url)
        if url.endswith('/nsmf-oam/v1/'): return {'status': 'Service Available'}
        if url.endswith('/nsmf-oam/v1/sm-contexts'):
            rows = [] if released else [context_row]
            return {'SchemaVersion': 'cityverse.smf-oam/v1', 'InventoryComplete': False,
                    'Consistency': 'non-atomic-sync-map-range', 'Count': len(rows), 'Contexts': rows}
        if url.endswith('registered-ue-context'): return contexts
        if '/ue-pdu-session-info/' in url: return None if released else context_row
        raise AssertionError(url)
    path = tmp_path / 'references.db'
    first = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, reference_db=path, prototype_inventory=True)
    assert first.collect()['ues'][0]['amf']['registered'] is True
    contexts.clear()
    second = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, reference_db=path, prototype_inventory=True)
    result = second.collect()
    assert result['ues'][0]['amf']['registered'] is False
    assert result['ues'][0]['smf']['established'] is True
    released = True
    assert second.collect()['ues'] == []
    assert second._known() == {}
    calls.clear()
    result = second.collect()
    assert calls[0].endswith('/nsmf-oam/v1/')
    assert result['sources']['smf']['inventoryComplete'] is False
    second.fetch = lambda url: {}
    with pytest.raises(EvidenceUnavailable): second.collect()


def test_pinned_amf_null_and_custom_smf_empty_inventory_prove_smf_zero():
    from backend.onprem.integrations.oam import NativeOamAdapter
    def fetch(url):
        if url.endswith('/nsmf-oam/v1/'):
            return {'status': 'Service Available'}
        if url.endswith('/nsmf-oam/v1/sm-contexts'):
            return {'SchemaVersion': 'cityverse.smf-oam/v1', 'InventoryComplete': False,
                    'Consistency': 'non-atomic-sync-map-range', 'Count': 0, 'Contexts': []}
        return None
    adapter = NativeOamAdapter('http://amf', 'http://smf', fetch=fetch, prototype_inventory=True)
    result = adapter.collect()
    assert result['ues'] == []
    assert result['sources']['amf']['available'] is True
    assert result['sources']['smf']['inventoryComplete'] is False


def test_four_gnb_reads_are_parallel_and_parse_actual_cli_shape(tmp_path):
    from test.subsystems.onprem.test_onprem_gnb_health import HealthRig
    collector, _, _, _ = fixture_collector(tmp_path)
    rig=HealthRig(collector)
    active = maximum = 0
    lock = Lock()
    def runner(*args, **kwargs):
        nonlocal active, maximum
        assert 0<kwargs['timeout']<=5
        with lock:
            active += 1
            maximum = max(maximum, active)
        time.sleep(0.03)
        with lock: active -= 1
        return rig.run(*args,**kwargs)
    collector.runner = runner
    result = collector._gnb(rig.pods)
    assert 1 < maximum <= 4
    assert all(row['ngapAssociated'] for row in result.values())


def test_empty_native_runtime_retains_kernel_residuals_and_never_stops(tmp_path):
    collector, generation, dumps, _ = fixture_collector(tmp_path, count=0)
    dumps['embb']['residuals'].append({'pfcpSeid': '88', 'reason': 'partial-pdr'})
    observed = collector.observe(1)
    assert any(row['supi'].startswith('residual-upf-') for row in observed['ues'])
    assert EvidenceVerifier(stable_seconds=0).evaluate(generation, observed)['status'] == 'degraded'


@pytest.mark.parametrize('fault', ['old_upf', 'duplicate_ip', 'wrong_upf', 'missing_upf', 'generation_change', 'uid_change'])
def test_native_coordinator_fails_closed_on_incompatible_sources(tmp_path, fault):
    collector, generation, dumps, pods = fixture_collector(tmp_path)
    if fault == 'old_upf': dumps['embb']['observedAt'] = timestamp(time.time() - 60)
    if fault == 'duplicate_ip': dumps['embb']['sessions'].append(deepcopy(dumps['embb']['sessions'][0]))
    if fault == 'wrong_upf': dumps['embb']['sessions'][0]['upf'] = 'upf-v2x'
    if fault == 'missing_upf': dumps['embb']['available'] = False
    if fault in ('generation_change', 'uid_change'):
        original = collector.prober.probe_many
        def changed(*args, **kwargs):
            rows = original(*args, **kwargs)
            if fault == 'generation_change': collector.store.request(dict(embb=2, urllc=0, mmtc=0, v2x=0))
            else: pods[0]['metadata']['uid'] = 'replacement-pod'
            return rows
        collector.prober.probe_many = changed
    with pytest.raises(EvidenceUnavailable): collector.observe(generation['generation'])


@pytest.mark.parametrize(('offset', 'accepted'), [
    (-15.0, True),
    (-15.1, False),
    (3.4, True),
    (5.5, True),
    (10.0, True),
    (10.1, False),
])
def test_native_upf_enforces_stale_and_future_clock_bounds(tmp_path, monkeypatch, offset, accepted):
    collector, _, dumps, _ = fixture_collector(tmp_path)
    monkeypatch.setattr('backend.onprem.evidence.collector.time.time', lambda: 1000.0)
    dumps['embb']['observedAt'] = timestamp(1000.0 + offset)
    if accepted:
        assert collector._upf('embb')['available'] is True
    else:
        with pytest.raises(EvidenceUnavailable, match='stale'):
            collector._upf('embb')


def test_mongo_pool_is_read_in_four_bulk_queries_and_never_exports_credentials():
    from backend.onprem.operations.provisioning.subscribers import subscriber
    groups = [{'key': f'{index:032x}', 'opc': f'{index+4:032x}'} for index in range(4)]
    collections = defaultdict(list)
    for index in range(1000):
        expected = subscriber(index, groups); supi = expected['ueId']; group = groups[index // 250]
        collections['subscriptionData.authenticationData.authenticationSubscription'].append({'ueId': supi, 'authenticationMethod': '5G_AKA', 'encPermanentKey': group['key'], 'encOpcKey': group['opc']})
        collections['subscriptionData.provisionedData.amData'].append({'ueId': supi, 'servingPlmnId': '20893', **expected['AccessAndMobilitySubscriptionData']})
        collections['subscriptionData.provisionedData.smfSelectionSubscriptionData'].append({'ueId': supi, 'servingPlmnId': '20893', **expected['SmfSelectionSubscriptionData']})
        collections['subscriptionData.provisionedData.smData'].extend({'ueId': supi, 'servingPlmnId': '20893', **item} for item in expected['SessionManagementSubscriptionData'])
    calls = []
    class Database:
        def __getitem__(self, name):
            def find(*args):
                calls.append(name)
                query, projection = args
                assert len(query['ueId']['$in']) == 1000
                assert projection['ueId'] == 1 and projection['_id'] == 0
                assert 'sequenceNumber' not in projection
                assert all(value == 1 for field, value in projection.items() if field != '_id')
                return SimpleNamespace(max_time_ms=lambda ms: collections[name])
            return SimpleNamespace(find=find)
    reader = NativeSubscriberReader(Database(), groups)
    result = reader.collect()
    assert len(calls) == 4 and result['verifiedCount'] == 1000 and result['credentialsMatched'] is True
    assert not any(group['key'] in json.dumps(result) or group['opc'] in json.dumps(result) for group in groups)
    collections['subscriptionData.authenticationData.authenticationSubscription'][0]['encOpcKey'] = 'wrong'
    with pytest.raises(EvidenceUnavailable): reader.collect()
