import asyncio
from copy import deepcopy
import time

import pytest

from backend.onprem.runtime.kubeadm import KubeadmDriver
from backend.onprem.runtime.ue import GenerationStore, UEController, EvidenceVerifier, EvidenceUnavailable, shards
from test.subsystems.onprem.test_onprem_ue import counts, evidence


def rig(tmp_path):
    store = GenerationStore(tmp_path / 'ue.sqlite')
    old, _ = store.request(counts(1))
    stop, _ = store.request(counts(0))
    with store.connect() as db:
        db.execute('UPDATE generations SET created=? WHERE id=?', (time.time()-1000, stop['generation']))
    stop = store.current()
    calls = []
    driver = KubeadmDriver('kubeadm-test')
    pod = driver.pod_manifest(old['generation'], 0, shards(old['allocation'], 50)[0])
    pod['metadata']['uid'] = 'old-uid'
    pods = [pod]
    def kube(*args, **kwargs):
        calls.append(args)
        if args[:2] == ('get', 'namespace'):
            return {'metadata': {'labels': {'cityverse.io/platform': 'kubeadm'}}}
        return {'items': deepcopy(pods)}
    driver.kubectl = kube
    driver.retire_owned_pod = lambda p, e: calls.append(('guarded_retire', p['metadata']['uid'], e['generation']))
    driver.cleanup = lambda g, e: calls.append(('watchdog_cleanup', g))
    class Adapter:
        def observe_release(self, generation):
            calls.append(('release_observer', generation))
            return evidence(store.current(), time.time())
        def observe(self, generation):
            calls.append(('ordinary_observer', generation))
            return evidence(store.current(), time.time())
    controller = UEController(store, adapter=Adapter(), driver=driver)
    controller.verifier = EvidenceVerifier(stable_seconds=0)
    controller.timeout = 1
    return controller, pods, calls, stop


def test_expired_zero_retires_old_generation_not_empty_current_selector(tmp_path):
    controller, _, calls, stop = rig(tmp_path)
    created = stop['created']
    asyncio.run(controller.reconcile())
    assert ('release_observer', stop['generation']) in calls
    assert ('guarded_retire', 'old-uid', stop['generation']) in calls
    assert not any(c[0] == 'watchdog_cleanup' or c[0] == 'apply' for c in calls)
    assert controller.store.current()['created'] == created


@pytest.mark.parametrize('failure', ['unavailable', 'stale', 'future'])
def test_expired_zero_failclosed_without_guarded_retire(tmp_path, failure):
    controller, pods, calls, _ = rig(tmp_path)
    if failure == 'future': pods[0]['metadata']['labels']['cityverse.io/generation'] = '3'
    else:
        def observe(generation):
            if failure == 'unavailable': raise EvidenceUnavailable('Source unavailable')
            return evidence(controller.store.current(), time.time()-30)
        controller.adapter.observe_release = observe
    result = asyncio.run(controller.reconcile())
    assert result['status'] == 'verification_unavailable'
    assert not any(c[0] in {'guarded_retire', 'watchdog_cleanup', 'apply'} for c in calls)


def test_zero_all_gone_stops_only_with_verifier_proof(tmp_path):
    controller, pods, calls, _ = rig(tmp_path)
    pods.clear()
    assert asyncio.run(controller.reconcile())['status'] == 'stopped'
    assert ('ordinary_observer', controller.store.current()['generation']) in calls
    assert not any(c[0] == 'watchdog_cleanup' for c in calls)
    def incomplete(generation):
        result = evidence(controller.store.current(), time.time())
        result['sources']['smf']['inventoryComplete'] = False
        return result
    controller.adapter.observe = incomplete
    assert asyncio.run(controller.reconcile())['status'] == 'verification_unavailable'


def test_nonzero_timeout_keeps_exact_generation_watchdog(tmp_path):
    controller, _, calls, _ = rig(tmp_path)
    current, _ = controller.store.request(counts(2))
    with controller.store.connect() as db:
        db.execute('UPDATE generations SET created=? WHERE id=?', (time.time()-1000, current['generation']))
    asyncio.run(controller.reconcile())
    assert ('watchdog_cleanup', current['generation']) in calls
    assert not any(c[0] == 'guarded_retire' for c in calls)
