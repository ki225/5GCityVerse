"""Admission reads must fit one truthful freshness window and drain on failure."""
from threading import Barrier, Lock
import time
from types import SimpleNamespace

import pytest

from backend.onprem.scenarios.round_runtime import NativeRoundResources
from backend.onprem.runtime.ue import timestamp


@pytest.mark.parametrize('fail', [False, True])
def test_release_sources_run_together_and_all_finish_even_on_error(fail):
    barrier, lock, completed = Barrier(5), Lock(), []
    def reader(name, result):
        barrier.wait(timeout=2)
        with lock:
            completed.append(name)
        if fail and name == 'native':
            raise RuntimeError('native observation failed')
        return result()
    def native():
        return {'generation': 0, 'observedAt': timestamp(), 'ues': [], 'sources': {
            name: {'available': True, 'observedAt': timestamp(), 'inventoryComplete': True}
            for name in ('ue', 'amf', 'smf', 'upf')}}
    resources = NativeRoundResources.__new__(NativeRoundResources)
    resources.controller = SimpleNamespace(store=SimpleNamespace(current=lambda: None),
        adapter=SimpleNamespace(observe_release=lambda _: reader('native', native)))
    resources._pods = lambda: []
    resources.pcf_absence = lambda _: reader('pcf', lambda: {'source': 'native-pcf-known-round',
        'available': True, 'observedAt': timestamp(), 'globalSmInventoryComplete': False, 'knownRoundAbsent': True})
    resources._ran_context_proof = lambda: reader('ran', lambda: {'observed': [time.time()], 'metadata': {}})
    resources.policy_quiet = lambda: reader('policy', lambda: True)
    resources._traffic_absent = lambda _: reader('traffic', lambda: True)
    if fail:
        with pytest.raises(RuntimeError, match='native observation'):
            resources._release_proof(None)
    else:
        proof = resources._release_proof(None)
        assert proof['globalSmfInventoryComplete'] is True
        assert proof['proofAgeSeconds'] < 15 and proof['uesReleased'] is True
    assert set(completed) == {'native', 'pcf', 'ran', 'policy', 'traffic'}
