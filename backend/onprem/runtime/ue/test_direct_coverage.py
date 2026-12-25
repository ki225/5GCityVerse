from types import SimpleNamespace
from unittest import TestCase

from backend.onprem.domain.city.definitions import Position
from backend.onprem.runtime.ue.direct_gnb import available_cells


def pod(name, ready=True):
    return dict(metadata=dict(uid=name, labels={'app.kubernetes.io/name': name}),
                status=dict(phase='Running', conditions=[dict(type='Ready', status=str(ready))]))


class CoverageTest(TestCase):
    def test_unready_nearest_and_stale_inventory(self):
        def cell(name, x):
            return dict(id=name, workload=name, position=[x, 0], networkIndex=x, serviceIds=['s'])
        links = [dict(sourceId=name, targetId='upf', computeSiteId='c', direction='uplink') for name in ['a', 'b']]
        topology = dict(bootstrap=dict(selectedGnbId='a', additionalGnbIds=['b'], upf=dict(name='upf')),
                        city=dict(gnbs=[cell('a', 1), cell('b', 2)], n3Links=links, sites=dict(c=dict(position=[0, 0]))))
        pods = [pod('a', False), pod('b'), pod('upf')]
        policy = SimpleNamespace(access_mode='nearest-deployed-gnb')
        cache = SimpleNamespace(synced={'Pod'}, errors={}, list=lambda kind: pods)
        ctx = SimpleNamespace(kube_cache=cache, direct_gnb_cells={'c': cell('c', 7000)},
            bootstrap_commission=SimpleNamespace(city=SimpleNamespace(definition=SimpleNamespace(bootstrap=policy))))
        def options(x):
            return [g['id'] for g in available_cells(ctx, topology, Position(x, 0), {'s'})]
        self.assertEqual(['b'], options(0))
        self.assertEqual([], options(7000))
        pods.append(pod('c'))
        self.assertEqual([], options(7000))
        cache.errors['Pod'] = 'offline'
        self.assertEqual([], options(0))
