from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import patch

from backend.onprem.domain.city.definitions import Position
from backend.onprem.runtime.scenarios.demand_resources import DemandResources
from backend.onprem.runtime.ue.direct_gnb import available_cells, ready_upfs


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

    def test_only_single_ready_upf_at_configured_site(self):
        def upf(name, site='edge', ready=True):
            result = pod(name, ready)
            result['metadata']['labels']['cityverse.io/site'] = site
            return result
        slots = [dict(name=name, site='edge') for name in ('ok', 'asleep', 'missing', 'twice', 'moved')]
        pods = [upf('ok'), upf('asleep', ready=False), upf('twice'), upf('twice'), upf('moved', 'central')]
        self.assertEqual(['ok'], ready_upfs(slots, pods))


class SessionUpfTest(IsolatedAsyncioTestCase):
    async def test_smf_readback_must_match_requested_upf(self):
        ops = object.__new__(DemandResources)
        ops.smf = dict(smfOrigin='http://smf', requestTimeoutSeconds=1, targets={'a': {}, 'b': {}})
        ops.row = dict(upfId='a')
        native = dict(supi='s', nextPduSessionId=1, sessionState='absent')
        with patch('backend.onprem.runtime.resources.upf_control.NativeSmfUpfClient') as client:
            client.return_value.select_session.return_value = dict(name='b', upfId='b')
            with self.assertRaisesRegex(RuntimeError, 'instead of a'):
                await ops._session_target(native)
            self.assertEqual(dict(upfId='b'), await ops._session_target(dict(native, sessionState='active')))
