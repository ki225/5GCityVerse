from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.intents.proposal_schema import validate, SchemaMismatch
from backend.onprem.governance.managed_actions import choices
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions
from backend.onprem.runtime.ue.direct_gnb import available_cells


def pod(name, ready=True):
    return dict(metadata=dict(uid=name, labels={'app.kubernetes.io/name': name}),
                status=dict(phase='Running', conditions=[dict(type='Ready', status=str(ready))]))


class CoverageTest(IsolatedAsyncioTestCase):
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
            return [[g['id'] for g in group] for group in available_cells(ctx, topology, Position(x, 0), {'s'})]
        self.assertEqual([['b'], []], options(0))
        self.assertEqual([[], ['c']], options(7000))
        pods.append(pod('c'))
        self.assertEqual([[], []], options(7000))
        cache.errors['Pod'] = 'offline'
        self.assertEqual([[], []], options(0))

    async def test_coverage_only_round_permits_deployment_and_retries_affected_rows(self):
        demand = dict(ueId='ue', state='failed', deployableGnbIds=['c'])
        schema = choices(['start_service_flows', 'deploy_gnb'], {'d': demand}, {}, {}, ['c', 'x'], {})
        validate({'deploy_gnb': {'facility': 'c'}}, schema)
        for invalid in [{'start_service_flows': {'demandId': 'd'}}, {'deploy_gnb': {'facility': 'x'}}]:
            with self.assertRaises(SchemaMismatch):
                validate(invalid, schema)
        current = dict(queueId='q', stage='running', startupReceipt=dict(demands=[dict(coverageCandidates=['c'])]))
        direct = SimpleNamespace(store=SimpleNamespace(current=lambda run: current), stopping=set(), execute=AsyncMock())
        ctx = SimpleNamespace(round_coordinator=SimpleNamespace(direct=direct), kube_cache=None)
        actions = DecisionActions(ctx, {}, recheck=AsyncMock())
        with patch('backend.onprem.runtime.scenarios.decision_actions.deploy', new_callable=AsyncMock):
            await actions.execute('r', {}, dict(kind='deploy_gnb', facility='c'))
        direct.execute.assert_awaited_once_with({}, 'q', reconcile=True, retry_failed=True, deployed='c')
