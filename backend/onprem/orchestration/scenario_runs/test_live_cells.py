import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from backend.onprem.orchestration.scenario_runs.service import ScenarioControlReads


class LiveCellProjectionTest(unittest.IsolatedAsyncioTestCase):
    async def test_progress_resolves_a_dynamically_deployed_cell(self):
        gnb_pod = {'metadata': {'uid': 'g', 'labels': {'app.kubernetes.io/name': 'live-gnb'}},
                   'status': {'phase': 'Running', 'conditions': [{'type': 'Ready', 'status': 'True'}]}}
        ue_pod = {'metadata': {'annotations': {'cityverse.io/spatial-access': json.dumps({'endpoint': 'live-gnb'})}},
                  'status': {'phase': 'Running'}}
        compiled = {'city': {'gnbs': [{'id': 'gnb-2', 'workload': 'declared-gnb'}], 'n3Links': []},
                    'bootstrap': {'centralSiteId': 'c', 'upf': {'name': 'upf', 'n3Subnet': '10.0.0'}}}
        context = SimpleNamespace(
            scenario_schedule=SimpleNamespace(database=None),
            bootstrap_commission=SimpleNamespace(compiled=compiled),
            direct_gnb_cells={'gnb-2': {'id': 'gnb-2', 'workload': 'live-gnb', 'n3Host': 20}},
            kube_cache=SimpleNamespace(list=lambda *a: [gnb_pod], get=lambda *a, **k: ue_pod),
            city_bootstrap=SimpleNamespace(
                residents={'u': {'podName': 'ue', 'podUid': 'p', 'state': 'registered'}}, revisions={}))
        value = dict(roundId='r', generation=1, requestId='q', sequence=1, stage='running', observedAt=1,
                     startupReceipt={'demands': [{'ueId': 'u', 'demandId': 'd', 'serviceId': 'embb'}]})
        reads = ScenarioControlReads(context)
        with patch.object(reads.store, 'display', return_value=value):
            result = await reads.progress('r')
        self.assertEqual('gnb-2', result['ues'][0]['actualGnbId'])


if __name__ == '__main__':
    unittest.main()
