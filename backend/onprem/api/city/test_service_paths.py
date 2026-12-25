import unittest

from backend.onprem.api.city.city import project_paths
from backend.onprem.core.time_codec import COMMISSION_WINDOW, seconds


class ServicePathTest(unittest.TestCase):
    def test_upf_and_application_use_distinct_sites_and_expire_together(self):
        row = dict(position=dict(x=0, y=0), actualGnbId='g', upfId='upf-a', applicationReady=True,
                   applicationInstanceId='app', applicationSite='central', state='traffic-active',
                   pduEstablished=True, observedAt=100, demandId='d', serviceId='web')
        snapshot = dict(stage='running', startupReceipt=dict(demands=[row]))
        config = dict(workloads=[dict(workload='upf-a', siteId='edge')])

        def path():
            return project_paths(snapshot, config, topology_revision=1)[0][0]

        self.assertEqual(path()['application'], dict(id='app', siteId='central'))
        segments = path()['segments']
        self.assertEqual([(s['interface'], s['fromId'], s['toId']) for s in segments],
                         [('access', None, 'g'), ('N3', 'g', 'edge'), ('N6', 'edge', 'central')])
        self.assertEqual({seconds(s['validUntil']) for s in segments}, {COMMISSION_WINDOW.valid_until(100)})
        row.update(state='rerouting', applicationReady=False)
        self.assertIsNone(path()['application'])
        self.assertTrue(all(s['validUntil'] is None for s in path()['segments']))
