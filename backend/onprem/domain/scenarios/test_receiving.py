import unittest
from types import SimpleNamespace
from unittest.mock import patch

from backend.onprem.domain.scenarios.connection_progress import project_connections


class ReceivingTest(unittest.TestCase):
    def test_readiness_uses_current_job_and_recent_positive_delivery(self):
        resident = dict(podName='ue', podUid='uid', state='registered')
        row = dict(resident, ueId='u', demandId='d', serviceId='embb', jobId='j', jobStartedAt=100,
                   pduEstablished=True, trafficStarted=True, applicationInstanceId='app', receiverVerified=True)
        value = dict(stage='running', roundId='r', generation=1, requestId='req', observedAt='stamp',
                     sequence=1, startupReceipt=dict(demands=[row]))
        cache = SimpleNamespace(get=lambda *a, **kw: dict(metadata={}, status=dict(phase='Running')))
        with patch('time.time', return_value=200):
            for closed, size, started, expected in ((170, 1, 100, True), (169, 1, 100, False),
                    (199, 0, 100, False), (199, 1, 99, False), (202, 1, 100, False)):
                row['receiverMeasurement'] = dict(nativeJobId='j', jobStartedAt=started, receivedBytes=size,
                                                  sampledAt=200, receiverInterval=dict(closedAt=closed))
                result = project_connections(value, {'u': resident}, cache, 0, 1)
                self.assertEqual(result['readiness']['ready'], expected)
                self.assertEqual(result['counts']['receiverVerified'], int(expected))
