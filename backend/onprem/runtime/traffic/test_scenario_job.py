import json
import unittest
from unittest.mock import AsyncMock, Mock, patch

from backend.onprem.runtime.traffic.scenario_job import ScenarioJob, latest_counter


def line(index, sender=False, **changes):
    value = dict(start=index, end=index + 1, seconds=1, bytes=1000, bits_per_second=8000,
                 sender=sender, packets=10, lost_packets=0, lost_percent=0)
    value.update(changes)
    return json.dumps({'event': 'interval', 'data': {'sum': value}})


def zero(index, sender=False, packets=0, **changes):
    return line(index, sender, bytes=0, bits_per_second=0, packets=packets, lost_packets=packets, **changes)


def job(client, server):
    client_api = Mock()
    client_api.run = AsyncMock(side_effect=lambda verb, *args, **kwargs: client if verb == 'exec' else server)
    row = dict(podName='ue', podUid='u', applicationInstanceId='app', applicationPodUid='a',
               listener='l', jobId='j', direction='ul')
    return ScenarioJob(Mock(client=client_api), row)


class LatestCounterTest(unittest.TestCase):
    def test_newest_zero_replaces_positive_history(self):
        result = latest_counter('\n'.join([line(0), zero(1)]), False)
        self.assertEqual((result['start'], result['bytes']), (1, 0))
        self.assertIsNone(result['lost_percent'])
        self.assertEqual(latest_counter(zero(0, True), True)['bytes'], 0)

    def test_total_loss_keeps_known_ratio(self):
        result = latest_counter(zero(0, packets=10, lost_percent=100), False)
        self.assertEqual((result['lost_packets'], result['lost_percent']), (10, 100))

    def test_invalid_newest_is_not_replaced_by_history(self):
        cases = {
            'bytes without rate': line(1, bits_per_second=0),
            'rate without bytes': line(1, bytes=0, lost_packets=10),
            'all lost with bytes': line(1, lost_packets=10),
            'none lost without bytes': line(1, bytes=0, bits_per_second=0),
            'negative': line(1, bytes=-1, bits_per_second=-8),
        }
        for name, newest in cases.items():
            with self.subTest(name):
                self.assertIsNone(latest_counter('\n'.join([line(0), newest]), False))

    def test_omitted_and_other_direction_are_skipped(self):
        output = '\n'.join([line(0), zero(1, omitted=True), zero(2, True)])
        self.assertEqual(latest_counter(output, False)['start'], 0)


class ScenarioJobTest(unittest.IsolatedAsyncioTestCase):
    async def test_sample_reports_zero_throughput(self):
        result = await job(line(0, True), '\n'.join([line(0), zero(1)])).sample()
        self.assertEqual((result['receivedBytes'], result['receivedMbps'], result['packets']), (0, 0, 0))

    async def test_sample_without_data_is_none(self):
        self.assertIsNone(await job('', '').sample())

    async def test_first_interval_waits_for_positive_throughput(self):
        target = job('', '')
        target.sample = AsyncMock(side_effect=[dict(receivedBytes=0), dict(receivedBytes=1000)])
        with patch('asyncio.sleep', AsyncMock()):
            result = await target.first_interval()
        self.assertEqual(result['receiverMeasurement']['receivedBytes'], 1000)
        self.assertEqual(target.sample.await_count, 2)


if __name__ == '__main__':
    unittest.main()
