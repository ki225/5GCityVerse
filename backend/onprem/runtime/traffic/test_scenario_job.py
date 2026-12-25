import json
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, Mock, patch

from backend.onprem.runtime.traffic.scenario_job import LAUNCH, STOP, ScenarioJob, latest_counter, received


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
        target.sample = AsyncMock(side_effect=[dict(receivedBytes=0), dict(receivedBytes=500),
                                               dict(receivedBytes=1000)])
        with patch('asyncio.sleep', AsyncMock()):
            result = await target.first_interval()
        self.assertEqual(result['receiverMeasurement']['receivedBytes'], 1000)
        self.assertEqual(target.sample.await_args.kwargs, dict(probe=True))

    async def test_probe_precedes_reads_and_selects_matching_window(self):
        def logged(index):
            stamp = datetime.fromtimestamp(1001 + index, timezone.utc).isoformat()
            return stamp + ' ' + line(index, bytes=1000 + index, lost_packets=1)

        calls = []

        async def run(verb, *args, **kwargs):
            if '--round-probe' in args:
                calls.append('probe')
                return json.dumps(dict(lossRatio=0, windowStart=1000.5, windowEnd=1005.5))
            calls.append(verb)
            return line(0, True) if verb == 'exec' else '\n'.join(logged(i) for i in range(8))

        target = job('', '')
        target.client.run = run
        target.row.update(echoProfile=dict(port=1), tun='t', ueIp='i', address='a', jobStartedAt=1000)
        result = await target.sample(probe=True)
        self.assertEqual(calls[0], 'probe')
        window = result['receiverWindow']
        self.assertEqual((window['closedAt'], window['seconds']), (1006, 5))
        self.assertEqual((result['receivedBytes'], result['packets'], result['lostPackets'], result['seconds']),
                         (5015, 50, 5, 5))
        self.assertAlmostEqual(result['receivedMbps'], 5015 * 8 / 5 / 1e6)
        self.assertEqual(result['receiverInterval']['end'], 8)

    async def test_downlink_window_from_client_ring(self):
        ring = '\n'.join(f'{1001 + i}.25 {line(i)}' for i in range(6))
        target = job(ring, line(0, True))
        target.row.update(direction='dl', jobStartedAt=1000)
        result = await target.sample()
        self.assertEqual((result['receiverWindow']['seconds'], result['receiverWindow']['closedAt']), (5, 1006.25))
        self.assertEqual((result['receivedBytes'], result['packets']), (5000, 50))

    async def test_bidirectional_uses_two_clients_and_one_probe(self):
        launched, stopped, probes = [], [], []
        dl_bytes = [0]

        async def run(verb, *args, **kwargs):
            if verb == 'get':
                return json.dumps(dict(metadata=dict(uid='u'), status=dict(phase='Running')))
            if verb == 'logs':
                return line(0, args[2] == 'dl-l')
            if '--round-probe' in args:
                probes.append(1)
                return json.dumps(dict(error='x', lossRatio=0))
            script, name = args[6], args[8]
            if script == LAUNCH:
                launched.append((name, args[args.index('-p') + 1], '-R' in args))
                return ''
            if script == STOP:
                stopped.append(name)
                return ''
            return line(0, True) if name == 'j' else line(0, bytes=dl_bytes[0], bits_per_second=dl_bytes[0] * 8,
                                                           lost_packets=0 if dl_bytes[0] else 10)

        target = job('', '')
        target.client.run = run
        target.row.update(direction='bidirectional', port=1, dlPort=2, listener='l', dlListener='dl-l',
                          address='a', offeredBps=1, ueIp='i', tun='t', echoProfile=dict(port=1))
        self.assertEqual((await target.start())['trafficRunIds'], ['j', 'j-dl'])
        self.assertEqual(launched, [('j', '1', False), ('j-dl', '2', True)])
        self.assertFalse(received(await target.sample()))
        dl_bytes[0] = 500
        result = await target.sample(probe=True)
        self.assertTrue(received(result))
        self.assertEqual((result['direction'], result['nativeJobId'], result['receivedBytes']),
                         ('bidirectional', 'j', 1000))
        self.assertEqual((result['downlink']['direction'], result['downlink']['nativeJobId'],
                          result['downlink']['receivedBytes']), ('dl', 'j-dl', 500))
        self.assertIs(result['applicationProbe'], result['downlink']['applicationProbe'])
        self.assertEqual(len(probes), 1)
        await target.stop()
        self.assertEqual(stopped, ['j', 'j-dl'])

    async def test_partial_launch_stops_both_clients(self):
        target = job('', '')
        target.row.update(direction='bidirectional', port=1, dlPort=2, address='a', offeredBps=1, ueIp='i', tun='t')
        target.client_exec = AsyncMock(side_effect=['', RuntimeError('boom')])
        target.stop = AsyncMock()
        with self.assertRaisesRegex(RuntimeError, 'boom'):
            await target.start()
        target.stop.assert_awaited_once()


if __name__ == '__main__':
    unittest.main()
