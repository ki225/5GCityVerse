import json
import unittest
from datetime import datetime, timezone

from backend.onprem.runtime.traffic.scenario_job import receiver_window

SINCE = 1_000_000


def line(index, stamp=None, seconds=1.0, **changes):
    value = dict(start=index, end=index + seconds, seconds=seconds, bytes=1000, bits_per_second=8000,
                 sender=False, packets=10, lost_packets=0)
    value.update(changes)
    when = datetime.fromtimestamp(stamp or SINCE + index + 1, timezone.utc).isoformat()
    return when + ' ' + json.dumps({'event': 'interval', 'data': {'sum': value}})


def window(lines, since=SINCE):
    return receiver_window('\n'.join(lines), since)


class ReceiverWindowTest(unittest.TestCase):
    def test_aggregates_last_five_seconds(self):
        result = window([line(0, bytes=9999)] + [line(i, SINCE + i + 1 + i % 2 * .2) for i in range(1, 6)])
        self.assertEqual(result, dict(bytes=5000, bits_per_second=8000, seconds=5, start=1, end=6,
                                      closedAt=SINCE + 6.2))

    def test_rejects_untrustworthy_windows(self):
        good = [line(i) for i in range(5)]
        start = f'{datetime.fromtimestamp(SINCE + 3, timezone.utc).isoformat()} {{"event": "start"}}'
        cases = {
            'short': good[1:],
            'gap': good[:2] + good[3:] + [line(5)],
            'overlap': good[:4] + [line(3.5, SINCE + 5)],
            'wall gap': good[:4] + [line(4, SINCE + 9)],
            'no timestamp': good[:4] + [good[4].split(' ', 1)[1]],
            'restart': good[:3] + [start] + good[3:],
            'ended': good + ['{"event": "end"}'],
            'zero latest': good + [line(5, bytes=0)],
            'malformed': good[:4] + ['{"event": "interval"}'],
        }
        for name, lines in cases.items():
            with self.subTest(name):
                self.assertIsNone(window(lines))
        self.assertIsNone(window(good, 0))
        self.assertIsNone(window(good, SINCE + 2))


if __name__ == '__main__':
    unittest.main()
