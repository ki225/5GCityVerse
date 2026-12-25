import unittest

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.intents.quality_targets import quality_targets
from backend.onprem.runtime.ue.service_paths import evaluate_path


def cell(name, x):
    return dict(id=name, workload=name, position=[x, 0])


def topology(enabled=True):
    sites = dict(central=dict(position=[10000, 0], tier='central'), edge=dict(position=[0, 0], tier='edge'))
    links = [dict(direction='uplink', sourceId=name, targetId=upf, computeSiteId=site)
             for name, upf, site in (('a', 'u-edge', 'edge'), ('a', 'u-central', 'central'),
                                     ('b', 'u-central', 'central'))]
    return dict(bootstrap=dict(centralSiteId='central'),
                city=dict(sites=sites, n3Links=links, transportDelay=dict(latencyModel=dict(enabled=enabled))))


def targets(rtt=50, loss=0.03, ratio=(5, 6)):
    return quality_targets(dict(rate_ratio=ratio, rtt_p95_ms=rtt, loss_ratio=loss), 5000, 1_200_000)


def evaluate(active, planned=(), sites=('central', 'edge'), wanted=None, *, enabled=True, **options):
    return evaluate_path(topology(enabled), Position(0, 0), list(active), list(planned), list(sites),
                         targets() if wanted is None else wanted, 1_200_000, **options)


class ServicePathTest(unittest.TestCase):
    def test_maintain_uses_nearest_linked_upf(self):
        result = evaluate([cell('a', 100)])
        self.assertEqual((result['status'], result['gnbId'], result['applicationSite'], result['deploy']),
                         ('maintain', 'a', 'central', False))
        self.assertAlmostEqual(result['minimumRttMs'], 2 * (0.2 + 0.05 + 0.5 + 0.0))
        self.assertEqual(result['reasons'], [])

    def test_adjust_site_then_planned_cell(self):
        result = evaluate([cell('a', 100)], wanted=targets(rtt=2))
        self.assertEqual((result['status'], result['applicationSite'], result['reasons']),
                         ('adjust', 'edge', ['rtt_exceeded']))
        result = evaluate([], [cell('p', 100)])
        self.assertEqual((result['status'], result['gnbId'], result['deploy'], result['reasons']),
                         ('adjust', 'p', True, ['no_coverage']))
        self.assertIsNone(result['minimumRttMs'])
        self.assertIsNotNone(result['bestRttMs'])

    def test_negotiate_and_reattach_restriction(self):
        result = evaluate([cell('a', 100)], wanted=targets(rtt=0.1), max_rate_kbps=500)
        self.assertEqual((result['status'], result['reasons'], result['deploy']),
                         ('negotiate', ['rate_exceeded', 'rtt_exceeded'], False))
        result = evaluate([cell('a', 100)], [cell('p', 0)], current_gnb='gone', allow_reattach=False)
        self.assertEqual((result['status'], result['reasons'], result['gnbId']),
                         ('negotiate', ['no_coverage'], None))
        self.assertEqual(evaluate([cell('a', 100)], sites=())['reasons'], ['no_application_site'])

    def test_loss(self):
        result = evaluate([cell('a', 5000)], wanted=targets(loss=0.001))
        self.assertEqual((result['status'], result['reasons']), ('negotiate', ['loss_exceeded']))
        self.assertGreater(result['echoLossRatio'], 0.001)

    def test_disabled_model_is_unknown(self):
        result = evaluate([cell('a', 100)], enabled=False)
        self.assertEqual((result['status'], result['reasons']), ('unknown', ['latency_model_disabled']))
        self.assertEqual((result['minimumRttMs'], result['bestRttMs'], result['echoLossRatio']), (None, None, None))


if __name__ == '__main__':
    unittest.main()
