import unittest

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.intents.quality_targets import quality_targets
from backend.onprem.runtime.ue.service_paths import evaluate_path, serving_link


def cell(name, x):
    return dict(id=name, workload=name, position=[x, 0])


def topology(enabled=True):
    sites = dict(central=dict(position=[10000, 0], tier='central'), edge=dict(position=[0, 0], tier='edge'))
    links = [dict(direction='uplink', sourceId=name, targetId=upf, computeSiteId=site)
             for name, upf, site in (('a', 'u-edge', 'edge'), ('a', 'u-central', 'central'),
                                     ('b', 'u-central', 'central'))]
    return dict(bootstrap=dict(centralSiteId='central', upf=dict(name='upf-shared')),
                city=dict(sites=sites, n3Links=links, transportDelay=dict(latencyModel=dict(enabled=enabled))))


def targets(rtt=50, loss=0.03, ratio=(5, 6)):
    return quality_targets(dict(rate_ratio=ratio, rtt_p95_ms=rtt, loss_ratio=loss), 5000, 1_200_000)


def evaluate(active, site='central', wanted=None, *, enabled=True, **options):
    return evaluate_path(topology(enabled), Position(0, 0), list(active), site,
                         targets() if wanted is None else wanted, 1_200_000, **options)


class ServicePathTest(unittest.TestCase):
    def test_maintain_uses_nearest_linked_upf(self):
        result = evaluate([cell('a', 100)])
        self.assertEqual((result['status'], result['gnbId'], result['applicationSite']),
                         ('maintain', 'a', 'central'))
        self.assertAlmostEqual(result['minimumRttMs'], 2 * (0.2 + 0.05 + 0.5 + 5.0))
        self.assertEqual(result['reasons'], [])

    def test_association_only_uses_configured_coverage(self):
        result = evaluate([cell('a', 100)], registered_gnb='b')
        self.assertEqual((result['status'], result['gnbId']), ('adjust', 'a'))
        self.assertEqual(evaluate([])['reasons'], ['no_coverage'])
        self.assertEqual(evaluate([cell('a', 100)], site=None)['reasons'], ['no_application_site'])

    def test_negotiate_does_not_invent_a_new_site(self):
        result = evaluate([cell('a', 100)], wanted=targets(rtt=0.1), max_rate_kbps=500)
        self.assertEqual((result['status'], result['reasons']), ('negotiate', ['rate_exceeded', 'rtt_exceeded']))
        self.assertEqual(result['applicationSite'], 'central')
        result = evaluate([cell('a', 100)], current_gnb='gone')
        self.assertEqual(result['reasons'], ['no_coverage'])

    def test_ready_upfs_limit_selection_without_rerouting_current(self):
        ready = dict(cell('a', 100), readyUpfs=['u-central'])
        result = evaluate([ready])
        self.assertEqual((result['selectedUpfId'], result['selectedUpfSite']), ('u-central', 'central'))
        result = evaluate([ready], current_upf='u-edge')
        self.assertEqual((result['reasons'], result['selectedUpfId']), (['no_coverage'], None))
        self.assertIsNotNone(result['minimumRttMs'])
        result = evaluate([cell('a', 100)], current_upf='u-central')
        self.assertLess(result['minimumRttMs'], result['selectedRttMs'])

    def test_equal_latency_prefers_shared(self):
        city = topology()
        city['city']['n3Links'] = [dict(direction='uplink', sourceId='a', targetId=name, computeSiteId='edge')
                                   for name in ('a-slot', 'upf-shared')]
        self.assertEqual(serving_link(city, cell('a', 100))['targetId'], 'upf-shared')

    def test_loss(self):
        result = evaluate([cell('a', 5000)], wanted=targets(loss=0.001))
        self.assertEqual((result['status'], result['reasons']), ('negotiate', ['loss_exceeded']))
        self.assertGreater(result['echoLossRatio'], 0.001)

    def test_disabled_model_is_unknown(self):
        result = evaluate([cell('a', 100)], enabled=False)
        self.assertEqual((result['status'], result['reasons']), ('unknown', ['latency_model_disabled']))
        self.assertEqual((result['minimumRttMs'], result['selectedRttMs'], result['echoLossRatio']), (None, None, None))


if __name__ == '__main__':
    unittest.main()
