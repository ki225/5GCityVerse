import unittest

from backend.onprem.runtime.ue import latency_model as lm
from infrastructure.onprem.city_compiler.deployment.runtime_profile import compiled_latency_model, parse_runtime

NEW_KEYS = dict(serviceMsPerMetre=0.001, backhaulLossPerKm=0.02, serviceLossPerKm=0.03,
                accessJitterRatio=0.1, backhaulJitterRatio=0.2, serviceJitterRatio=0.0)


def profile(latency):
    amount = dict(cpuMillicores=1, memoryMiB=1)
    return dict(schemaVersion='cityverse.helm-adapter/v1', ref='r', version='1',
                hostEnvelope=dict(amount, allowOvercommit=False, systemReserve=amount, ranReserve=amount),
                servicePools={}, ranTransport=dict(workload='w', networkIndex=1, n3Host=31),
                siteApplications={}, transportDelayEnabled=True, latencyModel=latency)


class LatencyModelTest(unittest.TestCase):
    def test_three_segments_and_optional_service(self):
        model = lm.DEFAULT_LATENCY_MODEL
        self.assertAlmostEqual(lm.one_way_ms(model, 100, 200, 'edge'), 0.8)
        self.assertAlmostEqual(lm.one_way_ms(model, 100, 200, 'edge', 400), 1.0)
        self.assertAlmostEqual(lm.rtt_ms(model, 100, 200, 'central', 400), 7.0)
        self.assertAlmostEqual(lm.service_ms(model, 400), 0.2)
        with self.assertRaises(ValueError):
            lm.service_ms(model, -1)

    def test_directional_losses_are_independent(self):
        model, _ = lm.model_from_config(NEW_KEYS)
        self.assertAlmostEqual(lm.backhaul_loss(model, 500), 0.01)
        self.assertAlmostEqual(lm.service_loss(model, 500), 0.015)
        self.assertAlmostEqual(lm.echo_loss(model, 1000, 500, 500), 1 - (0.999 * 0.99 * 0.985) ** 2)
        self.assertAlmostEqual(lm.echo_loss(model, 1000), 1 - 0.999 ** 2)

    def test_jitter_fallback_override_and_config_round_trip(self):
        model, _ = lm.model_from_config(dict(jitterRatio=0.3, serviceJitterRatio=0))
        self.assertEqual((model.access_jitter_ratio, model.backhaul_jitter_ratio, model.service_jitter_ratio),
                         (0.3, 0.3, 0.0))
        self.assertEqual(lm.model_from_config(model.as_config())[0], model)
        for key in NEW_KEYS:
            with self.subTest(key), self.assertRaises(ValueError):
                lm.model_from_config({key: -1})

    def test_profile_keys_and_digest(self):
        base = dict(enabled=True)
        result, omitted = parse_runtime(profile(base))
        self.assertEqual(compiled_latency_model(result.latency_model), base)
        self.assertEqual(parse_runtime(profile(dict(base, serviceMsPerMetre=None)))[1], omitted)
        result, changed = parse_runtime(profile(dict(base, **NEW_KEYS)))
        self.assertEqual(compiled_latency_model(result.latency_model), dict(base, **NEW_KEYS))
        self.assertNotEqual(changed, omitted)


if __name__ == '__main__':
    unittest.main()
