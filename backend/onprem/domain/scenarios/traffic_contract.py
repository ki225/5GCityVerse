"""Interpret offered traffic and check it against the generator limits."""

SENDER_MAX_KBPS_PER_UE_PER_DIRECTION = 4000
MAX_TRAFFIC_UES = 100


import os

from backend.onprem.domain.scenarios.demand import RoundUnavailable
from backend.onprem.domain.scenarios.workload import QOS_MAX_KBPS

ENVIRONMENT_KEY = "CITYVERSE_ONPREM_QOS_MAX_OFFERED_KBPS"
COMBINED_ENVIRONMENT_KEY = 'CITYVERSE_ONPREM_QOS_MAX_COMBINED_KBPS'
PER_UE_ENVIRONMENT_KEY = 'CITYVERSE_ONPREM_QOS_MAX_PER_UE_KBPS'
PER_SCENARIO_ENVIRONMENT_KEY = 'CITYVERSE_ONPREM_QOS_MAX_PER_SCENARIO_KBPS'


class TrafficAdmissionBlocked(RoundUnavailable):
    def __init__(self, code, detail, *, limits=None):
        super().__init__(detail)
        self.code = code
        self.limits = limits


def generator_limits(environ=None):
    environment = os.environ if environ is None else environ
    def setting(key, default, ceiling):
        raw = environment.get(key, str(default))
        if (not isinstance(raw, str) or not raw.isascii() or not raw.isdecimal()
                or len(raw) > 6 or not 1 <= int(raw) <= ceiling):
            raise TrafficAdmissionBlocked('TRAFFIC_GENERATOR_LIMIT_UNAVAILABLE',
                f'Invalid generator setting {key}; allowed integer 1..{ceiling} kbps',
                limits={'invalidSetting': key, 'maximumBps': ceiling * 1000})
        return int(raw), 'environment' if key in environment else 'default'
    direction, direction_source = setting(ENVIRONMENT_KEY, 10_000, QOS_MAX_KBPS)
    combined, combined_source = setting(COMBINED_ENVIRONMENT_KEY, direction * 2, QOS_MAX_KBPS * 2)
    per_ue, ue_source = setting(PER_UE_ENVIRONMENT_KEY, SENDER_MAX_KBPS_PER_UE_PER_DIRECTION, SENDER_MAX_KBPS_PER_UE_PER_DIRECTION)
    scenario, scenario_source = setting(PER_SCENARIO_ENVIRONMENT_KEY, direction, QOS_MAX_KBPS)
    return dict(schemaVersion='cityverse.generator-limits/v1', unit='bps',
        systemPerDirectionBps=direction * 1000, systemCombinedBps=combined * 1000,
        perUePerDirectionBps=per_ue * 1000, perScenarioPerDirectionBps=scenario * 1000,
        senderPerUePerDirectionBps=SENDER_MAX_KBPS_PER_UE_PER_DIRECTION * 1000,
        minUes=1, maxUes=MAX_TRAFFIC_UES, source='operator-generator-configuration',
        sources=dict(systemPerDirectionBps=direction_source, systemCombinedBps=combined_source,
            perUePerDirectionBps=ue_source, perScenarioPerDirectionBps=scenario_source), capacityVerified=False)
