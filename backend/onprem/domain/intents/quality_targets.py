"""Single source for quality-level targets and their Objective / measurement mapping.

Rate targets are predicted from receiver evidence. RTT and loss have no effect
model: they are executed first and judged on the measured echo probe afterwards.
"""

RATE_DEFINITION = 'app-rate-v1'
ECHO_DEFINITION = 'udp-application-echo-roundtrip-v1'
RTT_METRIC, LOSS_METRIC, RATE_METRIC = 'app_rtt_ms', 'app_probe_loss_ratio', 'app_received_bps'
# Objective.metric names judged on the echo probe instead of receiver throughput windows.
# Reason carried by an 'unknown' prediction that is deliberately not modelled.
RTT_TARGET_ID, LOSS_TARGET_ID, RATE_TARGET_ID = 'receiver-p95-rtt-ms', 'receiver-probe-loss-ratio', 'receiver-mean-ul-bps'

# Tune here only (P2c will derive RTT from the virtual-distance delay model).
QUALITY_THRESHOLDS = {
    '基本': dict(rate_bps=1_000_000, rtt_p95_ms=50, loss_ratio=0.03),
    '高品質': dict(rate_bps=1_100_000, rtt_p95_ms=20, loss_ratio=0.01),
}


def quality_targets(thresholds, window_ms):
    """The three targets of one quality level; targetId set is identical across levels."""
    return [
        dict(targetId=RATE_TARGET_ID, comparator='gte', direction='UL', measurementDefinitionRef=RATE_DEFINITION,
             metric=RATE_METRIC, statistic='mean', threshold=thresholds['rate_bps'], unit='bps', windowMs=window_ms),
        dict(targetId=RTT_TARGET_ID, comparator='lte', direction='round-trip', measurementDefinitionRef=ECHO_DEFINITION,
             metric=RTT_METRIC, statistic='p95', threshold=thresholds['rtt_p95_ms'], unit='ms', windowMs=window_ms),
        dict(targetId=LOSS_TARGET_ID, comparator='lte', direction='round-trip', measurementDefinitionRef=ECHO_DEFINITION,
             metric=LOSS_METRIC, statistic='ratio', threshold=thresholds['loss_ratio'], unit='ratio',
             windowMs=window_ms),
    ]


def is_rate_target(target):
    return (target.get('metric') == RATE_METRIC and target.get('unit') == 'bps' and target.get('comparator') == 'gte'
            and target.get('statistic') == 'mean' and target.get('measurementDefinitionRef') == RATE_DEFINITION
            and target.get('direction') == 'UL')


def is_rtt_target(target):
    return (target.get('metric') == RTT_METRIC and target.get('unit') == 'ms' and target.get('comparator') == 'lte'
            and target.get('statistic') == 'p95' and target.get('measurementDefinitionRef') == ECHO_DEFINITION)


def is_loss_target(target):
    return (target.get('metric') == LOSS_METRIC and target.get('unit') == 'ratio' and target.get('comparator') == 'lte'
            and target.get('statistic') == 'ratio' and target.get('measurementDefinitionRef') == ECHO_DEFINITION)


def target_met(target, value):
    """Compare a measured value (target's own unit and statistic) with the threshold."""
    if type(value) not in (int, float) or value != value or value in (float('inf'), float('-inf')):
        return False
    return value >= target['threshold'] if target['comparator'] == 'gte' else value <= target['threshold']


# ---- echo-probe evidence: aggregation across windows and per-target verdicts ----
