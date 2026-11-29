"""Single source for quality-level targets and their Objective / measurement mapping.

Rate targets are predicted from receiver evidence. RTT and loss have no effect
model: they are executed first and judged on the measured echo probe afterwards.
"""
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
from backend.onprem.domain.intents.contracts import Objective

RATE_DEFINITION = 'app-rate-v1'
ECHO_DEFINITION = 'udp-application-echo-roundtrip-v1'
RTT_METRIC, LOSS_METRIC, RATE_METRIC = 'app_rtt_ms', 'app_probe_loss_ratio', 'app_received_bps'
MEASURED_AFTER_METRICS = frozenset({RTT_METRIC, LOSS_METRIC})
# Objective.metric names judged on the echo probe instead of receiver throughput windows.
PROBE_OBJECTIVE_METRICS = frozenset({'rtt', 'loss'})
# Reason carried by an 'unknown' prediction that is deliberately not modelled.
MEASURED_AFTER_REASON = 'measured_after_execution_no_prediction_model'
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


def is_supported_target(target):
    return is_rate_target(target) or is_rtt_target(target) or is_loss_target(target)


def target_objective(target, *, demand_id, supi):
    """Bind one resolved target to a per-UE Objective (loss ratio -> percent)."""
    window = target['windowMs'] / 1000
    common = dict(demand_id=demand_id, supis=(supi,))
    if is_rate_target(target):
        return Objective('ul_throughput', target['threshold'], 'bps', 'mean', 'per_session', window,
                         target['measurementDefinitionRef'], 'at_least', **common)
    if is_rtt_target(target):
        return Objective('rtt', target['threshold'], 'ms', 'p95', 'per_session', window,
                         target['measurementDefinitionRef'], 'at_most', **common)
    if is_loss_target(target):
        return Objective('loss', target['threshold'] * 100, 'percent', 'mean', 'per_session', window,
                         target['measurementDefinitionRef'], 'at_most', **common)
    raise ValueError('unsupported_quality_target')


def target_met(target, value):
    """Compare a measured value (target's own unit and statistic) with the threshold."""
    if type(value) not in (int, float) or value != value or value in (float('inf'), float('-inf')):
        return False
    return value >= target['threshold'] if target['comparator'] == 'gte' else value <= target['threshold']


# ---- echo-probe evidence: aggregation across windows and per-target verdicts ----
WINDOW_TOLERANCE = 0.9      # aggregated span must cover at least 90% of the target window
MAX_PROBE_AGE_SECONDS = EVIDENCE_MAX_AGE_SECONDS
MAX_PLAUSIBLE_RTT_MS = 60_000  # upstream unit is fixed to milliseconds; this only rejects absurd values


def minimum_probe_packets(target):
    """Samples needed for a loss verdict: ceil(10/threshold) (about 10 expected losses at the limit)."""
    import math
    return math.ceil(10 / target['threshold'] - 1e-9) if target['threshold'] > 0 else 0


PROBE_IDENTITY_FIELDS = ('demandId', 'nativeJobId', 'probeBinding')


def probe_binding(round_id, request_id, generation):
    """Round identity sent with every echo-probe request and echoed back by the native manager."""
    import hashlib
    import json
    encoded = json.dumps(['cityverse.probe-binding/v1', round_id, request_id, generation],
                         separators=(',', ':'), allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()


def aggregate_probe_rows(rows, *, cutoff):
    """Merge valid probe windows of one job that began after the action into a single measurement.

    Every merged row must carry one identity (demand, native job, echoed probe binding);
    mixed identities yield None. Loss is pooled over all packets; RTT p95 is the maximum
    per-window p95, a conservative upper bound of the pooled p95 (valid for lte targets).
    """
    rows = [r for r in rows if r.get('status') == 'valid' and type(r.get('windowStart')) in (int, float)
            and r['windowStart'] >= cutoff and type(r.get('sent')) is int and r['sent'] > 0
            and type(r.get('lost')) is int]
    if not rows or len({tuple(r.get(k) for k in PROBE_IDENTITY_FIELDS) for r in rows}) != 1:
        return None
    p95 = [(r.get('rttMs') or {}).get('p95') for r in rows]
    sent = sum(r['sent'] for r in rows)
    return dict(sent=sent, receivedUnique=sum(r.get('receivedUnique', 0) for r in rows), lossRatio=sum(
        r['lost'] for r in rows) / sent, rttMs={'p95': max(p95) if all(type(v) in (int, float) for v in p95) else None},
        windowStart=min(r['windowStart'] for r in rows), windowEnd=max(r['windowEnd'] for r in rows),
        windows=len(rows), status='valid', measurementDefinitionRef=rows[0].get('measurementDefinitionRef'),
        evidenceRefs=sorted({r['evidenceRef'] for r in rows if r.get('evidenceRef')}),
        **{k: rows[0].get(k) for k in PROBE_IDENTITY_FIELDS})


def probe_verdict(target, sample, expected, *, cutoff, now):
    """'passed' | 'failed' | 'unknown' (insufficient or unbound evidence fails closed, never passes).

    expected: identity of this round (demandId, nativeJobId, the probeBinding sent with the probe
    request and echoed by the manager, and the sessionKey the sample was associated with).
    """
    import math
    try:
        if (sample.get('status') != 'valid' or sample.get('measurementDefinitionRef') != ECHO_DEFINITION
                or target.get('measurementDefinitionRef') != ECHO_DEFINITION
                or not all(expected.get(k) for k in PROBE_IDENTITY_FIELDS)
                or any(sample.get(k) != v for k, v in expected.items())):
            return 'unknown'
        start, end = sample['windowStart'], sample['windowEnd']
        if (not all(type(v) in (int, float) and math.isfinite(v) for v in (start, end))
                or not cutoff <= start < end <= now or now - end > MAX_PROBE_AGE_SECONDS
                or (end - start) * 1000 < target['windowMs'] * WINDOW_TOLERANCE):
            return 'unknown'
        if is_rtt_target(target):
            value = (sample.get('rttMs') or {}).get(target['statistic'])
            if (type(value) not in (int, float) or not math.isfinite(value) or not 0 < value < MAX_PLAUSIBLE_RTT_MS
                    or not sample.get('receivedUnique')):
                return 'unknown'
        elif is_loss_target(target):
            value = sample.get('lossRatio')
            if (type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value <= 1
                    or type(sample.get('sent')) is not int or sample['sent'] < minimum_probe_packets(target)):
                return 'unknown'
        else:
            return 'unknown'
        return 'passed' if target_met(target, value) else 'failed'
    except (KeyError, TypeError):
        return 'unknown'


def target_for_objective(objective, targets):
    """The resolved target a bound Objective was derived from, or None."""
    fields = ('metric', 'target', 'unit', 'statistic', 'scope', 'window_seconds', 'provenance', 'direction')
    for target in targets:
        try:
            expected = target_objective(target, demand_id='-', supi='-')
        except ValueError:
            continue
        if all(getattr(objective, k) == getattr(expected, k) for k in fields):
            return target
    return None
