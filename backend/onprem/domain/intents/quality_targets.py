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
RATE_TARGET_IDS = {'UL': RATE_TARGET_ID, 'DL': 'receiver-mean-dl-bps'}

# Tune here only (P2c will derive RTT from the virtual-distance delay model).
# rate_ratio = (numerator, denominator): received rate must reach send rate * ratio.
# 5/6 and 11/12 equal the former absolute 1.0 / 1.1 Mbps at the 1.2 Mbps default send rate.
QUALITY_THRESHOLDS = {
    '基本': dict(rate_ratio=(5, 6), rtt_p95_ms=50, loss_ratio=0.03),
    '高品質': dict(rate_ratio=(11, 12), rtt_p95_ms=20, loss_ratio=0.01),
}


def _levels(basic_rtt, basic_loss, basic_rates, high_rtt, high_loss, high_rates):
    return {'基本': dict(rate_ratios=basic_rates, rtt_p95_ms=basic_rtt, loss_ratio=basic_loss),
            '高品質': dict(rate_ratios=high_rates, rtt_p95_ms=high_rtt, loss_ratio=high_loss)}


APPLICATION_QUALITY_THRESHOLDS = {
    'web-browsing': _levels(100, 0.03, dict(DL=(4, 5)), 60, 0.01, dict(DL=(9, 10))),
    'video-streaming': _levels(200, 0.02, dict(DL=(9, 10)), 100, 0.005, dict(DL=(19, 20))),
    'video-meeting': _levels(80, 0.03, dict(UL=(4, 5), DL=(17, 20)), 50, 0.01, dict(UL=(9, 10), DL=(19, 20))),
    'online-gaming': _levels(35, 0.02, dict(UL=(17, 20), DL=(9, 10)), 20, 0.005, dict(UL=(9, 10), DL=(19, 20))),
    'monitoring': _levels(150, 0.02, dict(UL=(9, 10)), 80, 0.01, dict(UL=(19, 20))),
    'iot-telemetry': _levels(500, 0.05, dict(UL=(3, 4)), 250, 0.02, dict(UL=(9, 10))),
}


def rate_threshold(ratio, send_bps):
    """Rate target for a send rate: ceil(send_bps * num / den) in exact integer arithmetic.

    Rounded up, so the target is never looser than the exact ratio.
    """
    num, den = ratio
    return -(-send_bps * num // den)


def scale_rate_targets(targets, send_bps, reference_bps):
    """Copy of targets whose rate target is rescaled from the reference send rate to send_bps.

    The catalog pins the rate threshold at its default (reference) send rate; the threshold
    stays proportional: ceil(threshold * send_bps / reference_bps), exact via Fraction.
    """
    from fractions import Fraction
    from math import ceil
    scaled = []
    for target in targets:
        target = dict(target)
        if is_rate_target(target):
            target['threshold'] = ceil(Fraction(target['threshold']) * send_bps / reference_bps)
        scaled.append(target)
    return scaled


def quality_targets(thresholds, window_ms, reference_bps):
    ratios = thresholds.get('rate_ratios') or {'UL': thresholds['rate_ratio']}
    return [
        *(dict(targetId=RATE_TARGET_IDS[direction], comparator='gte', direction=direction,
               measurementDefinitionRef=RATE_DEFINITION, metric=RATE_METRIC, statistic='mean',
               threshold=rate_threshold(ratio, reference_bps), unit='bps', windowMs=window_ms)
          for direction, ratio in ratios.items()),
        dict(targetId=RTT_TARGET_ID, comparator='lte', direction='round-trip', measurementDefinitionRef=ECHO_DEFINITION,
             metric=RTT_METRIC, statistic='p95', threshold=thresholds['rtt_p95_ms'], unit='ms', windowMs=window_ms),
        dict(targetId=LOSS_TARGET_ID, comparator='lte', direction='round-trip', measurementDefinitionRef=ECHO_DEFINITION,
             metric=LOSS_METRIC, statistic='ratio', threshold=thresholds['loss_ratio'], unit='ratio',
             windowMs=window_ms),
    ]


def is_rate_target(target):
    return (target.get('metric') == RATE_METRIC and target.get('unit') == 'bps' and target.get('comparator') == 'gte'
            and target.get('statistic') == 'mean' and target.get('measurementDefinitionRef') == RATE_DEFINITION
            and target.get('direction') in RATE_TARGET_IDS)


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
# Local policy: how long a measured window stays comparable evidence for a new negotiation.
RTT_EVIDENCE_MAX_AGE_SECONDS = 3600


def offered_load(rows):
    """Who was offering how much; RTT measured under another load is not comparable."""
    def direction(row):
        value = (row.get('direction') or '').lower()
        return {'uplink': 'ul', 'downlink': 'dl'}.get(value, value)

    return sorted([r['ueId'], r['serviceId'], r.get('offeredBps') or 0,
                   direction(r)] for r in rows)


def path_identity(row, ue_id, service_id, config_revision, load):
    return dict(ueId=ue_id, serviceId=service_id, configRevision=config_revision, load=load,
                **{k: row.get(k) for k in ('gnbId', 'upfId', 'applicationSite', 'position', 'offeredBps')})


def comparable_p95(history, identity, now, windows):
    """Worst P95 of the newest `windows` probe windows of the latest round on this exact path and load.

    history is newest-first (round_id, observed_epoch, sample); None means unverified.
    """
    run, found = None, {}
    for round_id, observed, sample in history:
        if sample.get('pathIdentity') != identity or (run and round_id != run):
            continue
        if observed is None or not 0 <= now - observed <= RTT_EVIDENCE_MAX_AGE_SECONDS:
            continue
        run = round_id
        probe = sample.get('applicationProbe') or {}
        value = (probe.get('rttMs') or {}).get('p95')
        if (type(probe.get('received')) is int and probe['received'] >= 20
                and type(probe.get('windowEnd')) in (int, float)
                and type(value) in (int, float) and 0 <= value < float('inf')):
            found[probe.get('windowEnd')] = value
            if len(found) == windows:
                return max(found.values())
    return None
