"""Measurement obligations derived from the immutable selected profiles.

These records describe evidence, not authorization or replacement thresholds.
Unknown measurement definitions remain visible and cannot match another probe.
"""
from copy import deepcopy
from backend.onprem.intents.domain.city_demand import OBSERVE_CONTINUITY


MEASUREMENT_DEFINITIONS = {
    "cityverse.continuity-observation/v1": {"source": "native-population+session+application",
        "meaning": "current registration, PDU, UE IP and application connection observations only; no preservation or HA assessment"},
    "app-rate-v1": {"source": "native-iperf3", "metrics": ["app_offered_bps", "app_received_bps"],
        "unit": "bps", "statistics": ["mean"], "directions": ["UL", "DL"],
        "meaning": "application bytes per measured interval; sender and receiver retained separately"},
    "udp-application-echo-roundtrip-v1": {"source": "native-udp-application-echo",
        "metrics": ["app_rtt_ms", "app_probe_loss_ratio"], "protocol": "udp",
        "directions": ["round-trip"], "meaning": "same application endpoint UDP request/echo; sequence cohort and receive deadline",
        "latencyStatistics": ["mean", "min", "p50", "p95", "p99", "max"],
        "lossStatistic": "ratio", "lossUnit": "ratio", "latencyUnit": "ms"},
    "udp-application-echo-forward-closed-cohort-v1": {"source": "native-udp-application-echo",
        "metrics": ["app_probe_forward_loss_ratio"], "protocol": "udp", "unit": "ratio",
        "statistics": ["ratio"], "directions": ["UL"],
        "meaning": "request sequence cohort received at the application before explicit receiver close; echo reply loss is separate"},
    "cityverse.strict-continuity/v1": {"source": "native-population+session+application+closed-probe-cohort",
        "meaning": "unchanged registration protocol incarnation/revision, PDU identity, UE IP and application connection; protected window closed packet cohorts and outage uncertainty bounds",
        "outageDefinitionRef": "closed-forward-probe-consecutive-loss-span-bounds/v1",
        "units": {"outage": "ms", "packetLoss": "ratio"}},
}


def required_measurements(demand, *, target_evaluations=(), continuity=None):
    """Keep all target obligations, including unsupported or unavailable ones."""
    rows = []
    targets = (demand.get("resolvedQualityProfile") or {}).get("targets", ())
    outcomes = {row["target"].get("targetId"): row for row in target_evaluations}
    for target in targets:
        outcome = outcomes.get(target.get("targetId"), {})
        definition = MEASUREMENT_DEFINITIONS.get(target.get("measurementDefinitionRef"))
        rows.append({"kind": "quality-target", "targetId": target.get("targetId"),
            "measurementDefinitionRef": target.get("measurementDefinitionRef"),
            "definition": deepcopy(definition), "required": deepcopy(target),
            "status": outcome.get("status", "not_evaluated"),
            "reasonCodes": deepcopy(outcome.get("reasonCodes", ["measurement_unavailable"])),
            "evidenceRefs": sorted({ref for metric in outcome.get("metrics", ())
                for ref in metric.get("evidenceRefs", ())})})
    profile = demand.get("resolvedContinuityProfile")
    if profile:
        assurance = continuity or {}
        observation_only = (demand.get('continuityRequirement') == OBSERVE_CONTINUITY
                            and profile.get('mode') == 'observe-only')
        rows.append({"kind": "continuity-observation" if observation_only else "strict-continuity",
            "measurementDefinitionRef": profile.get("measurementDefinitionRef"),
            "definition": deepcopy(MEASUREMENT_DEFINITIONS.get(profile.get('measurementDefinitionRef'))),
            "required": deepcopy(profile), "status": 'not_evaluated' if observation_only else assurance.get("status", "not_evaluated"),
            "reasonCodes": (['continuity_observation_only_no_preservation_assessment'] if observation_only
                else deepcopy(assurance.get("reasonCodes", ["continuity_window_unavailable"]))),
            "evidenceRefs": deepcopy(assurance.get("evidenceRefs", [])),
            **({'preservationAssessed':False} if observation_only else {})})
    return rows


def compare_service_measurements(previous, current):
    """Compare like-for-like service results; never subtract unrelated percentiles."""
    if not previous:
        return []
    previous_demands = {row['demandId']: row for row in previous.get('cityIntent', {}).get('serviceDemands', ())}
    current_demands = {row['demandId']: row for row in current.get('cityIntent', {}).get('serviceDemands', ())}
    before = {row['demandId']: row for row in previous.get('observedCityState', {}).get('serviceEvaluations', ())}
    output = []
    for row in current.get('observedCityState', {}).get('serviceEvaluations', ()):
        prior = before.get(row['demandId'], {})
        old_targets = {item['target']['targetId']: item for item in prior.get('targetEvaluations', ())}
        for outcome in row['targetEvaluations']:
            target = outcome['target']
            old = old_targets.get(target['targetId'], {})
            a, b = old.get('metrics', ()), outcome['metrics']
            comparable = (previous_demands.get(row['demandId']) == current_demands.get(row['demandId'])
                and old.get('target') == target and len(a) == len(b) == 1
                and all(metric.get('status') == 'valid' and metric.get('value') is not None for metric in (*a, *b)))
            if comparable:
                fields = ('flowId', 'sessionRef', 'incarnation', 'direction', 'statistic', 'unit',
                    'measurementDefinitionRef', 'protocol', 'coverage')
                comparable = all(a[0].get(field) == b[0].get(field) for field in fields)
                try:
                    from datetime import datetime
                    window = lambda metric: tuple(datetime.fromisoformat(metric[key].replace('Z', '+00:00'))
                        for key in ('windowStart', 'windowEnd'))
                    first, second = window(a[0]), window(b[0])
                    comparable = comparable and first[1]-first[0] == second[1]-second[0] and second[0] >= first[1]
                except (KeyError, TypeError, ValueError):
                    comparable = False
            output.append(dict(demandId=row['demandId'], targetId=target['targetId'],
                status='comparable' if comparable else 'not_comparable',
                reasonCodes=[] if comparable else ['measurement_definition_cohort_or_window_changed'],
                beforeMetricIds=[metric['metricId'] for metric in a],
                afterMetricIds=[metric['metricId'] for metric in b],
                delta=b[0]['value']-a[0]['value'] if comparable else None))
    return output
