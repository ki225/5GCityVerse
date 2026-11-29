"""Evaluate managed round progress and completion against measured objectives."""
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
import math

from backend.onprem.domain.intents.quality_targets import (
    is_loss_target, is_rate_target, is_rtt_target, probe_binding, probe_verdict, target_objective)

_OBJECTIVE_FIELDS = ('metric', 'target', 'unit', 'statistic', 'scope', 'window_seconds', 'provenance', 'direction')
_EFFECT_FLAGS = ('service_effect_verified', 'objectives_met', 'evaluation_protocol_verified',
                      'protected_services_met', 'same_membership', 'fresh_window')


def _finite(*values):
    return all(type(n) in (float, int) and math.isfinite(n) for n in values)


def _same_objective(objective, target, demand_id):
    """Fields must equal the target's own Objective; an unbound (legacy) objective is accepted unbound."""
    expected = target_objective(target, demand_id=demand_id, supi='-')
    bound = objective.get('demand_id') is not None
    return (all(objective[k] == getattr(expected, k) for k in _OBJECTIVE_FIELDS)
            and (not bound or (objective['demand_id'] == demand_id and len(objective.get('supis', ())) == 1))
            and (bound or not objective.get('supis')))


def _rate_met(sample, target, objective, verdict, session, demand, running_job, scope, binding, proof, cutoff, now):
    interval = sample['received']
    start, end, rate = (interval[k] for k in ('source_start', 'source_end', 'bits_per_second'))
    return (
        scope['scenario_run_id'] == binding['scenarioRunId'] == proof['scenarioRunId'] == sample['roundId']
        and sample['requestId'] == scope['traffic_request_id']
        and sample['generation'] == scope['generation']
        and sample['sessionKey'] == session
        and sample['ueId'] == demand['ueId']
        and sample['demandId'] == demand['demandId']
        and sample['serviceId'] == demand['serviceId']
        and sample['nativeJobId'] == running_job
        and sample['direction'] == 'ul'
        and bool(sample['nativeJobId'])
        and verdict['metric'] == objective['metric'] == 'ul_throughput'
        and verdict['status'] == 'passed'
        and set(verdict['targets']) == {session}
        and not verdict['failed']
        and not verdict['missing']
        and objective['scope'] == 'per_session'
        and sample['windowMs'] == target['windowMs'] == objective['window_seconds'] * 1000
        and _finite(start, end, rate)
        and cutoff <= start < end <= now.timestamp()
        and now.timestamp() - end <= EVIDENCE_MAX_AGE_SECONDS
        and (end - start) * 1000 >= target['windowMs']
        and rate >= objective['target'] == target['threshold']
    )


def verified_objectives_met(binding, decision, proof, now, *, history=()):
    """Independently check every bound objective of the managed run against its own measurement.

    Rate targets use the receiver sample; RTT/loss targets (measured after execution,
    never predicted) use the echo probe sample of the same demand and session. Every
    UE objective must be met; a missing measurement is not met. Success is per UE
    objective: a failed or never-executed action of a partial plan does not veto it
    (an unknown native effect still does).
    """
    if not binding or binding.get('state') != 'bound':
        return False
    try:
        intent = binding['nativeIntent']
        scope = intent['managed_run']
        from backend.onprem.domain.scenarios.managed_handoff import effective_cohort, current_jobs
        cohort = effective_cohort(binding, history)
        demands = decision['executionContext']['canonicalIntent']['serviceDemands']
        started = {row['demandId']: row for row in decision['executionContext']['nativeInput'][
            'spatial_context']['startupReceipt']['demands']}
        jobs = current_jobs(started.values(), decision.get('managedHandoffBindings', ()))
        verification = decision['verification']
        effect = verification['effect']
        receipts = verification['nativeReceipts']
        objectives = list(intent['objectives'])
        verdicts = list(effect['objectives'])
        rate_list = list(proof['managedReceiverSamples'])
        rate_samples = {s['demandId']: s for s in rate_list}
        probe_samples = {s['demandId']: s for s in proof.get('managedProbeSamples', ())}
        cutoff = iso_datetime(verification['observedAt']).timestamp()
        if (not demands or not objectives or len(verdicts) != len(objectives)
                or len(rate_samples) != len(rate_list) or set(rate_samples) != {d['demandId'] for d in demands}
                or len(cohort) != len(demands) or len(set(cohort)) != len(cohort)
                or set(effect['session_keys']) != set(cohort)):
            return False
        used = set()
        for demand in demands:
            sample = rate_samples[demand['demandId']]
            session = sample['sessionKey']
            running_job = jobs[demand['demandId']]
            if (session not in cohort or sample['nativeJobId'] != running_job or sample['ueId'] != demand['ueId']
                    or sample['roundId'] != scope['scenario_run_id'] or sample['requestId'] != scope['traffic_request_id']
                    or sample['generation'] != scope['generation'] or sample['serviceId'] != demand['serviceId']):
                return False
            for target in demand['resolvedQualityProfile']['targets']:
                found = [i for i, o in enumerate(objectives) if i not in used
                         and _same_objective(o, target, demand['demandId'])]
                if len(found) != 1:
                    return False
                index = found[0]
                used.add(index)
                if is_rate_target(target):
                    if not _rate_met(sample, target, objectives[index], verdicts[index], session, demand,
                                     running_job, scope, binding, proof, cutoff, now):
                        return False
                elif is_rtt_target(target) or is_loss_target(target):
                    probe = probe_samples.get(demand['demandId'])
                    # probeBinding is echoed by the manager from the probe request; recompute it from
                    # this run's own scope instead of trusting any stamped round fields.
                    expected = dict(demandId=demand['demandId'], sessionKey=session, nativeJobId=running_job,
                                    probeBinding=probe_binding(scope['scenario_run_id'],
                                                               scope['traffic_request_id'], scope['generation']))
                    if (probe is None or verdicts[index]['status'] != 'passed' or session not in verdicts[index]['targets']
                            or probe_verdict(target, probe, expected, cutoff=cutoff, now=now.timestamp()) != 'passed'):
                        return False
                else:
                    return False
        if used != set(range(len(objectives))):
            return False
        states = {key: row['state'] for key, row in decision['operations'].items()}
        applied = {key for key, state in states.items() if state == 'succeeded'}
        if not applied or not set(states.values()) <= {'succeeded', 'failed', 'not-executed'}:
            return False
        from backend.onprem.domain.scenarios.managed_plan import prepared_operation
        return (
            scope['scenario_run_id'] == binding['scenarioRunId'] == proof['scenarioRunId']
            and proof['managedIntentBindingDigest'] == binding['bindingDigest']
            and prepared_operation(decision)
            and decision['decision']['kind'] == 'adjust'
            and bool(receipts)
            # A multi-session action verifies one receipt per session (key op|session).
            # A partially applied plan is judged per UE objective (checked above): only its
            # applied actions carry receipts; failed/not-executed actions do not veto.
            and {key.split('|')[0] for key in receipts} == applied
            and all(row['state'] == 'effect_verified' and row['request']['operation_id'] == key.split('|')[0]
                    and (key == row['request']['operation_id']
                         or list(row['request']['session_keys']) == [key.split('|', 1)[1]])
                    for key, row in receipts.items())
            and verification['operationApplied'] is True
            and verification['passed'] is True and verification['observedFulfilment'] == 'met'
            and effect['source'] == 'current-native-receiver'
            and effect['owner_id'] == intent['intent_id']
            and effect['operation_id'] == decision['decision']['formalOperationId']
            and all(effect.get(k) is True for k in _EFFECT_FLAGS)
        )
    except (KeyError, TypeError, ValueError, OverflowError, IndexError):
        return False

from copy import deepcopy

from backend.onprem.domain.intents.quality_targets import (
    PROBE_OBJECTIVE_METRICS as PROBE_METRICS,
    target_for_objective,
)


def has_probe_objectives(intent):
    return any(o.metric in PROBE_METRICS for o in intent.objectives)


def apply_probe_effect(effect, intent, demands, samples, expected, *, cutoff, now):
    """Return (effect, probe_only_failure).

    samples: demandId -> aggregated probe sample; expected: demandId -> identity dict of this round.
    probe_only_failure: protocol verified, same membership, fresh window, rate series and protection
    fine, only probe targets unmet.
    """
    effect = deepcopy(effect)
    verdicts = list(effect.get('objectives', ()))
    if len(verdicts) != len(intent.objectives):
        return dict(effect, objectives_met=False, service_effect_verified=False), False
    targets = {d['demandId']: (d.get('resolvedQualityProfile') or {}).get('targets', []) for d in demands}
    probe_ok = True
    for index, objective in enumerate(intent.objectives):
        if objective.metric not in PROBE_METRICS:
            continue
        target = target_for_objective(objective, targets.get(objective.demand_id, []))
        want = expected.get(objective.demand_id)
        sample = samples.get(objective.demand_id)
        status = ('unknown' if target is None or want is None or sample is None
                  else probe_verdict(target, sample, want, cutoff=cutoff, now=now))
        session = want['sessionKey'] if want else None
        verdicts[index] = dict(metric=objective.metric, status=status, targets=[session] if session else [],
                               missing=[session] if status == 'unknown' and session else [],
                               failed=[session] if status == 'failed' and session else [])
        probe_ok = probe_ok and status == 'passed'
    # The evaluator's series verdict over every window; a single closing frame is never enough.
    rate_ok = effect.get('rate_series_met') is True
    protocol = effect.get('evaluation_protocol_verified') is True
    protected = effect.get('protected_services_met') is True
    current = effect.get('same_membership') is True and effect.get('fresh_window') is True
    attained = bool(current and rate_ok and probe_ok)
    effect.update(objectives=verdicts, objectives_met=attained, met=attained,
                  service_effect_verified=bool(protocol and rate_ok and probe_ok and protected),
                  probe_objectives_met=probe_ok)
    return effect, bool(protocol and protected and current and rate_ok and not probe_ok)

from backend.onprem.core.time_codec import NO_SKEW_WINDOW, is_fresh

NO_PROGRESS_LIMIT = 2
_TOLERANCE = 0.05


_IDENTITY = ('roundId', 'requestId', 'generation', 'demandId', 'ueId', 'nativeJobId', 'direction', 'windowMs')


def _samples(samples):
    return {s['sessionKey']: s for s in samples or ()
            if isinstance(s, dict) and 'sessionKey' in s and isinstance(s.get('received'), dict)}


def fresh_receiver_samples(samples, *, now=None, not_before=None):
    # The post-action cut can follow the city snapshot. Use the event clock, and
    # require a whole receiver window after verification.
    result = []
    for row in samples or ():
        received = row.get('received') if isinstance(row, dict) else None
        if not isinstance(received, dict):
            continue
        start, end = received.get('source_start'), received.get('source_end')
        if (type(start) in (float, int) and type(end) in (float, int) and start < end
                and (now is None or is_fresh(end, now, NO_SKEW_WINDOW))
                and (not_before is None or not_before <= start)):
            result.append(row)
    return result


def _comparable(old, new, handoff=None):
    """Same producer generation and native job, and the after window is a later measurement."""
    import math
    if (not old.get('nativeJobId') or type(old.get('generation')) is not int
            or type(new.get('generation')) is not int):
        return False
    fields = _IDENTITY
    if handoff:
        if (old.get('nativeJobId') != handoff['oldNativeJobId'] or new.get('nativeJobId') != handoff['newNativeJobId']
                or old['sessionKey'] != handoff['oldSessionKey'] or new['sessionKey'] != handoff['newSessionKey']
                or any(old.get(key) != handoff[link] for key,link in (
                    ('roundId','scenarioRunId'), ('requestId','requestId'), ('generation','generation'),
                    ('demandId','demandId'), ('ueId','ueId')))):
            return False
        fields = tuple(f for f in _IDENTITY if f != 'nativeJobId')
    if any(old.get(k) != new.get(k) for k in fields):
        return False
    try:
        o, n = old['received'], new['received']
        values = (o['source_start'], o['source_end'], n['source_start'], n['source_end'],
                  o['bits_per_second'], n['bits_per_second'])
        return (all(type(v) in (int, float) and math.isfinite(v) for v in values)
                and o['source_start'] < o['source_end'] and n['source_start'] < n['source_end']
                and n['source_start'] >= o['source_start'] and n['source_end'] > o['source_end']
                and min(o['bits_per_second'], n['bits_per_second']) >= 0)
    except (KeyError, TypeError):
        return False


def _targets(objectives):
    from backend.onprem.domain.intents.contracts import Objective, session_supi
    parsed = [o if isinstance(o, Objective) else Objective(**{**o, 'supis': tuple(o.get('supis', ()))})
              for o in objectives]
    return [o for o in parsed if o.metric == 'ul_throughput' and o.direction == 'at_least'
            and o.scope == 'per_session'], session_supi


def assess_progress(previous_samples, current_samples, objectives, *, now=None, not_before=None, handoffs=()):
    """Per-UE before/after. Returns None when there is no comparable earlier measurement.

    A UE whose two samples differ in producer generation/job identity, or whose after
    window is not a later measurement, is listed 'incomparable' and counts neither as
    improved nor as worse.
    """
    before, after = _samples(previous_samples), _samples(current_samples)
    aliases = {link['newSessionKey']:link for link in handoffs}
    for link in handoffs:
        if link['oldSessionKey'] in before:
            before[link['newSessionKey']] = before.pop(link['oldSessionKey'])
    common = sorted(set(before) & set(after))
    fresh = _samples(fresh_receiver_samples(current_samples, now=now, not_before=not_before))
    comparable = {key for key in common if key in fresh and _comparable(before[key], after[key], aliases.get(key))}
    if not comparable:
        return None
    parsed, supi_of = _targets(objectives)
    rows, regressions = [], []
    for key in common:
        if key not in comparable:
            rows.append(dict(session_key=key, status='incomparable', reason='sample_identity_or_window_mismatch'))
            continue
        targets = [o.target for o in parsed if o.applies_to(supi_of(key))]
        target = max(targets, default=None)
        old, new = before[key]['received']['bits_per_second'], after[key]['received']['bits_per_second']
        tolerance = max(1, old * _TOLERANCE)
        status = 'improved' if new - old > tolerance else 'worse' if old - new > tolerance else 'unchanged'
        met_before = target is not None and old >= target
        met_after = target is not None and new >= target
        rows.append(dict(session_key=key, target_bps=target, before_bps=old, after_bps=new,
                         delta_bps=new - old, status=status, met_before=met_before, met_after=met_after))
        if status == 'worse' and met_before and not met_after:
            regressions.append(key)
    incomplete = [r['session_key'] for r in rows if r['status'] == 'incomparable']
    return dict(perUe=rows, improved=any(r['status'] == 'improved' for r in rows),
                progressIncomplete=bool(incomplete), incompleteSessions=incomplete,
                revertRequired=bool(regressions), revertReasons=[
                    'previously_met_target_lost:' + key for key in regressions])


def assess_probe_progress(progress, decision, objectives, *, cutoff, now):
    """Add comparable, identity-bound RTT and loss measurements to the receiver assessment."""
    from backend.onprem.domain.intents.contracts import Objective
    from backend.onprem.domain.intents.quality_targets import probe_binding, probe_verdict, target_for_objective

    baseline = decision.get('input') or {}
    if 'managedProbeSamples' not in baseline:
        return  # Older receipts only recorded receiver evidence at decision time.
    demands = (decision.get('executionContext') or {}).get('canonicalIntent', {}).get('serviceDemands', ())
    targets = {d['demandId']: d['resolvedQualityProfile']['targets'] for d in demands}
    rates = _samples(baseline.get('managedReceiverSamples'))
    def index(proof):
        return {(p['demandId'], p['sessionKey']): p for p in proof.get('managedProbeSamples', ())}

    old, new = index(baseline), index(decision['postActionObservation'])
    parsed = [Objective(**obj) if isinstance(obj, dict) else obj for obj in objectives]
    for row in progress['perUe']:
        session = row['session_key']
        link = next((r for r in decision.get('managedHandoffBindings', ()) if r['newSessionKey'] == session), None)
        old_session = link['oldSessionKey'] if link else session
        rate = rates.get(old_session)
        if rate is None or row['status'] == 'incomparable':
            continue
        demand = rate['demandId']
        expected = dict(demandId=demand, sessionKey=old_session, nativeJobId=rate['nativeJobId'],
                        probeBinding=probe_binding(rate['roundId'], rate['requestId'], rate['generation']))
        for objective in parsed:
            if objective.metric not in ('rtt', 'loss') or objective.demand_id != demand:
                continue
            target = target_for_objective(objective, targets.get(demand, ()))
            before, after = old.get((demand, old_session), {}), new.get((demand, session), {})
            first = probe_verdict(target or {}, before, expected, cutoff=0, now=baseline.get('probeCapturedAt'))
            new_expected = dict(expected, sessionKey=session, nativeJobId=link['newNativeJobId']) if link else expected
            second = probe_verdict(target or {}, after, new_expected, cutoff=cutoff, now=now)
            if ('unknown' in (first, second)
                    or before['windowEnd'] > after['windowStart']):
                progress['progressIncomplete'] = True
                if session not in progress['incompleteSessions']:
                    progress['incompleteSessions'].append(session)
                continue
            def measurement(sample):
                return sample['rttMs']['p95'] if objective.metric == 'rtt' else sample['lossRatio']
            earlier, later = measurement(before), measurement(after)
            row.setdefault('probes', {})[objective.metric] = dict(before=earlier, after=later, verdict=second)
            if first == 'passed' and second == 'failed':
                row['status'] = 'worse'
                progress['revertRequired'] = True
                reason = 'previously_met_target_lost:' + session
                if reason not in progress['revertReasons']:
                    progress['revertReasons'].append(reason)
            elif first == 'failed' and (second == 'passed' or later < earlier * (1 - _TOLERANCE)):
                if row['status'] == 'unchanged':
                    row['status'] = 'improved'
    progress['improved'] = any(row['status'] == 'improved' for row in progress['perUe'])


def next_no_progress_count(previous_count, progress):
    """Consecutive rounds without any UE improving; unknown comparisons do not count.

    A round in which any UE could not be compared is missing data, not a stall: it neither
    adds to nor resets the count.
    """
    if progress is None or progress.get('progressIncomplete'):
        return previous_count
    return 0 if progress['improved'] else previous_count + 1
