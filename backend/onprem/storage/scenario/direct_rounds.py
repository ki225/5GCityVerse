"""Persist direct execution in the submission queue and the round business journal."""
from datetime import datetime, timezone
import json
import math
import sqlite3
import time
from uuid import uuid4
from backend.onprem.storage.scenario.events import emit, demand_events, decision_events, service_event

from backend.onprem.domain.intents.quality_targets import (
    LOSS_METRIC, RATE_METRIC, RTT_METRIC, offered_load, path_identity)
from backend.onprem.domain.scenarios.assurance import WINDOWS
from backend.onprem.domain.scenarios.demand import idle_snapshot
from backend.onprem.domain.scenarios.management_report import (
    freeze_final, initial_placement, new_report, project, record_baseline)
from backend.onprem.domain.evidence.measurements import receiving_at
from backend.onprem.core.time_codec import COMMISSION_WINDOW, seconds
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.domain.scenarios.decision_policy import DEFAULT_DECISION_POLICY
from backend.onprem.domain.scenarios.decision_projection import public_receipt
from backend.onprem.storage.scenario import round_events


def now():
    return datetime.now(timezone.utc).isoformat()


# Size limits of the evidence a decision carries in the API.
LIST_LIMIT = 40            # candidates, excluded candidates, core upfs, core sites
USAGE_LIMIT = 50           # per-demand upfUsage / steer applications entries
TEXT_LIMIT = 300           # one reason / error string
NEGOTIATION_BYTES = 64 * 1024   # the same ceiling RoundView.compact uses for the negotiation snapshot
DETAIL_DECISIONS = 5       # only the newest decisions of a round carry the full detail in the round view


def _cut(value):
    return value[:TEXT_LIMIT] if isinstance(value, str) else value


def _capped(rows, limit=LIST_LIMIT):
    """(first `limit` rows, {total, truncated}); None rows (the event never had the field) stay None."""
    if not isinstance(rows, list):
        return None, None
    return rows[:limit], dict(total=len(rows), truncated=len(rows) > limit)


def _capped_map(rows, limit=LIST_LIMIT):
    """Like _capped for a dict: the first `limit` keys."""
    if not isinstance(rows, dict):
        return None, None
    return dict(list(rows.items())[:limit]), dict(total=len(rows), truncated=len(rows) > limit)


AGENT_LIMIT = 10           # agents kept per negotiation map in the summary
APPLICATIONS_LIGHT = 10    # steer.applications entries in the light view
SHORT_TEXT = 60
LIGHT_BYTES = 16 * 1024    # one decision's evidence in the polled round view
LIGHT_DROP_ORDER = ('coreObservations', 'upfUsage', 'excludedCandidates')
# Light candidates keep these top-level keys (params and cost text are left out) ...
LIGHT_CANDIDATE_KEYS = ('id', 'kind', 'ueId')
# ... and these scalars of `expected` (action_candidates.py:240-244 deploy_upf, :286-290 steer_session, :315-318 drain_upf) ...
LIGHT_EXPECTED_KEYS = ('slot', 'site', 'tier', 'upfNow', 'upf', 'toSlot', 'modelRttMsNow', 'modelRttMs', 'modelRttMsWithApp',
                       'applicationsMoveTo', 'applicationSiteNow', 'targetSessions', 'leavesDrainingSlot',
                       'requestsCpuMillicores', 'siteBudgetUtilization', 'sessions', 'decisionsSinceDeploy', 'idleSessions',
                       'releasedCpuMillicores', 'restrict', 'sessionAmbrKbps', 'previousAmbrKbps', 'gnbId',
                       'utilizationNow', 'utilizationIfRestricted', 'restrictedUeAlsoUnmet', 'bottleneck',
                       'bottleneckNow', 'bottleneckIfMoved', 'purpose', 'utilizationAfterLeaving', 'utilizationIfMoved',
                       'ueLoadMbps', 'overloadedUpf', 'slotCapacityMbps', 'utilizationIfDrained')
# ... and the length of these lists, under the given name.
LIGHT_EXPECTED_COUNTS = dict(beneficiaries='beneficiaryCount', moveBack='moveBackCount', idleUes='idleUeCount', protects='protectCount',
                           sharingUes='sharingUeCount')


def _short(value, limit=SHORT_TEXT):
    return value[:limit] if isinstance(value, str) else value


def light_candidate(row):
    """Identification and summary of one candidate (whitelist above); every value a short scalar."""
    if not isinstance(row, dict):
        return None
    result = {k: _short(row[k]) for k in LIGHT_CANDIDATE_KEYS if k in row and not isinstance(row[k], (dict, list))}
    expected = row.get('expected')
    if isinstance(expected, dict):
        summary = {k: _short(expected[k]) for k in LIGHT_EXPECTED_KEYS
                   if k in expected and not isinstance(expected[k], (dict, list))}
        summary.update({name: len(expected[k]) for k, name in LIGHT_EXPECTED_COUNTS.items() if isinstance(expected.get(k), list)})
        result['expected'] = summary
    elif isinstance(expected, str):
        result['expected'] = _short(expected)
    risk = row.get('controlPlaneRisk')
    if isinstance(risk, dict):  # a control-plane risk signal (nf, verdict): short scalars only
        result['controlPlaneRisk'] = {k: _short(risk[k]) for k in ('nf', 'verdict') if isinstance(risk.get(k), str)}
    return result


def _agent_lists(mapping, convert, limit):
    if not isinstance(mapping, dict):
        return None
    return {str(a)[:SHORT_TEXT]: [convert(x) for x in rows[:limit]]
            for a, rows in list(mapping.items())[:AGENT_LIMIT] if isinstance(rows, list)}


def _negotiation_summary(record):
    """Summary built without serialising the record: no messages, every collection capped."""
    arbitration = record.get('arbitration')
    if isinstance(arbitration, dict):
        arbitration = dict(candidateId=_short(arbitration.get('candidateId')), reason=_cut(arbitration.get('reason')))
    totals = record.get('totals')
    if isinstance(totals, dict):
        totals = {str(k)[:SHORT_TEXT]: v for k, v in list(totals.items())[:20] if not isinstance(v, (dict, list))}
    return dict(protocol=_short(record.get('protocol')),
                candidatesByAgent=_agent_lists(record.get('candidatesByAgent'), _short, LIST_LIMIT),
                arbitration=arbitration, totals=totals, messageCount=len(record.get('messages') or []),
                proposals=_agent_lists(record.get('proposals'),
                                       lambda p: _short(p.get('candidateId') if isinstance(p, dict) else p), 10))


def _negotiation(record, light=False):
    """Project bounded negotiation receipts."""
    if not isinstance(record, dict):
        return None, None
    if light:
        summary = _negotiation_summary(record)
        omitted = summary['messageCount'] > 0
        return dict(summary, truncated=omitted), dict(truncated=omitted, messages=summary['messageCount'])
    size = len(json.dumps(record, ensure_ascii=False, default=str).encode())
    if size <= NEGOTIATION_BYTES:
        return record, dict(bytes=size, truncated=False)
    summary = _negotiation_summary(record)
    return dict(summary, truncated=True), dict(bytes=size, truncated=True)


def _size(value):
    return len(json.dumps(value, ensure_ascii=False, default=str).encode())


def _fit(detail):
    """Make `detail` (light view) serialise to at most LIGHT_BYTES whatever the input; what is dropped is recorded."""
    limits = detail['projectionLimits']
    dropped = []

    def fits():
        return _size(detail) <= LIGHT_BYTES

    for key in LIGHT_DROP_ORDER:
        if fits():
            break
        if detail[key] is not None:
            detail[key] = None
            dropped.append(key)
    while not fits() and detail['candidates']:
        detail['candidates'] = detail['candidates'][:len(detail['candidates']) // 2]
        limits['candidates'] = dict(limits.get('candidates') or {}, kept=len(detail['candidates']), truncated=True)
    for key in ('negotiation', 'rejectedCandidate', 'steer', 'validationError', 'negotiationOutcome'):
        if fits():
            break
        if key == 'steer' and detail['steer'] and detail['steer'].get('applications'):
            detail['steer'] = dict(detail['steer'], applications=None)
            dropped.append('steer.applications')
            continue
        if detail[key] is not None:
            detail[key] = None
            dropped.append(key)
    if dropped:
        limits['dropped'] = dropped
    return detail


def decision_detail(d, light=False):
    """Evidence fields of one stored decision for the API. Every key is always present; null = the event never had that
    data (an older round, another policy, or a phase not reached). `projectionLimits` says what was cut.

    light=True is the polled round view: negotiation without messages, candidates and rejectedCandidate reduced to the
    LIGHT_* whitelists, steer.applications and the agent maps capped, and the result guaranteed to serialise to at most
    LIGHT_BYTES (dropping coreObservations, upfUsage, excludedCandidates, then halving candidates, then negotiation,
    rejectedCandidate, steer.applications, steer; listed in projectionLimits.dropped)."""
    limits = {}
    candidates, limits['candidates'] = _capped(d.get('candidates'))
    if light and candidates is not None:
        candidates = [light_candidate(row) for row in candidates]
    excluded, limits['excludedCandidates'] = _capped(d.get('excludedCandidates'))
    if excluded is not None:
        excluded = [dict(row, reason=_cut(row.get('reason'))) if isinstance(row, dict) else row for row in excluded]
    negotiation, limits['negotiation'] = _negotiation(d.get('negotiation'), light)
    core = d.get('coreObservations')
    if isinstance(core, dict):
        core = dict(core)
        if isinstance(core.get('upfs'), list):
            core['upfs'], limits['coreUpfs'] = _capped(core['upfs'])
        if isinstance(core.get('sites'), dict):
            core['sites'], limits['coreSites'] = _capped_map(core['sites'])
        if light:
            core = public_receipt(core)
    usage = d.get('upfUsage')
    if isinstance(usage, dict):
        limits['upfUsage'] = dict(total=len(usage), truncated=len(usage) > USAGE_LIMIT)
        usage = dict(list(usage.items())[:USAGE_LIMIT])
    else:
        usage = None
    result = d.get('readback') if isinstance(d.get('readback'), dict) else {}
    steer = None
    if d.get('action') == 'steer_session' and isinstance(result.get('upf'), dict):
        applications = result.get('applications')
        keep = APPLICATIONS_LIGHT if light else USAGE_LIMIT
        if isinstance(applications, dict):
            limits['steerApplications'] = dict(total=len(applications), truncated=len(applications) > keep)
            applications = dict(list(applications.items())[:keep])
        steer = dict(upf=result['upf'], applicationSiteChange=result.get('applicationSiteChange'), applications=applications)
    rejected = d.get('rejectedCandidate')
    rejected = (light_candidate(rejected) if light else rejected) if isinstance(rejected, dict) else None
    detail = dict(candidates=candidates, excludedCandidates=excluded, negotiation=negotiation,
                  negotiationOutcome=_short(d.get('negotiationOutcome')) if light else d.get('negotiationOutcome'),
                  coreObservations=core, upfUsage=usage, steer=steer, rejectedCandidate=rejected,
                  validationError=_cut(d.get('validationError')))
    detail['projectionLimits'] = {k: v for k, v in limits.items() if v is not None}
    return _fit(detail) if light else public_receipt(detail)


def reject_retired_goals(body):
    """Local policy: stored consent for the removed direct QER trial never starts or converts to qosPolicy."""
    if 'sessionAmbrKbps' in (body.get('managementGoals') or {}):
        from backend.onprem.core.errors import ApplicationError
        raise ApplicationError(409, 'scenario.retired_management_goal',
                               'sessionAmbrKbps is retired; create a new experiment')


class DirectRounds:
    def __init__(self, schedule, sites=None, capture=None):
        self.capture = capture
        self.sites = sites or {}
        self.schedule = schedule
        self.database = schedule.database

    def enqueue(self, body):
        run = body['cityScenarioDefinition']['scenarioRunId']
        encoded = json.dumps(body)
        with self.database.connection() as db:
            previous = db.execute("SELECT queue_id,state FROM scenario_submissions WHERE round_id=? "
                                  "ORDER BY ordinal DESC LIMIT 1", (run,)).fetchone()
            if previous and previous[1] != 'cancelled':
                return previous[0]
            reject_retired_goals(body)
            queue = str(uuid4())
            db.execute('INSERT INTO scenario_submissions(queue_id,request_id,body,state,round_id,submitted_at) '
                       "VALUES(?,?,?,'queued',?,?)", (queue, body['requestId'], encoded, run, time.time()))
            db.execute('INSERT INTO scenario_start_work VALUES(?)', (queue,))
            emit(db, run, 'scenario', 'queued', operation=queue)
            return queue

    def cancel_queued(self, queue):
        from backend.onprem.core.errors import ApplicationError
        with self.database.connection() as db:
            row = db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue,)).fetchone()
            if not row:
                raise ApplicationError(404, 'SUBMISSION_NOT_FOUND', 'Scenario submission was not found')
            if row[4] == 'cancelled':
                return self.schedule._receipt(db, row)
            if row[4] != 'queued':
                raise ApplicationError(409, 'SUBMISSION_ALREADY_STARTED', 'End the active round')
            db.execute("UPDATE scenario_submissions SET state='cancelled' WHERE queue_id=?", (queue,))
            emit(db, row[5], 'scenario', 'cancelled', operation=queue)
            row = db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?', (queue,)).fetchone()
            return self.schedule._receipt(db, row)

    @staticmethod
    def network_json(value):
        rows = value['startupReceipt']['demands']
        current = time.time()
        return json.dumps(dict(stage=value['stage'], generation=value['generation'], observedAt=value['observedAt'],
            receivers=[[d['ueId'], closed] for d in rows if (closed := receiving_at(d, current)) is not None]))

    def network_status(self):
        with self.database.readonly_connection() as db:
            row = db.execute('SELECT network_json FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
            current = json.loads(row[0]) if row else {}
            now = time.time()
            current['traffic'] = sorted({ue for ue, closed in current.pop('receivers', ())
                                         if COMMISSION_WINDOW.contains_age(now - closed)})
            current['sessions'] = {ue: (pod, session) for ue, pod, session in
                                   db.execute('SELECT ue_id,pod_uid,session_id FROM city_session_bindings')}
            return current

    def current(self, run=None):
        with self.database.readonly_connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE (? IS NULL OR round_id=?) ORDER BY ordinal DESC LIMIT 1',
                             (run, run)).fetchone()
        return project(json.loads(row[0])) if row else None

    def display(self, run=None):
        with self.database.readonly_connection() as db:
            return project(self._display(db, run))

    def observation_snapshot(self, run):
        """Read the verdict inputs in one transaction without querying unrelated RTT history."""
        with self.database.readonly_connection() as db:
            value = self._display(db, run)
            targets = self._targets(db, value) if value and value.get('stage') != 'queued' else {}
            return project(value), targets

    def _display(self, db, run):
        row = db.execute('SELECT snapshot FROM rounds WHERE (? IS NULL OR round_id=?) ORDER BY ordinal DESC LIMIT 1',
                         (run, run)).fetchone()
        current = json.loads(row[0]) if row else None
        if current and (run or not round_released(current)):
            return current
        entry = db.execute("SELECT queue_id,body,submitted_at FROM scenario_submissions WHERE state='queued' "
                           "AND (? IS NULL OR round_id=?) ORDER BY ordinal LIMIT 1", (run, run)).fetchone()
        if not entry:
            return current
        body = json.loads(entry[1])
        rows = [dict(demandId=d['demandId'], ueId=d['ueId'], serviceId=d['serviceId'], state='queued')
                for d in body['cityScenarioDefinition']['demands']]
        return self.snapshot(body, entry[0], rows, stage='queued',
                             stamp=datetime.fromtimestamp(entry[2], timezone.utc).isoformat())

    @staticmethod
    def snapshot(body, queue, rows, stage='starting', stamp=None):
        definition = body['cityScenarioDefinition']
        run = definition['scenarioRunId']
        stamp = stamp or now()
        value = dict(idle_snapshot(), schemaVersion='cityverse.city-scenario-runtime/v1', roundId=run,
                     requestId=body['requestId'], stage=stage, generation=1, sequence=1,
                     observedAt=stamp, directExecution=True, status=stage, queueId=queue,
                     decisionPolicy=body.get('decisionPolicy', 'ai' if 'managementGoals' in body else DEFAULT_DECISION_POLICY),
                     demandContext={d['demandId']: dict(body.get('demandContext', {}).get(d['demandId'], {}),
                                                        priority=d.get('priority', 'normal'), offeredBps=d.get('trafficBps'))
                                    for d in definition.get('demands', [])},
                     cityScenarioDefinitionDigest=body['cityScenarioDefinitionDigest'],
                     startupReceipt=dict(scenarioRunId=run, configRevision=definition['configRevision'],
                                         scenarioRevision=definition['scenarioRevision'], status=stage, demands=rows))
        count = len(definition['participants'])
        for field in ('intentContract', 'intentFeasibility', 'intentContext'):
            if field in body:
                value[field] = body[field]
        value['allocation'].update(baselineUes=count, total=count)
        if 'managementGoals' in body:
            value['managementReport'] = new_report(run, definition['scenarioRevision'], body.get('intentId'),
                                                   body['managementGoals'])
        return value

    def archived_intervals(self, run, after, through, limit, demands):
        if not demands:
            return []
        with self.database.readonly_connection() as db:
            rows = db.execute("SELECT sample FROM intent_traffic_window_archive WHERE round_id=? "
                              "AND sequence>? AND sequence<=? AND demand_id IN (SELECT value FROM json_each(?)) "
                              "ORDER BY sequence LIMIT ?", (run, after, through, json.dumps(demands), limit))
            return [json.loads(row[0]) for row in rows]

    def probe_history(self, limit=2000):
        """Newest-first (round_id, observed epoch, sample) of archived receiver windows."""
        with self.database.readonly_connection() as db:
            # Exclude unfinished rounds and policy trials from unshaped path estimates.
            rows = db.execute("""
                SELECT round_id, sample FROM intent_traffic_window_archive
                WHERE round_id IN (
                    SELECT round_id FROM rounds WHERE released = 1
                    AND json_extract(snapshot, '$.executionOutcome') = 'passed'
                    AND json_extract(snapshot, '$.managementReport.qosPolicy') IS NULL
                ) ORDER BY rowid DESC LIMIT ?
            """, (limit,)).fetchall()
        result = []
        for round_id, raw in rows:
            sample = json.loads(raw)
            result.append((round_id, seconds(sample.get('observedAt'), measurement=True), sample))
        return result

    def decision_inputs(self, run):
        """Read the submitted definition and quality profile, and latest application RTT measurement."""
        with self.database.readonly_connection() as db:
            row = db.execute("SELECT s.body FROM scenario_submissions s JOIN rounds r ON "
                             "s.queue_id=json_extract(r.snapshot,'$.queueId') WHERE r.round_id=?",
                             (run,)).fetchone()
            if not row:
                raise KeyError(run)
            body = json.loads(row[0])
            rtt = db.execute('SELECT observation FROM rtt_observations WHERE round_id=? ORDER BY rowid DESC LIMIT 1',
                             (run,)).fetchone()
        return body, json.loads(rtt[0]) if rtt else None

    def related_outcomes(self, run, *, limit=30):
        from backend.onprem.domain.scenarios.decision_results import idle_upf_retired
        if limit <= 0:
            return []

        def services(definition):
            return {d['serviceId'] for d in definition['demands']}

        def finite(value):
            return type(value) in (int, float) and math.isfinite(value)

        def reconnect(decision):
            """Local classification of a measured one-UE reconnect trial; None when any proof is missing."""
            try:
                choice, readback = decision['choice'], decision['readback']
                (ue, previous), = readback['previousUpfs'].items()
                moved, seen = set(readback['replacementJobs']), decision['comparisons']
                option, = [o for o in decision['nfDeployment']['options'][choice['deployment']]
                           if o['replicas'] == choice['replicas']]
                paths = option['projectedPaths']
                kinds = {path.get('capacityTrial') is True for path in paths.values()}
                if not all(path.get('capacityTrial') is True or finite(path.get('estimatedGainMs'))
                           for path in paths.values()):
                    return None
                proof = readback['upfReadiness']
                if not (decision.get('applied') is True and previous != choice['deployment'] == readback['deployment']
                        and proof['source'] == 'native-smf-upf/v1' and proof['targetId'] == choice['deployment']
                        and all(proof[k] is True for k in ('complete', 'registered', 'pfcp_associated',
                                                            'accepting', 'services_complete'))
                        and readback['readyReplicas'] == choice['replicas'] == 1
                        and len(kinds) == 1 and set(paths) <= moved <= set(seen)
                        and all(seen[k]['ue'] == ue and seen[k]['comparable'] is True for k in moved)):
                    return None
            except (KeyError, TypeError, ValueError, AttributeError):
                return None
            # Command execution time only; it is not the service interruption, which is not measured.
            seconds_taken = ((decision.get('phaseTimings') or {}).get('execution') or {}).get('seconds')
            return dict(trial='capacity_relief' if kinds.pop() else 'rtt_path',
                        executionSeconds=seconds_taken if finite(seconds_taken) and seconds_taken >= 0 else None)

        result = []
        with self.database.readonly_connection() as db:
            current = db.execute("SELECT r.ordinal,s.body FROM rounds r JOIN scenario_submissions s ON "
                                 "s.queue_id=json_extract(r.snapshot,'$.queueId') WHERE r.round_id=?",
                                 (run,)).fetchone()
            if not current:
                raise KeyError(run)
            city = db.execute("SELECT city_id FROM city_demand_runs WHERE run_id=?", (run,)).fetchone()
            if not city:
                return []
            definition = json.loads(current[1])['cityScenarioDefinition']
            wanted = services(definition)
            rounds = db.execute(
                "SELECT r.ordinal,s.body FROM (SELECT ordinal,snapshot FROM rounds WHERE ordinal<? AND released=1 "
                "ORDER BY ordinal DESC LIMIT 100) r JOIN scenario_submissions s ON "
                "s.queue_id=json_extract(r.snapshot,'$.queueId') "
                "JOIN city_demand_runs c ON c.run_id=s.round_id AND c.city_id=? "
                "WHERE json_extract(s.body,'$.cityScenarioDefinition.configRevision')=? ORDER BY r.ordinal DESC",
                (current[0], city[0], definition['configRevision'])).fetchall()
            for ordinal, body in rounds:
                if services(json.loads(body)['cityScenarioDefinition']) != wanted:
                    continue
                decisions = db.execute(
                    "SELECT d.value FROM rounds r, json_each(r.snapshot,'$.aiDecisions') d WHERE r.ordinal=? "
                    "AND json_extract(d.value,'$.measurementState')='measured' ORDER BY d.key DESC LIMIT ?",
                    (ordinal, limit - len(result))).fetchall()
                for row in decisions:
                    decision = json.loads(row[0])
                    scaling = decision.get('action') == 'scale_nf'
                    comparisons = decision.get('comparisons', {})
                    changes = {}
                    # Local choice: a scale counts as positive only if every target was comparably measured.
                    # Records without stored targets cannot prove that, so they earn no positive credit.
                    targets = (decision.get('targets') or {}) if scaling else {}
                    complete = bool(targets) and set(targets) == set(comparisons)
                    for demand, comparison in comparisons.items():
                        if not comparison.get('comparable', comparison.get('sameJob')):
                            complete = False
                            continue
                        # The writer (decision_results.measure) emits one metric per target, in target order.
                        expected = [(t['metric'], t.get('direction'), t['threshold'])
                                    for t in targets.get(demand) or ()]
                        complete = complete and bool(expected) and expected == [
                            (m['metric'], m.get('direction'), m.get('target')) for m in comparison['metrics']]
                        for index, m in enumerate(comparison['metrics']):
                            if not (m['metric'] in (RATE_METRIC, RTT_METRIC, LOSS_METRIC)
                                    and all(finite(m.get(k)) for k in ('before', 'after', 'deltaDeficit'))):
                                complete = False
                            elif scaling:
                                # One key per demand and target: opposite signs must never cancel out.
                                changes[f"{demand}:{index}:{m['metric']}"] = m['deltaDeficit']
                            else:
                                changes[m['metric']] = changes.get(m['metric'], 0) + m['deltaDeficit']
                    item = dict(action=decision.get('action'), outcome=decision.get('outcome'),
                                fulfilment=decision.get('fulfilment'), improved=decision.get('improved'),
                                deficitChanges=changes)
                    if scaling:
                        impact = decision.get('impact') or {}
                        confirmed = (complete and item['outcome'] == 'improved'
                                     and impact.get('rollbackRequired') is False and not decision.get('rollback'))
                        # Older records credited QoS for retiring a slot that moved no UE; only cost can count.
                        idle = idle_upf_retired(decision)
                        reason = impact.get('reason')
                        before, after = impact.get('beforeCost'), impact.get('afterCost')
                        item['improved'] = confirmed and reason == 'qos_improved' and not idle
                        item['costReduced'] = bool(
                            confirmed and (reason == 'cost_reduced' or reason == 'qos_improved' and idle)
                            and finite(before) and finite(after) and after < before)
                        if complete and (trial := reconnect(decision)):
                            item['reconnect'] = trial
                    result.append(item)
                if len(result) >= limit:
                    break
        return result

    def pcc_history(self, run, evidence, *, tighter=False):
        """Counts of comparable past PCC cap trials of one phase; never a probability.

        Comparability and counting are local policy. A trial needs proof of the AF request
        (TS 29.514 §4.2.2, tighter: §4.2.3) on both PCF and UPF, still in place after measuring.
        Credit also needs its removal (§4.2.4) proven; missing fields are unknown, never success.
        """
        with self.database.readonly_connection() as db:
            # Local bounds: the 100 newest ordinals, submitted within 30 days. First row is this round.
            rows = db.execute(
                "WITH cur AS (SELECT r.ordinal,c.city_id,"
                "json_extract(s.body,'$.cityScenarioDefinition.configRevision') revision FROM rounds r "
                "JOIN scenario_submissions s ON s.queue_id=json_extract(r.snapshot,'$.queueId') "
                "JOIN city_demand_runs c ON c.run_id=r.round_id WHERE r.round_id=?) "
                "SELECT r.round_id,json_extract(r.snapshot,'$.managementReport.qosPolicy'),"
                "json_extract(r.snapshot,'$.startupReceipt.demands'),json_extract(r.snapshot,'$.executionOutcome'),"
                "json_array_length(r.snapshot,'$.aiDecisions'),json_extract(s.body,'$.qualityTargets') "
                "FROM cur CROSS JOIN rounds r ON r.ordinal BETWEEN cur.ordinal-100 AND cur.ordinal "
                "JOIN scenario_submissions s ON s.queue_id=json_extract(r.snapshot,'$.queueId') "
                "JOIN city_demand_runs c ON c.run_id=r.round_id AND c.city_id=cur.city_id "
                "WHERE json_extract(s.body,'$.cityScenarioDefinition.configRevision')=cur.revision "
                "AND (r.ordinal=cur.ordinal OR r.released=1 AND s.submitted_at>=?) ORDER BY r.ordinal DESC",
                (run, time.time() - 30 * 86400)).fetchall()

        def conditions(report, row, evidence, both=tighter):
            """Everything that must be equal between two trials; None when any of it is unknown."""
            requested = report['requested']
            roles = {requested['targetDemandId']: 'target', requested['protectedDemandId']: 'protected'}
            demands, targets = json.loads(row[2]), json.loads(row[5] or '{}')
            mix = [(roles.get(d['demandId'], 'other'), d.get('serviceId'), d.get('direction'), d.get('offeredBps'),
                    d.get('upfId'), d.get('actualGnbId'), d.get('applicationSite'))
                   for d in demands]
            thresholds = [sorted((tuple(t.get(k) for k in ('metric', 'direction', 'statistic', 'comparator',
                                                            'threshold', 'unit', 'windowMs'))
                                  for t in targets.get(key) or ()), key=repr) for key in roles]
            direction = next((d.get('direction') for d in demands if roles.get(d['demandId']) == 'target'), None)
            active = ('ul', 'dl') if direction == 'bidirectional' else (direction,)
            caps = [(requested.get(key) or {}).get(d)
                    for key in (('maxKbps', 'retryMaxKbps') if both else ('maxKbps',)) for d in active]
            signal = evidence.get('matchingUpfDrops')
            breached = sorted(((t['metric'], t.get('direction')) for t in (evidence.get('protected') or {})
                               .get('targets', ()) if t.get('status') == 'violated'), key=repr)
            # A recorded null means "no drop signal"; an absent key or a partial signal is unknown.
            if (not breached or not all(thresholds) or None in caps
                    or any(value in (None, '') for item in mix for value in item[1:])
                    or 'matchingUpfDrops' not in evidence
                    or signal is not None and (not signal.get('direction') or signal.get('egressLimiter') is None
                                               or signal['egressLimiter']
                                               and signal.get('ipv4EgressCeilingBps') is None)):
                return None
            return (sorted(mix, key=repr), thresholds, caps, requested.get('profile'), requested.get('allowGbr'),
                    signal and tuple(signal.get(k) for k in ('direction', 'egressLimiter', 'ipv4EgressCeilingBps')),
                    breached)

        def proven(receipt, status):
            """PCF, N4 and UPF readback, plus N1/N2 whenever the SMF needed them (TS 23.502 §4.3.3.2)."""
            return (receipt.get('status') == status and receipt.get('state') == 'applied'
                    and all(receipt.get(k) is True
                            for k in ('verified', 'pcfConfirmed', 'n4Accepted', 'upfVerified'))
                    and all(receipt.get(n + 'Required') is False
                            or receipt.get(n + 'Required') is True and receipt.get(n + 'Confirmed') is True
                            for n in ('n1', 'n2')))

        def judged(phase):
            """(background, protected) observations of one phase; None unless both were measured."""
            pair = [phase.get(key) or {} for key in ('observation', 'protectedObservation')]
            return pair if all(o.get('status') in ('met', 'violated') and not o.get('reason') and o.get('evidence')
                               for o in pair) else None

        def sustained(observation):
            # Local: only this phase's recorded window count proves "sustained"; older records have none.
            met = observation.get('consecutiveMet')
            return (observation['status'] == 'met' and type(met) is int and met >= WINDOWS
                    and not observation.get('consecutiveBreaches'))

        if not rows or rows[0][0] != run or not rows[0][1]:
            return dict(status='unavailable')
        wanted = conditions(json.loads(rows[0][1]), rows[0], evidence)
        if wanted is None:
            return dict(status='unavailable')
        counts = dict(status='observed', trials=0, measured=0, uncertain=0, protectedMet=0, protectedSustained=0,
                      protectedMetSingleWindow=0, backgroundMet=0, pathTrialExcluded=0)
        # Local: first-cap history only, and only when this round also holds the lower-rate grant.
        grant = None if tighter else conditions(json.loads(rows[0][1]), rows[0], evidence, True)
        if grant:
            counts['followUp'] = dict(measured=0, protectedSustained=0, backgroundMet=0)
        for row in rows[1:]:
            report = json.loads(row[1] or '{}')
            # Local: a direct stricter cap is neither a first-cap nor a retry trial; count it nowhere.
            if (report.get('selection') or {}).get('cap') == 'strict':
                continue
            # Local: only a passed round is history; failed, cancelled or unrecorded outcomes are not.
            if row[3] != 'passed' or report.get('status') != 'restored' or report.get('uncertain'):
                continue
            phase = (report.get('replan') or {}) if tighter else report
            applied = phase.get('applied') or {}
            readback = (phase.get('observation') or {}).get('readback') or {}
            past = (phase.get('selection') or {}).get('evidence')
            if not (past and applied.get('status') == 'applied'
                    and all(applied.get(k) is True for k in ('verified', 'pcfConfirmed', 'upfVerified'))
                    and readback.get('state') == 'applied' and readback.get('upfVerified') is True
                    and conditions(report, row, past) == wanted):
                continue
            if report.get('pathTrialReady') or row[4]:
                counts['pathTrialExcluded'] += 1
                continue
            counts['trials'] += 1
            pair = judged(phase)
            if not (proven(applied, 'applied') and proven(report.get('restored') or {}, 'revoked') and pair):
                counts['uncertain'] += 1
                continue
            counts['measured'] += 1
            counts['backgroundMet'] += pair[0]['status'] == 'met'
            if pair[1]['status'] == 'met':
                counts['protectedMet'] += 1
                counts['protectedSustained' if sustained(pair[1]) else 'protectedMetSingleWindow'] += 1
            # Local: the same trial's second decision and AF update (TS 29.514 §4.2.3), on the same lower
            # rates. Its evidence must be complete but, taken under the first cap, need not equal today's.
            later = report.get('replan') or {}
            choice = later.get('selection') or {}
            seen = grant and conditions(report, row, choice.get('evidence') or {}, True)
            after = judged(later)
            readback = (later.get('observation') or {}).get('readback') or {}
            rates = later.get('maxKbps')
            if (seen and seen[2] == grant[2] and (report.get('requested') or {}).get('controller') == 'agent'
                    and rates and rates == past.get('laterCapKbps') == choice['evidence'].get('authorizedCapKbps')
                    and choice.get('action') == 'apply' and later.get('status') == 'applied'
                    and proven(later.get('applied') or {}, 'applied') and after
                    and readback.get('state') == 'applied' and readback.get('upfVerified') is True):
                follow = counts['followUp']
                follow['measured'] += 1
                follow['protectedSustained'] += sustained(after[1])
                follow['backgroundMet'] += after[0]['status'] == 'met'
        return counts

    def checkpoint(self, run, key, phase, progress):
        self.emit(run, 'ai.checkpoint', f'協商階段已保存 · {phase}', source='ai',
                  params=dict(decisionId=key, phase=phase, **progress), dedupe=f'checkpoint:{key}:{phase}')

    def decision_record(self, run, key):
        with self.database.readonly_connection() as db:
            row = db.execute("SELECT d.value FROM rounds r, json_each(r.snapshot,'$.aiDecisions') d "
                             "WHERE r.round_id=? AND json_extract(d.value,'$.id')=? LIMIT 1", (run, key)).fetchone()
            if not row:
                return None
            decision = json.loads(row[0])
            markers = db.execute("SELECT at,params FROM round_events WHERE round_id=? AND kind='ai.checkpoint' "
                                 "AND dedupe IN (?,?,?,?) ORDER BY seq", (run, *(f'checkpoint:{key}:{phase}'
                                 for phase in ('brief', 'propose', 'review', 'revise'))))
            decision['checkpoints'] = [dict(json.loads(params), at=at) for at, params in markers]
            return decision

    def operation(self, key):
        from backend.onprem.domain.scenarios.decision_results import discussion
        from backend.onprem.domain.scenarios.decision_verification import verification
        with self.database.readonly_connection() as db:
            row = db.execute("SELECT r.round_id,d.value FROM rounds r, json_each(r.snapshot,'$.aiDecisions') d "
                             "WHERE json_extract(d.value,'$.id')=?", (key,)).fetchone()
        if not row:
            from backend.onprem.core.errors import IntentNotFound
            raise IntentNotFound('Decision operation not found')
        run, d = row[0], json.loads(row[1])
        return dict(operation_id=key, kind=d['action'], status=d['phase'], scenarioRunId=run,
                    applied=d['applied'], improved=d['improved'], error=public_receipt(d.get('error'), 'error'),
                    plan=dict(actions=[d['choice']] if d.get('choice') else []), readback=public_receipt(d.get('readback')),
                    evidence=decision_detail(d), verification=verification(d), reconciliation=d.get('reconciliation'),
                    targetOutcome=d.get('targetOutcome'), peerRegressions=d.get('peerRegressions'),
                    verificationState=d.get('verificationState'), pendingDemandIds=d.get('pendingDemandIds'),
                    incomparableReason=d.get('incomparableReason'), compensation=public_receipt(d.get('compensation')),
                    humanHandoff=d.get('humanHandoff'),
                    orchestration=discussion(dict(roundId=run, aiDecisions=[d])))

    def _frame(self, db, value, stage):
        if self.capture:
            try:
                frame, stats, nodes = self.capture(value, stage)
                db.execute('INSERT INTO round_frames VALUES (?,?,?)',
                           (value['roundId'], value['sequence'], json.dumps(frame, allow_nan=False)))
                return stats, nodes
            except (KeyError, ValueError, TypeError, AttributeError, RuntimeError, sqlite3.Error) as error:
                emit(db, value['roundId'], 'system', 'frame_unavailable', level='warning',
                     stage=stage, code=type(error).__name__)
        return dict(sites=[], totalCost=None), None

    def begin(self, body, queue, rows):
        definition = body['cityScenarioDefinition']
        run = definition['scenarioRunId']
        with self.database.connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run,)).fetchone()
            if row:
                return json.loads(row[0])
            submission = db.execute("SELECT 1 FROM scenario_submissions WHERE queue_id=? AND state='queued'",
                                    (queue,)).fetchone()
            if not submission:
                return None
            reject_retired_goals(body)
            value = self.snapshot(body, queue, rows)
            for item in rows:
                targets = body.get('qualityTargets', {}).get(item['demandId'])
                if targets:
                    item['observationTargets'] = targets
            db.execute('INSERT INTO rounds(round_id,network_json,snapshot) VALUES(?,?,?)',
                       (run, self.network_json(value), json.dumps(value)))
            db.execute("UPDATE scenario_submissions SET state='active' WHERE queue_id=?", (queue,))
            count = len({row['ueId'] for row in rows})
            round_events.add(db, run, 'scenario.submitted', f'情境已送出,共 {count} 台 UE', source='scenario',
                             params=dict(ueCount=count), dedupe='submitted')
            self._frame(db, value, 'starting')
            emit(db, run, 'scenario', 'starting', operation=queue, demands=len(rows))
            return value

    def emit(self, run, kind, text, **fields):
        """Append one event outside a state update (stop requested, paused measurement, kubectl failure)."""
        with self.database.connection() as db:
            return round_events.add(db, run, kind, text, **fields)

    def emit_many(self, run, events):
        """Append parsed network log events in one transaction; the dedupe key makes a repeated line a no-op."""
        with self.database.connection() as db:
            for event in events:
                round_events.add(db, run, event.pop('kind'), event.pop('text'), **event)

    def round_started(self, run):
        """Epoch milliseconds of the round's submission event (where log collection starts), or None."""
        with self.database.readonly_connection() as db:
            return round_events._first_at(db, run, 'scenario.submitted')

    def events(self, run=None, after=0, limit=1000):
        with self.database.readonly_connection() as db:
            if run is None:
                row = db.execute('SELECT round_id FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
                run = row[0] if row else None
            return round_events.read(db, run, after, limit) if run else dict(
                schemaVersion='cityverse.round-events/v1', roundId=None, events=[], nextSeq=after, hasMore=False)

    def event_rounds(self, limit=30):
        """Recent rounds (newest first) for the events page: id, start time, UE count, final stage, event count."""
        with self.database.readonly_connection() as db:
            # The small network projection is written with the snapshot. Only legacy rows need the full JSON.
            rows = db.execute("""
                SELECT r.round_id,
                       COALESCE(CASE WHEN json_valid(r.network_json) THEN json_extract(r.network_json, '$.stage') END,
                                json_extract(r.snapshot, '$.stage')),
                       first.at, first.params, (SELECT COUNT(*) FROM round_events WHERE round_id=r.round_id)
                FROM rounds r
                LEFT JOIN round_events first ON first.rowid=(
                    SELECT rowid FROM round_events WHERE round_id=r.round_id AND kind='scenario.submitted'
                    ORDER BY seq LIMIT 1)
                ORDER BY r.ordinal DESC LIMIT ?
            """, (limit,))
            result = [dict(roundId=run, startedAt=at, ueCount=json.loads(params).get('ueCount') if params else None,
                           state=stage, eventCount=count) for run, stage, at, params, count in rows]
            return dict(schemaVersion='cityverse.round-event-rounds/v1', rounds=result)

    def _targets(self, db, value):
        row = db.execute('SELECT body FROM scenario_submissions WHERE queue_id=?', (value.get('queueId'),)).fetchone()
        return json.loads(row[0]).get('qualityTargets', {}) if row else {}

    def control_iterations(self, request):
        """Serialize pause/resume with receiver samples and the write claim."""
        from backend.onprem.domain.scenarios.iteration_control import transition
        with self.database.connection() as db:
            row = db.execute('SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
            value = json.loads(row[0]) if row else {}
            pause = request['operation'] == 'pause'
            stamp = now()
            control = transition(value, request, {} if pause else self._targets(db, value), stamp)
            run = value['roundId']
            round_events.add(db, run, 'ai.paused' if pause else 'ai.resumed',
                             '操作員已暫停自動協商' if pause else '重新驗證通過，已恢復協商', source='ai', params=control)
            value.update(sequence=value['sequence'] + 1, observedAt=stamp)
            db.execute('UPDATE rounds SET snapshot=?, network_json=? WHERE round_id=?',
                       (json.dumps(value), self.network_json(value), run))
            return value

    def claim_execution(self, run, key, action):
        """Claim one execution or return its existing result."""
        with self.database.connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run,)).fetchone()
            value = json.loads(row[0]) if row else {}
            decision = next((d for d in value.get('aiDecisions', []) if d['id'] == key), None)
            if decision is None or decision.get('choice') != action:
                return 'refused', 'it is not what this decision chose'
            if decision.get('applied') is True:
                return 'applied', decision.get('readback')
            if (value.get('iterationControl') or {}).get('paused'):
                return 'paused', 'round_paused'
            if value.get('humanHandoff'):
                return 'refused', 'the round requires human review'
            if decision.get('executionClaimedAt'):
                return 'refused', 'it was already started and its result is not known'
            if value['stage'] != 'running' or decision['phase'] != 'applying':
                return 'refused', f"the decision is {decision['phase']} in a round that is {value['stage']}"
            from backend.onprem.core.agent_gateway import evidence_expired
            record = decision.get('negotiation') or {}
            arbitration = record.get('arbitration') or {}
            expiry = arbitration.get('expiresAt')
            required = 'expiresAt' in arbitration or record.get('protocol') == 'brief-propose-review-revise-arbitrate/v2'
            if required and (expiry is None or evidence_expired(expiry)):
                return 'refused', 'evidence_expired'
            decision['executionClaimedAt'] = now()
            from backend.onprem.domain.scenarios.decision_verification import verification
            decision['verification'] = verification(decision)
            db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?', (json.dumps(value), run))
            return 'claimed', expiry

    def pcc_checkpoint(self, run, demand):
        """Private PCC cleanup state of one demand; never part of a round snapshot or any API view."""
        with self.database.readonly_connection() as db:
            row = db.execute('SELECT checkpoint FROM pcc_checkpoints WHERE round_id=? AND demand_id=?',
                             (run, demand)).fetchone()
        return json.loads(row[0]) if row else None

    def update(self, run, *, demand=None, stage=None, deferred_failures=None, **patch):
        with self.database.connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run,)).fetchone()
            if not row:
                raise KeyError(run)
            value = json.loads(row[0])
            if 'pccCheckpoint' in patch:
                if all(d['demandId'] != demand for d in value['startupReceipt']['demands']):
                    raise KeyError(demand)
                checkpoint = patch.pop('pccCheckpoint')
                if checkpoint is None:
                    db.execute('DELETE FROM pcc_checkpoints WHERE round_id=? AND demand_id=?', (run, demand))
                else:
                    db.execute('INSERT OR REPLACE INTO pcc_checkpoints VALUES(?,?,?)',
                               (run, demand, json.dumps(checkpoint, allow_nan=False)))
                # A checkpoint-only write must not refresh the row's observation time.
                if not patch and stage is None:
                    return project(value)
            if round_released(value) and (stage != 'completed' or value['stage'] == 'completed'):
                return project(value)
            stamp = now()
            freeze_final(value, stage, time.time())
            receipt = value['startupReceipt']
            offset = len(value.get('aiEvents', ()))
            updates = {demand: patch} if demand is not None else (deferred_failures or {})
            targets = None
            for demand_id, fields in updates.items():
                target = next(d for d in receipt['demands'] if d['demandId'] == demand_id)
                sequence = value['sequence'] + 1
                demand_events(db, run, target, fields, sequence, self.sites, (value.get('aiDecisions') or [{}])[-1])
                if 'state' in fields or 'cleanupStatus' in fields:
                    status = fields.get('state') or fields['cleanupStatus']
                    event = dict(id=f'{run}:{sequence}', sequence=sequence, timestamp=stamp, at=stamp,
                                 deviceId=target['ueId'], demandId=demand_id, source='scenario', status=status,
                                 level='error' if status in ('failed', 'blocked') else 'info',
                                 message=(fields.get('reason') or fields.get('cleanupError') or status)[:2000])
                    value.setdefault('progressEvents', []).append(event)
                sample = fields.get('receiverMeasurement')
                if sample and any(k in sample and sample[k] != target.get(k) for k in ('ueId', 'serviceId', 'demandId')):
                    fields = {k: v for k, v in fields.items() if k != 'receiverMeasurement'}
                    sample = None
                if sample and sample != target.get('receiverMeasurement'):
                    sample = dict(sample, sequence=sequence, observedAt=stamp, demandId=demand_id,
                                  pduSessionId=target.get("pduSessionId"),
                                  ueId=target['ueId'], serviceId=target['serviceId'])
                    if sample.get('applicationProbe'):
                        row = dict(target, **fields)
                        active = [d for d in receipt['demands']
                                  if d.get('state') == 'traffic-active' and not d.get('trafficStopped')]
                        identity = path_identity(
                            dict(row, gnbId=row.get('actualGnbId')), target['ueId'], target['serviceId'],
                            receipt.get('configRevision'), offered_load(active))
                    history = value.setdefault('recentIntervals', [])
                    history.append(sample)
                    archived = dict(sample, pathIdentity=identity) if sample.get('applicationProbe') else sample
                    db.execute('INSERT INTO intent_traffic_window_archive VALUES(?,?,?,?)',
                               (run, sequence, demand_id, json.dumps(archived)))
                    if sample.get('applicationProbe'):
                        db.execute('INSERT INTO rtt_observations VALUES(?,?)', (run, json.dumps({
                            'demandId': demand_id, 'observedAt': stamp, **sample['applicationProbe']})))
                    if len(history) > 200:
                        value['intervalsDiscardedThrough'] = history.pop(0)['sequence']
                was = target.copy()
                target.update(fields, observedAt=stamp)
                if fields.get('pduEstablished') and target.get('podUid') and target.get('pduSessionId'):
                    db.execute('INSERT INTO city_session_bindings VALUES(?,?,?,?) ON CONFLICT(ue_id) '
                               'DO UPDATE SET pod_uid=excluded.pod_uid, session_id=excluded.session_id, '
                               'observed_at=excluded.observed_at',
                               (target['ueId'], target['podUid'], target['pduSessionId'], stamp))
                elif fields.get('pduEstablished') is False:
                    db.execute('DELETE FROM city_session_bindings WHERE ue_id=?', (target['ueId'],))
                value['sequence'] = sequence
                added = bool(sample and sample.get('sequence') == sequence)
                if added:
                    from backend.onprem.domain.scenarios.decision_results import measure
                    service_event(db, value, target, sample)
                    measure(value, sample, stamp)
                    targets = targets if targets is not None else self._targets(db, value)
                round_events.demand_events(db, run, value, target, was, fields, targets or {}, added)
            if demand is None:
                ambr = patch.pop('sessionAmbr', None)
                if ambr:
                    value['managementReport']['sessionAmbr'] = ambr
                qos = patch.pop('qosPolicy', None)
                if qos:
                    value['managementReport']['qosPolicy'] = qos
                plane = patch.pop('planeObservation', None)
                if plane:  # A retried or replayed cleanup never replaces the frozen measurement.
                    value['managementReport'].setdefault('planeObservation', plane)
                event = patch.pop('decisionEvent', None)
                if event:
                    from backend.onprem.domain.scenarios.decision_results import close_timed_out, record_event
                    if event[1] == 'deciding':
                        close_timed_out(value, stamp)
                    blocked = value.get('humanHandoff') or (value.get('iterationControl') or {}).get('paused')
                    if blocked and (event[1] == 'deciding' or
                            not any(d['id'] == event[0] for d in value.get('aiDecisions', ()))):
                        event = None
                # Timeout measurements above each consume a sequence before this decision.
                value['sequence'] += 1
                if event:
                    record_event(value, event, stamp)
                baseline = patch.pop('interfaceBaseline', None)
                if baseline is not None:
                    key, raw = baseline
                    value.setdefault('initialInterfaces', {}).setdefault(key, raw)
                value.update(patch)
            if stage in ('cleaning', 'completed', 'failed') and 'finalService' not in value:
                from backend.onprem.orchestration.observations.metrics import summary
                targets = {r['demandId']: r.get('observationTargets') for r in receipt['demands']}
                captured = time.time()
                resources, value['finalNodeStates'] = self._frame(db, value, 'before_cleanup')
                value['finalService'] = dict(summary(value, targets, captured), **resources, capturedAt=captured)
            elif stage == 'running' or len(value.get('aiEvents', ())) > offset:
                milestone = stage or value['aiEvents'][-1]['phase']
                if milestone in ('running', 'applied', 'measured', 'failed'):
                    self._frame(db, value, milestone)
            if stage == 'cleaning':
                from backend.onprem.domain.scenarios.decision_results import record_event
                for decision in value.get('aiDecisions', []):
                    if decision.get('measurementState') == 'awaiting_interval':
                        value['sequence'] += 1
                        record_event(value, (decision['id'], 'applied', dict(measurementState='round_ended')), stamp)
            if demand is None:
                round_events.round_events(db, run, value, stage, patch)
            round_events.ai_events(db, run, value, {d['demandId']: d['ueId'] for d in receipt['demands']})
            if stage:
                # Rerouting requires a running round, so this precedes any move.
                if (stage == 'running' and stage != value['stage']
                        and value.get('initialUpfPlan') and value.get('managementReport')):
                    value['managementReport'].setdefault('initialPlacement', initial_placement(value))
                if stage != value['stage']:
                    emit(db, run, 'scenario', stage, operation=value['queueId'], previous=value['stage'],
                         level='error' if stage == 'failed' else 'info')
                value.update(stage=stage, status='ended' if stage == 'completed' else stage)
                receipt['status'] = {'running': 'complete' if all(d['state'] == 'traffic-active' for d in receipt['demands'])
                                     else 'partial', 'completed': 'ended'}.get(stage, stage)
            record_baseline(value, time.time())
            decision_events(db, value, offset, self.sites)
            value['observedAt'] = stamp
            ended = round_released(value)
            db.execute('UPDATE rounds SET snapshot=?, network_json=?, released=? WHERE round_id=?',
                       (json.dumps(value), self.network_json(value), ended, run))
            if ended:
                db.execute("UPDATE scenario_submissions SET state='completed' WHERE round_id=?", (run,))
                db.execute('DELETE FROM scenario_start_work WHERE queue_id=?', (value['queueId'],))
            return project(value)
