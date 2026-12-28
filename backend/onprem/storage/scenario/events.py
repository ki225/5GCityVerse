import json
import time

from opentelemetry import trace


def current_trace_id():
    context = trace.get_current_span().get_span_context()
    return format(context.trace_id, '032x') if context.is_valid else None


def initialize(db):
    db.execute('CREATE TABLE IF NOT EXISTS audit_cursor (last_id INTEGER NOT NULL)')
    db.execute('INSERT INTO audit_cursor SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM audit_cursor)')
    db.execute("""CREATE TABLE IF NOT EXISTS observation_events (
        id INTEGER PRIMARY KEY, at REAL NOT NULL, roundId TEXT, source TEXT NOT NULL,
        kind TEXT NOT NULL, level TEXT NOT NULL, ueId TEXT, resource TEXT, site TEXT,
        operation TEXT, detail TEXT NOT NULL)""")
    db.execute('CREATE INDEX IF NOT EXISTS event_round ON observation_events(roundId,at,id)')
    db.execute('CREATE INDEX IF NOT EXISTS event_time ON observation_events(at,id)')
    db.execute('CREATE INDEX IF NOT EXISTS event_source ON observation_events(source,id)')


def emit(db, run, source, kind, *, level='info', ue=None, resource=None, site=None, operation=None, at=None, **detail):
    detail.setdefault('traceId', current_trace_id())
    db.execute("""INSERT INTO observation_events
        (at,roundId,source,kind,level,ueId,resource,site,operation,detail) VALUES(?,?,?,?,?,?,?,?,?,?)""",
        (time.time() if at is None else at, run, source, kind, level, ue, resource, site, operation,
         json.dumps({k: v for k, v in detail.items() if v is not None}, ensure_ascii=False)))


def read_events(db, filters, since, before, limit, until=None):
    conditions = ['at >= ?']
    args = [since]
    if before != 2**63 - 1:
        conditions.append('(at,id) < (SELECT at,id FROM observation_events WHERE id=?)')
        args.append(before)
    if until is not None:
        conditions.append('at <= ?')
        args.append(until)
    for key in ('roundId', 'source', 'level', 'ueId', 'resource', 'site', 'operation'):
        if filters.get(key):
            conditions.append(key + ' = ?')
            args.append(filters[key])
    if filters.get('q'):
        conditions.append("""instr(lower(printf('%s %s %s %s %s %s %s %s %s',
            kind,source,level,roundId,ueId,resource,site,operation,
            CASE kind WHEN 'queued' THEN json_remove(detail,'$.traceparent') ELSE detail END)),lower(?)) > 0""")
        args.append(filters['q'])
    rows = db.execute('SELECT * FROM observation_events WHERE ' + ' AND '.join(conditions)
                      + ' ORDER BY at DESC,id DESC LIMIT ?', [*args, limit + 1])
    result = []
    for row in rows:
        detail = json.loads(row['detail'])
        detail.pop('traceparent', None)  # Internal: links the start worker to its request.
        result.append(dict(row, traceId=detail.pop('traceId', None), detail=detail))
    return result


def demand_events(db, run, row, changes, sequence, sites, decision):
    state = changes.get('state')
    switch = row.get('switchInProgress')
    if state == 'rerouting':
        if switch:
            emit(db, run, 'session', 'switch_interrupted', ue=row['ueId'], demandId=row['demandId'],
                 resource=row.get('upfId'), level='warning', operation=switch['operation'])
        report = row.get('receiverMeasurement') or {}
        switch = row['switchInProgress'] = dict(
            operation=decision.get('id'), startedAt=time.time(), before=row.get('upfId'),
            beforeP95=((report.get('applicationProbe') or {}).get('rttMs') or {}).get('p95'))
    if switch and state in ('traffic-active', 'failed'):
        after = changes.get('upfId', row.get('upfId'))
        report = changes.get('receiverMeasurement') or row.get('receiverMeasurement') or {}
        success = state == 'traffic-active'
        emit(db, run, 'session', 'switch_completed' if success else 'switch_failed',
             ue=row['ueId'], demandId=row['demandId'], resource=after, site=sites.get(after),
             level='info' if success else 'error', sequence=sequence, **switch, after=after,
             afterP95=((report.get('applicationProbe') or {}).get('rttMs') or {}).get('p95'),
             durationMs=max(0, round((time.time() - switch['startedAt']) * 1000)))
        row.pop('switchInProgress')
    common = dict(ue=row['ueId'], demandId=row['demandId'], sequence=sequence,
                  operation=(switch or {}).get('operation') or changes.get('sessionOperationId', row.get('sessionOperationId')),
                  site=sites.get(changes.get('upfId', row.get('upfId'))),
                  applicationSite=changes.get('applicationSite', row.get('applicationSite')))
    for key, source in (('actualGnbId', 'ue'), ('registered', 'ue'), ('upfId', 'session'),
                        ('pduEstablished', 'session'), ('pduSessionId', 'session'),
                        ('trafficStarted', 'traffic'), ('trafficStopped', 'traffic'),
                        ('receiverVerified', 'traffic'), ('cleanupStatus', 'scenario'), ('state', 'scenario')):
        if key not in changes or changes[key] == row.get(key):
            continue
        after = changes[key]
        resource = after if key in ('actualGnbId', 'upfId') else changes.get('upfId', row.get('upfId'))
        emit(db, run, source, key, resource=resource, before=row.get(key), after=after,
             level='error' if after in ('failed', 'blocked') else 'warning' if after == 'retrying' else 'info', **common)
    if 'measurementError' in changes and bool(changes['measurementError']) != bool(row.get('measurementError')):
        failed = bool(changes['measurementError'])
        emit(db, run, 'traffic', 'measurement_failed' if failed else 'measurement_resumed',
             level='warning' if failed else 'info', **common)


def decision_events(db, snapshot, offset, sites):
    for row in snapshot.get('aiEvents', [])[offset:]:
        fields = row['outputSummary']
        choice = row.get('inputSummary') or {}
        receipt = fields.get('readback') or {}
        rollback = (fields.get('rollback') or {}).get('status')
        kind = 'rollback_' + rollback if rollback else row['phase']
        emit(db, snapshot['roundId'], 'nf' if receipt.get('deployment') or rollback else 'ai', kind,
             operation=row['callId'], resource=choice.get('deployment') or receipt.get('deployment'),
             level='error' if kind in ('failed', 'rollback_failed') else 'info',
             sequence=row['sequence'], action=row['tool'], agentId=fields.get('agentId'),
             site=sites.get(choice.get('deployment') or receipt.get('deployment')),
             before=receipt.get('previousReplicas'), after=receipt.get('readyReplicas'),
             requested=choice.get('replicas'), impact=fields.get('impact'), outcome=fields.get('outcome'),
             code=fields.get('errorCode'), delegation=(fields.get('delegation') or {}).get('state'))


def service_event(db, snapshot, row, sample):
    from backend.onprem.domain.scenarios.assurance import assurance
    targets = row.get('observationTargets')
    if not targets or snapshot['stage'] != 'running':
        return
    key = row['demandId']
    status = assurance(dict(stage='running', startupReceipt=dict(demands=[row]), recentIntervals=[sample]),
                       {key: targets})['demands'][key]['status']
    previous = row.get('observedSla')
    if status not in ('met', 'violated') or status == previous:
        return
    row['observedSla'] = status
    emit(db, snapshot['roundId'], 'qos', 'sla_' + status, ue=row['ueId'], resource=row.get('upfId'),
         level='warning' if status == 'violated' else 'info', demandId=key, before=previous, after=status,
         sequence=sample['sequence'])
    return status

def migrate_rounds(db):
    from backend.onprem.core.time_codec import seconds
    for run, raw in db.execute('SELECT round_id,snapshot FROM rounds ORDER BY ordinal'):
        value = json.loads(raw)
        records = [*value.get('progressEvents', ()), *value.get('aiEvents', ())]
        for entry in sorted(records, key=lambda e: e['sequence']):
            at = seconds(entry.get('at') or entry.get('timestamp'), measurement=True)
            kind = entry.get('phase') or entry.get('status')
            if at is None or not kind:
                continue
            emit(db, run, 'ai' if entry.get('callId') else 'scenario', kind, at=at,
                 level=entry.get('level', 'error' if kind in ('failed', 'blocked') else 'info'),
                 ue=entry.get('deviceId'), operation=entry.get('callId'), sequence=entry['sequence'],
                 demandId=entry.get('demandId'), action=entry.get('tool'), legacy=True)
