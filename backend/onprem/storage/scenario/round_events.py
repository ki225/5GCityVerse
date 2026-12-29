"""Structured event journal of a round: written when a real state transition happens, never derived from polled data.

One row per event in `round_events` (the round journal, journals/rounds.sqlite3). `seq` is the round's own order; `id` is
stable (`<round>:e<seq>`); a `dedupe` key makes a transition emit exactly once, however often it is recomputed.
Event shape: id, seq, at (backend epoch ms), level ok|info|warn|error, source scenario|ue|gnb|ai|system|net (net = a parsed network log line, kind `net.*`),
ueId?, demandId?, kind (machine key), text (zh-TW), params.
"""
import json
import re
import time

from backend.onprem.domain.intents.intent_report import observe
from backend.onprem.domain.scenarios.decision_verification import receiver_matches
from backend.onprem.domain.scenarios.round_verdict import demand_verdict, observation_time

SCHEMA = ('CREATE TABLE IF NOT EXISTS round_events (round_id TEXT NOT NULL, seq INTEGER NOT NULL, at INTEGER NOT NULL, '
          'level TEXT NOT NULL, source TEXT NOT NULL, ue_id TEXT, demand_id TEXT, kind TEXT NOT NULL, '
          'text TEXT NOT NULL, params TEXT NOT NULL, dedupe TEXT, PRIMARY KEY(round_id,seq))',
          'CREATE UNIQUE INDEX IF NOT EXISTS round_events_dedupe ON round_events(round_id,dedupe)')
LEVELS = ('ok', 'info', 'warn', 'error')
SOURCES = ('scenario', 'ue', 'gnb', 'ai', 'system', 'net')
ACTION_NAMES = dict(hold='維持現狀', place_application='調整應用位置', update_qos='調整 QoS 速率', scale_nf='擴縮核心網元',
                    reattach_ue='UE 重新附著', reestablish_sessions='重建連線 Session', remove_application='移除應用',
                    stop_service_flows='停止服務流量', deploy_gnb='啟用 gNB', steer_session='切換 UPF',
                    deploy_upf='啟用 UPF', drain_upf='排空 UPF')
VERDICT_NAMES = dict(met='達標', not_met='未達標', undecided='未判定')
METRIC_NAMES = dict(rtt_p95='RTT p95', loss='封包遺失', rate='速率')
OUTCOME_NAMES = {'improved': '有改善', 'no-improvement': '無改善', 'mixed': '有升有降', 'incomparable': '無法比較', 'not_measured': '未量測'}


def ensure(db):
    for statement in SCHEMA:
        db.execute(statement)


def add(db, run, kind, text, *, level='info', source='system', ue=None, demand=None, params=None, dedupe=None, at=None):
    """Append one event inside the caller's transaction; returns it, or None when its dedupe key already exists."""
    assert level in LEVELS and source in SOURCES
    stamp = int(time.time() * 1000) if at is None else at
    cursor = db.execute('INSERT OR IGNORE INTO round_events SELECT ?,COALESCE(MAX(seq),0)+1,?,?,?,?,?,?,?,?,? '
                        'FROM round_events WHERE round_id=?',
                        (run, stamp, level, source, ue, demand, kind, text, json.dumps(params or {}, ensure_ascii=False),
                         dedupe, run))
    if not cursor.rowcount:
        return None
    return dict(zip(COLUMNS, db.execute('SELECT * FROM round_events WHERE rowid=?', (cursor.lastrowid,)).fetchone()))


COLUMNS = ('round_id', 'seq', 'at', 'level', 'source', 'ue_id', 'demand_id', 'kind', 'text', 'params', 'dedupe')


def read(db, run, after=0, limit=1000):
    rows = db.execute('SELECT seq,at,level,source,ue_id,demand_id,kind,text,params FROM round_events '
                      'WHERE round_id=? AND seq>? ORDER BY seq LIMIT ?', (run, after, limit + 1)).fetchall()
    events = [dict(id=f'{run}:e{r[0]}', seq=r[0], at=r[1], level=r[2], source=r[3],
                   **({'ueId': r[4]} if r[4] else {}), **({'demandId': r[5]} if r[5] else {}),
                   kind=r[6], text=r[7], params=json.loads(r[8])) for r in rows[:limit]]
    for event in events:
        if event['source'] == 'ai':
            event['params'].pop('rawError', None)
            if event['kind'] == 'ai.failed':
                event['text'] = 'AI 決策失敗'
    return dict(schemaVersion='cityverse.round-events/v1', roundId=run, events=events,
                nextSeq=events[-1]['seq'] if events else after, hasMore=len(rows) > limit)


def _first_at(db, run, kind):
    row = db.execute('SELECT at FROM round_events WHERE round_id=? AND kind=? ORDER BY seq LIMIT 1', (run, kind)).fetchone()
    return row[0] if row else None


def _stop_requested(db, run):
    """Whether the operator already asked to stop this round: what breaks after that is the stop, not a failure."""
    return _first_at(db, run, 'scenario.stop_requested') is not None


def _failure_text(raw, step=None):
    """User-visible short text of a raw (English) exception; the raw text stays in the event params."""
    detail = (raw or '').strip()
    if re.search(r'[一-鿿]', detail):
        return detail[:120]
    return '操作執行失敗' + (f'(步驟 {step})' if step else '') + ',原始錯誤見事件詳細資訊'


def _elapsed(db, run, kind, now):
    start = _first_at(db, run, kind)
    return None if start is None else round(max(0, now - start) / 1000, 1)


def _format_value(key, value):
    if value is None:
        return '—'
    if key == 'rate':
        return f'{value / 1e6:.2f} Mbps'
    if key == 'loss':
        return f'{value * 100:.2f} %'
    return f'{value:.1f} ms'


def verdict_events(db, run, value, demand_id, ue, targets):
    """Emit the confirmed verdict change of one demand: compared with the last verdict emitted for it (idempotent)."""
    intervals = value.get('recentIntervals') or []
    active = next((r for r in value['startupReceipt']['demands'] if r['demandId'] == demand_id), {})
    rows = sorted((i for i in intervals if i['demandId'] == demand_id and receiver_matches(i, active)),
                  key=lambda i: i['sequence'])
    if not rows:
        return
    newest = max(i['sampledAt'] for i in intervals)
    verdict, reason, observed, results, failed, pending = demand_verdict(rows, targets.get(demand_id, []), newest)
    if value.get('intentContract'):
        reading = dict(ueId=ue, serviceId=active.get('serviceId'), verdict=verdict, reason=reason,
                       pending=pending, observedAt=observed, metrics=results)
        observe(value, demand_id, targets.get(demand_id, []), reading, rows[-1], observation_time(value))
    if verdict == 'undecided':
        return
    last = db.execute("SELECT params FROM round_events WHERE round_id=? AND demand_id=? AND kind IN "
                      "('verdict.initial','verdict.changed') ORDER BY seq DESC LIMIT 1", (run, demand_id)).fetchone()
    previous = json.loads(last[0])['to'] if last else None
    if previous == verdict:
        return
    detail = [dict(key=r['key'], value=r['value']) for r in results if r['key'] in failed]
    note = ''.join(f"({METRIC_NAMES.get(d['key'], d['key'])} {_format_value(d['key'], d['value'])})" for d in detail[:2])
    text = (f'{ue} 判定:{VERDICT_NAMES[verdict]}{note}' if previous is None else
            f'{ue} 判定 {VERDICT_NAMES[previous]} → {VERDICT_NAMES[verdict]}{note}')
    add(db, run, 'verdict.initial' if previous is None else 'verdict.changed', text,
        level='ok' if verdict == 'met' else 'warn', source='ue', ue=ue, demand=demand_id,
        params=dict(**{'from': previous}, to=verdict, failedMetrics=failed, values=detail),
        dedupe=f"verdict:{demand_id}:{rows[-1]['sequence']}")


def _changes(comparisons, outcome):
    """The metrics that decided the outcome: the better ones (improved), better and worse (mixed), the worse or the first
    comparable one still missing its target (no-improvement)."""
    from backend.onprem.domain.scenarios.decision_results import direction
    found = []
    for result in (comparisons or {}).values():
        for m in result.get('metrics', []):
            if m.get('before') is None or m.get('after') is None:
                continue
            key = {'app_rtt_ms': 'rtt_p95', 'app_probe_loss_ratio': 'loss', 'app_received_bps': 'rate'}.get(m['metric'])
            found.append((direction(m), m.get('metAfter') is not False,
                          dict(metric=key, before=m['before'], after=m['after'], ueId=result.get('ue'))))
    wanted = {'improved': ('better',), 'mixed': ('better', 'worse'), 'no-improvement': ('worse',)}.get(outcome, ())
    chosen = [f for f in found if f[0] in wanted]
    if not chosen and found:
        chosen = [min(found, key=lambda f: f[1])]
    return [dict(f[2], direction=f[0]) for f in sorted(chosen, key=lambda f: f[0] != 'better')]


def _short_reason(reason, limit=80):
    """The model's reason on one short line: demand ids (uuids) dropped, cut at the first sentence break or limit."""
    text = re.sub(r'[（(]?[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}[）)]?', '', reason or '')
    text = re.sub(r'\s+', ' ', text).strip()
    text = re.split(r'[;；。]', text)[0]
    return text if len(text) <= limit else text[:limit] + '…'


def ai_events(db, run, value, ue_of):
    """One event per AI decision phase that matters (applied / hold / measured / failed / cancelled), once each."""
    for d in value.get('aiDecisions', [])[-3:]:
        phase, number, key = d['phase'], d['cycle'] + 1, d['id']
        action = d.get('action')
        name = ACTION_NAMES.get(action, action)
        choice = d.get('choice') or {}
        ue = ue_of.get(choice.get('demandId'))
        reason = (d.get('reason') or '').strip()
        base = dict(cycle=d['cycle'], action=action, decisionId=key,
                    **{k: d[k] for k in ('skipReason', 'insufficientSamples', 'decisionPolicy') if k in d})
        if phase in ('applied', 'completed', 'measured') and d.get('action') and d.get('applied') is not False:
            destination = next((choice[k] for k in ('deployment', 'upf', 'slot', 'gnb', 'site', 'facility') if choice.get(k)), None)
            if action == 'scale_nf':
                destination = f"{destination} → {choice.get('replicas')} Pods"
            target = (f'({ue} → {destination})' if ue and destination else f'(目標 {ue})' if ue else
                      f'({destination})' if destination else '')
            add(db, run, 'ai.action', f'AI 第 {number} 輪:{name}{target}' + (f',原因:{_short_reason(reason)}' if reason else '') + (f"({d['verdictNote']})" if d.get('verdictNote') else ''),
                source='ai', ue=ue, demand=choice.get('demandId'), params=dict(base, ueId=ue, destination=destination, gnb=choice.get('gnb'), reason=reason[:600], verdictNote=d.get('verdictNote')),
                dedupe=f'ai:{key}:action')
        unmeasured = phase == 'applied' and d.get('measurementState') == 'no_active_demand' and d.get('outcome') == 'not_measured'
        if phase == 'measured' or unmeasured or (phase == 'applied' and d.get('measurementState') == 'round_ended'):
            outcome = d.get('outcome') if phase == 'measured' else 'not_measured'
            changes = _changes(d.get('comparisons'), outcome) if phase == 'measured' else []
            change = changes[0] if changes else None
            note = ('(' + ';'.join(f"{METRIC_NAMES.get(c['metric'], c['metric'])} {_format_value(c['metric'], c['before'])}"
                                   f" → {_format_value(c['metric'], c['after'])}" for c in changes) + ')') if changes else ''
            add(db, run, 'ai.outcome', f'AI 第 {number} 輪成效:{OUTCOME_NAMES.get(outcome, outcome)}{note}',
                level='ok' if outcome == 'improved' else 'info', source='ai', params=dict(base, outcome=outcome, change=change, changes=changes),
                dedupe=f'ai:{key}:outcome')
        elif phase == 'failed' and _stop_requested(db, run):
            add(db, run, 'ai.cancelled', f'AI 第 {number} 輪已因停止中斷', level='info', source='ai',
                params=dict(base, interrupted=True, rawError=(d.get('error') or '')[:500]), dedupe=f'ai:{key}:cancelled')
        elif phase == 'failed':
            add(db, run, 'ai.failed', f"AI 第 {number} 輪失敗:{_failure_text(d.get('error'), d.get('operationStep'))}"
            + (f"(已嘗試 {d['modelAttempts']} 次)" if (d.get('modelAttempts') or 0) > 1 else ''), level='error', source='ai',
                params=dict(base, errorCode=d.get('errorCode'), failedPhase=d.get('failedPhase'),
                            attempts=d.get('modelAttempts'), rawError=(d.get('error') or '')[:500]), dedupe=f'ai:{key}:failed')
        elif phase == 'cancelled':
            stopped = _stop_requested(db, run)
            add(db, run, 'ai.cancelled', f'AI 第 {number} 輪已因停止中斷' if stopped else f'AI 第 {number} 輪已取消',
                level='info' if stopped else 'warn', source='ai', params=dict(base, interrupted=stopped),
                dedupe=f'ai:{key}:cancelled')


def demand_events(db, run, value, target, was, fields, targets, sample_added):
    """Events of one demand's update: failure, connected, traffic started, first measurement, verdict change."""
    ue, demand = target['ueId'], target['demandId']
    stamp = int(time.time() * 1000)
    if fields.get('state') == 'failed' and was['state'] != 'failed':
        raw = (fields.get('reason') or '')[:500]
        if _stop_requested(db, run):
            add(db, run, 'ue.interrupted', f'{ue} 已因停止中斷', level='info', source='ue', ue=ue, demand=demand,
                params=dict(reason=raw, step=fields.get('step')), dedupe=f"ue-failed:{demand}:{value['sequence']}")
        else:
            add(db, run, 'ue.failed', f"{ue} 連線失敗:{_failure_text(raw, fields.get('step'))}", level='error', source='ue', ue=ue,
                demand=demand, params=dict(reason=raw, step=fields.get('step')),
                dedupe=f"ue-failed:{demand}:{value['sequence']}")
    for key, label in (('actualGnbId', 'gNB'), ('upfId', 'UPF'), ('applicationSite', '應用位置')):
        if was.get(key) and fields.get(key) and was[key] != fields[key]:
            add(db, run, 'ue.path_changed', f'{ue} {label} {was[key]} → {fields[key]}', source='ue',
                ue=ue, demand=demand, params=dict(field=key, before=was[key], after=fields[key]),
                dedupe=f"path:{demand}:{key}:{value['sequence']}")
    if fields.get('pduEstablished') and not was['pduEstablished']:
        gnb = target.get('actualGnbId')
        add(db, run, 'ue.connected', f'{ue} 已連線' + (f',服務 gNB:{gnb}' if gnb else ''), level='ok', source='ue', ue=ue,
            demand=demand, params=dict(gnbId=gnb, upfId=target.get('upfId'), site=target.get('applicationSite')), dedupe=f'ue-connected:{demand}')
        demands = value['startupReceipt']['demands']
        if all(d.get('pduEstablished') for d in demands):
            seconds = _elapsed(db, run, 'scenario.submitted', stamp)
            add(db, run, 'scenario.all_connected', f'全部 {len(demands)} 台 UE 已連線' +
                (f'(耗時 {seconds:.0f} 秒)' if seconds is not None else ''), level='ok', source='scenario',
                params=dict(ueCount=len(demands), elapsedSeconds=seconds), dedupe='all-connected')
    if fields.get('state') == 'traffic-active' and was['state'] != 'traffic-active':
        bps = target.get('offeredBps')
        add(db, run, 'ue.traffic_started', f'{ue} 開始傳輸流量' + (f',速率 {bps / 1e6:.2f} Mbps' if bps else ''), source='ue',
            ue=ue, demand=demand, params=dict(offeredBps=bps), dedupe=f'traffic-started:{demand}')
    if sample_added:
        add(db, run, 'measurement.first', f'收到第一筆量測({ue})', source='system', ue=ue, demand=demand,
            params={}, dedupe='first-measurement')
        verdict_events(db, run, value, demand, ue, targets)


def round_events(db, run, value, stage, patch):
    """Round-level transitions: failed / cleaning / completed / blocked cleanup."""
    stamp = int(time.time() * 1000)
    if stage == 'failed' and value.get('errors'):
        add(db, run, 'scenario.failed', f"情境啟動失敗:{str(value['errors'][0])[:160]}", level='error', source='scenario',
            params=dict(errors=[str(e)[:300] for e in value['errors'][:5]]), dedupe='stage-failed')
    if stage == 'completed':
        seconds = _elapsed(db, run, 'scenario.stop_requested', stamp)
        add(db, run, 'scenario.cleanup_done', '清理完成,情境已停止' + (f'(耗時 {seconds:.0f} 秒)' if seconds is not None else ''),
            level='ok', source='scenario', params=dict(elapsedSeconds=seconds), dedupe='cleanup-done')
    if patch.get('cleanupStatus') == 'blocked':
        errors = [str(e)[:300] for e in (patch.get('errors') or [])[:5]]
        add(db, run, 'scenario.cleanup_blocked', '清理受阻' + (f":{errors[0][:120]}" if errors else ''), level='error',
            source='scenario', params=dict(errors=errors), dedupe=f"cleanup-blocked:{value['sequence']}")
