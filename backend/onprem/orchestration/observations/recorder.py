import asyncio
import logging
import sqlite3
from threading import Lock
import time
from queue import Full, Queue

from backend.onprem.core.time_codec import seconds
from backend.onprem.storage.scenario.events import current_trace_id, emit


def resource_status(kind, obj):
    status = obj.get('status', {})
    if kind == 'Deployment':
        return dict(desired=obj.get('spec', {}).get('replicas'), ready=status.get('readyReplicas', 0))
    containers = status.get('containerStatuses', [])
    return dict(phase=status.get('phase'), ready=any(c.get('type') == 'Ready' and c.get('status') == 'True'
                for c in status.get('conditions', [])), restarts=sum(c.get('restartCount', 0) for c in containers),
                reasons=[v['reason'] for c in containers for key in ('state', 'lastState')
                         for v in c.get(key, {}).values() if isinstance(v, dict) and v.get('reason')])


class Recorder:
    def __init__(self, context):
        self.database = context.scenario_schedule.database
        self.agents = context.agent_journal
        self.queue = Queue(maxsize=4096)
        self.dropped = 0
        self.batch = []
        self.lock = Lock()

    def add(self, source, kind, **data):
        try:
            self.queue.put_nowait(dict(source=source, kind=kind, at=time.time(),
                                       traceId=current_trace_id(), **data))
        except Full:
            self.dropped += 1

    def resource(self, kind, action, old, obj):
        if kind not in ('Deployment', 'Pod'):
            return
        if action in ('GAP', 'RESUMED'):
            self.add('kubernetes', 'watch_' + action.lower(), resource=kind,
                     level='warning' if action == 'GAP' else 'info')
            return
        before = resource_status(kind, old) if old else None
        after = None if action == 'DELETED' else resource_status(kind, obj)
        if before == after:
            return
        meta = obj['metadata']
        labels = meta.get('labels', {})
        template = obj.get('spec', {}).get('template', {}).get('metadata', {}).get('labels', {})
        site = labels.get('cityverse.io/site') or template.get('cityverse.io/site')
        level = 'info'
        event = kind.lower() + '_' + action.lower()
        if kind == 'Pod' and after:
            if after['phase'] == 'Failed' or 'CrashLoopBackOff' in after['reasons']:
                level = 'error'
            elif before and after['restarts'] > before['restarts']:
                level, event = 'warning', 'pod_restarted'
            elif after['ready'] and not (before or {}).get('ready'):
                event = 'pod_ready'
        self.add('kubernetes', event, level=level, resource=meta['name'], site=site, before=before, after=after)

    def flush(self):
        with self.lock:
            self._write()

    def _write(self):
        with self.database.readonly_connection() as db:
            last = db.execute('SELECT last_id FROM audit_cursor').fetchone()[0]
        with self.agents.read() as db:
            audits = db.execute('SELECT * FROM events WHERE id>? ORDER BY id LIMIT 500', (last,)).fetchall()
        if not self.batch:
            self.batch = [self.queue.get_nowait() for _ in range(self.queue.qsize())]
        if not self.batch and not audits and not self.dropped:
            return
        dropped = self.dropped
        with self.database.connection() as db:
            if audits and db.execute('UPDATE audit_cursor SET last_id=? WHERE last_id=?', (audits[-1]['id'], last)).rowcount:
                for row in audits:
                    emit(db, row['run'], 'ai', row['event'], operation=row['decision'], at=row['at'],
                         resource=row['agent_id'], action=row['action'], code=row['reason'],
                         level='warning' if 'denied' in row['event'] else 'info')
            if dropped:
                emit(db, None, 'system', 'events_dropped', level='error', count=dropped)
            if self.batch:
                oldest = min(e['at'] for e in self.batch)
                scopes = []
                for key, start, released, end in db.execute("""
                    SELECT r.round_id,s.submitted_at,r.released,json_extract(r.network_json,'$.observedAt')
                    FROM rounds r JOIN scenario_submissions s ON s.round_id=r.round_id
                    WHERE s.state IN ('active','completed') ORDER BY r.ordinal DESC"""):
                    until = seconds(end) if released else None
                    if until is not None and until < oldest:
                        break
                    scopes.append((key, start, until))
                for event in self.batch:
                    run = next((key for key, start, end in scopes if start <= event['at'] and
                                (end is None or event['at'] <= end)), None)
                    emit(db, run, **event)
        self.dropped -= dropped
        self.batch.clear()

    async def run(self, stop):
        while True:
            closing = stop.is_set()
            try:
                await asyncio.to_thread(self.flush)
            except sqlite3.Error:
                logging.getLogger(__name__).error('observation_write_failed')
            if closing:
                return
            try:
                await asyncio.wait_for(stop.wait(), 1)
            except TimeoutError:
                pass
