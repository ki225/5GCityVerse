import asyncio
import logging
import sqlite3
import time
from queue import Full, Queue

from backend.onprem.storage.scenario.events import emit


def resource_status(obj):
    status = obj.get('status', {})
    if obj.get('kind') == 'Deployment':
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

    def add(self, source, kind, **data):
        try:
            self.queue.put_nowait(dict(source=source, kind=kind, at=time.time(), **data))
        except Full:
            self.dropped += 1

    def resource(self, kind, action, old, obj):
        if kind not in ('Deployment', 'Pod'):
            return
        before = resource_status(old) if old else None
        after = None if action == 'DELETED' else resource_status(obj)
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
        with self.database.readonly_connection() as db:
            last = db.execute('SELECT last_id FROM audit_cursor').fetchone()[0]
        with self.agents.read() as db:
            audits = db.execute('SELECT * FROM events WHERE id>? ORDER BY id LIMIT 500', (last,)).fetchall()
        if self.queue.empty() and not audits and not self.dropped:
            return
        with self.database.connection() as db:
            if audits and db.execute('UPDATE audit_cursor SET last_id=? WHERE last_id=?', (audits[-1]['id'], last)).rowcount:
                for row in audits:
                    emit(db, row['run'], 'ai', row['event'], operation=row['decision'], at=row['at'],
                         resource=row['agent_id'], action=row['action'], code=row['reason'],
                         level='warning' if 'denied' in row['event'] else 'info')
            scopes = db.execute("""SELECT roundId, MIN(at), MAX(CASE WHEN kind IN ('completed','failed') THEN at END)
                FROM observation_events WHERE source='scenario' AND kind IN ('starting','completed','failed')
                GROUP BY roundId HAVING SUM(kind='starting')>0 ORDER BY MIN(at) DESC LIMIT 20""").fetchall()
            if self.dropped:
                emit(db, None, 'system', 'events_dropped', level='error', count=self.dropped)
                self.dropped = 0
            for _ in range(self.queue.qsize()):
                event = self.queue.get_nowait()
                run = next((key for key, start, end in scopes if start <= event['at'] and
                            (end is None or event['at'] <= end)), None)
                emit(db, event.pop('run', run), **event)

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
