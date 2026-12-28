import asyncio
import math
import re
import sqlite3
import time
from urllib.parse import parse_qs
from uuid import uuid4

from opentelemetry.trace import SpanKind, StatusCode
from starlette.responses import JSONResponse

from backend.onprem.core.errors import ApplicationError
from backend.onprem.orchestration.observations.telemetry import remote_context
from backend.onprem.storage.scenario.events import read_events


def positive(value, maximum):
    if not value.isascii() or not value.isdecimal() or len(value) > 19 or not 0 < int(value) <= maximum:
        raise ApplicationError(400, 'invalid_cursor', 'Invalid page size or cursor')
    return int(value)


def arguments(request, extra=()):
    query = request.query_params
    allowed = {'range', 'roundId', 'limit', 'before', *extra}
    spans = {'15m': 900, '1h': 3600, '24h': 86400, 'all': None}
    period = query.get('range', 'all')
    if period not in spans or any(k not in allowed or (k != 'source' and len(query.getlist(k)) != 1) or len(query[k]) > 256
                                  or '\x00' in query[k] for k in query):
        raise ApplicationError(400, 'invalid_filter', 'Invalid observation filter')
    return dict(query), spans[period], positive(query.get('before', str(2**63-1)), 2**63-1), positive(query.get('limit', '100'), 500)


def anchor(filters):
    try:
        at = float(filters.get('at', 0))
        if not math.isfinite(at) or at < 0:
            raise ValueError
        return at
    except ValueError:
        raise ApplicationError(400, 'invalid_time', 'Invalid timestamp') from None


def start_time(db, run, span):
    if span is None:
        return 0
    end = time.time()
    if run:
        row = db.execute("SELECT json_extract(snapshot,'$.observedAt') FROM rounds WHERE round_id=? AND released=1",
                         (run,)).fetchone()
        if row:
            from backend.onprem.core.time_codec import seconds
            end = seconds(row[0])
    return end - span


def page(items, limit):
    return dict(items=items[:limit], next=items[limit - 1]['id'] if len(items) > limit else None)


def reply(data):
    return JSONResponse(data, headers={'Cache-Control': 'no-store'})


class Observability:
    def __init__(self, context):
        self.context = context
        self.database = context.scenario_schedule.database

    async def logs(self, request):
        filters, span, before, limit = arguments(request, ('source', 'level', 'q', 'at'))
        sources = request.query_params.getlist('source')
        if len(sources) > 128 or any(not s or len(s) > 512 for s in sources):
            raise ApplicationError(400, 'invalid_source', 'Invalid source filter')
        at = anchor(filters)
        archive = self.context.logs

        def read():
            run = filters.get('roundId')
            with self.database.readonly_connection() as db:
                since = at - 60 if at else start_time(db, run, span)
                until = at + 60 if at else time.time() + 1
                if run:
                    row = db.execute("""SELECT s.submitted_at,r.released,json_extract(r.snapshot,'$.observedAt')
                        FROM rounds r JOIN scenario_submissions s ON s.queue_id=json_extract(r.snapshot,'$.queueId')
                        WHERE r.round_id=?""", (run,)).fetchone()
                    if not row:
                        return [], []
                    since = max(since, row[0])
                    if row[1]:
                        from backend.onprem.core.time_codec import seconds
                        until = min(until, seconds(row[2]))
            return archive.search(filters, sources, since, until, before, limit)

        items, names = await asyncio.to_thread(read)
        status = 'backend' if not self.context.kube_cache else f'backend + {len(archive.active)} containers'
        if archive.unavailable:
            status += ' | archive write failed'
        if archive.failures or archive.dropped:
            status += f' | unavailable {len(archive.failures)} | dropped {archive.dropped}'
        return reply(dict(page(items, limit), sources=sorted(set(names) | archive.active), collector=status))

    async def events(self, request):
        filters, span, before, limit = arguments(request, ('source', 'level', 'ueId', 'resource', 'site', 'operation', 'q', 'at'))
        at = anchor(filters)

        def read():
            with self.database.readonly_connection() as db:
                db.row_factory = sqlite3.Row
                since = at - 60 if at else start_time(db, filters.get('roundId'), span)
                return page(read_events(db, filters, since, before, limit, until=at + 60 if at else None), limit)

        return reply(await asyncio.to_thread(read))

    async def metrics(self, request):
        import json
        from backend.onprem.core.time_codec import seconds
        from backend.onprem.orchestration.observations.metrics import resources, summary, series

        filters, span, before, _ = arguments(request, ('demandId',))

        def read():
            run = filters.get('roundId')
            with self.database.readonly_connection() as db:
                db.row_factory = sqlite3.Row
                row = db.execute('SELECT snapshot,released FROM rounds WHERE ? IS NULL OR round_id=? '
                                 'ORDER BY ordinal DESC LIMIT 1', (run, run)).fetchone()
                if not row and run:
                    raise ApplicationError(404, 'round_missing', 'Unknown round')
                value = json.loads(row['snapshot']) if row else {}
                run = value.get('roundId')
                now = time.time()
                since = start_time(db, run, span)
                historical = bool(row and row['released'])
                demands = value.get('startupReceipt', {}).get('demands', [])
                targets = {r['demandId']: r.get('observationTargets') for r in demands}
                readings = value.get('finalService') if historical else None
                if not readings:
                    readings = summary(value, targets, now)
                    readings.update(dict(sites=[], totalCost=None) if historical else resources(self.context))
                data = series(db, run, since, filters.get('demandId')) if run else []
                events = read_events(db, dict(roundId=run), since, before, 99)
                return dict(**readings, roundId=run, historical=historical, stage=value.get('stage', 'idle'),
                            observedAt=readings.get('capturedAt') or (seconds(value['observedAt']) if run else now),
                            series=data, events=events,
                            demands=[dict(id=r['demandId'], ueId=r['ueId']) for r in demands])

        return reply(await asyncio.to_thread(read))

    async def experiments(self, request):
        import json
        from backend.onprem.core.time_codec import seconds
        from backend.onprem.domain.scenarios.management_report import project as management_report

        filters, span, before, limit = arguments(request, ('frame',))
        run = filters.get('roundId')

        def project(row):
            value = json.loads(row['snapshot'])
            receipt = value['startupReceipt']
            demands = receipt['demands']
            final = value.get('finalService', {})
            item = dict(id=row['ordinal'], roundId=value['roundId'], startedAt=row['submitted_at'],
                        observedAt=seconds(value['observedAt']), stage=value['stage'],
                        participants=len({d['ueId'] for d in demands}), demands=len(demands),
                        decisions=value.get('decisionCount', len(value.get('aiDecisions', ()))),
                        configRevision=receipt.get('configRevision'), met=final.get('met'),
                        evaluated=final.get('evaluated'), totalCost=final.get('totalCost'))
            return item, value

        def read():
            with self.database.readonly_connection() as db:
                db.row_factory = sqlite3.Row
                if 'frame' in filters:
                    seq = positive(filters['frame'], 2**63-1)
                    row = db.execute('SELECT frame FROM round_frames WHERE run=? AND sequence=?', (run, seq)).fetchone()
                    if not row:
                        raise ApplicationError(404, 'frame_missing', 'Unknown frame')
                    return json.loads(row[0])
                since = start_time(db, None, span) if not run else 0
                rows = db.execute("""SELECT r.ordinal,r.snapshot,s.submitted_at FROM rounds r
                    JOIN scenario_submissions s ON s.queue_id=json_extract(r.snapshot,'$.queueId')
                    WHERE (? IS NULL OR r.round_id=?) AND r.ordinal<? AND
                      (r.released=0 OR (julianday(json_extract(r.snapshot,'$.observedAt'))-2440587.5)*86400>=?)
                    ORDER BY r.ordinal DESC LIMIT ?""", (run, run, before, since, limit + 1))
                if not run:
                    return page([project(row)[0] for row in rows], limit)
                row = rows.fetchone()
                if not row:
                    raise ApplicationError(404, 'round_missing', 'Unknown round')
                item, value = project(row)
                receipt = value['startupReceipt']
                frames = [dict(r) for r in db.execute("""SELECT sequence, json_extract(frame,'$.at') at,
                    json_extract(frame,'$.stage') stage FROM round_frames WHERE run=? ORDER BY sequence""", (run,))]
                demands = [dict(id=d['demandId'], ueId=d['ueId'], serviceId=d['serviceId'], state=d.get('state'),
                                gnb=d.get('actualGnbId'), upf=d.get('upfId')) for d in receipt['demands']]
                decisions = [dict(operation=d['id'], at=d['at'], action=d.get('action'), phase=d['phase'],
                                  deployment=(d.get('choice') or {}).get('deployment'), outcome=d.get('outcome'),
                                  rollback=(d.get('rollback') or {}).get('status')) for d in value.get('aiDecisions', ())]
                detail = dict(round=item, frames=frames, demands=demands, decisions=decisions,
                              digest=value['cityScenarioDefinitionDigest'], scenarioRevision=receipt['scenarioRevision'],
                              cleanup=value.get('cleanupStatus'))
                # Reuse the UI projection, never the private AF checkpoint or the raw snapshot.
                if (value.get('managementReport') or {}).get('qosPolicy'):
                    detail['managementReport'] = management_report(value)['managementReport']
                return detail

        return reply(await asyncio.to_thread(read))

_METHODS = frozenset(('GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'))


def _requested_view(scope):
    if scope.get('path') != '/api/scenarios/current':
        return None
    try:
        query = parse_qs(scope.get('query_string', b'').decode('ascii', errors='replace'),
                         keep_blank_values=True, max_num_fields=32)
    except ValueError:
        return 'invalid'
    view = query.get('view', ['full'])[-1]
    return view if view in ('full', 'summary') else 'invalid'


class RequestTelemetry:
    """Request id, Server-Timing and one server span; never records query text, other headers or bodies."""

    def __init__(self, app, context):
        self.app = app
        self.context = context

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http':
            return await self.app(scope, receive, send)
        started = time.perf_counter()

        def header(name):
            return next((v.decode('ascii', errors='ignore') for k, v in scope.get('headers', [])
                         if k.lower() == name), '')

        supplied = header(b'x-cityverse-request-id')
        request_id = supplied if re.fullmatch(r'[A-Za-z0-9_-]{1,64}', supplied) else uuid4().hex
        status, first_byte, completed = 500, None, False
        method = scope['method'] if scope['method'] in _METHODS else '_OTHER'
        telemetry = self.context.telemetry

        async def observe(message):
            nonlocal status, first_byte, completed
            if message['type'] == 'http.response.start':
                status = message['status']
                first_byte = round((time.perf_counter() - started) * 1000, 3)
                headers = [(k, v) for k, v in message.get('headers', [])
                           if k.lower() not in (b'x-cityverse-request-id', b'server-timing')]
                headers += [(b'x-cityverse-request-id', request_id.encode()),
                            (b'server-timing', f'app;dur={first_byte}'.encode())]
                message = {**message, 'headers': headers}
            await send(message)
            if message['type'] == 'http.response.body' and not message.get('more_body', False):
                completed = True

        with telemetry.tracer.start_as_current_span(
                method, context=remote_context(header(b'traceparent')), kind=SpanKind.SERVER,
                record_exception=False, set_status_on_exception=False) as span:
            try:
                await self.app(scope, receive, observe)
            except Exception as error:
                span.set_attribute('error.type', type(error).__name__)
                raise
            finally:
                endpoint = getattr(scope.get('endpoint'), '__name__', None)
                # Every route is a literal path, so a matched path is low-cardinality.
                route = scope['path'] if endpoint else 'unmatched'
                attributes = {'http.request.method': method, 'http.route': route,
                              'http.response.status_code': status}
                outcome = ('application_error' if not completed else
                           'http_error' if status >= 400 else 'completed')
                extra = {'cityverse.request_id': request_id, 'cityverse.outcome': outcome,
                         'cityverse.response_completed': completed, 'cityverse.application_ms': first_byte,
                         'cityverse.request_view': _requested_view(scope)}
                span.update_name(f'{method} {route}')
                span.set_attributes({**attributes, **{k: v for k, v in extra.items() if v is not None}})
                if status >= 500 or not completed:
                    span.set_status(StatusCode.ERROR)
                elapsed = time.perf_counter() - started
                telemetry.request(elapsed, attributes)
                if endpoint and status >= 400:
                    level = 'error' if status >= 500 else 'warning'
                    duration = round(elapsed * 1000)
                    self.context.recorder.add('api', 'request_failed', resource=endpoint, level=level,
                                              code=status, durationMs=duration)
                    telemetry.log('backend', f'{endpoint} HTTP {status} {duration}ms', level=level)
