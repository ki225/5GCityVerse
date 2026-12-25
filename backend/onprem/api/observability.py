import asyncio
import sqlite3
import time

from starlette.responses import JSONResponse

from backend.onprem.core.errors import ApplicationError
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
    if period not in spans or any(k not in allowed or len(query.getlist(k)) != 1 or len(query[k]) > 256
                                  or '\x00' in query[k] for k in query):
        raise ApplicationError(400, 'invalid_filter', 'Invalid observation filter')
    return dict(query), spans[period], positive(query.get('before', str(2**63-1)), 2**63-1), positive(query.get('limit', '100'), 500)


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

    async def events(self, request):
        filters, span, before, limit = arguments(request, ('source', 'level', 'ueId', 'resource', 'site', 'operation', 'q'))

        def read():
            with self.database.readonly_connection() as db:
                db.row_factory = sqlite3.Row
                since = start_time(db, filters.get('roundId'), span)
                return page(read_events(db, filters, since, before, limit), limit)

        return reply(await asyncio.to_thread(read))
