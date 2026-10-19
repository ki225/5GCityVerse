"""Optional bounded HTTP latency evidence; no request bodies, query values or secrets."""
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import time
from uuid import uuid4


class RequestTimingMiddleware:
    def __init__(self, app, *, path):
        self.app = app
        target = Path(path)
        if not target.is_absolute() or target.is_symlink():
            raise ValueError('HTTP timing path must be absolute and not a symlink')
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.handler = RotatingFileHandler(target, maxBytes=8*1024*1024, backupCount=2, encoding='utf-8', delay=True)

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http':
            return await self.app(scope, receive, send)
        started_at, started = time.time(), time.perf_counter()
        supplied = next((v.decode('ascii', errors='ignore') for k, v in scope.get('headers', [])
                         if k.lower() == b'x-cityverse-request-id'), '')
        request_id = supplied if re.fullmatch(r'[A-Za-z0-9_-]{1,64}', supplied) else uuid4().hex
        status, first_byte, completed, outcome = 500, None, False, 'application_error'

        async def timed_send(message):
            nonlocal status, first_byte, completed, outcome
            if message['type'] == 'http.response.start':
                status = message['status']
                first_byte = round((time.perf_counter()-started)*1000, 3)
                headers = [(k, v) for k, v in message.get('headers', [])
                           if k.lower() not in {b'x-cityverse-request-id', b'server-timing'}]
                headers += [(b'x-cityverse-request-id', request_id.encode()),
                            (b'server-timing', f'app;dur={first_byte}'.encode())]
                message = {**message, 'headers': headers}
            await send(message)
            if message['type'] == 'http.response.body' and not message.get('more_body', False):
                completed = True
                outcome = 'http_error' if status >= 400 else 'completed'

        try:
            await self.app(scope, receive, timed_send)
        finally:
            value = dict(schemaVersion='cityverse.http-timing/v1', requestId=request_id,
                startedAt=started_at, finishedAt=time.time(), method=scope.get('method'),
                path=scope.get('path'), status=status, outcome=outcome, responseCompleted=completed,
                applicationMs=first_byte, totalMs=round((time.perf_counter()-started)*1000, 3),
                source='asgi-perf-counter', pid=os.getpid())
            try:
                # Timing persistence must not turn an already completed mutation
                # into an ambiguous HTTP failure if its diagnostic disk fills.
                self.handler.handle(logging.LogRecord('cityverse.http.timing', logging.INFO, '', 0,
                    json.dumps(value, separators=(',', ':'), allow_nan=False), (), None))
            except (OSError, ValueError):
                logging.getLogger(__name__).warning('http.timing_write_failed')
