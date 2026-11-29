"""Handle and time requests at the shared HTTP boundary."""
import json
from backend.onprem.core.errors import ContractError


def _size_error():
    return ContractError('Request exceeds transport size limit')


async def bounded_request_body(request, *, max_bytes=65536, size_error=_size_error, buffered=False):
    if buffered:
        content = await request.body()
        if len(content) > max_bytes:
            raise size_error()
        return content
    content = bytearray()
    async for chunk in request.stream():
        content.extend(chunk)
        if len(content) > max_bytes:
            raise size_error()
    return bytes(content)


def decode_request_json(content, *, object_error=None):
    value = json.loads(content)
    if object_error is not None and not isinstance(value, dict):
        raise object_error()
    return value


async def json_request_body(request):
    return decode_request_json(await bounded_request_body(request),
        object_error=lambda: ContractError('Request must be an object'))


def required_id(value, name):
    from backend.onprem.core.errors import ApplicationError
    if not isinstance(value, str) or not value.strip():
        raise ApplicationError(400, 'INVALID_REQUEST', f'A single nonempty {name} is required')
    return value


def query_id(request, name):
    values = request.query_params.getlist(name)
    return required_id(values[0] if len(values) == 1 else None, name)


async def command_body(request, *, max_bytes=65536, workspace_demands=False):
    from backend.onprem.core.errors import ApplicationError
    from backend.onprem.domain.intents.city_resolution import decode_city_demand_json
    try:
        value = decode_city_demand_json(await bounded_request_body(request, max_bytes=max_bytes),
                                        workspace_demands=workspace_demands)
        if not isinstance(value, dict):
            raise ValueError
        return value
    except (ValueError, UnicodeError):
        raise ApplicationError(400, 'INVALID_REQUEST', 'A bounded JSON object is required') from None

LOCAL_OPERATOR = 'local-operator'

from starlette.responses import JSONResponse


def json_error(status, error, detail):
    from backend.onprem.core.errors import EVIDENCE_RETRY_AFTER_SECONDS
    headers = {'Retry-After': str(EVIDENCE_RETRY_AFTER_SECONDS)} if error == 'EVIDENCE_UNAVAILABLE' else None
    return JSONResponse({"error": error, "detail": detail}, status_code=status, headers=headers)


async def application_error_handler(_request, error):
    if getattr(error, 'limits', None) is not None:
        return JSONResponse({'error': error.code, 'detail': error.detail, 'limits': error.limits}, status_code=error.status)
    return json_error(error.status, error.code, error.detail)


async def attachment_definition_error_handler(_request, error):
    return json_error(400, error.code, error.detail)


def domain_error_handler(status, code, detail):
    async def handler(_request, _error):
        return json_error(status, code, detail)
    return handler


def domain_error_handlers():
    """One handler per errors.HTTP_STATUS entry (Starlette matches by exception MRO)."""
    from backend.onprem.core.errors import HTTP_STATUS
    return {error: domain_error_handler(*row) for error, row in HTTP_STATUS.items()}

import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import time
from uuid import uuid4
from urllib.parse import parse_qs

from backend.onprem.orchestration.commission.admission import _ADMISSION_CONTEXT, _AdmissionTiming, _current_task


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
        admission, admission_token = None, None
        if scope.get('method') == 'POST' and scope.get('path') == '/api/scenarios/start':
            try:
                admission = _AdmissionTiming(started,_current_task())
                admission_token = _ADMISSION_CONTEXT.set(admission)
            except Exception:
                admission = None
        request_view = None
        if scope.get('path') == '/api/scenarios/current':
            try:
                query = parse_qs(scope.get('query_string', b'').decode('ascii', errors='replace'),
                    keep_blank_values=True, max_num_fields=32)
                candidate = query.get('view', ['full'])[-1]
                request_view = candidate if candidate in {'full', 'summary'} else 'invalid'
            except ValueError:
                request_view = 'invalid'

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
            if admission is not None:
                try:
                    value.update(admission.close())
                except Exception:
                    admission.closed = True
                    value['admissionSpansTruncated'] = True
                finally:
                    if admission_token is not None:
                        try:
                            _ADMISSION_CONTEXT.reset(admission_token)
                        except Exception:
                            pass
            if request_view is not None:
                value['requestView'] = request_view
            try:
                # Timing persistence must not turn an already completed mutation
                # into an ambiguous HTTP failure if its diagnostic disk fills.
                self.handler.handle(logging.LogRecord('cityverse.http.timing', logging.INFO, '', 0,
                    json.dumps(value, separators=(',', ':'), allow_nan=False), (), None))
            except (OSError, ValueError):
                logging.getLogger('backend.onprem.api.common.request_timing').warning('http.timing_write_failed')
