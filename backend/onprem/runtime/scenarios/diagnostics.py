"""Bounded, payload-free scenario dispatch diagnostics."""
from collections import deque
import json
import logging
import re
from backend.onprem.storage.core.connection import OperationalError
import sys
from uuid import UUID

from backend.onprem.core.errors import ApplicationError, EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable, ReleaseProofBlocked, RoundRuntimeBlocked
from backend.onprem.domain.intents.policy_errors import PolicyBlocked
from backend.onprem.domain.scenarios.demand import BaselineObservationPending, RequestIdConflict, RoundUnavailable
from backend.onprem.core.errors import RoundConflict


def log_failure(error, phase, request_id=None):
    """Bounded source identifiers only; diagnostics cannot change dispatch."""
    try:
        if phase not in {'dispatch_coordinator', 'scheduler_tick', 'workspace_start', 'startup_observation'}:
            return
        def canonical(value):
            if type(value) is not str or len(value) != 36:
                return None
            try:
                parsed = str(UUID(value))
            except ValueError:
                return None
            return parsed if parsed == value else None

        request_id = canonical(request_id)
        error_types = {
            RuntimeError: 'RuntimeError', ValueError: 'ValueError', TypeError: 'TypeError',
            KeyError: 'KeyError', OSError: 'OSError', TimeoutError: 'TimeoutError',
            AttributeError: 'AttributeError', AssertionError: 'AssertionError',
            NotImplementedError: 'NotImplementedError', OperationalError: 'OperationalError',
            json.JSONDecodeError: 'JSONDecodeError', RoundConflict: 'RoundConflict',
            RoundUnavailable: 'RoundUnavailable', RequestIdConflict: 'RequestIdConflict',
            EvidenceConflict: 'EvidenceConflict', EvidenceIntegrityFault: 'EvidenceIntegrityFault',
            RoundRuntimeBlocked: 'RoundRuntimeBlocked', EvidenceUnavailable: 'EvidenceUnavailable',
            ReleaseProofBlocked: 'ReleaseProofBlocked', PolicyBlocked: 'PolicyBlocked',
            ApplicationError: 'ApplicationError',
            BaselineObservationPending: 'BaselineObservationPending',
        }

        def source_frames(exception, limit):
            nonlocal request_id
            frames = deque(maxlen=limit)
            trace = exception.__traceback__
            for _ in range(256):
                if trace is None:
                    break
                frame = trace.tb_frame
                module = frame.f_globals.get('__name__')
                function = frame.f_code.co_name
                filename = frame.f_code.co_filename.replace('\\', '/')
                loaded = sys.modules.get(module) if type(module) is str else None
                source = getattr(loaded, '__file__', None)
                if (type(module) is str and len(module) <= 128
                        and re.fullmatch(r'backend\.onprem(?:\.[A-Za-z_][A-Za-z0-9_]*)+', module)
                        and type(source) is str and filename == source.replace('\\', '/')
                        and any(filename == path or filename.endswith('/' + path)
                                for path in (module.replace('.', '/') + '.py', module.replace('.', '/') + '/__init__.py'))
                        and len(function) <= 64 and (re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', function)
                            or function in {'<module>', '<lambda>', '<listcomp>', '<dictcomp>', '<genexpr>'})):
                    frames.append({'module': module, 'function': function, 'line': trace.tb_lineno})
                    if request_id is None:
                        entry = frame.f_locals.get('entry')
                        if type(entry) is not dict:
                            entries = frame.f_locals.get('entries')
                            entry = entries[0] if type(entries) is list and entries else None
                        if type(entry) is dict:
                            request_id = canonical(entry.get('requestId'))
                trace = trace.tb_next
            return list(frames)

        exceptions, seen = [], set()
        current = error
        while isinstance(current, BaseException) and id(current) not in seen and len(exceptions) < 3:
            seen.add(id(current))
            exceptions.append(current)
            current = current.__cause__ if current.__cause__ is not None else current.__context__
        # Root plus at most two causes/contexts; all layers share eight frames.
        limits = (8,) if len(exceptions) == 1 else (4, 4) if len(exceptions) == 2 else (4, 2, 2)
        frames, chain = [], []
        for exception, limit in zip(exceptions, limits):
            selected = source_frames(exception, limit)
            detail = {'errorType': error_types.get(type(exception), 'UnknownError'),
                      'frameStart': len(frames), 'frameCount': len(selected)}
            if isinstance(exception, ApplicationError) and exception.code in {
                    'scenario.startup_observation_failed', 'scenario.city_observation_unavailable',
                    'scenario.city_observation_timeout'}:
                detail['reasonCode'] = exception.code
            elif type(exception) is EvidenceUnavailable and exception.args == ('Host admission writer is busy',):
                detail['reasonCode'] = 'host_admission_writer_busy'
            chain.append(detail)
            frames.extend(selected)
        logging.getLogger('uvicorn.error').warning(
            'scenario.scheduler_failure phase=%s errorType=%s requestId=%s exceptionChain=%s frames=%s',
            phase, error_types.get(type(error), 'UnknownError'), request_id or '-',
            json.dumps(chain, separators=(',', ':')), json.dumps(frames, separators=(',', ':')))
    except Exception:
        pass  # Logging failure must preserve the original exception and mutation.
