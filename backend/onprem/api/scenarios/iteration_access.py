"""Authorization for the operator's pause/resume command only."""
import hmac
import ipaddress
import os
import re

from starlette.middleware.cors import CORSMiddleware

from backend.onprem.core.errors import ApplicationError


def scoped_cors(app, *, allow_headers, **options):
    default = CORSMiddleware(app, allow_headers=allow_headers, **options)
    control = CORSMiddleware(app, allow_headers=[*allow_headers, 'Authorization'], **options)

    async def dispatch(scope, receive, send):
        handler = control if scope.get('path') == '/api/scenarios/iteration-control' else default
        await handler(scope, receive, send)

    return dispatch


def _direct_local(request):
    if (request.scope.get('scheme') != 'http' or not request.client or not request.scope.get('server')
            or any(k in ('forwarded', 'via', 'x-real-ip') or k.startswith('x-forwarded-') for k in request.headers)):
        return False
    try:
        host, port = request.scope['server']
        return (ipaddress.ip_address(request.client.host).is_loopback and ipaddress.ip_address(host).is_loopback
                and (request.url.hostname == 'localhost' or ipaddress.ip_address(request.url.hostname).is_loopback)
                and (request.url.port or 80) == port)
    except (ValueError, TypeError):
        return False


def require_operator(request, allowed_origins=()):
    """Only a trusted ASGI identity with the control scope or an explicitly configured bearer credential."""
    scope = request.scope
    principal = scope.get('user')
    permissions = getattr(scope.get('auth'), 'scopes', ())
    if (getattr(principal, 'is_authenticated', False) is True and isinstance(permissions, (tuple, list, set, frozenset))
            and 'scenario:control' in permissions):
        origins = request.headers.getlist('origin')
        if origins and (len(origins) != 1 or origins[0] in ('null', '*')
                        or (origins[0] != f"{request.url.scheme}://{request.url.netloc}" and origins[0] not in allowed_origins)):
            raise ApplicationError(403, 'scenario.operator_denied', 'Operator origin mismatch')
        return
    expected = os.environ.get('CITYVERSE_OPERATOR_TOKEN', '')
    if not re.fullmatch(r'[a-zA-Z0-9._~+/-]{32,128}={0,2}', expected):
        raise ApplicationError(403, 'scenario.operator_unavailable', 'Operator authorization is not configured')
    if scope.get('scheme') != 'https' and not _direct_local(request):
        raise ApplicationError(403, 'scenario.secure_control_required', 'Secure operator transport required')
    headers = request.headers.getlist('authorization')
    if (len(headers) != 1 or not headers[0].isascii()
            or not hmac.compare_digest(headers[0], 'Bearer ' + expected)):
        raise ApplicationError(403, 'scenario.operator_denied', 'Operator authorization required')
