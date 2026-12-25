import ipaddress
import re

from starlette.responses import JSONResponse

_LOCAL_HOST = re.compile(r'(localhost|127(\.\d{1,3}){3}|\[::1\])(:\d{1,5})?', re.IGNORECASE)
_APPROVALS = ('/api/ai/approval', '/api/ai/agents', '/api/ai/control')


def _loopback_peer(client):
    try:
        address = ipaddress.ip_address(client[0])
    except (TypeError, ValueError, IndexError):
        return False
    return (getattr(address, 'ipv4_mapped', None) or address).is_loopback


class OperatorAccess:
    def __init__(self, app, *, origins):
        self.app = app
        self.origins = frozenset(origins)

    def _allowed(self, scope):
        headers = scope.get('headers', [])
        hosts = [v.decode('latin-1') for k, v in headers if k.lower() == b'host']
        origins = [v.decode('latin-1') for k, v in headers if k.lower() == b'origin']
        if len(origins) > 1 or any(origin not in self.origins for origin in origins):
            return False
        method = scope.get('method', 'GET')
        if 'user' in scope or 'auth' in scope:
            if method == 'POST' and scope['path'] in _APPROVALS:
                required = 'cityverse:approve'
            elif method in ('GET', 'HEAD'):
                required = 'cityverse:read'
            else:
                required = 'cityverse:operate'
            return (getattr(scope.get('user'), 'is_authenticated', False) is True
                    and required in getattr(scope.get('auth'), 'scopes', ()))
        if not (_loopback_peer(scope.get('client')) and len(hosts) == 1 and _LOCAL_HOST.fullmatch(hosts[0])):
            return False
        return all(_LOCAL_HOST.fullmatch(origin.partition('://')[2]) for origin in origins)

    async def __call__(self, scope, receive, send):
        if scope['type'] not in ('http', 'websocket') or not scope['path'].startswith('/api/'):
            return await self.app(scope, receive, send)
        method = scope.get('method')
        preflight = method == 'OPTIONS' and any(k.lower() == b'access-control-request-method'
                                                for k, _ in scope.get('headers', []))
        live = method in ('GET', 'HEAD') and scope['path'] == '/api/system/live'
        if preflight or live or self._allowed(scope):
            return await self.app(scope, receive, send)
        if scope['type'] == 'websocket':
            return await send({'type': 'websocket.close', 'code': 1008})
        response = JSONResponse({'error': 'ACCESS_DENIED', 'detail': 'Caller is not permitted'},
                                status_code=403, headers={'Cache-Control': 'no-store'})
        await response(scope, receive, send)
