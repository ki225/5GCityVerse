"""Select or read the serving UPF for one PDU session."""
import json
from urllib.error import HTTPError
from urllib.request import Request, build_opener, ProxyHandler
from backend.onprem.core import agent_gateway
from backend.onprem.runtime.clients.http_transport import NoRedirect as _NoRedirect

class SmfConflict(RuntimeError):
    """The SMF answered 409: the expected version no longer matches (it gives no reason, so the caller re-reads)."""


class SmfControlError(RuntimeError):
    """The SMF refused or could not answer a upf-control request."""


class SmfUpfClient:
    """Fixed-origin bounded client for the local SMF extension."""
    def __init__(self, origin, *, timeout=5, opener=None):
        from urllib.parse import urlsplit
        parsed = urlsplit(origin)
        if (parsed.scheme not in {'http', 'https'} or not parsed.hostname or parsed.username
                or parsed.password or parsed.path not in {'', '/'} or parsed.query
                or parsed.fragment or not 0 < timeout <= 10):
            raise ValueError('Fixed SMF origin and bounded timeout required')
        self.origin, self.timeout = origin.rstrip('/'), timeout
        self.opener = opener or build_opener(ProxyHandler({}), _NoRedirect())

    def select_session(self, payload):
        with agent_gateway.attempt('http', 'smf.session-selection') as attempt:
            request = Request(self.origin + '/nsmf-oam/v1/session-selection', method='POST',
                              headers={'Content-Type': 'application/json', **attempt.headers}, data=json.dumps(payload).encode())
            with self.opener.open(request, timeout=self.timeout) as response:
                return json.loads(response.read(1_048_577))

    def _call(self, route, value=None):
        data = None if value is None else json.dumps(value, allow_nan=False).encode()
        try:
            with agent_gateway.attempt('http', 'smf.' + route) as attempt:
                request = Request(self.origin + '/nsmf-oam/v1/' + route, method='GET' if value is None else 'POST',
                                  headers={'Content-Type': 'application/json', **attempt.headers}, data=data)
                with self.opener.open(request, timeout=self.timeout) as response:
                    result = json.loads(response.read(1_048_577))
        except HTTPError as error:
            if error.code == 409:
                raise SmfConflict(route) from None
            raise SmfControlError(f'{route}: HTTP {error.code}') from None
        except (OSError, ValueError) as error:
            raise SmfControlError(f'{route}: {type(error).__name__}') from None
        if not isinstance(result, dict):
            raise SmfControlError(f'{route}: unexpected answer')
        return result

    def capabilities(self):
        return self._call('upf-control-capability')

    def read(self, target):
        return self._call('upf-control/read', dict(targetId=target))

    @staticmethod
    def _authority(target, owner, operation, expected):
        return dict(targetId=target, ownerId=owner, operationId=operation, expectedVersion=expected)

    def register(self, target, owner, operation, expected):
        return self._call('upf-control/register', self._authority(target, owner, operation, expected))

    def selection(self, target, accepting, owner, operation, expected):
        return self._call('upf-control/selection', dict(self._authority(target, owner, operation, expected),
                                                        accepting=bool(accepting)))

    def unregister(self, target, owner, operation, expected):
        return self._call('upf-control/unregister', self._authority(target, owner, operation, expected))
