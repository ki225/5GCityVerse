"""Select or read the serving UPF for one PDU session."""
import json
from urllib.request import Request, build_opener, ProxyHandler
from backend.onprem.runtime.clients.native_http import NoRedirect as _NoRedirect

class NativeSmfUpfClient:
    """Fixed-origin bounded client for the local native SMF extension."""
    def __init__(self, origin, *, timeout=5, opener=None):
        from urllib.parse import urlsplit
        parsed = urlsplit(origin)
        if (parsed.scheme not in {'http', 'https'} or not parsed.hostname or parsed.username
                or parsed.password or parsed.path not in {'', '/'} or parsed.query
                or parsed.fragment or not 0 < timeout <= 10):
            raise ValueError('Fixed native SMF origin and bounded timeout required')
        self.origin, self.timeout = origin.rstrip('/'), timeout
        self.opener = opener or build_opener(ProxyHandler({}), _NoRedirect())

    def select_session(self, payload):
        request = Request(self.origin + '/nsmf-oam/v1/session-selection', method='POST',
                          headers={'Content-Type': 'application/json'}, data=json.dumps(payload).encode())
        with self.opener.open(request, timeout=self.timeout) as response:
            return json.loads(response.read(1_048_577))
