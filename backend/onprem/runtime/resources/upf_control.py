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

    def _read(self, path, payload=None):
        """One bounded JSON read; a POST when there is a payload."""
        label = 'smf.sm-context-inventory' if payload is None else 'smf.upf-control/read'
        with agent_gateway.attempt('http', label) as attempt:
            headers = dict(attempt.headers)
            if payload is not None:
                headers['Content-Type'] = 'application/json'
            target = Request(self.origin + path, headers=headers,
                             data=json.dumps(payload).encode() if payload is not None else None)
            with self.opener.open(target, timeout=self.timeout) as response:
                body = response.read(1_048_577)
        if len(body) > 1_048_576:
            raise ValueError('Native SMF response exceeds bound')
        return json.loads(body)

    def session_inventory(self):
        """{(SUPI, PDU Session ID as decimal string)} of every SM context; raises unless the census is complete."""
        value = self._read('/nsmf-oam/v1/sm-contexts')
        rows = value['Contexts']
        # Local contract of the CityVerse SMF extension, not a 3GPP service operation.
        if (value['SchemaVersion'] != 'cityverse.smf-oam/v2' or value['InventoryComplete'] is not True
                or value['Consistency'] != 'atomic-membership-and-projection' or type(rows) is not list
                or type(value['Count']) is not int or value['Count'] != len(rows)
                or any(type(row['Supi']) is not str or not row['Supi'] or type(row['PDUSessionID']) is not str
                       or not row['PDUSessionID'].isdecimal() for row in rows)):
            raise ValueError('Incomplete or malformed SM context inventory')
        return {(row['Supi'], row['PDUSessionID']) for row in rows}

    def select_session(self, payload):
        with agent_gateway.attempt('http', 'smf.session-selection') as attempt:
            request = Request(self.origin + '/nsmf-oam/v1/session-selection', method='POST',
                              headers={'Content-Type': 'application/json', **attempt.headers}, data=json.dumps(payload).encode())
            with self.opener.open(request, timeout=self.timeout) as response:
                return json.loads(response.read(1_048_577))

    def upf_view(self, target):
        """The SMF's view of one UPF, shape-checked; `complete` stays the caller's to require."""
        value = self._read('/nsmf-oam/v1/upf-control/read', {'targetId': target})
        flags = ('complete', 'registered', 'pfcp_associated', 'accepting', 'services_complete')
        # Local contract of the CityVerse SMF extension. PDU Session ID range: TS 24.007 §11.2.3.1b.
        if (type(value) is not dict or value.get('source') != 'native-smf-upf/v1' or value.get('target_id') != target
                or any(type(value.get(k)) is not bool for k in flags)
                or any(type(value.get(k)) is not list or any(type(row) is not dict for row in value[k])
                       for k in ('sessions', 'services'))
                or any(type(s.get('supi')) is not str or not s['supi'] or type(s.get('sessionId')) is not int
                       or not 1 <= s['sessionId'] <= 15 for s in value['sessions'])
                or any(type(s.get('sst')) is not int or not 0 <= s['sst'] <= 255 or type(s.get('sd')) is not str
                       or type(s.get('dnn')) is not str or not s['dnn'] for s in value['services'])):
            raise ValueError('Malformed UPF view')
        return value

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
