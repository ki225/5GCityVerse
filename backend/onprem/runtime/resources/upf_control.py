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

    def _read(self, path, payload=None):
        """One bounded JSON read; a POST when there is a payload."""
        target = self.origin + path
        if payload is not None:
            target = Request(target, method='POST', headers={'Content-Type': 'application/json'},
                             data=json.dumps(payload).encode())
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
        value = self._read('/nsmf-oam/v1/session-selection', payload)
        if type(value) is not dict or any(type(value.get(k)) is not str or not value[k] for k in ('name', 'upfId')):
            raise ValueError('Malformed session selection')
        return value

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
