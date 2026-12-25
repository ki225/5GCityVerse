import asyncio
import unittest
from types import SimpleNamespace

from backend.onprem.governance.access import OperatorAccess

ORIGIN = 'http://localhost:5173'
REMOTE = ('192.0.2.1', 4000)


class OperatorAccessTest(unittest.TestCase):
    def passes(self, *, kind='http', method='GET', path='/api/system/health', client=('127.0.0.1', 4000),
               host='127.0.0.1:8000', origin=None, extra=(), **auth):
        reached, sent = [], []

        async def app(scope, receive, send):
            reached.append(True)

        async def send(message):
            sent.append(message)

        headers = [(b'host', host.encode()), *extra]
        if origin:
            headers.append((b'origin', origin.encode()))
        scope = dict(type=kind, path=path, client=client, headers=headers, **auth)
        if kind == 'http':
            scope['method'] = method
        asyncio.run(OperatorAccess(app, origins=[ORIGIN, 'http://ui.example'])(scope, None, send))
        if not reached:
            expected = 'websocket.close' if kind == 'websocket' else 'http.response.start'
            self.assertEqual(sent[0]['type'], expected)
        return bool(reached)

    def signed_in(self, *scopes, authenticated=True):
        return dict(user=SimpleNamespace(is_authenticated=authenticated),
                    auth=SimpleNamespace(scopes=list(scopes)))

    def test_loopback_operator(self):
        self.assertTrue(self.passes())
        self.assertTrue(self.passes(method='POST', path='/api/ai/approval', origin=ORIGIN))
        self.assertTrue(self.passes(client=('::1', 4000), host='[::1]:8000'))
        self.assertTrue(self.passes(kind='websocket', origin=ORIGIN))

    def test_anonymous_rejections(self):
        for kind in ('http', 'websocket'):
            self.assertFalse(self.passes(kind=kind, client=REMOTE))
            self.assertFalse(self.passes(kind=kind, client=None))
            self.assertFalse(self.passes(kind=kind, host='attacker.example'))
            self.assertFalse(self.passes(kind=kind, host='localhost.attacker.example'))
            self.assertFalse(self.passes(kind=kind, origin='http://attacker.example'))
            self.assertFalse(self.passes(kind=kind, origin='http://ui.example'))
        self.assertFalse(self.passes(extra=[(b'host', b'attacker.example')]))
        self.assertFalse(self.passes(client=REMOTE, extra=[(b'x-forwarded-for', b'127.0.0.1')]))

    def test_failed_authentication_never_falls_back(self):
        self.assertFalse(self.passes(**self.signed_in('cityverse:read', authenticated=False)))
        self.assertFalse(self.passes(user=SimpleNamespace(is_authenticated=False)))
        self.assertFalse(self.passes(**self.signed_in()))

    def test_authenticated_scopes(self):
        def remote(scope, **request):
            return self.passes(client=REMOTE, host='ui.example', **request, **self.signed_in(scope))

        self.assertTrue(remote('cityverse:read'))
        self.assertTrue(remote('cityverse:read', kind='websocket'))
        self.assertFalse(remote('cityverse:read', method='POST', path='/api/intents/submit'))
        self.assertTrue(remote('cityverse:operate', method='POST', path='/api/intents/submit'))
        for path in ('/api/ai/approval', '/api/ai/agents'):
            self.assertFalse(remote('cityverse:operate', method='POST', path=path))
            self.assertTrue(remote('cityverse:approve', method='POST', path=path))
        self.assertFalse(remote('cityverse:read', origin='http://attacker.example'))

    def test_open_requests(self):
        self.assertTrue(self.passes(path='/api/system/live', client=REMOTE))
        self.assertTrue(self.passes(method='OPTIONS', client=REMOTE,
                                    extra=[(b'access-control-request-method', b'POST')]))
        self.assertFalse(self.passes(method='OPTIONS', client=REMOTE))


if __name__ == '__main__':
    unittest.main()
