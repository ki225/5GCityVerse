"""In-process AF notification endpoint for the one active PCC demand (h2c, PCF peers only).

Spec: TS 29.514 §4.2.2.2 (notifUri is provided at creation), §4.2.5.3 (the PCF sends
POST {notifUri}/terminate, the AF answers 204 and then deletes the context), §5.5.3 (resource URI of that
notification), §5.6 (TerminationInfo), TS 29.500 §5.2.1 (SBI over HTTP/2; h2c without TLS).
Local policy, not 3GPP: one listener per process, bound only to the host address that routes to the PCF
Pod (single node, private /16 Pod network), port 9082, a random per-listener path token, live PCF Pod IPs as the
only peers, only PDU_SESSION_TERMINATION is accepted, and the body's URI is never used as a target.
"""
import asyncio
import ipaddress
import json
import logging
import secrets
import socket

_PORT, _LIMIT = 9082, 65536
_PCF_LABEL = ('app.kubernetes.io/name', 'free5gc-pcf')


def _pcf_ips(cache):
    return {str(ipaddress.ip_address(pod['status']['podIP'])) for pod in cache.list('Pod')
            if pod['metadata'].get('labels', {}).get(_PCF_LABEL[0]) == _PCF_LABEL[1]
            and not pod['metadata'].get('deletionTimestamp') and pod.get('status', {}).get('podIP')}


def _local_address(peer):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        probe.connect((peer, 8080))  # UDP connect only selects the route; nothing is sent.
        address = probe.getsockname()[0]
    # Local policy: never bind a LAN or public interface when this host is not on the Pod network.
    network = ipaddress.ip_network(address + '/16', strict=False)
    if not network.is_private or ipaddress.ip_address(peer) not in network:
        raise RuntimeError('This host has no address on the PCF Pod network')
    return address


class PccCallback:
    def __init__(self):
        self._key = self._server = self._stop = self.uri = None
        self._tasks = set()

    async def start(self, key, cache, session_id, terminated):
        """Listen for `key` and return its notifUri.

        session_id(): awaitable of the stored AppSessionId. terminated(): coroutine run after the 204;
        it is detached because it needs locks that the caller of this listener may hold.
        """
        from hypercorn.asyncio import serve
        from hypercorn.config import Config
        await self.close()
        await cache.wait_for(lambda c: 'Pod' in c.synced, 15)
        peers = _pcf_ips(cache)
        if not peers:
            raise RuntimeError('No live PCF Pod')
        address = _local_address(min(peers))
        path = '/pcc/' + secrets.token_urlsafe(24)

        async def app(scope, receive, send):
            if scope['type'] == 'lifespan':
                while True:
                    kind = (await receive())['type']
                    await send({'type': kind + '.complete'})
                    if kind == 'lifespan.shutdown':
                        return
            if scope['type'] != 'http':
                return

            async def reply(code):
                await send({'type': 'http.response.start', 'status': code, 'headers': [(b'content-length', b'0')]})
                await send({'type': 'http.response.body', 'body': b''})

            try:
                # Read the bounded body before replying. Hypercorn can otherwise close
                # an HTTP/2 stream while its final DATA frame is still arriving.
                body = bytearray()
                async with asyncio.timeout(10):
                    while True:
                        message = await receive()
                        if message['type'] != 'http.request':
                            return
                        body.extend(message.get('body', b''))
                        if len(body) > _LIMIT:
                            return await reply(413)
                        if not message.get('more_body'):
                            break
                # The real socket peer; X-Forwarded-* is never read.
                if (scope.get('client') or ('',))[0] not in _pcf_ips(cache):
                    return await reply(403)
                if scope.get('query_string') or scope.get('path') != path + '/terminate':
                    return await reply(404)
                if scope.get('method') != 'POST':
                    return await reply(405)
                info = json.loads(body)
                if (not isinstance(info, dict) or info.get('termCause') != 'PDU_SESSION_TERMINATION'
                        or not isinstance(info.get('resUri'), str)):
                    return await reply(400)
                session = await session_id()
                # Only the resource id is compared: the PCF may name itself by Pod IP or Service host.
                if not session or not info['resUri'].endswith('/npcf-policyauthorization/v1/app-sessions/' + session):
                    return await reply(404)
                await reply(204)
                task = asyncio.create_task(terminated())
                self._tasks.add(task)
                task.add_done_callback(self._finished)
            except (ValueError, TimeoutError):
                await reply(400)
            except Exception as error:
                logging.getLogger(__name__).warning('PCC callback: %s', type(error).__name__)
                await reply(503)

        # Reuse a previous round's TIME_WAIT socket on Linux, never a live listener.
        listener = socket.create_server((address, _PORT))
        config = Config()
        config.bind = [f'fd://{listener.detach()}']  # Hypercorn owns and closes the socket.
        config.accesslog = config.errorlog = None
        config.graceful_timeout = 1
        self._stop = asyncio.Event()
        self._server = asyncio.create_task(serve(app, config, shutdown_trigger=self._stop.wait))
        self._key, self.uri = key, f'http://{address}:{_PORT}{path}'
        return self.uri

    def _finished(self, task):
        self._tasks.discard(task)
        if not task.cancelled() and task.exception():
            logging.getLogger(__name__).warning('PCC termination: %s', type(task.exception()).__name__)

    async def close(self, key=None):
        """Release the port. `key` limits this to the listener of that demand."""
        if not self._server or (key and key != self._key):
            return
        server, self._server, self._key, self.uri = self._server, None, None, None
        self._stop.set()
        for result in await asyncio.gather(server, return_exceptions=True):
            if isinstance(result, Exception):
                logging.getLogger(__name__).warning('PCC callback server: %s', type(result).__name__)

    async def shutdown(self):
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.close()
