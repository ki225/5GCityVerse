"""Main application WebSocket route."""

from starlette.routing import WebSocketRoute


def routes(network):
    return [WebSocketRoute('/ws', network.websocket_endpoint)]
