"""HTTP adapter for session-scoped event publication."""
from starlette.websockets import WebSocketDisconnect


class WebSocketPublisher:
    def __init__(self):
        self.connections = {}

    async def publish(self, message, session_id=''):
        for socket, owner in list(self.connections.items()):
            if session_id and owner and owner != session_id:
                continue
            try:
                await socket.send_json(message)
            except (RuntimeError, WebSocketDisconnect):
                self.connections.pop(socket, None)
