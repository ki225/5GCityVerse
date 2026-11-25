"""Health and runtime status routes."""

from starlette.routing import Route
from starlette.responses import Response


async def live(_request):
    """Uvicorn serves requests after ASGI lifespan startup completes."""
    return Response('ok\n', media_type='text/plain', headers={'Cache-Control': 'no-store'})


def routes(network):
    return [
        Route('/livez', live, methods=['GET']),
        Route('/health', network.health, methods=['GET']),
        Route('/api/runtime/status', network.runtime_status, methods=['GET']),
    ]
