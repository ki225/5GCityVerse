"""Current topology and city presentation routes."""

from starlette.routing import Route


def routes(topology, infra, observability):
    return [
        Route('/api/onprem/topology', topology.status, methods=['GET']),
        Route('/api/onprem/city-infra', infra.status, methods=['GET']),
        Route('/api/onprem/city-observability', observability.status, methods=['GET']),
    ]
