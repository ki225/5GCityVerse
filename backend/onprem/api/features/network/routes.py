"""Network status and metrics routes."""

from starlette.routing import Route


def routes(network):
    return [
        Route('/network/slices', network.slices, methods=['GET']),
        Route('/metrics/current', network.metrics, methods=['GET']),
        Route('/free5gc/status', network.free5gc, methods=['GET']),
    ]
