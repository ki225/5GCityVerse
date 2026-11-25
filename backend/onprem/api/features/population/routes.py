"""Resident population, bootstrap, and UE routes."""

from starlette.routing import Route


def population_routes(population):
    return [
        Route('/api/onprem/population', population.status, methods=['GET']),
        Route('/api/onprem/population/initialize', population.initialize, methods=['POST']),
        Route('/api/onprem/population/delete', population.delete, methods=['POST']),
    ]


def bootstrap_routes(ues):
    return [
        Route('/api/onprem/bootstrap', ues.bootstrap_status, methods=['GET']),
        Route('/api/onprem/bootstrap/start', ues.bootstrap_start, methods=['POST']),
    ]


def ue_routes(ues):
    return [
        Route('/api/onprem/ue', ues.status, methods=['GET']),
        Route('/api/onprem/ue/status', ues.status, methods=['GET']),
        Route('/api/onprem/ue', ues.desired, methods=['POST']),
    ]
