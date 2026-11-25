"""Continuous city allocation HTTP route declarations."""

from starlette.routing import Route


def routes(controller):
    base = '/api/onprem/city-allocations'
    item = base + '/{allocation_id:str}'
    return [
        Route(base, controller.create, methods=['POST']),
        Route(item, controller.get, methods=['GET']),
        Route(item + '/demands', controller.submit_demand, methods=['POST']),
        Route(item + '/context', controller.context, methods=['GET']),
        Route(item + '/reconcile', controller.reconcile, methods=['POST']),
        Route(item + '/demands/{demand_id:str}/stop', controller.stop_demand, methods=['POST']),
        Route(item + '/release', controller.release, methods=['POST']),
        Route(item + '/operations/{operation_id:str}/recover', controller.recover, methods=['POST']),
    ]
