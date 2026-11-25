"""City topology and placement HTTP route declarations."""

from starlette.routing import Route


def routes(controller):
    return [
        Route('/api/onprem/city-topology', controller.topology, methods=['GET']),
        Route('/api/onprem/city-topology', controller.update_topology, methods=['PUT']),
        Route('/api/intents/{intent_id:str}/placement-context', controller.context_view, methods=['GET']),
        Route('/api/intents/{intent_id:str}/placement-reconcile', controller.reconcile_ai, methods=['POST']),
        Route('/api/intents/{intent_id:str}/placement-plans', controller.create_plan, methods=['POST']),
        Route('/api/intents/{intent_id:str}/placement-plans/{plan_id:str}', controller.get_plan, methods=['GET']),
        Route('/api/intents/{intent_id:str}/placement-plans/{plan_id:str}/execute', controller.execute, methods=['POST']),
    ]
