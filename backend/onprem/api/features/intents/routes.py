"""Intent and operation HTTP route declarations."""

from starlette.routing import Route


def routes(controller):
    return [
        Route('/api/intents', controller.create, methods=['POST']),
        Route('/api/intents', controller.list, methods=['GET']),
        Route('/api/intents/{intent_id:str}', controller.get, methods=['GET']),
        Route('/api/intents/{intent_id:str}', controller.update, methods=['PATCH']),
        Route('/api/intents/{intent_id:str}/reconcile', controller.reconcile, methods=['POST']),
        Route('/api/intents/{intent_id:str}/recover-baseline-preparation', controller.recover_baseline_preparation, methods=['POST']),
        Route('/api/intents/{intent_id:str}/release', controller.release, methods=['POST']),
        Route('/api/intents/{intent_id:str}/population', controller.population, methods=['POST']),
        Route('/api/intents/{intent_id:str}/members', controller.members, methods=['GET']),
        Route('/api/operations/{operation_id:str}', controller.operation, methods=['GET']),
        Route('/api/capabilities', controller.capabilities, methods=['GET']),
    ]
