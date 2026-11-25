"""Scenario submission, progress, and result routes."""

from starlette.routing import Route


def routes(scenarios):
    return [
        Route('/api/onprem/scenario-rounds/current', scenarios.current, methods=['GET']),
        Route('/api/onprem/scenario-rounds/queue', scenarios.queue, methods=['GET']),
        Route('/api/onprem/scenario-rounds/queue/{queue_id:str}/cancel', scenarios.cancel_queued, methods=['POST']),
        Route('/api/onprem/service-profiles', scenarios.service_capabilities, methods=['GET']),
        Route('/api/onprem/scenario-rounds/preview', scenarios.preview, methods=['POST']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/sla', scenarios.sla, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/resources', scenarios.resources, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/readiness', scenarios.readiness, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/connection-progress', scenarios.connection_progress, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/observability', scenarios.observability, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/observation-view', scenarios.observation_view, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/action-evidence', scenarios.action_evidence, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/action-logs', scenarios.action_logs, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/events', scenarios.observation_events, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/measurements', scenarios.observation_measurements, methods=['GET']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/measurement-timings', scenarios.measurement_timings, methods=['GET']),
        Route('/api/onprem/scenario-rounds', scenarios.start, methods=['POST']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/cancel', scenarios.cancel, methods=['POST']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/ai/retry', scenarios.retry_iterations, methods=['POST']),
        Route('/api/onprem/scenario-rounds/{round_id:str}/startup/reconcile', scenarios.reconcile_startup, methods=['POST']),
    ]
