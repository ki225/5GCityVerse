"""Construct the public ASGI application and register its routes."""
from starlette.routing import Route, WebSocketRoute
from starlette.responses import Response


async def live(_request):
    """Uvicorn serves requests after ASGI lifespan startup completes."""
    return Response('ok\n', media_type='text/plain', headers={'Cache-Control': 'no-store'})


def routes(*, network, topology, observations, city_infra, city_observability, population,
           bootstrap, drafts, scenarios, intents, agents, monitoring, system):
    return [
        Route('/api/system/state', system.state, methods=['GET']),
        Route('/api/system/live', live, methods=['GET']),
        Route('/api/observability/events', monitoring.events, methods=['GET']),
        Route('/api/observability/logs', monitoring.logs, methods=['GET']),
        Route('/api/observability/metrics', monitoring.metrics, methods=['GET']),
        Route('/api/observability/experiments', monitoring.experiments, methods=['GET']),
        Route('/api/system/health', network.health, methods=['GET']),
        WebSocketRoute('/api/system/stream', network.websocket_endpoint),
        Route('/api/network/metrics', network.metrics, methods=['GET']),
        Route('/api/network/core-status', network.free5gc, methods=['GET']),
        Route('/api/network/topology', topology.status, methods=['GET']),
        Route('/api/network/daily-observation', observations.daily_observation, methods=['GET']),
        Route('/api/network/analyze-daily-trend', observations.daily_trend, methods=['POST']),
        Route('/api/city/infra', city_infra.status, methods=['GET']),
        Route('/api/city/observability', city_observability.status, methods=['GET']),
        Route('/api/city/population', population.status, methods=['GET']),
        Route('/api/city/bootstrap-status', bootstrap.bootstrap_status, methods=['GET']),
        Route('/api/city/start-bootstrap', bootstrap.bootstrap_start, methods=['POST']),
        Route('/api/scenarios/demand-catalog', drafts.catalog, methods=['GET']),
        Route('/api/scenarios/intent-draft', drafts.intent_draft, methods=['POST']),
        Route('/api/scenarios/create-draft', drafts.create, methods=['POST']),
        Route('/api/scenarios/draft', drafts.get, methods=['GET']),
        Route('/api/scenarios/update-draft', drafts.update, methods=['POST']),
        Route('/api/scenarios/freeze', drafts.freeze, methods=['POST']),
        Route('/api/scenarios/start', drafts.start, methods=['POST']),
        Route('/api/scenarios/submit', drafts.submit, methods=['POST']),
        Route('/api/scenarios/draft-from-round', drafts.draft_from_round, methods=['POST']),
        Route('/api/scenarios/draft-diff', drafts.draft_diff, methods=['GET']),
        Route('/api/scenarios/current', scenarios.current, methods=['GET']),
        Route('/api/scenarios/queue', scenarios.queue, methods=['GET']),
        Route('/api/scenarios/cancel-queued', scenarios.cancel_queued, methods=['POST']),
        Route('/api/scenarios/service-profiles', scenarios.service_capabilities, methods=['GET']),
        Route('/api/scenarios/readiness', scenarios.readiness, methods=['GET']),
        Route('/api/scenarios/connection-progress', scenarios.connection_progress, methods=['GET']),
        Route('/api/scenarios/observation-view', scenarios.observation_view, methods=['GET']),
        Route('/api/scenarios/traffic-query', scenarios.traffic_query, methods=['POST']),
        Route('/api/scenarios/decision-history', scenarios.decision_history, methods=['GET']),
        Route('/api/scenarios/iteration-control', scenarios.iteration_control, methods=['POST']),
        Route('/api/scenarios/events', scenarios.observation_events, methods=['GET']),
        Route('/api/scenarios/round-events', scenarios.round_events, methods=['GET']),
        Route('/api/scenarios/round-events/rounds', scenarios.round_event_rounds, methods=['GET']),
        Route('/api/scenarios/action-evidence', scenarios.action_evidence, methods=['GET']),
        Route('/api/scenarios/action-logs', scenarios.action_logs, methods=['GET']),
        Route('/api/scenarios/end', scenarios.cancel, methods=['POST']),
        Route('/api/scenarios/reconcile-startup', scenarios.reconcile_startup, methods=['POST']),
        Route('/api/ai/retry-decision', scenarios.retry_iterations, methods=['POST']),
        Route('/api/ai/agents', agents.agents, methods=['GET', 'POST']),
        Route('/api/ai/approval', agents.approval, methods=['GET', 'POST']),
        Route('/api/ai/network-state', agents.network_state, methods=['GET']),
        Route('/api/ai/control', agents.control, methods=['POST']),
        Route('/api/ai/audit', agents.audit, methods=['GET']),
        Route('/api/intents/assistant', drafts.assistant, methods=['POST']),
        Route('/api/intents/understand', drafts.understand, methods=['POST']),
        Route('/api/intents/evaluate', drafts.evaluate, methods=['POST']),
        Route('/api/intents/negotiate', drafts.negotiate, methods=['POST']),
        Route('/api/intents/negotiations', drafts.negotiations, methods=['GET']),
        Route('/api/intents/settle', drafts.settle, methods=['POST']),
        Route('/api/intents/submit', intents.create, methods=['POST']),
        Route('/api/intents/list', intents.list, methods=['GET']),
        Route('/api/intents/get', intents.get, methods=['GET']),
        Route('/api/intents/members', intents.members, methods=['GET']),
        Route('/api/intents/release', intents.release, methods=['POST']),
        Route('/api/intents/operation', intents.operation, methods=['GET']),
        Route('/api/intents/capabilities', intents.capabilities, methods=['GET']),
    ]

from backend.onprem.domain.intents.contracts import AttachmentDefinitionError
from backend.onprem.api.common.http_boundary import attachment_definition_error_handler
import os
from starlette.applications import Starlette
from backend.onprem.api.scenarios.iteration_access import scoped_cors

from backend.onprem.api.network.controller import NetworkController
from backend.onprem.api.scenarios.controllers import ScenarioController
from backend.onprem.api.city.city import UeController
from backend.onprem.api.network.controller import ObservationController
from backend.onprem.api.common.http_boundary import application_error_handler, domain_error_handlers
from backend.onprem.orchestration.composition.bootstrap import ApplicationContext, compose_application
from backend.onprem.api.system.websockets import WebSocketPublisher
from backend.onprem.core.errors import ApplicationError
from backend.onprem.core.settings import ApiSettings
from backend.onprem.governance.access import OperatorAccess
from backend.onprem.api.network.topology import TopologyController
from backend.onprem.api.city.city import CityProjection


def create_app(*, settings=None, context=None):
    """Build an isolated app; injected context replaces external adapters in API tests.

    Controllers start only in the ASGI lifespan. Importing this factory
    alone never creates databases or acquires a process fence.
    """
    if settings is not None and context is not None and settings != context.settings:
        raise ValueError("settings must match the injected application's context")
    context = context if context is not None else ApplicationContext(settings or ApiSettings.from_environment())
    compose_application(context, publisher_factory=WebSocketPublisher)
    from backend.onprem.orchestration.observations.city_reads import configure_city_queries
    configure_city_queries(context, CityProjection())
    network = NetworkController(context)
    observations = ObservationController(context)
    from backend.onprem.api.scenarios.query_scenarios import ScenarioQueries
    from backend.onprem.api.network.query_network import NetworkQueries
    context.network_queries = NetworkQueries(context)
    scenario_queries = ScenarioQueries(context)
    scenarios = ScenarioController(context, service=context.scenario_service, queries=scenario_queries)
    from backend.onprem.api.city.city import ResidentPopulationController
    population = ResidentPopulationController(context, service=context.population_service)
    ues = UeController(context)
    topology = TopologyController(context)
    from backend.onprem.api.city.city import CityInfraController
    city_infra = CityInfraController(context, reader=context.city_infra_reader)
    from backend.onprem.api.city.city import CityObservabilityController
    city_observability = CityObservabilityController(context, reader=context.city_observability_reader)
    from backend.onprem.api.intents.intents import IntentController
    from backend.onprem.api.intents.agents import AgentController
    from backend.onprem.api.observability import Observability, RequestFailures
    intents = IntentController(context)
    from backend.onprem.api.scenarios.controllers import CityDemandController
    city_demands = CityDemandController(context)
    from backend.onprem.api.system.state import SystemStateController
    system = SystemStateController(context)
    app = Starlette(debug=False, lifespan=context.application_lifespan, routes=routes(
        network=network, topology=topology, observations=observations, city_infra=city_infra,
        city_observability=city_observability, population=population, bootstrap=ues, drafts=city_demands,
        scenarios=scenarios, intents=intents, agents=AgentController(context), monitoring=Observability(context),
        system=system),
        exception_handlers={**domain_error_handlers(),
            AttachmentDefinitionError: attachment_definition_error_handler,
            ApplicationError: application_error_handler})
    app.state.context = context
    app.add_middleware(RequestFailures, context=context)
    app.add_middleware(OperatorAccess, origins=context.settings.cors_origins)
    app.add_middleware(scoped_cors,
        allow_origins=list(context.settings.cors_origins), allow_credentials=False,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Content-Type", "X-CityVerse-Session-Id", "X-Session-Id", "X-CityVerse-Request-Id", "Idempotency-Key", "If-Match"],
        expose_headers=['X-CityVerse-Request-Id', 'Server-Timing', 'Retry-After'],
    )
    timing_path = os.environ.get('CITYVERSE_HTTP_TIMING_FILE')
    if timing_path:
        from backend.onprem.api.common.http_boundary import RequestTimingMiddleware
        app.add_middleware(RequestTimingMiddleware, path=timing_path)
    return app
