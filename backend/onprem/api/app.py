"""ASGI application factory and explicit route registration."""
from starlette.applications import Starlette
from starlette.middleware.cors import CORSMiddleware
from starlette.routing import Route, WebSocketRoute

from backend.onprem.api.controllers import (
    EventController, NetworkController, ObservationController, ScenarioController, UeController,
)
from backend.onprem.api.http import application_error_handler
from backend.onprem.application.context import ApplicationContext
from backend.onprem.application.errors import ApplicationError
from backend.onprem.settings import ApiSettings


def create_app(*, settings=None, context=None):
    """Build an isolated app; injected context replaces external adapters in API tests.

    Native controllers start only in the ASGI lifespan. Importing this factory
    alone never creates databases or acquires a process fence.
    """
    if settings is not None and context is not None and settings != context.settings:
        raise ValueError("settings must match the injected application's context")
    context = context if context is not None else ApplicationContext(settings or ApiSettings.from_environment())
    network = NetworkController(context)
    events = EventController(context)
    observations = ObservationController(context)
    scenarios = ScenarioController(context)
    ues = UeController(context)
    app = Starlette(debug=False, lifespan=context.lifespan, routes=[
        Route("/api/onprem/bootstrap", ues.bootstrap_status, methods=["GET"]),
        Route("/api/onprem/bootstrap/start", ues.bootstrap_start, methods=["POST"]),
        Route("/api/onprem/scenario-rounds/current", scenarios.current, methods=["GET"]),
        Route("/api/onprem/scenario-rounds", scenarios.start, methods=["POST"]),
        Route("/api/onprem/scenario-rounds/{round_id:str}/cancel", scenarios.cancel, methods=["POST"]),
        Route("/api/onprem/ue", ues.status, methods=["GET"]),
        Route("/api/onprem/ue/status", ues.status, methods=["GET"]),
        Route("/api/onprem/ue", ues.desired, methods=["POST"]),
        Route("/health", network.health, methods=["GET"]),
        Route("/api/runtime/status", network.runtime_status, methods=["GET"]),
        Route("/api/scenario/trigger", events.trigger, methods=["POST"]),
        Route("/events/trigger", events.trigger, methods=["POST"]),
        Route("/events/status/{execution_id:str}/traffic-rendered", events.traffic_rendered, methods=["POST"]),
        Route("/events/status/{execution_id:str}", events.execution_status, methods=["GET"]),
        Route("/events/reset", events.reset, methods=["POST"]),
        Route("/events/reset/{reset_id:str}", events.reset_status, methods=["GET"]),
        Route("/network/slices", network.slices, methods=["GET"]),
        Route("/metrics/current", network.metrics, methods=["GET"]),
        Route("/free5gc/status", network.free5gc, methods=["GET"]),
        Route("/api/onprem/daily-observation", observations.daily_native_observation, methods=["GET"]),
        Route("/api/onprem/daily-trend", observations.daily_trend, methods=["POST"]),
        WebSocketRoute("/ws", network.websocket_endpoint),
    ], exception_handlers={ApplicationError: application_error_handler})
    app.state.context = context
    app.add_middleware(CORSMiddleware,
        allow_origins=list(context.settings.cors_origins), allow_credentials=True,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-CityVerse-Session-Id", "X-Session-Id"],
    )
    return app
