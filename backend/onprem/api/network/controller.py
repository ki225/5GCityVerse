"""Serve network status and observation requests."""
import asyncio
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.websockets import WebSocket, WebSocketDisconnect
from backend.onprem.api.common.http_boundary import json_error


class NetworkController:
    def __init__(self, context):
        self.context = context

    async def health(self, _request: Request) -> JSONResponse:
        runtime = await asyncio.to_thread(self.context.network_queries.runtime_status)
        commission = getattr(self.context, 'bootstrap_commission', None)
        if commission is not None:
            report = await self.context.city_bootstrap.status()
            complete = report.get('protocolEvidenceComplete') is True and report.get('evidenceScope') == 'full-bootstrap'
            runtime['runtimeUe'] = runtime.get('ue')
            runtime['ue'] = {
                **(runtime['runtimeUe'] or {}),
                'source': 'commissioned-city-bootstrap',
                'requested': commission.count,
                'registered': report.get('registeredUes') if complete else None,
                'pduEstablished': report.get('pduSessionCount') if complete else None,
                'status': report['state'],
                'observedAt': report.get('observedAt'),
                'reason': report.get('gateReason'),
            }
        return JSONResponse({"ok": runtime.get("status") == "ready", **runtime})

    async def metrics(self, _request: Request) -> JSONResponse:
        return JSONResponse((await self.context.network_queries.snapshot(include_daily=False))["metrics"])

    async def free5gc(self, request: Request) -> JSONResponse:
        values = request.query_params.getlist("includeDaily")
        if len(values) > 1 or (values and values[0] not in {"true", "false"}):
            return json_error(400, "INVALID_REQUEST", "includeDaily must be true or false")
        include_daily = not values or values[0] == "true"
        return JSONResponse((await self.context.network_queries.snapshot(include_daily=include_daily))["free5gc"])

    async def websocket_endpoint(self, websocket: WebSocket) -> None:
        session_id = websocket.query_params.get("sessionId", "")[:256]
        await websocket.accept()
        self.context.event_publisher.connections[websocket] = session_id
        try:
            await websocket.send_json({"type": "runtime_status", "payload": await asyncio.to_thread(self.context.network_queries.runtime_status)})
            await websocket.send_json({"type": "ue_status", "payload": self.context.ue_controller.status()})
            while True:
                # API Gateway clients can send keepalive messages; accept and ignore them.
                await websocket.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            self.context.event_publisher.connections.pop(websocket, None)

import time


from backend.onprem.api.network.daily_observation_projection import public_daily_observation
from backend.onprem.core.errors import LocalKubernetesError
from backend.onprem.agents.model.model_client import OpenAIError


class ObservationController:
    def __init__(self, context):
        self.context = context

    async def daily_native_observation(self, _request: Request) -> JSONResponse:
        observation = await self.context.service.daily_native_observation()
        return JSONResponse(public_daily_observation(observation, now=time.time()))

    async def daily_trend(self, _request: Request) -> JSONResponse:
        try:
            return JSONResponse(await self.context.service.daily_trend())
        except LocalKubernetesError as exc:
            return json_error(503, "DAILY_NATIVE_OBSERVATION_UNAVAILABLE", str(exc))
        except OpenAIError as exc:
            return json_error(502, "AI_GENERATION_FAILED", str(exc))
