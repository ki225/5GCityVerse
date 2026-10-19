"""HTTP/WebSocket controllers. Native admission lives in ScenarioService."""
from __future__ import annotations
import asyncio
import json
import os
from uuid import uuid4
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.websockets import WebSocket, WebSocketDisconnect
from backend.onprem.api.http import json_error, request_session_id
from backend.onprem.application.catalog import EVENT_CONFIG, EVENT_DURATION_SECONDS
from backend.onprem.application.views import public_record, utc_now
from backend.onprem.application.scenarios import ScenarioService
from backend.onprem.integrations.openai.openai_client import OpenAIError
from backend.onprem.runtime.errors import LocalKubernetesError
from backend.onprem.scenarios.contracts import ScenarioRequestError

class ScenarioController:
    def __init__(self, context):
        self.service = ScenarioService(context)

    async def current(self, request):
        value = await self.service.current(request.query_params.get("view", "full"))
        return await asyncio.to_thread(JSONResponse, value)

    async def queue(self, request):
        return JSONResponse(await self.service.queue(request.query_params.get('requestId')), headers={'Cache-Control': 'no-store'})

    async def resources(self, request):
        return JSONResponse(await self.service.resources(request.path_params['round_id']), headers={'Cache-Control': 'no-store'})

    async def cancel_queued(self, request):
        async for _chunk in request.stream():
            pass
        return JSONResponse(await self.service.cancel_queued(request.path_params['queue_id']), status_code=202)

    async def observability(self, request):
        return JSONResponse(await self.service.observability(request.path_params["round_id"]))

    async def observation_events(self, request):
        return JSONResponse(await self.service.observation_events(request.path_params["round_id"],
            after=request.query_params.get("after", "0"), limit=request.query_params.get("limit", "100"),
            cycle=request.query_params.get("cycle"), action_id=request.query_params.get("actionId"), call_id=request.query_params.get("callId"), role=request.query_params.get("role")))

    async def action_logs(self, request):
        return JSONResponse(await self.service.action_logs(request.path_params["round_id"],
            cycle=request.query_params.get("cycle"), action_id=request.query_params.get("actionId"),
            call_id=request.query_params.get("callId"), role=request.query_params.get("role"),
            after=request.query_params.get("after", "0"), limit=request.query_params.get("limit", "100")))

    async def action_evidence(self, request):
        return JSONResponse(await self.service.action_evidence(request.path_params["round_id"],
            cycle=request.query_params.get("cycle"), action_id=request.query_params.get("actionId"), call_id=request.query_params.get("callId")))

    async def observation_measurements(self, request):
        return JSONResponse(await self.service.observation_measurements(request.path_params["round_id"],
            after=request.query_params.get("after", "0"), limit=request.query_params.get("limit", "100"),
            scenario=request.query_params.get("scenario")))

    async def measurement_timings(self, request):
        return JSONResponse(await self.service.measurement_timings(request.path_params['round_id'],
            after=request.query_params.get('after', '0'), limit=request.query_params.get('limit', '10')),
            headers={'Cache-Control': 'no-store'})

    async def start(self, request):
        try:
            result = await self.service.start(await request.json())
        except ScenarioRequestError as exc:
            return json_error(400, exc.code, str(exc))
        except (ValueError, TypeError, UnicodeDecodeError) as exc:
            return json_error(400, "INVALID_SCENARIO_ALLOCATION", str(exc))
        return JSONResponse(result, status_code=202)

    async def preview(self, request):
        try:
            return JSONResponse(await self.service.preview(await request.json()))
        except ScenarioRequestError as exc:
            return json_error(400, exc.code, str(exc))
        except (ValueError, TypeError, UnicodeDecodeError):
            return json_error(400, "INVALID_SERVICE_REQUIREMENTS", "Invalid service preview request")

    async def service_capabilities(self, request):
        return JSONResponse(await self.service.service_capabilities())

    async def sla(self, request):
        return JSONResponse(await self.service.sla(request.path_params["round_id"]), headers={"Cache-Control": "no-store"})

    async def cancel(self, request):
        # Consume the body before changing network state, including chunked bodies.
        async for _chunk in request.stream():
            pass
        return JSONResponse(await self.service.cancel(request.path_params["round_id"]), status_code=202)


class UeController:
    def __init__(self, context):
        self.context = context
        self.service = ScenarioService(context)

    async def status(self, _request):
        return JSONResponse(self.context.ue_controller.status())

    async def desired(self, request):
        try:
            result = await self.service.set_ues(await request.json())
        except (ValueError, TypeError, UnicodeDecodeError) as exc:
            return json_error(400, "INVALID_UE_COUNTS", str(exc))
        return JSONResponse(result, status_code=202)

    async def bootstrap_status(self, _request):
        return JSONResponse(await self.context.city_bootstrap.status())

    async def bootstrap_start(self, _request):
        async with self.context.application_admission_lock:
            result, status = await self.context.city_bootstrap.start()
        return JSONResponse(result, status_code=status)

class NetworkController:
    def __init__(self, context):
        self.context = context

    async def health(self, _request: Request) -> JSONResponse:
        runtime = await asyncio.to_thread(self.context.service.runtime_status)
        return JSONResponse({"ok": runtime.get("status") == "ready", **runtime})

    async def runtime_status(self, _request: Request) -> JSONResponse:
        return JSONResponse(await asyncio.to_thread(self.context.service.runtime_status))

    async def slices(self, _request: Request) -> JSONResponse:
        return JSONResponse((await self.context.service.snapshot())["slices"])

    async def metrics(self, _request: Request) -> JSONResponse:
        return JSONResponse((await self.context.service.snapshot())["metrics"])

    async def free5gc(self, _request: Request) -> JSONResponse:
        return JSONResponse((await self.context.service.snapshot())["free5gc"])

    async def websocket_endpoint(self, websocket: WebSocket) -> None:
        session_id = websocket.query_params.get("sessionId", "")[:256]
        await websocket.accept()
        self.context.service.websockets[websocket] = session_id
        try:
            await websocket.send_json({"type": "runtime_status", "payload": await asyncio.to_thread(self.context.service.runtime_status)})
            await websocket.send_json({"type": "ue_status", "payload": self.context.ue_controller.status()})
            while True:
                # API Gateway clients can send keepalive messages; accept and ignore them.
                await websocket.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            self.context.service.websockets.pop(websocket, None)

class EventController:
    def __init__(self, context):
        self.context = context

    async def trigger(self, request: Request) -> JSONResponse:
        if os.environ.get("CITYVERSE_ONPREM_RUNTIME", "legacy") == "kubeadm":
            return json_error(409, "USE_UE_ORCHESTRATION", "Configure four slice UE counts through /api/onprem/ue")
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return json_error(400, "INVALID_REQUEST", "Request body must be valid JSON")
        if not isinstance(body, dict):
            return json_error(400, "INVALID_REQUEST", "Request body must be a JSON object")
        raw_scenarios = body.get("scenarios")
        scenarios = raw_scenarios if isinstance(raw_scenarios, list) else [body]
        if not scenarios:
            return json_error(400, "INVALID_REQUEST", "At least one scenario is required")
        if len(scenarios) > len(EVENT_CONFIG):
            return json_error(400, "INVALID_REQUEST", f"At most {len(EVENT_CONFIG)} scenarios are supported")
        normalized: list[tuple[str, int]] = []
        for item in scenarios:
            if not isinstance(item, dict):
                return json_error(400, "INVALID_REQUEST", "Each scenario must be an object")
            event_type = str(item.get("event_type") or "")
            if event_type not in EVENT_CONFIG:
                return json_error(400, "INVALID_REQUEST", f"Unknown event_type: {event_type or '(missing)'}")
            try:
                event_scale = int(item.get("event_scale", 1))
            except (TypeError, ValueError):
                return json_error(400, "INVALID_REQUEST", "event_scale must be an integer")
            if event_scale < 1:
                return json_error(400, "INVALID_REQUEST", "event_scale must be at least 1")
            normalized.append((event_type, event_scale))
        try:
            city_residents = int(body.get("city_residents", 1))
        except (TypeError, ValueError):
            return json_error(400, "INVALID_REQUEST", "city_residents must be an integer")
        if city_residents < 1:
            return json_error(400, "INVALID_REQUEST", "city_residents must be at least 1")
        session_id = request_session_id(request)
        locale = str(body.get("locale") or "en")
        slice_strategy = str(body.get("slice_strategy") or "none")
        records = [
            await self.context.service.create_execution(event_type, event_scale, city_residents, locale, session_id, slice_strategy)
            for event_type, event_scale in normalized
        ]
        batch_id = records[0]["executionId"] if len(records) == 1 else str(uuid4())
        payload = {
            "executionId": batch_id,
            "executionIds": [record["executionId"] for record in records],
            "events": [
                {"executionId": record["executionId"], "eventType": record["eventType"],
                 "eventScale": record["eventScale"], "eventDurationSeconds": EVENT_DURATION_SECONDS}
                for record in records
            ],
            "status": "AGENT_QUEUED",
            "mode": "onprem",
        }
        return JSONResponse(payload, status_code=202)

    async def execution_status(self, request: Request) -> JSONResponse:
        execution_id = request.path_params["execution_id"]
        record = self.context.service.state.executions.get(execution_id)
        if not record or record.get("sessionId") != request_session_id(request):
            return json_error(404, "NOT_FOUND", "Execution not found in this browser session")
        return JSONResponse(public_record(record))

    async def traffic_rendered(self, request: Request) -> JSONResponse:
        execution_id = request.path_params["execution_id"]
        record = self.context.service.state.executions.get(execution_id)
        if not record or record.get("sessionId") != request_session_id(request):
            return json_error(404, "NOT_FOUND", "Execution not found in this browser session")
        if not record.get("runtimePrime", {}).get("observedBeforePlanning"):
            return json_error(409, "TRAFFIC_NOT_READY", "No measured local bearer traffic is available")
        edges = (((record.get("free5gc") or {}).get("networkSnapshot") or {}).get("edges") or [])
        measured = [edge for edge in edges if edge.get("active") and edge.get("plane") != "control" and float(edge.get("throughputMbps") or 0) > 0]
        if not measured:
            return json_error(409, "TRAFFIC_NOT_READY", "No measured bearer edge is available")
        await self.context.service.state.update(execution_id, {"awaitingTrafficRenderAck": False, "progressStage": "traffic_rendered"})
        self.context.service.traffic_rendered.setdefault(execution_id, asyncio.Event()).set()
        return JSONResponse({"executionId": execution_id, "trafficRenderedAt": utc_now(), "measuredEdgeCount": len(measured)})

    async def reset(self, request: Request) -> JSONResponse:
        if os.environ.get("CITYVERSE_ONPREM_RUNTIME", "legacy") == "kubeadm":
            return json_error(409, "USE_SCENARIO_ROUND_CANCELLATION",
                              "Cancel the owned scenario round; legacy cleanup cannot manage native resources")
        session_id = request_session_id(request)
        reset_id = str(uuid4())
        self.context.service.resets[reset_id] = {
            "resetId": reset_id, "sessionId": session_id, "status": "queued",
            "progressStage": "queued", "progressPercent": 0, "message": "Local scenario cleanup queued",
        }
        task = asyncio.create_task(self.context.service.reset_session(reset_id, session_id))
        self.context.service.tasks.add(task)
        task.add_done_callback(self.context.service.tasks.discard)
        return JSONResponse({
            "resetId": reset_id, "status": "queued", "progressStage": "queued",
            "progressPercent": 0, "message": "Local scenario cleanup queued",
            "statusUrl": f"/events/reset/{reset_id}",
        }, status_code=202)

    async def reset_status(self, request: Request) -> JSONResponse:
        reset_id = request.path_params["reset_id"]
        reset_record = self.context.service.resets.get(reset_id)
        if not reset_record or reset_record.get("sessionId") != request_session_id(request):
            return json_error(404, "NOT_FOUND", "Reset job not found in this browser session")
        return JSONResponse({key: value for key, value in reset_record.items() if key != "sessionId"})

class ObservationController:
    def __init__(self, context):
        self.context = context

    async def daily_native_observation(self, _request: Request) -> JSONResponse:
        observation = await self.context.service.daily_native_observation()
        return JSONResponse(self.context.service.public_daily_observation(observation))

    async def daily_trend(self, _request: Request) -> JSONResponse:
        try:
            return JSONResponse(await self.context.service.daily_trend())
        except LocalKubernetesError as exc:
            return json_error(503, "DAILY_NATIVE_OBSERVATION_UNAVAILABLE", str(exc))
        except OpenAIError as exc:
            return json_error(502, "AI_GENERATION_FAILED", str(exc))

