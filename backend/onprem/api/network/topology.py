"""Read and render topology from current or saved network evidence."""
from __future__ import annotations
from backend.onprem.core.time_codec import iso_datetime
import asyncio
import math

from starlette.responses import JSONResponse


class TopologyController:
    def __init__(self, context):
        self.context = context

    async def status(self, request):
        query = request.query_params
        if set(query) - {'at','roundId','generation'}:
            return JSONResponse({'error':'INVALID_TOPOLOGY_QUERY'}, status_code=400)
        args = {}
        if query:
            try:
                if set(query) != {'at','roundId','generation'}:
                    raise ValueError()
                moment = iso_datetime(query['at'])
                if moment.tzinfo is None or not math.isfinite(moment.timestamp()):
                    raise ValueError()
                generation = int(query['generation'])
                if generation < 1 or str(generation) != query['generation']:
                    raise ValueError()
                scope = await asyncio.to_thread(self.context.scenario_service.control.store.current,
                                               query['roundId'])
                if not scope or scope['generation'] != generation:
                    raise ValueError()
                args = dict(at=moment.timestamp(), round_id=query['roundId'], generation=generation)
            except (ValueError, KeyError, OverflowError):
                return JSONResponse({'error':'INVALID_TOPOLOGY_QUERY'}, status_code=400)
        data = await asyncio.to_thread(self.context.topology_monitor.snapshot, **args)
        data = dict(data, latency=await asyncio.to_thread(self._latency))
        return JSONResponse(data, headers={'Cache-Control':'no-store'})

    def _latency(self):
        """Segmented latency actuator: model, per-UE theoretical RTT/segments and per-Pod rules of the last reconcile."""
        commission = getattr(self.context, 'bootstrap_commission', None)
        if commission is None or not commission.count:
            return None
        from backend.onprem.runtime.ue.latency_model import load_latency_model
        try:
            model, enabled = load_latency_model(commission.compiled)
        except ValueError as error:
            return dict(enabled=None, reason=str(error)[:200])
        value = self.context.scenario_service.control.store.current() or {}
        rows = [r for r in value.get('startupReceipt', {}).get('demands', ())
                if r.get('latencyApplied') and not r.get('latencyReleased')]
        ues, pods = [], {}
        if rows and enabled:
            from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency
            latency = ScenarioLatency(self.context, self.context.scenario_service.control.store, value['roundId'])
            _, ues = latency.plans(rows)
            for row in rows:
                for target in row['latencyTargets']:
                    pods[target['pod']] = dict(pod=target['pod'], role=target['role'],
                        container=target['container'], applied=True, reason=None)
        return dict(enabled=enabled, model=model.as_config(),
                    reconciledAt=max((r.get('latencyAppliedAt') for r in rows if r.get('latencyAppliedAt')), default=None),
                    ues=ues, pods=list(pods.values()))


def action_logs(snapshot, *, cycle=None, action_id=None,
                call_id=None, role=None, after=0, limit=100):
    from backend.onprem.api.scenarios.history_actions import action_evidence
    answer = {"schemaVersion": "cityverse.action-logs/v1", "roundId": snapshot.get("roundId"),
        "generation": snapshot.get("generation"), "cycle": cycle, "actionId": action_id, "callId": call_id,
        "role": role, "status": "not_captured", "reason": "log_text_not_captured", "relation": "action-time",
        "sources": [], "lines": [], "nextCursor": after, "hasMore": False, "gap": False}
    detail = action_evidence(snapshot,
        cycle=cycle, action_id=action_id, call_id=call_id)
    if detail.get("qer", {}).get("reason") in {"call_not_found", "action_not_found"}:
        answer.update(status="unavailable", reason=detail["qer"]["reason"])
        return answer
    selected_cycle = detail.get("cycle")
    if selected_cycle is None:
        return answer
    from backend.onprem.api.scenarios.direct_views import page
    events = [e for e in snapshot.get('aiEvents', []) if e['cycle'] == selected_cycle
              and (role is None or e['role'] == role)]
    if events:
        source = 'scenario-decision'
        lines = [dict(sequence=e['sequence'], sourceRef=source, at=e['at'], text=e['message']) for e in events]
        answer.update(status='captured', reason=None, cycle=selected_cycle, sources=[dict(sourceRef=source,
            workloadRef='onprem-backend', podUid=None, container=None, evidenceRef=events[0]['id'],
            observedAt=events[0]['at'])], **page(lines, 'lines', after, limit))
    return answer
