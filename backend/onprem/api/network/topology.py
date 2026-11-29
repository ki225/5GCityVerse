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
                scope = await asyncio.to_thread(self.context.round_ledger.queries.observation_event_scope,
                                               query['roundId'])
                if scope['generation'] != generation:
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
        driver = getattr(getattr(self.context, 'ue_controller', None), 'driver', None)
        last = getattr(driver, 'latency_results', None) or {}
        return dict(enabled=enabled, model=model.as_config(), reconciledAt=last.get('reconciledAt'),
                    ues=list(last.get('ues') or ()), pods=sorted((last.get('pods') or {}).values(),
                                                                 key=lambda r: (r['role'], r['pod'])))

from backend.onprem.core.time_codec import NO_SKEW_WINDOW, is_fresh
from backend.onprem.api.projections.scenarios import evidence_targets
from backend.onprem.api.projections.scenarios import NODE_IDS, NF_NODES, redact_log_lines
from backend.onprem.storage.journals.history import SavedEvidenceReader

import json
from backend.onprem.storage.core.connection import DatabaseError
import time

from backend.onprem.api.projections.scenarios import _time, _text
from backend.onprem.api.projections.scenarios import _seconds

ROLES = {"planner", "executor", "validator"}


def saved_tools(snapshot, graph_path):
    thread = f"{snapshot.get('roundId')}:{snapshot.get('generation')}"
    try:
        with SavedEvidenceReader.open(graph_path) as db:
            if "graph_artifacts" not in db.tables():
                return []
            rows = db.tool_artifacts(thread, topology_only=True)
            return [(ref, e) for ref, raw in rows if isinstance(e := json.loads(raw), dict)
                    and (e.get("roundId"), e.get("generation")) == (snapshot.get("roundId"), snapshot.get("generation"))]
    except (DatabaseError, ValueError, TypeError):
        return []


def node_states(snapshot, graph_path, *, now=None):
    """Latest captured workload state, scoped independently from agent activity."""
    now = time.time() if now is None else now
    states = {}
    for ref, evidence in saved_tools(snapshot, graph_path):
        for part in evidence.get("parts", []) if evidence.get("kind") == "overview" else [evidence]:
            stamp = _time(part.get("observedAt"))
            for row in part.get("workloads", []):
                node = NF_NODES.get(row.get("nfType"))
                if node is None:
                    continue
                targets = [r for r in evidence_targets(part, snapshot) if r.get("podUid") == row.get("podUid")]
                for target in targets:
                    key = (node, target["slice"], target["podUid"])
                    if key in states:
                        continue
                    fresh = stamp is not None and is_fresh(_seconds(stamp), now, NO_SKEW_WINDOW)
                    status, reason = "unknown", "pod_state_missing"
                    if not fresh or part.get("status") == "stale":
                        reason = "stale_evidence" if stamp else "timestamp_missing"
                    elif part.get("status") not in {"available", "partial"}:
                        reason = "source_unavailable"
                    elif row.get("phase") == "Failed" or row.get("waitingReasons"):
                        status, reason = "error", "pod_failed_or_waiting"
                    elif row.get("phase") == "Running" and row.get("ready") is True and row.get("deleting") is not True:
                        status, reason = "running", "pod_ready"
                    elif row.get("phase") == "Running" and row.get("ready") is False:
                        status, reason = "error", "pod_not_ready"
                    elif row.get("deleting") is True:
                        reason = "pod_terminating"
                    states[key] = {**target, "status": status, "reason": reason, "observedAt": stamp,
                        "source": "saved-pod-state", "evidenceRef": ref, "callId": evidence.get("callId"), "cycle": evidence.get("cycle")}
    represented = {r["mapNodeId"] for r in states.values()}
    return list(states.values())[:100] + [{"mapNodeId": node, "scenario": None, "slice": None,
        "workloadRef": None, "podUid": None, "shared": True, "status": "unknown", "reason": "no_saved_evidence",
        "observedAt": None, "source": None, "evidenceRef": None, "callId": None, "cycle": None}
        for node in NODE_IDS if node not in represented]


def action_logs(snapshot, *, graph_path=None, journal_path=None, cycle=None, action_id=None,
                call_id=None, role=None, after=0, limit=100):
    from backend.onprem.api.scenarios.history_actions import action_evidence
    answer = {"schemaVersion": "cityverse.action-logs/v1", "roundId": snapshot.get("roundId"),
        "generation": snapshot.get("generation"), "cycle": cycle, "actionId": action_id, "callId": call_id,
        "role": role, "status": "not_captured", "reason": "log_text_not_captured", "relation": "action-time",
        "sources": [], "lines": [], "nextCursor": after, "hasMore": False, "gap": False}
    detail = action_evidence(snapshot, graph_path=graph_path, journal_path=journal_path,
        cycle=cycle, action_id=action_id, call_id=call_id)
    if detail.get("qer", {}).get("reason") in {"call_not_found", "action_not_found"}:
        answer.update(status="unavailable", reason=detail["qer"]["reason"])
        return answer
    selected_cycle = detail.get("cycle")
    if selected_cycle is None:
        return answer
    thread = f"{snapshot.get('roundId')}:{snapshot.get('generation')}"
    lines, sources, scanned = [], [], after
    try:
        with SavedEvidenceReader.open(graph_path) as db:
            if "graph_artifacts" not in db.tables():
                return answer
            rows = db.saved_log_rows(thread, after, selected_cycle,
                snapshot.get("roundId"), snapshot.get("generation"), call_id, role)
        for ordinal, source_ref, raw in rows[:101]:
            item = json.loads(raw)
            log = item["savedLogs"]
            if not _text(log.get("podUid")) or not _text(log.get("workloadRef")):
                continue
            sources.append({"sourceRef": source_ref, "evidenceRef": source_ref,
                "workloadRef": _text(log.get("workloadRef")), "podUid": _text(log.get("podUid")),
                "container": _text(log.get("container")), "observedAt": _time(log.get("observedAt"))})
            for index, text in enumerate(redact_log_lines("\n".join(log.get("lines", [])[:100])), 1):
                sequence = ordinal * 100 + index
                if sequence > after:
                    lines.append({"sequence": sequence, "at": _time(log.get("observedAt")), "text": text, "sourceRef": source_ref})
            scanned = max(scanned, ordinal * 100 + 100)
            if len(lines) > limit:
                break
        if rows:
            selected = lines[:limit]
            selected_refs = {r["sourceRef"] for r in selected}
            answer.update(status="captured", reason=None, sources=[s for s in sources if s["sourceRef"] in selected_refs][:100],
                lines=selected, nextCursor=selected[-1]["sequence"] if selected else scanned,
                hasMore=len(lines) > limit or len(rows) > 101)
    except (DatabaseError, ValueError, TypeError, KeyError):
        answer.update(status="unavailable", reason="log_evidence_invalid_or_unavailable")
    return answer
