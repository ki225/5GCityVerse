"""Read-only display projections of durable round and Agent evidence.

These are historical observations, never admission/installation/effect proofs.
No endpoint in this module invokes a native collector, model or tool.
"""
from __future__ import annotations
from backend.onprem.storage.journals.history import SavedEvidenceReader
from backend.onprem.domain.evidence.measurements import _time, _same_scope, _qer_change_summaries, measurement_samples
from backend.onprem.storage.journals.audit import AuditEventRepository

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path

from backend.onprem.domain.capacity.performance import capacity_verdict
from backend.onprem.domain.scenarios.demand import SCENARIO_SLICES
from backend.onprem.api.projections.scenarios import _action, _object, _scalar


SCHEMA = "cityverse.round-observability/v1"


@dataclass(frozen=True)
class _ObservationProjection:
    """Request-owned display data, never native acceptance or mutation proof."""
    snapshot: dict
    samples: list
    performance: dict
    changes: list


def _display_changes(snapshot):
    changes = []
    for action in snapshot.get("actions", []):
        if (isinstance(action, dict) and any(token in str(action.get("kind", "")) for token in ("qer", "policy", "pod", "scale"))
                and action.get("kind") != "no_additional_policy"):
            row = _action(action)
            changes.append({k: row.get(k) for k in ("id", "kind", "requested", "accepted", "installed", "effectVerified", "profileId", "policyRevision")}
                           | {"podChange": "unknown", "before": None, "after": None})
    return changes


def _derive_observation(snapshot):
    # Complete reports remain available until all original pure verdicts derive.
    samples, performance = measurement_samples(snapshot), capacity_verdict(snapshot)
    scope = {key: snapshot[key] for key in
             ("roundId", "generation", "sequence", "observedAt", "agentRuntime", "perUe") if key in snapshot}
    cleanup_fields = ("kind", "cleanupVerified", "reconciliationRequired", "policyActionIds", "finishedAt")
    scope['actions'] = [{key: action[key] for key in cleanup_fields if key in action}
                        for action in snapshot.get('actions', []) if isinstance(action, dict)]
    return scope, samples, performance, _display_changes(snapshot)


def page_arguments(after=0, limit=100):
    """Reject malformed/unbounded cursors before any evidence read."""
    def integer(value):
        if type(value) is int:
            return value
        if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 19:
            return int(value)
        raise ValueError("after and limit must be unsigned decimal integers")
    after, limit = integer(after), integer(limit)
    if not 0 <= after < 2**63 or not 1 <= limit <= 200:
        raise ValueError("after must be nonnegative; limit must be between 1 and 200")
    return after, limit


def measurement_page(snapshot, *, after=0, limit=100, scenario=None):
    after, limit = page_arguments(after, limit)
    if scenario is not None and scenario not in SCENARIO_SLICES:
        raise ValueError("Unknown scenario")
    derived = snapshot.samples if isinstance(snapshot, _ObservationProjection) else measurement_samples(snapshot)
    samples = [r for r in derived if r["sequence"] > after
               and (scenario is None or r["scenario"] == scenario)]
    page = samples[:limit]
    return {"samples": page, "nextCursor": page[-1]["sequence"] if page else after,
            "hasMore": len(samples) > limit, "gap": False}


class _GraphObservationViews:
    """Bounded pure display projections keyed by freshly read artifact bytes."""

    def __init__(self):
        from collections import OrderedDict
        from threading import Lock
        self._entries, self._lock = OrderedDict(), Lock()

    def read(self, thread, ref, encoded):
        from copy import deepcopy
        key = (thread, ref, hashlib.sha256(encoded.encode()).digest())
        with self._lock:
            if key not in self._entries:
                source = json.loads(encoded)
                if not isinstance(source, dict):
                    raise ValueError('Invalid historical graph observation')
                latest = {sample['scenario']: sample['id'] for sample in measurement_samples(source)}
                projection = ({**{k: source[k] for k in ('roundId', 'generation', 'observedAt') if k in source},
                               '_displaySampleIds': list(latest.values())} if source else {})
                self._entries[key] = projection
                if len(self._entries) > 16:
                    self._entries.popitem(last=False)
            self._entries.move_to_end(key)
            return deepcopy(self._entries[key])


_GRAPH_OBSERVATION_VIEWS = _GraphObservationViews()


def observation_artifact_view(db, thread, ref):
    """Fresh thread/ref lookup; retain only historical UI scope and sample IDs.

    Agent reads and independent evidence verification use the full artifact.
    This projection carries no native freshness or execution authority.
    """
    if not isinstance(ref, str):
        return {}
    row = db.artifact(thread, ref)
    return _GRAPH_OBSERVATION_VIEWS.read(thread, ref, row[0]) if row else {}


def graph_views(path, snapshot):
    """Read private refs only inside the requested thread; project bounded fields."""
    if path is None or not Path(path).is_file():
        return [], []
    path = Path(path)
    if path.is_symlink():
        return [], []
    thread = f"{snapshot['roundId']}:{snapshot['generation']}"
    with SavedEvidenceReader.open(path, resolve=True) as db:
        tables = db.tables()
        if not {"graph_artifacts", "graph_outcomes"} <= tables:
            return [], []
        def artifact(ref, *, observation=False):
            if observation:
                return observation_artifact_view(db, thread, ref)
            row = db.artifact(thread, ref)
            return json.loads(row[0]) if row else {}
        def sample_ids(observation):
            return observation.get('_displaySampleIds', [])
        companions = {}
        for _, encoded in db.cycle_artifacts(thread):
            display = json.loads(encoded)
            if type(display.get("cycle")) is int:
                companions.setdefault(display["cycle"], display)
        decisions, changes = [], []
        for cycle, encoded in db.outcomes(thread):
            outcome = {**json.loads(encoded), **companions.get(cycle, {})}
            plan = artifact(outcome.get("planRef"))
            before = artifact(outcome.get("beforeRef"), observation=True)
            after = artifact(outcome.get("afterRef"), observation=True)
            if before and not _same_scope(before, snapshot):
                continue
            if after and not _same_scope(after, snapshot):
                continue
            reason = plan.get("reason")
            decision = {"id": f"{thread}:{cycle}", "cycle": cycle,
                "action": plan.get("action", outcome.get("action")),
                "reason": reason[:1000] if isinstance(reason, str) else None,
                "outcome": _scalar(outcome.get("outcome")), "improvementPercent": _scalar(outcome.get("improvementPercent")),
                **{k: _scalar(outcome.get(k)) for k in ("beforeRef", "afterRef", "actionRef")},
                "scenario": _scalar(plan.get("group_id")), "profileId": _scalar(plan.get("profile_id")),
                "at": _scalar(after.get("observedAt") or before.get("observedAt")),
                "beforeSampleIds": sample_ids(before), "afterSampleIds": sample_ids(after)}
            decisions.append(decision)
            installed = artifact(outcome.get("actionRef"))
            receipt = installed.get("receipt", {})
            if installed and isinstance(receipt, dict) and decision["action"] == "apply":
                before_summary, after_summary = _qer_change_summaries(installed, receipt, snapshot)
                cleanup = next((a for a in reversed(snapshot.get("actions", []))
                    if isinstance(a, dict) and a.get("kind") == "adaptive_qer_cleanup"
                    and a.get("cleanupVerified") is True and a.get("reconciliationRequired") is False
                    and isinstance(a.get("policyActionIds"), list) and receipt.get("id") in a["policyActionIds"]), None)
                changes.append({"id": _scalar(receipt.get("id")) or decision["id"], "kind": "qer_policy",
                    "requested": True, "accepted": receipt.get("accepted"), "installed": receipt.get("installed"),
                    "effectVerified": (True if outcome.get("outcome") == "effect_verified" else
                                       False if outcome.get("outcome") in {"regressed", "no_effect"} else None),
                    "profileId": _scalar(installed.get("selected", {}).get("profileId")),
                    "scenario": _scalar(installed.get("selected", {}).get("eventId")),
                    "policyRevision": _scalar(receipt.get("policyRevision")), "podChange": "unknown",
                    "before": before_summary, "after": after_summary,
                    "state": "restored" if cleanup else "installed" if after_summary else "unknown",
                    "restorationVerified": True if cleanup else None,
                    "restoredAt": _time(cleanup.get("finishedAt")) if cleanup else None,
                    **{key: decision.get(key) for key in ("cycle", "at", "beforeSampleIds", "afterSampleIds")},
                    "decisionId": decision["id"]})
        if "graph_events" in tables:
            # Show a proposed decision while precheck/apply is still running.
            completed = {d["cycle"] for d in decisions}
            for encoded, in db.recent_events(thread):
                event = json.loads(encoded)
                if event.get("kind") != "decision" or event.get("phase") != "plan" or event.get("cycle") in completed:
                    continue
                cycle = event.get("cycle")
                if type(cycle) is not int:
                    continue
                plan = artifact(event.get("plan_ref"))
                before = artifact(event.get("before_ref"), observation=True)
                if not plan or not _same_scope(before, snapshot):
                    continue
                reason = plan.get("reason")
                decisions.append({"id": f"{thread}:{cycle}", "cycle": cycle,
                    "action": _scalar(plan.get("action")), "reason": reason[:1000] if isinstance(reason, str) else None,
                    "outcome": "proposed", "improvementPercent": None, "beforeRef": event.get("before_ref"),
                    "afterRef": None, "actionRef": None, "scenario": _scalar(plan.get("group_id")),
                    "profileId": _scalar(plan.get("profile_id")), "at": _time(event.get("at")),
                    "beforeSampleIds": sample_ids(before), "afterSampleIds": []})
                completed.add(cycle)
    return sorted(decisions, key=lambda d: d["cycle"]), list(reversed(changes))


def event_page(path, snapshot, *, after=0, limit=100, cycle=None, action_id=None, call_id=None, role=None, journal_path=None):
    after, limit = page_arguments(after, limit)
    if path is None:
        return {"events": [], "nextCursor": after, "hasMore": False, "gap": False}
    cycles = None
    if action_id is not None:
        from backend.onprem.api.scenarios.history_actions import action_summaries
        matches = [r for r in action_summaries(snapshot, graph_path=path, journal_path=journal_path) if r.get("actionId") == action_id]
        cycles = {r["cycle"] for r in matches}
        if cycle is not None:
            cycles &= {cycle}
    result = AuditEventRepository.read_events(Path(path), f"{snapshot['roundId']}:{snapshot['generation']}",
        after=after, limit=limit, role=role, cycle=cycle, call_id=call_id, cycles=cycles)
    aliases = {"ordinal": "sequence", "call_id": "callId", "started_at": "startedAt", "ended_at": "endedAt",
               "duration_ms": "durationMs", "input_summary": "inputSummary", "output_summary": "outputSummary",
               "plan_ref": "planRef", "before_ref": "beforeRef", "after_ref": "afterRef", "action_ref": "actionRef"}
    aliases["display_ref"] = "evidenceRef"
    fields = ("ordinal", "role", "phase", "tool", "status", "cycle", "at", "kind", "call_id", "turn",
              "started_at", "ended_at", "duration_ms", "input_summary", "output_summary", "code",
              "action", "plan_ref", "before_ref", "after_ref", "action_ref", "display_ref", "targetRefs")
    events = []
    for event in result["events"]:
        projected = {aliases.get(k, k): event.get(k) for k in fields if k in event}
        from backend.onprem.api.projections.scenarios import clean_targets
        projected["targetRefs"] = clean_targets(event.get("targetRefs", []))
        for key in ("inputSummary", "outputSummary"):
            if key in projected:
                projected[key] = _object(projected[key], ("type", "fieldCount", "itemCount"))
        for key in ("at", "startedAt", "endedAt"):
            if key in projected:
                projected[key] = _time(projected[key])
        events.append(projected)
    return {**result, "events": events}


def observability(snapshot, *, graph_path=None, journal_path=None, runtime_status=None, capabilities=None):
    projection = snapshot if isinstance(snapshot, _ObservationProjection) else None
    if projection is not None:
        snapshot = projection.snapshot
    decisions, changes = graph_views(graph_path, snapshot)
    from backend.onprem.api.scenarios.history_actions import action_summaries
    from backend.onprem.api.projections.scenarios import clean_targets
    from backend.onprem.api.network.topology import node_states
    actions = action_summaries(snapshot, graph_path=graph_path, journal_path=journal_path)
    samples = projection.samples if projection is not None else measurement_samples(snapshot)
    latest = {s["scenario"]: s for s in samples}
    status = runtime_status if _same_scope(runtime_status, snapshot) else snapshot.get("agentRuntime")
    if status is not None and not _same_scope(status, snapshot):
        status = None
    agent = _object(status, ("role", "phase", "tool", "status", "cycle", "callId", "startedAt", "updatedAt"))
    if agent is not None:
        agent.update(callId=_scalar(status.get("call_id", status.get("callId"))),
                     startedAt=_time(status.get("started_at", status.get("startedAt"))),
                     updatedAt=_time(status.get("updatedAt", status.get("at"))))
        agent["targetRefs"] = clean_targets(status.get("targetRefs", []))
    if agent is None and graph_path is not None:
        # Resume after restart from the last durable event, preserving its clock.
        path = Path(graph_path)
        event = None
        if path.is_file() and not path.is_symlink():
            with SavedEvidenceReader.open(path, resolve=True) as db:
                row = db.latest_event(f"{snapshot['roundId']}:{snapshot['generation']}")
                event = json.loads(row[0]) if row else None
        if event:
            agent = {k: _scalar(event.get(k)) for k in ("role", "phase", "tool", "status", "cycle")}
            agent.update(callId=event.get("call_id"), startedAt=_time(event.get("started_at")), updatedAt=_time(event.get("at")))
            agent["targetRefs"] = clean_targets(event.get("targetRefs", []))
    changes.extend(projection.changes if projection is not None else _display_changes(snapshot))
    return {"schemaVersion": SCHEMA, "roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"),
            "observedAt": snapshot.get("observedAt"), "agent": agent, "decisions": decisions,
            "changes": changes[-200:], "latestQos": list(latest.values()), "actions": actions,
            "nodeStates": node_states(snapshot, graph_path),
            "capabilities": {"podScaling": False, "qerPolicy": (capabilities or {}).get("aiPolicy", False)},
            "performance": projection.performance if projection is not None else capacity_verdict(snapshot)}
