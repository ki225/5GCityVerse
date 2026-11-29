"""Bounded action evidence captured by tools and read without native probes.

Display evidence never grants installation, cleanup or execution authority.
"""
from __future__ import annotations
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, age_fresh
from backend.onprem.api.projections.scenarios import _text, _number, _time
from backend.onprem.storage.journals.history import SavedEvidenceReader

import hashlib
import json
from backend.onprem.storage.core.connection import DatabaseError

from backend.onprem.core.errors import AgentLoopBlocked
from backend.onprem.api.projections.scenarios import _seconds
from backend.onprem.domain.evidence.measurements import qer_inventory, validate_installation
from backend.onprem.domain.evidence.measurements import GroupQerBlocked, _ambr_qer


SCHEMA = "cityverse.action-evidence/v1"
IDENTITY = ("supi", "sessionId", "smContextRef", "pfcpSeid", "upfEpoch", "slice", "upf", "sst", "sd")
COHORT = ("supi", "scenario", "slice", "sessionId", "smContextRef", "pfcpSeid", "upfEpoch", "upf", "sst", "sd", "ueIp")


def _hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _artifact(db, thread, ref):
    if not isinstance(ref, str):
        return {}
    row = db.artifact(thread, ref)
    value = json.loads(row[0]) if row else {}
    return value if isinstance(value, dict) else {}


def _display_records(db, thread):
    records, seen = [], set()
    for ref, encoded in db.cycle_artifacts(thread):
        value = json.loads(encoded)
        if type(value.get("cycle")) is int and value["cycle"] not in seen:
            records.append((ref, value))
            seen.add(value["cycle"])
    if "graph_events" in db.tables():
        pending = {}
        for encoded, in db.decision_events(thread):
            event = json.loads(encoded)
            cycle = event.get("cycle")
            if type(cycle) is not int or cycle in seen or event.get("phase") not in {"plan", "apply"}:
                continue
            value = pending.setdefault(cycle, {"cycle": cycle})
            for field in ("plan", "before", "action"):
                if event.get(field + "_ref"):
                    value.setdefault(field + "Ref", event[field + "_ref"])
        records.extend((value.get("actionRef") or value.get("planRef"), value) for value in pending.values())
    return records


def _rates_summary(inventory, supis):
    rates = [_ambr_qer(inventory[s]["qers"])["mbrKbps"] for s in supis]
    return {"ueCount": len(rates), "uplinkKbps": {"min": min(r["ul"] for r in rates), "max": max(r["ul"] for r in rates)},
            "downlinkKbps": {"min": min(r["dl"] for r in rates), "max": max(r["dl"] for r in rates)}} if rates else None


def qer_readback(snapshot, installed, before, *, journal_path=None):
    """Join original action/fence to already-saved kernel QER readbacks.

    installed is the immutable graph action artifact, not today's adapter view.
    The existing pure Validator.installation checks every treatment and holdout.
    """
    result = {"status": "missing", "consistency": "unknown", "requested": None, "before": None,
              "readback": None, "observedAt": None, "capturedAt": None, "receiptId": None,
              "reason": "historical_readback_missing", "source": "native-upf-qer", "historical": True}
    try:
        selected, receipt, baseline = installed["selected"], installed["receipt"], installed["qer_before"]
        action_id = receipt["id"]
        original = before.get("_actuatorSnapshot", before)
        if (not _text(action_id) or receipt.get("roundId") != snapshot.get("roundId")
                or (before.get("roundId"), before.get("generation")) != (snapshot.get("roundId"), snapshot.get("generation"))):
            return {**result, "reason": "action_scope_mismatch"}
        treatment = selected["treatmentSupis"]
        result["before"] = _rates_summary(baseline, treatment)
        owners = sorted(({key: row.get(key) for key in COHORT} for row in original["perUe"]), key=lambda row: str(row["supi"]))
        cohort_hash = _hash(owners)
        with SavedEvidenceReader.open(journal_path) as db:
            if not {"group_qer_actions", "native_qer_receipts"} <= db.tables():
                return result
            row = db.qer_action(action_id, snapshot["roundId"])
            if not row:
                return result
            record = json.loads(row[0])
            fence = record.get("fence", {})
            if (any(fence.get(k) != original.get(k) for k in ("roundId", "generation", "sequence", "policyRevision"))
                    or fence.get("fleetLease") != original.get("fleetLease") or fence.get("perUe") != original.get("perUe")
                    or record.get("profileId") != selected.get("profileId") or record.get("eventId") != selected.get("eventId")
                    or record.get("treatmentSupis") != sorted(treatment)
                    or record.get("holdoutSupis") != sorted(selected["holdoutSupis"])):
                return {**result, "reason": "action_fence_mismatch"}
            requested = record.get("profileRates")
            if (not isinstance(requested, dict) or set(requested) != {"ul", "dl"}
                    or any(type(requested[d]) is not int or not 1 <= requested[d] <= 500000 for d in requested)):
                return {**result, "reason": "requested_rates_missing"}
            result["requested"] = {"profileId": selected["profileId"], "uplinkKbps": requested["ul"], "downlinkKbps": requested["dl"]}
            # Exact action selection is bounded; phase alone is never trusted.
            rows = db.installed_qer_receipts(snapshot["roundId"], snapshot["generation"], action_id)
            partial = None
            for receipt_id, encoded in rows:
                saved = json.loads(encoded)
                if (saved.get("cohortSha256") != cohort_hash or any(saved.get(k) != original.get(k)
                        for k in ("roundId", "generation", "sequence", "policyRevision"))):
                    continue
                proof = saved.get("proof", {})
                sessions = proof.get("sessions", [])
                if proof.get("source") != "native-upf-qer" or not isinstance(sessions, list):
                    continue
                observed, captured = _time(proof.get("observedAt")), _time(saved.get("capturedAt"))
                if observed is None or captured is None or not age_fresh(_seconds(saved["capturedAt"]) - _seconds(proof["observedAt"]), EVIDENCE_WINDOW):
                    continue
                actual = {r.get("supi"): r for r in sessions if isinstance(r, dict)}
                if len(actual) != len(sessions) or set(actual) != set(baseline):
                    continue
                if any(any(actual[s].get(k) != baseline[s].get(k) for k in IDENTITY) for s in baseline):
                    continue
                qer_inventory(original, proof, captured_at=saved['capturedAt'])
                view = {**result, "readback": _rates_summary(actual, treatment), "observedAt": observed,
                        "capturedAt": captured, "receiptId": receipt_id}
                try:
                    validate_installation(receipt, selected, baseline, actual, requested)
                except AgentLoopBlocked:
                    partial = partial or {**view, "status": "partial", "consistency": "mismatch", "reason": "incomplete_installation_readback"}
                    continue
                return {**view, "status": "observed", "consistency": "consistent", "reason": None}
            return partial or result
    except (KeyError, TypeError, ValueError, DatabaseError, GroupQerBlocked, AgentLoopBlocked):
        return {**result, "status": "unavailable", "reason": "evidence_invalid_or_unavailable"}


def action_evidence(snapshot, *, graph_path=None, journal_path=None, cycle=None, action_id=None, call_id=None):
    """Pure reader for one cycle/action; no providers, tools or model calls."""
    if cycle is not None and (type(cycle) is not int or not 0 <= cycle <= 10000):
        raise ValueError("Invalid action cycle")
    if action_id is not None and not _text(action_id):
        raise ValueError("Invalid action id")
    if call_id is not None and not _text(call_id):
        raise ValueError("Invalid call id")
    answer = {"schemaVersion": SCHEMA, "roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"),
              "cycle": cycle, "actionId": action_id, "callId": call_id, "qer": {"status": "missing", "consistency": "unknown", "reason": "action_evidence_missing"},
              "resources": [], "diagnostics": [], "toolEvidence": []}
    thread = f"{snapshot.get('roundId')}:{snapshot.get('generation')}"
    try:
        with SavedEvidenceReader.open(graph_path) as db:
            if "graph_artifacts" not in db.tables():
                return answer
            installed, before = {}, {}
            if call_id is not None:
                row = db.call_event(thread, call_id) if "graph_events" in db.tables() else None
                actual_cycle = json.loads(row[0]).get("cycle") if row else None
                if type(actual_cycle) is not int or cycle is not None and actual_cycle != cycle:
                    answer["qer"]["reason"] = "call_not_found"
                    return answer
                cycle = actual_cycle
                answer["cycle"] = cycle
            for _, display in _display_records(db, thread):
                if cycle is not None and display.get("cycle") != cycle:
                    continue
                action = _artifact(db, thread, display.get("actionRef"))
                identity = action.get("receipt", {}).get("id")
                if action_id is not None and identity != action_id:
                    continue
                cycle = display.get("cycle")
                installed = action
                before = _artifact(db, thread, action.get("before_ref", display.get("beforeRef")))
                answer.update(cycle=cycle, actionId=identity)
                break
            if action_id is not None and not installed:
                answer["qer"]["reason"] = "action_not_found"
                return answer
            if installed:
                answer["qer"] = qer_readback(snapshot, installed, before, journal_path=journal_path)
            elif cycle is not None:
                answer["qer"]["reason"] = "no_policy_write_or_pending_action"
            rows = db.tool_artifacts(thread)
            for ref, encoded in reversed(rows):
                evidence = json.loads(encoded)
                if evidence.get("roundId") != snapshot.get("roundId") or evidence.get("generation") != snapshot.get("generation"):
                    continue
                if cycle is None or evidence.get("cycle") != cycle:
                    continue
                if call_id is not None and evidence.get("callId") != call_id:
                    continue
                # Saved log bodies have their own bounded, scoped page endpoint.
                view = {**{k: v for k, v in evidence.items() if k != "savedLogs"}, "evidenceRef": ref, "actionId": answer["actionId"], "relation": "cycle"}
                answer["toolEvidence"].append(view)
                parts = evidence.get("parts", []) if evidence.get("kind") == "overview" else [evidence]
                for part in parts:
                    item = {**view, **{k: v for k, v in part.items() if k != "savedLogs"}}
                    if part.get("kind") == "resource":
                        answer["resources"].append(item)
                    elif part.get("kind") == "diagnostic":
                        answer["diagnostics"].append(item)
            if cycle is not None and "graph_events" in db.tables():
                events = []
                for encoded, in db.cycle_events(thread, cycle, call_id):
                    event = json.loads(encoded)
                    events.append({k: event.get(k) for k in ("role", "phase", "tool", "status", "cycle", "kind")}
                        | {"callId": _text(event.get("call_id")), "at": _time(event.get("at")), "durationMs": _number(event.get("duration_ms"))})
                answer["events"] = list(reversed(events))
            return answer
    except (DatabaseError, ValueError, TypeError, KeyError):
        answer["qer"] = {"status": "unavailable", "consistency": "unknown", "reason": "evidence_invalid_or_unavailable"}
        return answer


def action_summaries(snapshot, *, graph_path=None, journal_path=None):
    """Small selectors for cycle decisions and actual tool calls; no log bodies."""
    from backend.onprem.api.network.query_observations import observation_artifact_view
    summaries, by_cycle = [], {}
    thread = f"{snapshot.get('roundId')}:{snapshot.get('generation')}"
    try:
        with SavedEvidenceReader.open(graph_path) as db:
            if "graph_artifacts" not in db.tables():
                return []
            for ref, display in _display_records(db, thread):
                cycle = display.get("cycle")
                if type(cycle) is not int:
                    continue
                action = _artifact(db, thread, display.get("actionRef"))
                receipt = action.get("receipt", {})
                plan = _artifact(db, thread, display.get("planRef"))
                before = observation_artifact_view(db, thread, display.get("beforeRef"))
                if (before.get("roundId"), before.get("generation")) != (snapshot.get("roundId"), snapshot.get("generation")):
                    continue
                identity = _text(receipt.get("id"))
                by_cycle[cycle] = identity
                summaries.append({"id": f"{thread}:{cycle}", "decisionId": f"{thread}:{cycle}", "cycle": cycle,
                    "actionId": identity, "callId": None, "at": _time(before.get("observedAt")), "type": "decision",
                    "action": plan.get("action") if plan.get("action") in {"apply", "hold"} else None,
                    "target": _text(plan.get("profile_id")), "scenario": _text(plan.get("group_id")), "slice": None,
                    "evidenceRef": ref, "relation": "action" if identity else "cycle", "targetRefs": [], "role": "planner"})
            for ref, encoded in db.tool_artifacts(thread):
                evidence = json.loads(encoded)
                if (evidence.get("roundId"), evidence.get("generation")) != (snapshot.get("roundId"), snapshot.get("generation")):
                    continue
                cycle, call = evidence.get("cycle"), _text(evidence.get("callId"))
                if type(cycle) is not int or not call:
                    continue
                summaries.append({"id": "call:" + call, "decisionId": f"{thread}:{cycle}", "cycle": cycle,
                    "actionId": by_cycle.get(cycle), "callId": call, "at": _time(evidence.get("observedAt")), "type": "tool",
                    "action": None, "target": _text(evidence.get("target")) or _text(evidence.get("tool")), "tool": _text(evidence.get("tool")),
                    "scenario": None, "slice": evidence.get("slice"), "evidenceRef": ref, "relation": "call",
                    "targetRefs": evidence.get("targetRefs", []), "role": evidence.get("role")})
            if "graph_events" in db.tables():
                known_calls = {s["callId"] for s in summaries if s["callId"]}
                for encoded, in db.tool_events(thread):
                    event = json.loads(encoded)
                    cycle, call = event.get("cycle"), _text(event.get("call_id"))
                    if type(cycle) is not int or not call or call in known_calls:
                        continue
                    known_calls.add(call)
                    summaries.append({"id": "call:" + call, "decisionId": f"{thread}:{cycle}", "cycle": cycle,
                        "actionId": by_cycle.get(cycle), "callId": call, "at": _time(event.get("at")), "type": "tool",
                        "action": None, "target": _text(event.get("tool")), "tool": _text(event.get("tool")),
                        "scenario": None, "slice": None, "evidenceRef": None, "relation": "call",
                        "targetRefs": event.get("targetRefs", []), "role": event.get("role")})
            return sorted(summaries, key=lambda r: (r["cycle"], r["at"] or "", r["id"]))[-200:]
    except (DatabaseError, ValueError, TypeError, KeyError):
        return []
