def action_evidence(snapshot, *, cycle=None, action_id=None, call_id=None):
    answer = {"schemaVersion": "cityverse.action-evidence/v1", "roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"),
              "cycle": cycle, "actionId": action_id, "callId": call_id, "qer": {"status": "missing", "consistency": "unknown", "reason": "action_evidence_missing"},
              "resources": [], "diagnostics": [], "toolEvidence": []}
    from backend.onprem.api.scenarios.direct_views import decision_evidence
    return decision_evidence(snapshot, answer)
