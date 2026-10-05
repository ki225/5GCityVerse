import asyncio
from copy import deepcopy

from backend.onprem.scenarios.round_runtime import NativeRoundCoordinator
from backend.onprem.scenarios.rounds import RoundLedger
from backend.onprem.tests.test_onprem_round_runtime import DeadlineClock, Resources, request


class Bridge:
    def __init__(self, *, delete_state="released"):
        self.calls = []
        self.delete_state = delete_state

    def candidates(self, snapshot):
        self.calls.append(("candidates", snapshot["sequence"], snapshot["policyRevision"]))
        row = snapshot["perUe"][0]
        return [{"id": "candidate-1", "supi": row["supi"], "verified": True}]

    def static_proposal(self, snapshot, supi):
        return {"snapshot": {k: snapshot[k] for k in ("roundId", "generation", "sequence", "policyRevision")},
                "candidateIds": ["candidate-1"], "rationale": "fixed commissioned candidate"}

    def apply(self, snapshot, proposal, *, strategy, model_result=None):
        self.calls.append(("create", strategy, deepcopy(proposal), deepcopy(model_result)))
        return [{"id": "owned-action", "accepted": True, "resourceUri": "/app-sessions/owned",
                 "policyRevision": snapshot["policyRevision"] + 1}]

    def observe_installation(self, action_id):
        self.calls.append(("observe", action_id))
        return {"installed": True}

    def verify_effect(self, action_id):
        self.calls.append(("effect", action_id))
        return {"effectVerified": True, "id": action_id}

    def delete_owned(self, round_id):
        self.calls.append(("delete", round_id))
        return [{"id": "owned-action", "cleanupState": self.delete_state}]


class Planner:
    model = "test-model"

    def plan(self, snapshot, candidates):
        return {"decision": {"snapshot": {k: snapshot[k] for k in
                    ("roundId", "generation", "sequence", "policyRevision")},
                "candidateIds": [candidates[0]["id"]], "rationale": "measured proposal"},
                "provider": "openai", "model": self.model, "responseId": "resp-owned-1",
                "status": "proposed", "applied": False}


def worker(tmp_path, strategy, *, delete_state="released"):
    bridge = Bridge(delete_state=delete_state)
    coordinator = NativeRoundCoordinator(RoundLedger(tmp_path / (strategy + ".db")), Resources(),
        poll_seconds=0.001, cleanup_timeout=0.3, result_seconds=0,
        monotonic=DeadlineClock(), policy_bridge=bridge, ai_planner=Planner())
    coordinator.capabilities.update(staticPolicy=True, aiPolicy=True)
    return coordinator, bridge


def test_ai_policy_lifecycle_persists_model_native_effect_and_cleanup(tmp_path):
    async def run():
        coordinator, bridge = worker(tmp_path, "ai")
        await coordinator.start(request(n=2, strategy="ai"))
        await coordinator.wait()
        end = await coordinator.snapshot()
        plan = next(a for a in end["actions"] if a["kind"] == "policy_plan")
        cleanup = next(a for a in end["actions"] if a["kind"] == "policy_cleanup")
        assert plan["responseId"] == "resp-owned-1"
        assert plan["ownedResourceUri"] == "/app-sessions/owned"
        assert plan["installed"] is True and plan["effectVerified"] is True
        assert end["policyRevision"] == 1 and cleanup["cleanupVerified"] is True
        assert [call[0] for call in bridge.calls] == ["candidates", "create", "observe", "effect", "delete"]
    asyncio.run(run())


def test_unknown_policy_delete_is_persisted_and_not_blindly_retried(tmp_path):
    async def run():
        coordinator, bridge = worker(tmp_path, "static", delete_state="delete_unknown")
        await coordinator.start(request(n=2, strategy="static"))
        await coordinator.wait()
        first = await coordinator.snapshot()
        cleanup = next(a for a in first["actions"] if a["kind"] == "policy_cleanup")
        assert cleanup["outcomeUnknown"] is True and first["cleanupStatus"] != "verified"
        await coordinator.recover()
        await coordinator.wait()
        assert [call[0] for call in bridge.calls].count("delete") == 1
    asyncio.run(run())


def test_policy_capabilities_remain_false_without_live_commissioning(tmp_path):
    coordinator = NativeRoundCoordinator(RoundLedger(tmp_path / "closed.db"), Resources(),
        policy_bridge=Bridge(), ai_planner=Planner())
    assert coordinator.capabilities["staticPolicy"] is False
    assert coordinator.capabilities["aiPolicy"] is False
