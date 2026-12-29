import asyncio
import logging
from uuid import uuid4

from backend.onprem.core import agent_gateway
from backend.onprem.core.errors import ApplicationError
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions

LOG = logging.getLogger("uvicorn.error.scenario_ai")


class Delegation:
    def __init__(self, context, providers):
        self.context = context
        self.providers = providers

    async def dispatch(self, run, key, body, grant, event, recheck):
        choice, agent = dict(grant["choice"]), grant["agentId"]
        message = dict(messageId=uuid4().hex, runId=run, decisionId=key, sender="planner",
                       recipient=agent, action=choice["kind"])
        sequence = 0

        async def send(state):
            nonlocal sequence
            sequence += 1
            await event("applying", delegation=dict(message, sequence=sequence, state=state))

        async def close(state):
            try:
                await send(state)
            except Exception:
                LOG.error("delegation journal unavailable for %s state=%s", key, state)

        async def check():
            await recheck()
            try:
                executor = self.context.agent_registry.executor_for(choice["kind"])["id"]
            except (KeyError, PermissionError):
                executor = None
            if executor != agent:
                raise ApplicationError(403, "policy.agent_unavailable", "No active agent may execute the action")

        failure = "rejected"
        unwritten = dict(status="skipped", deployment=choice.get("deployment"), written=False)
        try:
            await send("sent")
            await check()
            await send("accepted")
            await check()
            actions = DecisionActions(self.context, self.providers, recheck=check, deployment=grant.get("deployment"),
                                      control_revision=grant.get("controlRevision"))
            with agent_gateway.call("action", choice["kind"], roundId=run, agent=agent):
                failure = "escalated"
                result = await actions.execute(run, body, choice)
        except asyncio.CancelledError as error:
            if failure == "rejected":
                error.safe_evidence = unwritten
            await close("cancelled")
            raise
        except Exception as error:
            if failure == "rejected":  # Never reached the executor.
                error.safe_evidence = unwritten
            await close(failure)
            raise
        await close("completed")
        return result
