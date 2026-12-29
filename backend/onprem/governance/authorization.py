import asyncio
import math
import time

from backend.onprem.governance.policy import evaluate
from backend.onprem.governance.managed_actions import ACTION_FIELDS, RETIRED_ACTIONS, choices
from backend.onprem.core.errors import ApplicationError

_BINDINGS = ("podUid", "applicationPodUid", "applicationServiceUid", "actualGnbId", "jobId", "jobStartedAt",
             "pduSessionId", "upfId", "trafficStarted", "pduEstablished", "resumeTraffic")
_LIMITS = {
    "allowed_actions": lambda v: type(v) is list and all(
        type(x) is str and (x in ACTION_FIELDS or x in RETIRED_ACTIONS) for x in v),
    "allowed_ues": lambda v: type(v) is list and all(type(x) is str and x for x in v),
    "max_rate_kbps": lambda v: type(v) is int and v > 0,
}


class ActionAuthorization:
    def __init__(self, context, config):
        self.context = context
        self.config = config
        self._pending = {}

    async def set_active(self, agent_id, active):
        registry = self.context.agent_registry
        async with self.context.resource_locks.hold("agent-registry"):
            try:
                registry.revision(agent_id)
            except KeyError:
                raise ApplicationError(404, "agent.not_found", "Unknown agent") from None

            async def update():
                await asyncio.to_thread(self.context.agent_journal.set_active, agent_id, active)
                state = registry.set_active(agent_id, active)
                if not active:
                    self.revoke(agent_id=agent_id)
                return state

            task = asyncio.create_task(update())
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                await task
                raise

    def _settings(self):
        limits = self.config.get("agent_policy", {})
        timeout = self.config.get("approval_timeout_seconds", 120)
        if (type(limits) is not dict or any(k not in _LIMITS or not _LIMITS[k](v) for k, v in limits.items())
                or type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0):
            raise ApplicationError(403, "policy.invalid_config", "The agent policy configuration is invalid")
        return limits, timeout

    def require_planner(self):
        registry = self.context.agent_registry
        try:
            for agent_id in ("planner", "monitor"):
                registry.resolve(agent_id)
        except (KeyError, PermissionError):
            raise ApplicationError(403, "policy.agent_unavailable", "A required agent is not active") from None

    def catalog(self, providers):
        limits, _ = self._settings()
        actions = {kind for agent in self.context.agent_registry.discover() for kind in agent["capabilities"]}
        return {kind: provider for kind, provider in providers.items()
                if kind in ACTION_FIELDS and kind in actions
                and kind in limits.get("allowed_actions", ACTION_FIELDS)}

    def _scale_options(self):
        from backend.onprem.runtime.scenarios.decision_actions import scale_options

        return scale_options(self.context, self.config.get("providers", {}))

    def choices(self, catalog, demands, eligible=None):
        limits, _ = self._settings()
        options = self._scale_options() if "scale_nf" in catalog else {}
        if eligible is not None:
            options = {name: [n for n in counts if n in eligible.get(name, ())] for name, counts in options.items()}
        return choices(catalog, demands, options, limits)

    def _grant(self, run, body, current, choice, catalog, startup_deployment=None):
        limits, _ = self._settings()
        self.require_planner()
        if run in getattr(self.context.round_coordinator.direct, "stopping", ()):
            raise ApplicationError(409, "policy.not_running", "The scenario round is stopping")
        grant = evaluate(self.context.agent_registry, catalog(), body, current, choice,
                         allowed_actions=limits.get("allowed_actions"), allowed_ues=limits.get("allowed_ues"),
                         startup_deployment=startup_deployment)
        if current["roundId"] != run:
            raise ApplicationError(409, "policy.stale_run", "The scenario round changed")
        rows = {r["demandId"]: r for r in current["startupReceipt"]["demands"]}
        if current.get("agentMode") == "manual":
            active = (current.get("aiDecisions") or [{}])[-1]
            if active.get("trigger") != "manual":
                raise ApplicationError(409, "policy.manual_control", "Automatic decisions are paused")
            grant.update(requiresApproval=True, reason="manual_control")
        grant["controlRevision"] = current.get("agentControlRevision", 0)
        grant["identityRevisions"] = tuple(self.context.agent_registry.revision(agent)
                                           for agent in ("planner", "monitor", grant["agentId"]))
        keys = grant["affectedDemands"]
        cache = self.context.kube_cache
        item = cache.get("Deployment", choice["deployment"])
        if not item or "Deployment" not in cache.synced or "Deployment" in cache.errors:
            raise ApplicationError(409, "policy.target_unknown", "Deployment is not synchronized")
        if choice["replicas"] not in self._scale_options().get(choice["deployment"], ()):
            raise ApplicationError(409, "policy.target_not_permitted", "The replica change is not permitted")
        if grant["reason"] == "startup_preauthorized":
            # Local policy: only a commissioned zero-baseline UPF slot at the central site, 0 to 1.
            compiled = self.context.bootstrap_commission.compiled
            spec = self.config.get("providers", {}).get("kubernetes_scale") or {}
            name = choice["deployment"]
            if (not any(slot["name"] == name and slot["replicas"] == 0
                        and slot["site"] == compiled["bootstrap"]["centralSiteId"]
                        for slot in compiled["city"].get("upfs", ()))
                    or spec.get("deployments", {}).get(name) != "UPF"
                    or item["spec"]["replicas"] != 0 or choice["replicas"] != 1):
                raise ApplicationError(409, "policy.target_not_permitted", "The replica change is not permitted")
        deployment = (item["metadata"]["uid"], item["metadata"]["generation"], item["spec"]["replicas"])
        return dict(grant, choice=dict(choice), deployment=deployment,
                    bindings={k: {name: rows[k].get(name) for name in _BINDINGS} for k in keys})

    def recheck(self, run, body, current, choice, catalog, grant):
        # fresh != grant below ties the persisted binding to the live uid, generation and replicas.
        before = list(grant["deployment"]) if grant["reason"] == "startup_preauthorized" else None
        fresh = self._grant(run, body, current, choice, catalog, before)
        if grant["reason"] == "verification_pending" and fresh["reason"] == "infrastructure_change":
            fresh["reason"] = grant["reason"]
        if fresh != grant:
            raise ApplicationError(409, "policy.authorization_stale", "The authorized resources changed")

    async def authorize(self, run, key, body, choice, catalog, event):
        choice = dict(choice) if type(choice) is dict else choice
        grant = None

        async def audit(name, reason):
            kind = choice.get("kind") if type(choice) is dict else None
            await asyncio.to_thread(
                self.context.agent_journal.record, name, grant["agentId"] if grant else "planner",
                run=run, decision=key, action=kind if type(kind) is str and kind in ACTION_FIELDS else None,
                reason=reason)

        async def load():
            return await asyncio.to_thread(self.context.round_coordinator.direct.store.current, run)

        try:
            current = await load()
            grant = self._grant(run, body, current, choice, catalog)
            if grant["requiresApproval"]:
                await audit("approval_requested", grant["reason"])
                await self._approval(run, key, grant, event)
                current = await load()
                self.recheck(run, body, current, choice, catalog, grant)
            await audit("permission_allowed", "approval.approved" if grant["requiresApproval"] else grant["reason"])
        except ApplicationError as error:
            await audit("permission_denied", error.code)
            raise
        except asyncio.CancelledError:
            await audit("permission_cancelled", "approval.cancelled")
            raise
        return grant, current

    async def _approval(self, run, key, grant, event):
        if key in self._pending:
            raise ApplicationError(409, "approval.duplicate", "An approval is already pending")
        timeout = self._settings()[1]
        future = asyncio.get_running_loop().create_future()
        record = dict(decisionId=key, roundId=run, agentId=grant["agentId"], choice=grant["choice"],
                      expiresAt=time.time() + timeout, reason=grant["reason"],
                      affectedDemands=grant["affectedDemands"])
        self._pending[key] = future, record
        try:
            async with asyncio.timeout(timeout):
                await event("awaiting_approval", action=grant["choice"]["kind"], choice=dict(grant["choice"]), approval=self._public(record))
                approved = await future
        except TimeoutError:
            raise ApplicationError(408, "approval.timeout", "The approval request expired") from None
        finally:
            del self._pending[key]
        if not approved:
            raise ApplicationError(403, "approval.rejected", "The action was rejected")

    @staticmethod
    def _public(record):
        return dict(record, choice=dict(record["choice"]), affectedDemands=list(record["affectedDemands"]))

    def pending(self, run=None):
        now = time.time()
        return [self._public(record) for future, record in self._pending.values()
                if not future.done() and record["expiresAt"] > now and run in (None, record["roundId"])]

    def revoke(self, run=None, *, agent_id=None):
        for future, record in self._pending.values():
            if (run in (None, record["roundId"]) and agent_id in (None, "planner", "monitor", record["agentId"])
                    and not future.done()):
                future.set_result(False)

    async def respond(self, run, key, approved):
        if type(approved) is not bool:
            raise ApplicationError(400, "approval.invalid", "approved must be a boolean")
        future, record = self._pending.get(key, (None, None))
        if record is None or record["roundId"] != run:
            raise ApplicationError(404, "approval.not_found", "No such approval request")
        if future.done() or record["expiresAt"] <= time.time():
            raise ApplicationError(409, "approval.closed", "The approval request is closed")
        future.set_result(approved)
        return dict(self._public(record), approved=approved)
