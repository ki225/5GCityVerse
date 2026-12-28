"""Discuss, choose and apply one bounded change using direct round storage and the kube watch."""

import asyncio
import json
import logging
import time
from contextlib import contextmanager
from uuid import uuid4

import httpx

from backend.onprem.domain.intents.contracts import closed
from backend.onprem.domain.scenarios.assurance import assurance
from backend.onprem.governance.authorization import ActionAuthorization
from backend.onprem.domain.intents.proposal_schema import validate
from backend.onprem.intents.planning import management_tasks
from backend.onprem.orchestration.observations.network_state import decision_context
from backend.onprem.orchestration.observations.service_planning import deployment_plan
from backend.onprem.agents.delegation import Delegation
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions, action_catalog

LOG = logging.getLogger("uvicorn.error.scenario_ai")
ROLES = ("capacity_deployment", "qos_policy", "session_continuity")
TEXT = {"type": "string", "minLength": 1, "maxLength": 1500}


def options(values):
    return {"type": "string", "enum": list(values)}


class DirectDecisionRunner:
    def __init__(self, context, config):
        self.context = context
        self.authorization = ActionAuthorization(context, config)
        self.delegation = Delegation(context, config.get("providers", {}))
        self.policy = config.get("scenario_ai_iteration") or {}
        self.providers = config.get("providers", {})

    @property
    def catalog(self):
        return self.authorization.catalog(action_catalog(self.context, self.providers))

    def decision_schema(self, demands, eligible=None):
        choices = self.authorization.choices(self.catalog, demands, eligible)
        return closed({"reason": TEXT, "choice": choices})

    @property
    def interval(self):
        return self.policy.get(
            "intervalSeconds",
            self.policy.get("measurementProtocol", {}).get("minimum_evaluation_seconds", 30),
        )

    @property
    def max_rounds(self):
        return self.policy.get("maxRounds", 5)

    async def verify_effect(self, run, key, body):
        with self.context.telemetry.span("ai.measurement", round_id=run, decision_id=key):
            return await self._verify_effect(run, key, body)

    async def _verify_effect(self, run, key, body):
        direct = self.context.round_coordinator.direct

        async def current():
            snapshot = await asyncio.to_thread(direct.store.current, run)
            if not snapshot or snapshot.get("stage") != "running" or snapshot["roundId"] != run:
                raise RuntimeError("Round is no longer running")
            decision = snapshot["aiDecisions"][-1]
            if decision["id"] != key or decision.get("rollback"):
                raise RuntimeError("NF change has been superseded")
            return decision

        decision = await current()
        deadline = decision["appliedAt"] + max(20, self.interval)
        cancelled = None
        try:
            while (decision.get("measurementState") == "awaiting_interval"
                   and time.time() < deadline and run not in direct.stopping):
                await asyncio.sleep(.5)
                decision = await current()
        except asyncio.CancelledError as error:
            cancelled = error
        impact = decision.get("impact")
        if impact and not impact["rollbackRequired"]:
            if decision.get("taskPlan"):
                await direct.save(run, decisionEvent=(key, "measured", dict(
                    taskPlan=management_tasks.verify(decision["taskPlan"], passed=True))))
            return
        receipt = decision["readback"]
        if not impact:
            impact = dict(beforeCost=receipt.get("totalCostBefore"), afterCost=receipt.get("totalCostAfter"),
                          beforeMetRatio=None, afterMetRatio=None, rollbackRequired=True,
                          reason="interrupted" if cancelled or run in direct.stopping else "measurement_timeout")
            if impact["reason"] == "measurement_timeout":
                self.context.telemetry.fail("ai.measurement", impact["reason"])

        async def compensate():
            actions = DecisionActions(self.context, self.providers, recheck=current)
            try:
                async with asyncio.timeout(self.policy.get("actionTimeoutSeconds", 180)):
                    result = await actions.undo(run, body, receipt)
                rollback = dict(status="success", readback=result)
            except Exception as error:
                rollback = dict(status="failed", errorType=type(error).__name__,
                                diagnostic=getattr(error, "safe_evidence", {}))
                self.context.telemetry.fail("ai.measurement", type(error).__name__)
                LOG.warning("NF rollback failed for %s: %s", key, type(error).__name__)
            report = {}
            if decision.get("taskPlan"):
                report["taskPlan"] = management_tasks.verify(
                    decision["taskPlan"], passed=False, rollback=rollback["status"])
            self.context.telemetry.annotate(
                outcome="rolled_back" if rollback["status"] == "success" else "rollback_failed")
            await direct.save(run, decisionEvent=(key, "measured", dict(
                report,
                measurementState=decision.get("measurementState") if decision.get("impact") else "incomplete",
                impact=impact, rollback=rollback, improved=decision.get("improved"),
                outcome="rolled_back" if rollback["status"] == "success" else "rollback_failed")))

        task = asyncio.create_task(compensate())
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError as error:
                cancelled = error
        task.result()
        if cancelled:
            raise cancelled
        return "hold"

    async def run(self, *, scenario_run_id, trigger="manual"):
        with self.context.telemetry.span("ai.decision_round", round_id=scenario_run_id, trigger=trigger):
            return await self._run(scenario_run_id, trigger)

    async def _run(self, run, trigger):
        direct = self.context.round_coordinator.direct
        key = "dai-" + uuid4().hex
        provenance = []
        timings = {name: None for name in ("discussion", "decision", "execution", "measure")}
        model_budget = self.policy.get("decisionTimeoutSeconds", 150)
        action_budget = self.policy.get("actionTimeoutSeconds", 180)
        settings = dict(intervalSeconds=self.interval, decisionTimeoutSeconds=model_budget,
                        actionTimeoutSeconds=action_budget)
        deadline = None
        kind = None
        grant = None
        goals = tasks = reported = None

        @contextmanager
        def timed(name):
            opened = time.monotonic()
            timings[name] = dict(startedAt=time.time())
            try:
                yield
            finally:
                timings[name].update(endedAt=time.time(), seconds=round(time.monotonic() - opened, 3))

        async def event(phase, **fields):
            nonlocal reported
            current_tasks = tasks
            # A hold is a successful conditional skip; the outcome tells it apart from applied and failed.
            self.context.telemetry.annotate(outcome=fields.get("outcome"))
            if current_tasks is not reported:
                fields["taskPlan"] = current_tasks
            result = await direct.save(run, decisionEvent=(key, phase, dict(fields, phaseTimings=timings.copy(),
                                                                           timingSettings=settings.copy())))
            reported = current_tasks
            return result

        async def outcome(status):
            if grant:
                try:
                    await asyncio.to_thread(self.context.agent_journal.record, status, grant["agentId"],
                                            run=run, decision=key, action=kind)
                except Exception:
                    LOG.error("decision audit unavailable for %s", key)

        async def ask(client, name, prompt, instructions, schema, role):
            self.authorization.require_planner()
            LOG.info("scenario_model_request round=%s phase=%s model=%s", run, name, client.model)
            with timed(name), self.context.telemetry.span("agent.model", role=role, phase=name, model=client.model):
                settings["modelPhaseTimeoutSeconds"] = getattr(client, "timeout", 45)
                async with asyncio.timeout(settings["modelPhaseTimeoutSeconds"]):
                    data, meta = await client.structured(
                        json.dumps(prompt, ensure_ascii=False, allow_nan=False),
                        instructions,
                        name=name,
                        schema=schema,
                    )
                validate(data, schema)
            provenance.append(
                dict(
                    responseId=meta["response_id"],
                    role=role,
                    phase=name,
                    requestedModel=client.model,
                    reportedModel=meta.get("reported_model"),
                )
            )
            return data

        async with self.context.resource_locks.hold("round-ai:" + run, timeout=None):
            current = await asyncio.to_thread(direct.store.current, run)
            if not current or current["stage"] != "running" or run in direct.stopping:
                return
            if trigger != "manual" and current.get("agentMode") == "manual":
                return
            previous = (current.get("aiDecisions") or [{}])[-1]
            if (previous.get("readback", {}) and previous["readback"].get("deploymentUid")
                    and not previous.get("rollback") and (previous.get("phase") == "applied"
                    or (previous.get("impact") or {}).get("rollbackRequired"))):
                body, _ = await asyncio.to_thread(direct.store.decision_inputs, run)
                return await self.verify_effect(run, previous["id"], body)
            phase = "input"
            try:
                await event("deciding", trigger=trigger)
                self.authorization.require_planner()
                body, latest_rtt = await asyncio.to_thread(direct.store.decision_inputs, run)
                targets = body.get("qualityTargets", {})
                data = await decision_context(self.context, body, current, latest_rtt)
                demands = data["demands"]
                data["previousDecisions"] = [
                    {k: d.get(k) for k in ("choice", "applied", "improved", "errorCode", "comparisons")}
                    for d in current.get("aiDecisions", [])[-5:]
                ]
                costs, eligible = deployment_plan(self.context, demands, data["assurance"], self.authorization._scale_options())
                goals = body.get("managementGoals")
                held = None
                if goals is not None:
                    history = current.get("aiDecisions", [])
                    costs["options"] = management_tasks.bound_changes(
                        goals, costs["options"] if costs.get("status") == "known" else {},
                        demands=demands, assurance=data["assurance"], decisions=history)
                    eligible = {name: [c["replicas"] for c in group] for name, group in costs["options"].items()}
                    tasks = management_tasks.build_plan(
                        self.context.agent_registry, scenario_run_id=run, intent_id=body.get("intentId"),
                        scenario_revision=body["cityScenarioDefinition"]["scenarioRevision"], demands=demands,
                        assurance=data["assurance"], agent_reviews=data["agentReviews"], nf_deployment=costs,
                        eligible=eligible, action_authorized="scale_nf" in self.catalog,
                        objectives=goals["targets"],
                        config_revision=body["cityScenarioDefinition"].get("configRevision"),
                        previous=next((d["taskPlan"] for d in reversed(history) if d.get("taskPlan")), None))
                    if not goals["allowScaling"]:
                        held = "管理目標未允許調整 NF 副本，維持現有部署。"
                    elif management_tasks.unverified(demands, data["assurance"]):
                        held = "部分需求缺少有效的基準量測，暫不調整 NF 副本。"
                    elif costs.get("status") != "known":
                        held = "無法取得部署成本，暫不調整 NF 副本。"
                    elif tasks["action"]["blockedBy"]:
                        held = "必要的代理或授權無法使用，暫停 NF 副本調整。"
                        costs["options"], eligible = {}, {}
                    data["management"] = dict(
                        {k: goals[k] for k in ("objective", "targets", "allowScaling", "allowReconnect")},
                        failedChanges=management_tasks.failed_choices(history)[-10:],
                        subintents=[{k: s[k] for k in ("demandId", "priority", "goals", "violations", "targetIds")}
                                    for s in tasks["subintents"]],
                        recovery={k: dict(incident=(v.get("incident") or {}).get("state"),
                                          consecutiveBreaches=v.get("consecutiveBreaches"),
                                          consecutiveMet=v.get("consecutiveMet"),
                                          causes=sorted({c["code"] for c in v.get("diagnosis", ())}))
                                  for k, v in data["assurance"]["demands"].items()})
                data["nfDeployment"] = costs
                schema = self.decision_schema(demands, eligible)
                no_change = len(schema["properties"]["choice"]["anyOf"]) == 1
                unmet = [d for key, d in demands.items()
                         if data["assurance"]["demands"].get(key, {}).get("status") != "met"]
                unreachable = any(d.get("path", {}).get("status") == "negotiate" for d in unmet)
                can_route = any(c.get("projectedPaths") for group in costs["options"].values() for c in group)
                can_save = any(c["deltaCost"] is not None and c["deltaCost"] < 0
                               for group in costs["options"].values() for c in group)
                reason = None
                if not unmet and not can_save:
                    reason = "各項服務量測均已達標，維持現有 NF Pod。"
                elif held:
                    reason = held
                elif unreachable and not can_route:
                    reason = "固定拓撲下有需求無法達標，調整 NF 副本無法縮短路徑，請協商服務要求。"
                elif no_change:
                    reason = "目前沒有符合站點設定與權限的 NF 副本調整選項。"
                if reason:
                    if tasks:
                        tasks = management_tasks.decide(tasks, self.context.agent_registry, "hold")
                    await event("completed", choice=dict(kind="hold"), action="hold", outcome="hold",
                                reason=reason, needsRenegotiation=unreachable or data["assurance"]["needsRenegotiation"],
                                assurance=data["assurance"], agentReviews=data["agentReviews"], provenance=[])
                    return "hold"
                from backend.onprem.agents.model.model_client import OpenAIClient

                client = (
                    getattr(getattr(self.context, "intent_discussion_model", None), "client", None)
                    or OpenAIClient.from_env()
                )
                phase = "discussion"
                roles = closed(
                    {
                        role: closed(
                            {"assessment": options(["feasible", "infeasible", "unknown"]), "reason": TEXT}
                        )
                        for role in ROLES
                    }
                )
                async with asyncio.timeout(model_budget) as deadline:
                    notes = await ask(
                        client,
                        "discussion",
                        data,
                        "Assess capacity, QoS and session continuity from these measurements and targets. "
                        "Reconcile independent agentReviews. Report disagreements and missing reviews. "
                        "Treat stale or unknown evidence as unverified. Distinguish allocatable from free capacity. "
                        "State concrete observations or missing metrics for each perspective.",
                        roles,
                        "qos_policy",
                    )
                    await event("discussed", discussion=notes, agentReviews=data["agentReviews"],
                                memory=data["memory"], guidance=data["guidance"], assurance=data["assurance"],
                                provenance=list(provenance))
                    phase = "decision"
                    plan = await ask(
                        client,
                        "decision",
                        dict(data, discussion=notes),
                        "Only change a listed NF replica count at its configured site, or hold. "
                        "Sites, coverage, gNBs, applications, offered traffic and QoS goals are fixed. "
                        "UPF slots have 0 or 1 replica. RAN reselects a shorter path only for eligible sessions, "
                        "with a temporary reconnect. Strict continuity UEs stay on their current UPF. "
                        "Minimize totalCost (sum of NF occupancy fractions). Prefer the cheapest option "
                        "that meets missed targets. If all targets are met, only consider removing idle capacity. "
                        "Choose hold unless evidence links a missed target to a remediable NF condition. "
                        "Consider offered rate, receiver rate, loss, RTT, past effects and disruption. "
                        "Use measured outcomes as context only. Explain any repeated regression. "
                        "For sustained breaches recommend renegotiation without silently lowering any target. "
                        "Explain your choice in Traditional Chinese."
                        + ("" if goals is None else
                           " Follow management.objective and target priority (5 is highest). Address "
                           "management.subintents in listed order. A target limit is the "
                           "worst acceptable bound, not a new target. Never degrade a met target or retry a "
                           "failedChanges entry. Use recovery evidence; hold when the cause is unknown."),
                        schema,
                        "capacity_deployment",
                    )
                kind, parameters = next(iter(plan["choice"].items()))
                choice = dict(kind=kind, **parameters)
                plan["choice"] = choice
                if kind == "hold":
                    if tasks:
                        tasks = management_tasks.decide(tasks, self.context.agent_registry, kind)
                    await event("completed", **plan, action=kind, outcome="hold", provenance=provenance)
                    return "hold"
                phase = "authorization"
                if tasks:
                    tasks = management_tasks.propose(tasks)
                with self.context.telemetry.span("action.check", round_id=run, action=kind):
                    grant, at_dispatch = await self.authorization.authorize(
                        run, key, body, choice, lambda: self.catalog, event)
                selected = grant["affectedDemands"]
                latest = assurance(at_dispatch, targets)
                if targets and selected and (
                    any(latest["demands"][k]["status"] not in ("met", "violated") for k in selected)
                    or (latest["status"] == "met" and parameters["replicas"] > grant["deployment"][2])
                ):
                    if tasks:
                        tasks = management_tasks.decide(tasks, self.context.agent_registry, "hold")
                    await event("completed", action="hold", choice=dict(kind="hold"), outcome="hold",
                                reason="核准後的最新量測不足以支持原提案，維持現有 NF Pod。",
                                assurance=latest, provenance=provenance)
                    return "hold"
                baseline = {
                    s["demandId"]: s
                    for s in at_dispatch.get("recentIntervals", [])
                    if s["demandId"] in selected
                }
                if tasks:
                    tasks = management_tasks.decide(tasks, self.context.agent_registry, kind)
                await event(
                    "applying",
                    **plan,
                    action=kind,
                    provenance=provenance,
                    agentId=grant["agentId"],
                    authorizationReason=grant["reason"],
                    nfDeployment=costs,
                    baseline=baseline,
                    targets={k: targets.get(k, []) for k in selected},
                    beforeSampleIds=[f"{run}:{s['sequence']}" for s in baseline.values()],
                )
                phase = "execution"

                async def recheck():
                    fresh = await asyncio.to_thread(direct.store.current, run)
                    self.authorization.recheck(run, body, fresh, choice, lambda: self.catalog, grant)
                    validate(dict(choice={kind: parameters}, reason=plan["reason"]), self.decision_schema(demands, eligible))

                with timed(phase):
                    async with asyncio.timeout(action_budget) as deadline:
                        result = await self.delegation.dispatch(run, key, body, grant, event, recheck)
                if tasks:
                    tasks = management_tasks.apply(
                        tasks, verifiable=bool(selected and result.get("deploymentUid")))
                await event(
                    "applied",
                    applied=True,
                    readback=result,
                    appliedAt=time.time(),
                    outcome="applied",
                    measurementState="awaiting_interval"
                    if selected
                    else "no_active_demand",
                )
                await outcome("execution_applied")
                if result.get("deploymentUid"):
                    phase = "measure"
                    return await self.verify_effect(run, key, body)
            except asyncio.CancelledError as error:
                if phase == "measure":
                    raise
                await outcome("execution_cancelled")
                if tasks:
                    tasks = management_tasks.fail(tasks, "scenario.ai_cancelled", canceled=True)
                await event("cancelled", outcome="cancelled", errorCode="scenario.ai_cancelled",
                            operationStep=getattr(error, "operation_step", None), cancelledPhase=phase,
                            diagnostic=getattr(error, "safe_evidence", {}))
                raise
            except Exception as error:
                await outcome("execution_failed")
                code = getattr(error, "code", None) or f"scenario.ai_{phase}_{type(error).__name__}"
                detail = str(error) or type(error).__name__
                cause = error.__cause__
                step = getattr(error, "operation_step", None) or getattr(cause, "operation_step", None)
                source = None
                if isinstance(error, (TimeoutError, httpx.TimeoutException)) or "timed out" in detail.lower():
                    if phase == "execution":
                        source = "action_deadline" if deadline and deadline.expired() else "native_operation"
                    elif phase in ("discussion", "decision"):
                        source = "decision_deadline" if deadline and deadline.expired() else "model_request"
                    else:
                        source = "decision_input"
                    step = step or (kind if phase == "execution" else phase)
                detail = " ".join(filter(None, (step, detail, *getattr(error, "__notes__", ()),
                                                *getattr(cause, "__notes__", ()))))
                self.context.telemetry.fail("ai.decision_round", code)
                if tasks:
                    tasks = management_tasks.fail(tasks, code)
                await event(
                    "failed",
                    **({"choice": choice} if tasks and kind not in (None, "hold") else {}),
                    outcome="failed",
                    applied=False if phase == "execution" else None,
                    errorCode=code,
                    error=detail[:600],
                    failedPhase=phase,
                    operationStep=step,
                    timeoutSource=source,
                    provenance=provenance,
                    diagnostic=getattr(error, "safe_evidence", getattr(cause, "safe_evidence", {})),
                )
                LOG.warning("scenario_decision_failed round=%s phase=%s code=%s", run, phase, code)
