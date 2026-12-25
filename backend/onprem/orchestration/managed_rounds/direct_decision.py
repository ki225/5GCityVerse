"""Discuss, choose and apply one bounded change using direct round storage and the kube watch."""

import asyncio
import json
import logging
import time
from contextlib import contextmanager
from uuid import uuid4

import httpx

from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.intents.contracts import closed
from backend.onprem.governance.authorization import ActionAuthorization
from backend.onprem.governance.managed_actions import scale_rejection
from backend.onprem.domain.intents.proposal_schema import validate
from backend.onprem.runtime.scenarios.decision_actions import DecisionActions, action_catalog
from backend.onprem.runtime.ue.direct_gnb import candidates, serving_topology

LOG = logging.getLogger("uvicorn.error.scenario_ai")
ROLES = ("capacity_deployment", "qos_policy", "session_continuity")
TEXT = {"type": "string", "minLength": 1, "maxLength": 1500}


def options(values):
    return {"type": "string", "enum": list(values)}


def decision_schema(catalog, demands, city, scale, facilities):
    branches = [closed({"hold": closed({})})]
    for kind in catalog:
        fields = {}
        if kind == "deploy_gnb":
            fields["facility"] = options(sorted(facilities))
        elif kind == "scale_nf":
            fields.update(
                deployment=options(sorted(k for k, v in scale["deployments"].items() if scale_rejection(v) is None)),
                replicas={
                    "type": "integer",
                    "minimum": scale.get("min_replicas", 1),
                    "maximum": scale.get("max_replicas", 3),
                },
            )
        else:
            fields["demandId"] = options(demands)
            if kind == "reattach_ue":
                fields["gnb"] = options(c["id"] for c in deployed_gnb_cells(city))
            if kind == "place_application":
                fields["site"] = options(sorted(city["city"]["sites"]))
            if kind == "update_qos":
                rate = {"type": "integer", "minimum": 1, "maximum": 500000}
                fields.update(uplinkKbps=rate, downlinkKbps=rate)
        branches.append(closed({kind: closed(fields)}))
    return closed({"reason": TEXT, "choice": {"anyOf": branches}})


def workload_view(cache):
    result = []
    for kind in ("Pod", "Deployment", "StatefulSet"):
        for obj in cache.list(kind):
            m, status = obj["metadata"], obj.get("status", {})
            labels = m.get("labels", {})
            result.append(
                dict(
                    kind=kind,
                    name=m["name"],
                    component=labels.get("cityverse.io/component"),
                    site=labels.get("cityverse.io/site"),
                    node=obj["spec"].get("nodeName"),
                    phase=status.get("phase"),
                    ready=next(
                        (c["status"] == "True" for c in status.get("conditions", []) if c["type"] == "Ready"),
                        None,
                    ),
                    replicas=obj["spec"].get("replicas"),
                    readyReplicas=status.get("readyReplicas"),
                )
            )
    return result


class DirectDecisionRunner:
    def __init__(self, context, config):
        self.context = context
        self.authorization = ActionAuthorization(context, config)
        self.policy = config.get("scenario_ai_iteration") or {}
        self.providers = config.get("providers", {})

    @property
    def catalog(self):
        return self.authorization.catalog(action_catalog(self.context, self.providers))

    @property
    def interval(self):
        return self.policy.get(
            "intervalSeconds",
            self.policy.get("measurementProtocol", {}).get("minimum_evaluation_seconds", 30),
        )

    @property
    def max_rounds(self):
        return self.policy.get("maxRounds", 5)

    async def run(self, *, scenario_run_id, trigger="manual"):
        run = scenario_run_id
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

        @contextmanager
        def timed(name):
            opened = time.monotonic()
            timings[name] = dict(startedAt=time.time())
            try:
                yield
            finally:
                timings[name].update(endedAt=time.time(), seconds=round(time.monotonic() - opened, 3))

        async def event(phase, **fields):
            return await direct.save(run, decisionEvent=(key, phase, dict(fields, phaseTimings=timings.copy(),
                                                                         timingSettings=settings.copy())))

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
            with timed(name):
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
            phase = "input"
            try:
                await event("deciding", trigger=trigger)
                self.authorization.require_planner()
                body, latest_rtt = await asyncio.to_thread(direct.store.decision_inputs, run)
                definition = body["cityScenarioDefinition"]
                rows = current["startupReceipt"]["demands"]
                targets = body.get("qualityTargets", {})
                latest = {m["demandId"]: m for m in current.get("recentIntervals", [])}
                demands = {}
                for d in definition["demands"]:
                    row = next(r for r in rows if r["demandId"] == d["demandId"])
                    sample = latest.get(d["demandId"]) or row.get("receiverMeasurement")
                    demands[d["demandId"]] = dict(
                        d,
                        qualityTargets=targets.get(d["demandId"], []),
                        latestInterval=sample,
                        **{
                            k: row.get(k)
                            for k in (
                                "state",
                                "measurementError",
                                "podName",
                                "applicationSite",
                                "position",
                                "expectedGnbId",
                                "pduSessionId",
                                "actualGnbId",
                                "upfId",
                                "direction",
                                "offeredBps",
                                "pduEstablished",
                                "trafficStarted",
                            )
                        },
                    )
                data = dict(
                    demands=demands,
                    workloads=workload_view(self.context.kube_cache),
                    latestRttObservation=latest_rtt,
                    previousDecisions=[
                        {k: d.get(k) for k in ("choice", "applied", "improved", "error", "comparisons")}
                        for d in current.get("aiDecisions", [])[-5:]
                    ],
                )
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
                catalog = self.catalog
                schema = decision_schema(
                    catalog,
                    demands,
                    serving_topology(self.context),
                    self.providers.get("kubernetes_scale", {}),
                    candidates(self.context),
                )
                async with asyncio.timeout(model_budget) as deadline:
                    notes = await ask(
                        client,
                        "discussion",
                        data,
                        "Assess capacity, QoS and session continuity from these measurements and targets. "
                        "State concrete observations or missing metrics for each perspective.",
                        roles,
                        "qos_policy",
                    )
                    await event("discussed", discussion=notes, provenance=list(provenance))
                    phase = "decision"
                    plan = await ask(
                        client,
                        "decision",
                        dict(data, discussion=notes),
                        "Select one enumerated change for the running demands, or hold if appropriate. "
                        "When a target is missed and a change can address it, select that change. "
                        "Maintain requested service and traffic. Stop or remove only an unwanted workload. "
                        "Consider offered rate, receiver rate, loss, RTT, past effects and disruption. "
                        "Explain your choice in Traditional Chinese.",
                        schema,
                        "capacity_deployment",
                    )
                kind, parameters = next(iter(plan["choice"].items()))
                choice = dict(kind=kind, **parameters)
                plan["choice"] = choice
                if kind == "hold":
                    await event("completed", **plan, action=kind, outcome="hold", provenance=provenance)
                    return
                phase = "authorization"
                grant, at_dispatch = await self.authorization.authorize(
                    run, key, body, choice, lambda: self.catalog, event)
                selected = grant["affectedDemands"]
                baseline = {
                    s["demandId"]: s
                    for s in at_dispatch.get("recentIntervals", [])
                    if s["demandId"] in selected
                }
                await event(
                    "applying",
                    **plan,
                    action=kind,
                    provenance=provenance,
                    agentId=grant["agentId"],
                    authorizationReason=grant["reason"],
                    baseline=baseline,
                    targets={k: targets.get(k, []) for k in selected},
                    beforeSampleIds=[f"{run}:{s['sequence']}" for s in baseline.values()],
                )
                phase = "execution"
                with timed(phase):
                    async with asyncio.timeout(action_budget) as deadline:
                        current = await asyncio.to_thread(direct.store.current, run)
                        self.authorization.recheck(run, body, current, choice, lambda: self.catalog, grant)
                        validate(dict(choice={kind: parameters}, reason=plan["reason"]), decision_schema(
                            self.catalog, demands, serving_topology(self.context),
                            self.providers.get("kubernetes_scale", {}), candidates(self.context)))
                        result = await DecisionActions(self.context, self.providers).execute(run, body, choice)
                await event(
                    "applied",
                    applied=True,
                    readback=result,
                    appliedAt=time.time(),
                    outcome="applied",
                    measurementState="receiver_stopped"
                    if kind in ("remove_application", "stop_service_flows")
                    else "awaiting_interval"
                    if selected
                    else "no_active_demand",
                )
                await outcome("execution_applied")
            except asyncio.CancelledError as error:
                await outcome("execution_cancelled")
                await event("cancelled", outcome="cancelled", errorCode="scenario.ai_cancelled",
                            operationStep=getattr(error, "operation_step", None), cancelledPhase=phase,
                            diagnostic={"notes": getattr(error, "__notes__", [])})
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
                await event(
                    "failed",
                    outcome="failed",
                    applied=False if phase == "execution" else None,
                    errorCode=code,
                    error=detail[:600],
                    failedPhase=phase,
                    operationStep=step,
                    timeoutSource=source,
                    provenance=provenance,
                    diagnostic=getattr(error, "safe_evidence", {}),
                )
                LOG.warning(
                    "scenario_decision_failed round=%s phase=%s code=%s detail=%s",
                    run,
                    phase,
                    code,
                    detail[:300],
                )
