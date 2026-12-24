"""Discuss, choose and apply one bounded change using direct round storage and the kube watch."""

import asyncio
import copy
import json
import logging
import time
from contextlib import asynccontextmanager, contextmanager
from uuid import uuid4

import httpx

from backend.onprem.agents.tools.round_tools import RoundView
from backend.onprem.runtime.scenarios import decision_readback
from backend.onprem.core import agent_gateway, agent_telemetry
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.intents.intent_report import still_degraded
from backend.onprem.domain.intents.proposal_schema import validate
from backend.onprem.domain.scenarios.continuity import ContinuityConflict, interrupts, protected_ues
from backend.onprem.orchestration.managed_rounds.action_candidates import (build_candidates, candidate_view, cell_overloaded_for_restrict,
                                                                           app_site_limits, choice_of, current_ambr_kbps,
                                                                           downlink_pressure, session_of, upf_context,
                                                                           validate as validate_candidate)
from backend.onprem.orchestration.managed_rounds.action_candidates import HOLD_ID, HOST_PRESSURE_LIMIT
from backend.onprem.orchestration.managed_rounds.negotiation import NegotiationFailed, abstain, finalize, negotiate, new_record
from backend.onprem.orchestration.managed_rounds.negotiation_budget import RoundBudget
from backend.onprem.orchestration.managed_rounds.constraints import constrain, recovery_clear, switch_rejection
from backend.onprem.orchestration.managed_rounds.selection import assess
from backend.onprem.domain.scenarios.decision_policy import DEFAULT_DECISION_POLICY, executable_policy
from backend.onprem.domain.scenarios.round_verdict import (MIN_DECISION_PROBES, MIN_DECISION_RATE_SAMPLES, WINDOW_SAMPLES, is_stale,
                                                           demand_samples, observation_time, round_verdict, sample_shortfalls, window_metrics)
from backend.onprem.storage.scenario.round_events import METRIC_NAMES, _format_value
from backend.onprem.runtime.observability.core_reads import (CORE_NOTE, READ_ERRORS, PrometheusReads, core_observations,
                                                             link_loads, prometheus_url, unexpected_error)
from backend.onprem.runtime.scenarios.decision_actions import (AMBR_CEILING_KBPS, STEER_BACK_TIMEOUT, ActionRejected, DecisionActions, action_basis,
                                                                  action_catalog, basis_change, minimum_ambr)
from backend.onprem.runtime.resources.nf_scaling import scale_options
from backend.onprem.runtime.resources.site_budget import context_view as site_budget_view
from backend.onprem.runtime.resources.upf_slots import registry_for
from backend.onprem.runtime.ue.access_options import (access_note, access_options, gnb_loads, tc_context, upf_core_view,
                                                      upf_loads)
from backend.onprem.runtime.ue.direct_gnb import candidates, serving_topology

LOG = logging.getLogger("uvicorn.error.scenario_ai")


@asynccontextmanager
async def negotiation_checkpoints(store, run, decision_id):
    """Overlap each journal commit with the next read-only group. Flush in order before any dispatch."""
    if not hasattr(store, "checkpoint"):
        yield None
        return
    pending = None

    async def checkpoint(stage, progress):
        nonlocal pending
        if pending:
            await asyncio.shield(pending)
        pending = asyncio.create_task(asyncio.to_thread(store.checkpoint, run, decision_id, stage, progress))

    try:
        yield checkpoint
    finally:
        if pending:
            await pending

# A model request that fails to connect (or times out reading, or gets HTTP 429/5xx) is retried this many times after the first
# attempt, with these pauses, as long as the pause still fits the decision's model budget. 4xx (not 429) and
# schema / parse failures are the model's or our answer, not the transport's: they fail at once.
MODEL_RETRY_BACKOFF_SECONDS = (2, 4, 8)


async def measured_links(context, compiled, bindings, demands):
    """{(role, id): LinkLoad} of the gNBs measured by tc (core_reads.link_loads), {} when Prometheus or the plan is not
    available: every reader then falls back to the model (bottleneck unknown). Raises only GatewayUnavailable."""
    try:
        subjects, peers, delays = tc_context(compiled, bindings, demands)
        url = await prometheus_url(context) if subjects else None
        if not url:
            return {}
        return await link_loads(PrometheusReads(url), subjects, peers=peers, delays=delays)
    except agent_gateway.GatewayUnavailable:  # not a missing reading: the decision stops
        raise
    except READ_ERRORS as error:  # the read failed: no evidence, fall back to the model
        LOG.info("tc_measured_failed %s", str(error)[:200] or type(error).__name__)
        return {}
    except Exception as error:  # a programming error: raised under pytest (the test fails), counted and warned in service
        unexpected_error(error, "tc_measured")
        return {}


def error_class(error):
    """The error's code when it has one (else its class name): the category recorded in negotiation attempts."""
    return str(getattr(error, "code", None) or type(error).__name__)[:80]


def retryable_model_error(error):
    if isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout)):
        return True
    status = getattr(error, "http_status", None)
    return isinstance(status, int) and (status == 429 or 500 <= status <= 599)
# While waiting for enough samples (round_verdict.sample_shortfalls) the round snapshot is re-read this often.
SAMPLE_POLL_SECONDS = 2


UPF_SLOT_KINDS = ("deploy_upf", "drain_upf")
UPF_ACTION_KINDS = ("deploy_upf", "steer_session", "drain_upf")
DEFAULT_ACTION_TIMEOUT = 180
DEFAULT_UPF_ACTION_TIMEOUT = 300  # a UPF Pod takes up to 120 s to be Ready and 60 s to associate; a drain waits for sessions


def action_timeout(policy, kind):
    """Seconds one action of this kind may run: deploy_upf / drain_upf have their own limit."""
    if kind in UPF_SLOT_KINDS:
        return policy.get("upfActionTimeoutSeconds", DEFAULT_UPF_ACTION_TIMEOUT)
    return policy.get("actionTimeoutSeconds", DEFAULT_ACTION_TIMEOUT)


CANDIDATE_NOTE = (
    "candidates lists every change allowed this round; choose one by its id (H holds). Each carries its parameters, "
    "the expected effect from the latency / cell-capacity model and the core observations, and its cost. Deterministic "
    "rules reject overloaded cells and destinations over the UE's RTT target. Equal cell load is allowed for "
    "an observed RTT miss with at least 10% modeled improvement. A "
    "UE moved by a recent decision is not moved again, and changes that stop requested service are never offered. "
    "excludedCandidates says what was ruled out and why. The chosen candidate is re-checked against the newest round "
    "state before it runs; if it no longer holds, the round holds instead."
)


PRIORITY_NOTE = (
    " demands[].priority (high / normal / low, normal when absent) says whose miss matters more; a session ranks as its "
    "highest-priority demand. update_qos has two modes: without params.restrict it raises the session AMBR so the QER stops "
    "dropping offered traffic; with params.restrict it LOWERS the AMBR of a lower-priority session, and is listed only when "
    "a higher-priority UE (expected.protects) misses its target while sharing an overloaded gNB with it. A restrict "
    "candidate costs the restricted UE throughput: choose it only for a protected UE that really misses."
)


QOS_NOTE = (
    f"demands[].windowQos is the QoS of each demand over its last {WINDOW_SAMPLES} samples, the same window the round "
    "verdict uses, not a single sample. metrics[].value: rate and rtt_p95 are medians over the window, loss is total "
    "lost over total sent after leaving out the single worst probe when the window has 4 or more probes; noise is the window's own "
    "scatter (RTT: median absolute deviation of the per-sample p95; loss: half the range after leaving out the worst probe; "
    "0 with fewer than 3 samples), and a change counts as real only when it is larger than 10% of the before value and the "
    "noise, or when the metric crossed its target line; sampleCount, windowFrom and windowTo bound it; met is against the target. A single spike "
    "does not move these values. stale=true means the demand stopped reporting (metrics empty); value null means no "
    "usable sample. demands[].roundVerdict is the round verdict of that demand, computed from the same samples at the same "
    "instant as windowQos (confirmed over consecutive evaluations with a 10% dead band): state met / not_met / undecided and "
    "failedMetrics. It is the authority on whether a demand meets its targets (windowQos[].met is the plain threshold of "
    "the window alone). Never say all targets are met while any roundVerdict.state is not_met."
)


def measurement_wait(snapshot, now):
    """A new action could invalidate the previous action's comparison window."""
    from backend.onprem.domain.scenarios.decision_results import measure_deadline

    return max((d["appliedAt"] + measure_deadline(d) - now for d in snapshot.get("aiDecisions", ())
                if d.get("phase") == "applied" and d.get("measurementState") == "awaiting_interval"), default=0)


def selected_demands(choice, demands):
    """The demands whose before / after the decision is compared: the ones the choice acts on.

    A restrict update_qos acts on a lower-priority session but its effect is meant for the demands it protects, so those are
    compared too; otherwise comparisons and improved would never see the effect."""
    kind = choice["kind"]
    selected = ([choice["demandId"]] if "demandId" in choice
                else [k for k, d in demands.items() if d["trafficStarted"]])
    if kind in ("deploy_upf", "scale_nf"):
        # A new Pod alone does not change the existing UE data path.
        selected = []
    elif kind == "drain_upf":
        # Only the demands that really move (traffic on the slot) have a before and after.
        selected = [k for k, d in demands.items() if d.get("upfId") == choice["slot"] and d["trafficStarted"]]
    if kind in ("update_qos", "reattach_ue", "reestablish_sessions", "steer_session"):
        member = demands[choice["demandId"]]
        selected = [
            key
            for key, other in demands.items()
            if other["ueId"] == member["ueId"]
            and (key == choice["demandId"] or other["trafficStarted"])
            and (kind != "update_qos" or other["pduSessionId"] == member["pduSessionId"])
        ]
        if kind == "update_qos" and choice.get("restrict"):
            selected += [k for k in choice.get("protects") or []
                         if k in demands and k not in selected and demands[k]["trafficStarted"]]
    return selected


def verdict_view(verdict):
    """{demandId: {state, failedMetrics, pending}} of a round verdict, the part the model needs."""
    return {p["demandId"]: dict(state=p["verdict"], failedMetrics=p["failedMetrics"], pending=p["pending"])
            for p in verdict["perUe"]}


def unmet_summary(verdict):
    """One line naming the UEs that miss their targets in this verdict, with the missed metrics and values; '' when none."""
    parts = []
    for p in verdict["perUe"]:
        if p["verdict"] != "not_met":
            continue
        values = {m["key"]: m["value"] for m in p["metrics"]}
        missed = "、".join(f"{METRIC_NAMES.get(k, k)} {_format_value(k, values.get(k))}" for k in p["failedMetrics"])
        parts.append(p["ueId"] + (f"({missed})" if missed else ""))
    return "、".join(parts)


def hold_note(verdict):
    """What the round verdict said at decision time, recorded beside a hold's reason so the stated reason can never read as
    'all met' next to a UE that was judged not met."""
    unmet = unmet_summary(verdict)
    if unmet:
        return f"決策當下判定未達標:{unmet}"
    undecided = [p["ueId"] for p in verdict["perUe"] if p["verdict"] == "undecided"]
    return "決策當下判定:全部達標" if not undecided else f"決策當下尚未判定:{'、'.join(undecided)}"


def hold_reason(reason):
    """The model's hold reason; an empty or placeholder one ('選擇暫不變更') is replaced by an explicit statement."""
    text = (reason or "").strip()
    return "目前沒有可改善的調整動作,維持現狀" if not text or len(text) < 8 or text in ("選擇暫不變更", "暫不變更") else text


def window_qos(rows, targets, newest):
    stale = bool(rows) and is_stale(rows, newest)
    return dict(windowSamples=WINDOW_SAMPLES, stale=stale, metrics=[] if stale else window_metrics(rows, targets))


async def recheck_reattach(context, compiled, bindings, demands, snapshot, targets, slots, chosen):
    """Rebuild the move from current load, RTT evidence and cooldowns. Candidate IDs are local to each pool."""
    rows = {r["demandId"]: r for r in snapshot["startupReceipt"]["demands"]}
    if rows.keys() != demands.keys():
        return "round demands changed during the decision"
    for key, original in demands.items():
        if original["ueId"] == chosen["ueId"] and any(
                rows[key].get(k) != original.get(k) for k in ("ueId", "actualGnbId", "upfId", "pduSessionId", "trafficStarted")):
            return "the UE path or active sessions changed during the decision"
    fresh = {k: dict(d, **rows[k]) for k, d in demands.items()}
    measured = await measured_links(context, compiled, bindings, fresh)
    access = access_options(compiled, bindings, fresh, slots, measured)
    verdict = verdict_view(round_verdict(snapshot, targets))
    samples, newest = demand_samples(snapshot), observation_time(snapshot)
    for key, d in fresh.items():
        d.update(accessOptions=access.get(key), roundVerdict=verdict.get(key),
                 windowQos=window_qos(samples.get(key, []), targets.get(key, []), newest))
    pool, _ = build_candidates(fresh, ["reattach_ue"], snapshot.get("aiDecisions", []))
    if not any(c["params"] == chosen["params"] and c.get("ueId") == chosen["ueId"] for c in pool):
        return "the selected move is no longer eligible under current load, RTT or cooldown"


async def request_with_retry(call, deadline, attempts, label):
    """Run `call` (one model request); retry a transport failure with MODEL_RETRY_BACKOFF_SECONDS pauses while the pause still
    fits `deadline` (an asyncio Timeout of the decision's model budget, or None). `attempts["count"]` ends as the tries made."""
    attempts["count"] = 0
    while True:
        attempts["count"] += 1
        try:
            return await call()
        except Exception as error:
            retry = attempts["count"] - 1
            if not retryable_model_error(error) or retry >= len(MODEL_RETRY_BACKOFF_SECONDS):
                raise
            pause = MODEL_RETRY_BACKOFF_SECONDS[retry]
            if deadline is not None and asyncio.get_running_loop().time() + pause >= deadline.when():
                raise  # the pause would outlive the model budget
            LOG.warning("scenario_model_retry %s attempt=%s error=%s status=%s wait=%ss", label, attempts["count"],
                        type(error).__name__, getattr(error, "http_status", None), pause)
            await asyncio.sleep(pause)


class DirectDecisionRunner:
    def __init__(self, context, config):
        self.context = context
        self.policy = config.get("scenario_ai_iteration") or {}
        self.providers = config.get("providers", {})
        self.negotiating = {}  # Transient progress only. The final transcript is saved by the negotiated event.

    @property
    def catalog(self):
        return action_catalog(self.context, self.providers)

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
        with agent_telemetry.decision_round() as root:
            return await self._run(scenario_run_id, trigger, root)

    async def _run(self, run, trigger, root):
        direct = self.context.round_coordinator.direct
        decision_id = "dai-" + uuid4().hex
        provenance = []
        timings = {name: None for name in ("execution", "measure")}
        model_budget = self.policy.get("decisionTimeoutSeconds", 150)
        action_budget = self.policy.get("actionTimeoutSeconds", 180)
        settings = dict(intervalSeconds=self.interval, decisionTimeoutSeconds=model_budget,
                        actionTimeoutSeconds=action_budget)
        deadline = None
        kind = None
        policy = DEFAULT_DECISION_POLICY  # replaced by the round's decisionPolicy once the snapshot is read

        @contextmanager
        def timed(name):
            opened = time.monotonic()
            timings[name] = dict(startedAt=time.time())
            try:
                yield
            finally:
                timings[name].update(endedAt=time.time(), seconds=round(time.monotonic() - opened, 3))

        async def event(phase, **fields):
            root.set_attribute("cityverse.phase", phase)
            if phase == "failed":
                root.set_status(agent_telemetry.trace.StatusCode.ERROR)
            return await direct.save(run, decisionEvent=(decision_id, phase, dict(fields, decisionPolicy=policy,
                                                                         phaseTimings=timings.copy(),
                                                                         timingSettings=settings.copy())))

        async with self.context.resource_locks.hold("round-ai:" + run, timeout=None):
            current = await asyncio.to_thread(direct.store.current, run)
            if (not current or current["stage"] != "running" or run in direct.stopping or current.get("humanHandoff")
                    or (current.get("iterationControl") or {}).get("paused")):
                return
            while (remaining := measurement_wait(current, time.time())) > 0:
                await asyncio.sleep(min(remaining, SAMPLE_POLL_SECONDS))
                current = await asyncio.to_thread(direct.store.current, run)
                if not current or current["stage"] != "running" or run in direct.stopping or current.get("humanHandoff"):
                    return
            policy = current.get("decisionPolicy", "ai")  # rounds stored before the field existed ran ai (as in direct_views)
            pending = current.get("intentRecovery")
            if trigger == "automatic" and pending:
                if pending.get("status") != "pending":
                    return
                if current.get("automaticDecisions", 0) >= self.max_rounds:
                    await direct.save(run, intentRecovery=dict(pending, status="blocked", reasonCode="budget_exhausted"))
                    return
            phase = "input"
            try:
                started = await event("deciding", trigger=trigger, **agent_telemetry.decision_context(current, decision_id))
                if started and (started.get("humanHandoff") or (started.get("iterationControl") or {}).get("paused")):
                    return
                reopen = (started or {}).get("intentRecovery") or {}
                if reopen.get("decisionId") != decision_id:
                    reopen = None
                agent_gateway.require_open()  # else the round records why it is blocked, without waiting for samples first
                executable_policy(policy)  # a stored round with a removed or malformed policy fails here, no other policy decides for it
                # No model call on a thin window: wait (within the model budget) for every running UE to have enough samples,
                # else record the round as "insufficient data" and hold.
                waited = time.monotonic()
                while True:
                    # A demand that failed (no receiver interval at start, UE gone) never produces samples: waiting for it would only burn
                    # the whole budget every round, so it is left out of the sample wait (the verdict still names it).
                    active = [d["demandId"] for d in current["startupReceipt"]["demands"]
                              if d.get("trafficStarted") and d.get("state") != "failed"]
                    short = sample_shortfalls(current, active)
                    if not short or time.monotonic() - waited >= model_budget:
                        break
                    await asyncio.sleep(SAMPLE_POLL_SECONDS)
                    current = await asyncio.to_thread(direct.store.current, run)
                    if not current or current["stage"] != "running" or run in direct.stopping or current.get("humanHandoff"):
                        return
                if short:
                    ue_of = {d["demandId"]: d["ueId"] for d in current["startupReceipt"]["demands"]}
                    detail = "、".join(f"{ue_of.get(k, k)} 吞吐量 {v['rate']}/{MIN_DECISION_RATE_SAMPLES} 筆、回應 {v['probes']}/{MIN_DECISION_PROBES} 筆"
                                       for k, v in sorted(short.items()))
                    LOG.warning("scenario_decision_insufficient_samples round=%s waited=%.0fs %s", run,
                                time.monotonic() - waited, detail)
                    await event("completed", reason="資料不足,維持現狀(未呼叫模型),等待樣本累積:" + detail, choice=dict(kind="hold"),
                                action="hold", outcome="hold", skipReason="insufficient_samples", insufficientSamples=short,
                                provenance=provenance)
                    return
                # Start the observation budget before reading topology and resource providers.
                captured_at = time.time()
                body, _ = await asyncio.to_thread(direct.store.decision_inputs, run)
                definition = body["cityScenarioDefinition"]
                rows = current["startupReceipt"]["demands"]
                protected = protected_ues(body, current)
                targets = body.get("qualityTargets", {})
                samples = demand_samples(current)
                newest = observation_time(current)
                verdict = round_verdict(current, targets)
                if reopen and (body.get("intentContract") != current.get("intentContract") or
                               not still_degraded(reopen, current.get("intentContract"), targets, verdict)):
                    await event("completed", action="hold", choice=dict(kind="hold"), outcome="hold",
                                reason="原目標或退化證據未通過重新確認。", skipReason="recovery_not_confirmed")
                    return
                seen_verdict = verdict_view(verdict)
                demands = {}
                for d in definition["demands"]:
                    row = next(r for r in rows if r["demandId"] == d["demandId"])
                    demands[d["demandId"]] = dict(
                        d,
                        **body.get("demandContext", {}).get(d["demandId"], {}),
                        qualityTargets=targets.get(d["demandId"], []),
                        windowQos=window_qos(samples.get(d["demandId"], []), targets.get(d["demandId"], []), newest),
                        roundVerdict=seen_verdict.get(d["demandId"]),
                        minimumAmbrKbps=minimum_ambr(row, rows),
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
                    key = d["demandId"]
                    sample_times = {r["observedAt"]: r["sampledAt"] for r in samples.get(key, ())}
                    demands[key]["sampledAtByMetric"] = {m["key"]: sample_times.get(m["windowTo"])
                                                          for m in demands[key]["windowQos"]["metrics"]}
                # A start payload from before priorities has no key: normal (the rows carry no priority; validate needs it at dispatch).
                priority_of = {d["demandId"]: d.get("priority") or "normal" for d in definition["demands"]}
                for demand_id, value in priority_of.items():
                    demands[demand_id]["priority"] = value
                compiled = self.context.bootstrap_commission.compiled
                registry = registry_for(self.context)
                if registry is not None:
                    await registry.refresh_capability()
                    await registry.retry_cleanup()  # a slot left half removed is finished before anything new is offered
                slot_view = registry.view() if registry is not None else {}
                bindings = getattr(self.context.bootstrap_commission, "bindings", ())
                measured = await measured_links(self.context, compiled, bindings, demands)
                access = access_options(compiled, bindings, demands, slot_view, measured)
                upf_rows = upf_loads(compiled, demands, None, measured)
                for demand_id, value in access.items():
                    demands[demand_id]["accessOptions"] = value
                LOG.info("scenario_access_options round=%s %s", run, json.dumps(access, ensure_ascii=False))
                core, upf_usage = await core_observations(self.context, demands)
                upf_core_view(core, upf_rows)
                for demand_id, value in upf_usage.items():
                    demands[demand_id]["upfUsage"] = value
                LOG.info("scenario_core_observations round=%s available=%s %s", run, core.get("available"),
                         json.dumps(dict(core, upfUsage=upf_usage), ensure_ascii=False)[:2000])
                catalog_kinds = list(self.catalog)
                data = dict(
                    demands=demands,
                    qosNote=QOS_NOTE,
                    coreObservations=core,
                    coreNote=CORE_NOTE,
                    accessNote=access_note(compiled, catalog_kinds),
                    gnbLoad=gnb_loads(compiled, demands, None, measured),
                    candidateNote=CANDIDATE_NOTE + PRIORITY_NOTE,
                    previousDecisions=[
                        {k: d.get(k) for k in ("choice", "applied", "improved", "outcome", "comparisons")}
                        for d in current.get("aiDecisions", [])[-5:]
                    ],
                )
                serving = serving_topology(self.context)
                deployed = {c["id"] for c in deployed_gnb_cells(serving)}
                deployable = [f for f, cell in candidates(self.context).items() if cell.get("id", f) not in deployed]
                history = current.get("aiDecisions", [])
                # The five-message prompt window can omit the last applied cap on a long-lived session.
                for demand in demands.values():
                    demand["currentAmbrKbps"] = current_ambr_kbps(history, demands, session_of(demand))
                shared_upf = ((compiled.get("bootstrap") or {}).get("upf") or {}).get("name")
                smf_sessions = {}
                if registry is not None:
                    by_supi = {b[1].supi: ue for ue, b in (getattr(getattr(self.context, "city_bootstrap", None),
                                                                    "bindings", None) or {}).items()}
                    members, others = {d["ueId"] for d in demands.values()}, {}
                    for slot_id, listed in (await registry.census()).items():
                        if listed is not None:
                            # The agents see these through the candidates: a subscriber outside the round is only counted.
                            owners = [by_supi.get(s.get("supi")) or s.get("supi") for s in listed]
                            smf_sessions[slot_id] = [o if o in members else others.setdefault(o, f"other-ue-{len(others) + 1}")
                                                     for o in owners]
                upf_facts = upf_context(slot_view, compiled, core, shared_upf, smf_sessions, upf_rows,
                                        site_budget_view(self.context, slot_view, rows))
                sites = (compiled.get("city") or {}).get("sites") or {}
                core["siteBudgets"] = {site: dict(row, tier=sites.get(site, {}).get("tier"))
                                       for site, row in upf_facts["budget"]["sites"].items()}
                scale = self.providers.get("kubernetes_scale", {})
                if "scale_nf" in catalog_kinds:
                    upf_facts["scaling"] = scale_options(self.context.kube_cache, scale, compiled, core, upf_facts["budget"],
                                                         HOST_PRESSURE_LIMIT, history)
                pool, excluded = build_candidates(demands, catalog_kinds, history, data["gnbLoad"], deployable,
                                                  AMBR_CEILING_KBPS, upf_facts)
                if protected:
                    allowed = []
                    for candidate in pool:
                        slot = candidate["params"].get("slot")
                        if interrupts(candidate["kind"], protected, candidate.get("ueId"), rows=rows, slot=slot,
                                      owners=smf_sessions.get(slot) or ()):
                            excluded.append(dict(kind=candidate["kind"], scope=slot or candidate.get("ueId"),
                                                 reason="continuity forbids interruption"))
                        else:
                            allowed.append(candidate)
                    pool = allowed
                if reopen:
                    affected = reopen["demandId"]
                    pool = [c for c in pool if c["kind"] == "hold" or c["params"].get("demandId") == affected
                            or affected in (c["params"].get("protects") or ())]
                original_pool = pool
                pool, blocked, feasibility = constrain(demands, data["gnbLoad"], history, pool)
                excluded.extend(blocked)
                by_id = {c["id"]: c for c in pool}
                assessment = assess(demands, pool, history, feasibility)
                assessment["filteredCount"] = len(blocked)
                if blocked:
                    shadow = assess(demands, original_pool, history, feasibility)
                    assessment["beforeConstraints"] = shadow["ranking"][0]["candidateId"]
                assessment["route"] = policy
                data["rateBounds"] = {k: feasibility[k] for k in ("status", "gapBps", "affectedDemandIds", "hotspots")}
                data.update(candidates=candidate_view(pool), excludedCandidates=excluded)
                LOG.info("scenario_candidates round=%s %s excluded=%s", run,
                         json.dumps(candidate_view(pool), ensure_ascii=False)[:3000],
                         json.dumps(excluded, ensure_ascii=False)[:1500])
                from backend.onprem.agents.model.model_client import OpenAIClient

                client = getattr(getattr(self.context, "intent_discussion_model", None), "client", None)
                await event("discussed", assessment=assessment, accessOptions=access, gnbLoad=data["gnbLoad"], coreObservations=core,
                            upfUsage=upf_usage, candidates=data["candidates"], excludedCandidates=excluded)
                view = RoundView(round_id=run, captured_at=captured_at, demands=copy.deepcopy(demands), gnb_load=copy.deepcopy(data["gnbLoad"]),
                                 core=copy.deepcopy(core),
                                 history=copy.deepcopy(data["previousDecisions"]), candidates=copy.deepcopy(pool),
                                 excluded=copy.deepcopy(excluded), upf_slots=copy.deepcopy(slot_view),
                                 upf_sites=copy.deepcopy(upf_facts["sites"]), upf_load=copy.deepcopy(upf_rows),
                                 notes={k: data[k] for k in ("qosNote", "accessNote", "coreNote", "candidateNote", "rateBounds")})
                max_calls = self.policy.get("negotiationMaxToolCalls", 8)
                max_rounds = self.policy.get("negotiationMaxToolRounds", 4)
                # Count intermediate tool responses too. Already in-flight requests can finish together.
                token_budget = self.policy.get("negotiationTokenBudget", 64000)
                if type(token_budget) is not int or token_budget <= 0:
                    raise ValueError("negotiationTokenBudget must be a positive integer")
                settings["negotiationTokenBudget"] = token_budget
                record = new_record(view)
                budget = RoundBudget(record, token_budget, max_calls, max_rounds)

                async def refresh(source, subject, keys):
                    if source == "smf":
                        if registry is None:
                            return {}
                        await registry.require_ready(subject)
                        return {("accepting", subject): True}
                    latest = await asyncio.to_thread(direct.store.current, run)
                    if not latest or latest.get("stage") != "running" or run in direct.stopping:
                        return {}
                    rows = {r["demandId"]: r for r in latest["startupReceipt"]["demands"]}
                    if rows.keys() != demands.keys():
                        return {}
                    values, cells = {}, {}
                    if any(field == "cell" for field, _ in keys):
                        fresh = {k: dict(d, **rows[k]) for k, d in demands.items()}
                        cells = gnb_loads(compiled, fresh)
                    for field, key in keys:
                        if field == "cell":
                            values[field, key] = (cells.get(key) or {}).get("utilization")
                        elif field in ("gnb", "upf"):
                            values[field, key] = rows[key].get("actualGnbId" if field == "gnb" else "upfId")
                        else:
                            window = window_qos(demand_samples(latest).get(key, []), targets.get(key, []), observation_time(latest))
                            for metric in window["metrics"]:
                                if metric["key"] == field:
                                    values[field, key] = metric["value"], metric["target"], metric["met"]
                    return values

                async def ask_agent(agent, name_, prompt, instructions, schema_name, schema, tools, call_tool):
                    nonlocal client
                    if client is None:
                        client = OpenAIClient.from_env()
                    agent_gateway.current().note(model=client.model)
                    LOG.info("scenario_model_request round=%s agent=%s phase=%s model=%s", run, agent, name_, client.model)

                    tries = []  # one entry per attempt, failed and retried ones too; negotiate() sums them into the totals

                    check_budget, bounded_tool = budget.allowance(agent, name_, call_tool)

                    def tried(error, usage, requests, opened, incomplete):
                        budget.settle(agent, usage, requests)
                        tries.append(dict(attempt=len(tries) + 1, error=None if error is None else error_class(error),
                                          usage=None if usage is None else dict(input_tokens=usage.get("input_tokens", 0),
                                                                                output_tokens=usage.get("output_tokens", 0)),
                                          requests=requests or 0, seconds=round(time.monotonic() - opened, 3)))
                        if incomplete:
                            tries[-1]["usageIncomplete"] = True

                    async def call():
                        check_budget({})
                        opened = time.monotonic()
                        try:
                            result = await client.structured_with_tools(
                                prompt, instructions, name=schema_name, schema=schema, tools=tools, call_tool=bounded_tool,
                                max_tool_rounds=max_rounds, max_tool_calls=max_calls, before_request=check_budget)
                        except (asyncio.CancelledError, Exception) as error:
                            tried(error, getattr(error, "usage", None), getattr(error, "requests", None), opened,
                                  getattr(error, "usage_incomplete", False))
                            raise
                        tried(None, result[1].get("usage"), result[1].get("requests"), opened, result[1].get("usage_incomplete"))
                        return result

                    try:
                        data_, meta = await request_with_retry(call, deadline, dict(count=0),
                                                               f"round={run} agent={agent} phase={name_}")
                        try:
                            validate(data_, schema)
                        except Exception as error:
                            tries[-1]["error"] = error_class(error)  # the answer arrived but is not valid
                            raise
                    except BaseException as error:
                        error.attempts = tries
                        raise
                    provenance.append(dict(responseId=meta.get("response_id"), role=agent, phase=name_,
                                           requestedModel=client.model, reportedModel=meta.get("reported_model")))
                    return data_, dict(meta, model=client.model, attempts=tries)

                phase = "negotiation"
                failure = None
                ended = dict(outcome="ok", errorClass=None, errorCode=None)
                try:
                    try:
                        async with asyncio.timeout(self.policy.get("negotiationTimeoutSeconds", 300)) as deadline:
                            self.negotiating[decision_id] = record
                            try:
                                async with negotiation_checkpoints(direct.store, run, decision_id) as checkpoint:
                                    plan = await negotiate(view, ask_agent, record, refresh=refresh, checkpoint=checkpoint)
                                if budget.ledger["spentTokens"] > token_budget or any(
                                        message.get("error") == "token_budget" for message in record["messages"]):
                                    raise NegotiationFailed("negotiation", "token_budget")
                            finally:
                                self.negotiating.pop(decision_id, None)
                        if plan["candidateId"] == HOLD_ID:
                            ended["outcome"] = "hold"
                    except NegotiationFailed as error:
                        ended = dict(outcome="failed", errorClass="NegotiationFailed", errorCode=error.code)
                        failure = ("negotiation_failed", f"協商失敗(階段 {error.phase}:{error.code}),本輪維持現狀。")
                    except TimeoutError:
                        if not deadline.expired():
                            raise
                        for message in record["messages"]:
                            if message.get("error") == "cancelled":
                                abstain(record, message["agent"], message["phase"], "budget_exhausted", "negotiation_timeout")
                        ended = dict(outcome="timeout", errorClass="TimeoutError", errorCode=None)
                        failure = ("negotiation_timeout", "協商逾時,已完成的部分寫入紀錄,本輪維持現狀。")
                except Exception as error:
                    # Unexpected: keep the transcript so far, then let the failed handler below take over (nothing runs).
                    ended = dict(outcome="error", errorClass=type(error).__name__, errorCode=error_class(error))
                    record.update(ended)
                    finalize(record)
                    try:
                        await event("negotiated", negotiation=record, view=view.compact(), negotiationOutcome="error")
                    except Exception:
                        LOG.warning("scenario_negotiation_record_failed round=%s", run, exc_info=True)
                    raise
                record.update(ended)
                finalize(record)
                await event("negotiated", assessment=assessment, negotiation=record, view=view.compact(), negotiationOutcome=ended["outcome"])
                if failure:
                    await event("completed", reason=failure[1], choice=dict(kind="hold"), action="hold", outcome="hold",
                                skipReason=failure[0], verdictNote=hold_note(verdict), provenance=provenance)
                    return
                chosen = by_id[plan["candidateId"]]
                choice = choice_of(chosen)
                kind = choice["kind"]
                plan["choice"] = choice
                if kind == "hold":
                    plan["reason"] = hold_reason(plan.get("reason"))
                    plan["verdictNote"] = hold_note(verdict)
                    # H is a full decision unless a failed agent call left out a proposal or a review.
                    incomplete = any(message.get("error") for message in record["messages"])
                    skip = record["arbitration"].get("holdReason") or ("negotiation_incomplete" if incomplete else None)
                    if skip in ("no_candidates", "no_eligible_candidate"):
                        skip = None  # A conclusive rule-based hold is a completed arbitration.
                    await event("completed", **plan, action=kind, outcome="hold", provenance=provenance,
                                **(dict(skipReason=skip) if skip else {}))
                    return
                at_dispatch = await asyncio.to_thread(direct.store.current, run)
                if (not at_dispatch or at_dispatch["stage"] != "running" or run in direct.stopping or at_dispatch.get("humanHandoff")
                        or (at_dispatch.get("iterationControl") or {}).get("paused")):
                    await event("cancelled", outcome="cancelled")
                    return
                short = sample_shortfalls(at_dispatch, active)
                if interrupts(kind, protected_ues(body, at_dispatch), chosen.get("ueId"),
                              rows=at_dispatch["startupReceipt"]["demands"], slot=choice.get("slot")):
                    raise ContinuityConflict("The change would interrupt a protected UE")
                if short:
                    await event("completed", action="hold", choice=dict(kind="hold"), outcome="hold",
                                reason="協商期間量測已中斷或樣本不足，暫停變更。", skipReason="insufficient_samples",
                                insufficientSamples=short, provenance=provenance)
                    return
                # Recheck both directions of a cap change against fresh load and service evidence.
                extra = {}
                recovery = kind == "update_qos" and chosen["expected"].get("recovery")
                fresh_verdict = None
                if history or chosen["params"].get("restrict") or recovery or reopen:
                    refreshed = round_verdict(at_dispatch, targets)
                    if reopen and (at_dispatch.get("intentContract") != body.get("intentContract")
                                   or not still_degraded(reopen, at_dispatch.get("intentContract"), targets, refreshed)):
                        await event("completed", action="hold", choice=dict(kind="hold"), outcome="hold",
                                    reason="派發前原目標已恢復或退化證據不足。", skipReason="recovery_not_confirmed")
                        return
                    fresh_verdict = verdict_view(refreshed)
                    changed = switch_rejection(chosen, demands, at_dispatch.get("aiDecisions", ()), fresh_verdict)
                    if changed:
                        await event("completed", action="hold", choice=dict(kind="hold"), outcome="hold",
                                    reason="受影響的資源仍在冷卻，或量測判定尚未穩定。", skipReason=changed,
                                    provenance=provenance)
                        return
                if chosen["params"].get("restrict") or recovery:
                    # A cell that tc measures as not congested, or whose downlink is not the loaded direction, is not
                    # overloaded for a restriction: 0.0 makes validate_restrict refuse "the cell is no longer overloaded".
                    dispatch_rows = {r["demandId"]: r for r in at_dispatch["startupReceipt"]["demands"]}
                    now = await measured_links(self.context, compiled, bindings, dispatch_rows)
                    cells = gnb_loads(compiled, dispatch_rows, None, now)
                    if recovery:
                        expected = chosen["expected"]
                        row = dispatch_rows.get(choice["demandId"], {})
                        clear = (row.get("actualGnbId") == expected["gnbId"]
                                 and row.get("pduSessionId") == expected["pduSessionId"]
                                 and recovery_clear(cells.get(expected["gnbId"], {}))
                                 and all(fresh_verdict.get(k, {}).get("state") == "met" and not fresh_verdict[k]["pending"]
                                         for k in expected["protects"]))
                    else:
                        clear = any(fresh_verdict.get(k, {}).get("state") == "not_met" for k in choice["protects"])
                    if not clear:
                        await event("completed", reason="負載或受保護服務的狀態已變更，暫停調整限速。", choice=dict(kind="hold"),
                                    action="hold", outcome="hold", skipReason="qos_state_changed", provenance=provenance)
                        return
                    # The same rule as the offer (cell_overloaded_for_restrict): a measured congested downlink counts.
                    extra = dict(priority_of=priority_of, cell_utilization={g: load.get("utilization") for g, load in cells.items()},
                                 cell_overloaded={g: cell_overloaded_for_restrict(load) for g, load in cells.items()})
                if kind in UPF_ACTION_KINDS:
                    # The UPF load of the dispatch-time rows; a relief re-reads tc first (the measurement is its gate).
                    now_rows = {r["demandId"]: r for r in at_dispatch["startupReceipt"]["demands"]}
                    again = (await measured_links(self.context, compiled, bindings, now_rows)
                             if (chosen.get("expected") or {}).get("purpose") == "relief" else None)
                    latest = upf_loads(compiled, now_rows, None, again)
                    if any(l.get("capacityMbps") for l in latest.values()):  # no UPF capacity: nothing to re-check
                        extra["upf_load"] = latest
                receipt_rows = at_dispatch["startupReceipt"]["demands"]
                extra["budget"] = site_budget_view(self.context, registry.view() if registry is not None else {}, receipt_rows)
                if kind == "scale_nf":
                    fresh, _ = await core_observations(self.context, demands)
                    extra["scaling"] = scale_options(self.context.kube_cache, scale, compiled, fresh, extra["budget"],
                                                     HOST_PRESSURE_LIMIT, history)
                rejected = validate_candidate(chosen, at_dispatch["startupReceipt"]["demands"],
                                              at_dispatch.get("aiDecisions", []), self.catalog, minimum_ambr,
                                              registry.view() if registry is not None else {}, shared_upf,
                                              app_site_limits(compiled),
                                              (compiled.get("bootstrap") or {}).get("centralSiteId"),
                                              **extra)
                if not rejected and kind == "reattach_ue":
                    rejected = await recheck_reattach(self.context, compiled, bindings, demands, at_dispatch, targets,
                                                      registry.view() if registry is not None else {}, chosen)
                # Rows and slots as the agents saw them: a plan on facts that changed since is decided again next cycle.
                planned = action_basis(choice, rows, slot_view)
                rejected = rejected or basis_change(planned, action_basis(
                    choice, receipt_rows, registry.view() if registry is not None else {}))
                if rejected:
                    LOG.warning("scenario_candidate_rejected round=%s candidate=%s %s", run, chosen["id"], rejected)
                    await event("completed", **dict(plan, choice=dict(kind="hold")), action="hold", outcome="hold",
                                skipReason="validation_rejected", rejectedCandidate=dict(chosen, choice=choice),
                                validationError=rejected, verdictNote=hold_note(verdict), provenance=provenance)
                    return
                selected = selected_demands(choice, demands)
                impact_scope = {k: dict(ueId=d["ueId"], priority=d.get("priority"), targets=targets.get(k, []),
                                        gnbId=d.get("actualGnbId"), upfId=d.get("upfId"))
                                for k, d in demands.items() if d.get("trafficStarted") or k in selected} if selected else {}
                # Before = the window ending at the decision; the newest sample stays for job identity and timestamps.
                baseline, before_sequences = {}, set()
                for demand_id, rows_ in demand_samples(at_dispatch).items():
                    if demand_id in impact_scope:
                        metrics = window_metrics(rows_, targets.get(demand_id, []), used_sequences=before_sequences)
                        baseline[demand_id] = dict(rows_[-1], windowQos=metrics)
                expires = record["arbitration"].get("expiresAt")
                if expires is not None and time.time() >= expires:
                    await event("completed", candidateId=HOLD_ID, choice=dict(kind="hold"), action="hold", outcome="hold",
                                reason="執行前證據已過期，下一輪重新取證。", skipReason="evidence_expired", provenance=provenance)
                    return
                applying = await event(
                    "applying",
                    **plan,
                    action=kind,
                    provenance=provenance,
                    baseline=baseline,
                    impactScope=impact_scope,
                    targets={k: targets.get(k, []) for k in selected},
                    beforeSampleIds=[f"{run}:{seq}" for seq in sorted(before_sequences)],
                )
                # The round can stop while validation or the applying write is in flight.
                if run in direct.stopping or (applying is not None and (
                        applying.get("stage") != "running" or (applying.get("iterationControl") or {}).get("paused"))):
                    await event("cancelled", outcome="cancelled", applied=False, errorCode="scenario.ai_stopped")
                    return
                if expires is not None and time.time() >= expires:
                    await event("completed", candidateId=HOLD_ID, choice=dict(kind="hold"), action="hold", outcome="hold",
                                applied=False, reason="執行前證據已過期，下一輪重新取證。", skipReason="evidence_expired")
                    return
                phase = "execution"
                actions = None
                with timed(phase):
                    async with asyncio.timeout(action_timeout(self.policy, kind)) as deadline:
                        actions = DecisionActions(self.context, self.providers)
                        actions.deadline = deadline
                        actions.basis = choice, planned  # checked once more under the UE lock
                        if kind == "steer_session":  # a failed steer may take this long to steer the session back, beyond the limit
                            actions.steer_back_window = STEER_BACK_TIMEOUT
                        result = await actions.execute(run, body, choice, operation=decision_id)
                        if not decision_readback.confirmed(choice, result):
                            raise RuntimeError("Component readback did not confirm the requested change")
                await event(
                    "applied",
                    applied=True,
                    readback=result,
                    appliedAt=time.time(),
                    outcome="applied" if selected or kind not in (*UPF_SLOT_KINDS, "scale_nf") else "not_measured",
                    measurementState="receiver_stopped"
                    if kind in ("remove_application", "stop_service_flows")
                    else "awaiting_interval"
                    if selected
                    else "no_active_demand",
                )
            except ContinuityConflict:
                await event("completed", candidateId=HOLD_ID, choice=dict(kind="hold"), action="hold", outcome="hold",
                            applied=False, reason="連線保持條件衝突，暫停變更。", skipReason="continuity_conflict")
            except agent_gateway.EvidenceExpired:
                await event("completed", candidateId=HOLD_ID, choice=dict(kind="hold"), action="hold", outcome="hold",
                            applied=False, reason="執行前證據已過期，下一輪重新取證。", skipReason="evidence_expired")
            except asyncio.CancelledError as error:
                await event("cancelled", outcome="cancelled", errorCode="scenario.ai_cancelled",
                            operationStep=getattr(error, "operation_step", None), cancelledPhase=phase,
                            diagnostic={"notes": getattr(error, "__notes__", [])})
                raise
            except Exception as error:
                if run in direct.stopping:
                    # The operator stopped the round while this decision ran; whatever broke (a UE Pod removed under the action,
                    # a model call cut off) is the stop, not an AI failure. Recorded as an interrupted (cancelled) decision.
                    await event("cancelled", outcome="cancelled", errorCode="scenario.ai_stopped", cancelledPhase=phase,
                                operationStep=getattr(error, "operation_step", None),
                                diagnostic={"stoppedAfter": str(error)[:300] or type(error).__name__})
                    LOG.info("scenario_decision_interrupted_by_stop round=%s phase=%s detail=%s", run, phase, str(error)[:200])
                    return
                code = getattr(error, "code", None) or f"scenario.ai_{phase}_{type(error).__name__}"
                detail = str(error) or type(error).__name__
                cause = error.__cause__
                step = getattr(error, "operation_step", None) or getattr(cause, "operation_step", None)
                source = None
                if isinstance(error, (TimeoutError, httpx.TimeoutException)) or "timed out" in detail.lower():
                    if phase == "execution":
                        source = "action_deadline" if deadline and deadline.expired() else "native_operation"
                    else:
                        source = "decision_input"
                    step = step or (kind if phase == "execution" else phase)
                detail = " ".join(filter(None, (step, detail, *getattr(error, "__notes__", ()),
                                                *getattr(cause, "__notes__", ()))))
                from backend.onprem.runtime.resources.kube_cache import KubectlTimeout

                if isinstance(error, KubectlTimeout) or isinstance(cause, KubectlTimeout):
                    await direct.journal(run, "kubectl.failed", f"AI 動作 {kind or ''} 的 kubectl 最後一次嘗試仍失敗",
                                         level="error", source="ai", params=dict(action=kind, step=step))
                reconciliation = None
                if phase == "execution" and actions is not None and not isinstance(error, (ActionRejected, agent_gateway.GatewayUnavailable)):
                    reconciliation = await decision_readback.reconcile(actions, run, choice)
                await event(
                    "failed",
                    **({"reconciliation": reconciliation} if reconciliation else {}),
                    **({"compensation": error.compensation} if hasattr(error, "compensation") else {}),
                    outcome="failed",
                    # A rejected request (ValueError: validation before any write) or one the closed gateway did not take
                    # changed nothing; any other failure or a timeout of a write can leave partial effects, so whether it
                    # applied is unknown (None).
                    applied=False if (phase == "execution" and isinstance(error, ActionRejected)
                                      or isinstance(error, agent_gateway.GatewayUnavailable)) else None,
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
