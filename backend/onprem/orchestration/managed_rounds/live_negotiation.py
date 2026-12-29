"""Negotiate only the live runner's already eligible replica changes."""
import asyncio

from backend.onprem.agents.tools.round_tools import RoundView
from backend.onprem.core.decision_settings import iteration_settings
from backend.onprem.domain.scenarios.round_verdict import round_verdict, sample_shortfalls
from backend.onprem.orchestration.managed_rounds.negotiation import (
    HOLD_ID, NegotiationFailed, finalize, negotiate, new_record,
)
from backend.onprem.orchestration.managed_rounds.negotiation_budget import ModelSession, RoundBudget
from backend.onprem.orchestration.observations.data_plane import cached_core
from backend.onprem.runtime.observability.core_reads import CORE_NOTE
from backend.onprem.runtime.resources.site_budget import context_view
from backend.onprem.runtime.ue.access_options import access_note, access_options, gnb_loads, upf_core_view, upf_loads


def live_view(context, snapshot, data, targets, schema, blocked):
    """Translate the approved catalog, preserving the actual executor arguments by candidate ID."""
    demands = {}
    for row in round_verdict(snapshot, targets)["perUe"]:
        key = row["demandId"]
        request = data["demands"][key]
        demand = dict(request, **snapshot.get("demandContext", {}).get(key, {}))
        sample = (request.get("latestInterval") or {}).get("sampledAt")
        demand.update(roundVerdict=dict(state=row["verdict"], failedMetrics=row["failedMetrics"], pending=row["pending"]),
                      windowQos=dict(metrics=row["metrics"], stale=row["reason"] == "stale_measurement"),
                      sampledAtByMetric={m["key"]: sample for m in row["metrics"]})
        demands[key] = demand
    short = sample_shortfalls(snapshot, demands)
    pool = [dict(id=HOLD_ID, kind="hold", params={}, expected="no change", cost="none")]
    choices = {HOLD_ID: {"hold": {}}}
    excluded, slots, sites = [], {}, {}
    if blocked or short:
        excluded.append(dict(kind="scale_nf", scope="all", reason=blocked or "insufficient_samples"))
    else:
        sites = context_view(context, {}, demands)["sites"]
        for branch in schema["properties"]["choice"]["anyOf"]:
            fields = branch["properties"].get("scale_nf")
            if not fields:
                continue
            fields = fields["properties"]
            name, = fields["deployment"]["enum"]
            for change in data["nfDeployment"]["options"].get(name, []):
                replicas, site = change["replicas"], change["siteId"]
                if replicas not in fields["replicas"]["enum"]:
                    continue
                if change["nfType"] != "UPF":
                    # A user-plane deficit is not proof of control-plane saturation.
                    excluded.append(dict(kind="scale_nf", scope=name, reason="no_verified_control_plane_pressure"))
                    continue
                paths = change.get("projectedPaths") or {}
                users = {demands[k]["ueId"] for k in paths if k in demands}
                if replicas == 1 and len(users) == 1:
                    kind, state = "deploy_upf", "absent"
                    expected = dict(site=site, beneficiaries=[dict(ueId=next(iter(users)))],
                                    interruptionRisks=change.get("interruptionRisks", []))
                elif replicas == 0 and change.get("sessionCount") == 0 and change.get("idleObservedSeconds"):
                    idle = data["dataPlane"]["unassignedUpfs"][name]
                    if not idle.get("accepting"):
                        continue
                    kind, state = "drain_upf", "accepting"
                    expected = dict(site=site, sessions=0)
                else:
                    continue
                slots[name] = dict(site=site, state=state)
                cid = f"C{len(pool)}"
                choices[cid] = {"scale_nf": dict(deployment=name, replicas=replicas)}
                pool.append(dict(id=cid, kind=kind, params=dict(slot=name), expected=expected,
                                 ueId=next(iter(users), None), cost=change["deltaCost"]))
    core, usage, links = cached_core(context, snapshot)
    core["siteBudgets"] = sites
    commission = getattr(context, "bootstrap_commission", None)
    compiled = getattr(commission, "compiled", {}) or {}
    access = access_options(compiled, getattr(commission, "bindings", ()), demands, slots, links)
    cells = gnb_loads(compiled, demands, tc=links)
    upfs = upf_loads(compiled, demands, measured=links)
    upf_core_view(core, upfs)
    for key, demand in demands.items():
        demand.update(accessOptions=access.get(key), upfUsage=usage.get(key))
    view = RoundView(snapshot["roundId"], demands=demands, candidates=pool, excluded=excluded,
                     core=core, gnb_load=cells, upf_load=upfs, upf_slots=slots,
                     notes=dict(coreNote=CORE_NOTE, accessNote=access_note(compiled)),
                     upf_sites=sites, history=data["previousDecisions"], captured_at=data["metadata"]["generatedAt"])
    return view, choices


async def choose(runner, key, snapshot, data, targets, schema, event, blocked):
    view, choices = live_view(runner.context, snapshot, data, targets, schema, blocked)
    settings = iteration_settings(runner.policy)
    record = new_record(view)
    budget = RoundBudget(record, settings["negotiationTokenBudget"], settings["negotiationMaxToolCalls"],
                         settings["negotiationMaxToolRounds"], settings["reviewReserveRatio"])
    store = runner.context.round_coordinator.direct.store
    client = getattr(getattr(runner.context, "intent_discussion_model", None), "client", None)
    await event("discussed", candidates=view.candidates, excludedCandidates=view.excluded,
                agentReviews=data["agentReviews"], assurance=data["assurance"])

    async def checkpoint(phase, progress):
        await asyncio.to_thread(store.checkpoint, view.round_id, key, phase, progress)

    runner.negotiating[key] = record
    try:
        async with asyncio.timeout(settings["negotiationTimeoutSeconds"]) as deadline:
            session = ModelSession(client, deadline, budget)
            plan = await negotiate(view, session.ask, record, checkpoint=checkpoint)
            if budget.ledger["spentTokens"] > budget.tokens or any(
                    m.get("error") == "token_budget" for m in record["messages"]):
                raise NegotiationFailed("negotiation", "token_budget")
        record["outcome"] = "hold" if plan["candidateId"] == HOLD_ID else "ok"
    except (NegotiationFailed, TimeoutError) as exc:
        record.update(outcome="failed", errorCode=getattr(exc, "code", "negotiation_timeout"))
        plan = dict(candidateId=HOLD_ID, reason="代理協商未完成，維持現狀。")
    finally:
        runner.negotiating.pop(key, None)
    finalize(record)
    await event("negotiated", negotiation=record, view=view.compact(), negotiationOutcome=record["outcome"],
                candidateId=plan["candidateId"])
    expires = (record.get("arbitration") or {}).get("expiresAt")
    if blocked:
        plan["reason"] = blocked
    return dict(reason=plan["reason"], choice=choices[plan["candidateId"]]), expires
