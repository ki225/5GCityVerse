"""Recheck conflicting facts once at their owner. Do not silently rebase proposals onto a different snapshot."""
import time

from backend.onprem.agents.roles import DOMAIN_OF
from backend.onprem.agents.tools import evidence
from backend.onprem.core import agent_gateway


def disputed(view, candidate, facts):
    params = candidate["params"]
    key = params.get("demandId")
    demand = view.demands.get(key) or {}
    access = demand.get("accessOptions") or {}
    if candidate["kind"] == "reattach_ue" and facts:
        move = facts["access"]
        cell = move["gnbNow"]
        observed = (view.gnb_load.get(cell) or {}).get("utilization")
        if evidence.number(observed) and observed != move["utilizationNow"]:
            yield "round", "cell", cell, move["utilizationNow"], observed
    if candidate["kind"] == "steer_session":
        slot = params["upf"]
        registered = view.upf_slots.get(slot) or {}
        if registered.get("state") not in (None, "accepting") or registered.get("accepting") is False:
            yield "smf", "accepting", slot, True, False
    if key:
        for option in access.get("upfOptions") or ():
            if option.get("current") and option.get("upfId") and option["upfId"] != demand.get("upfId"):
                yield "round", "upf", key, demand.get("upfId"), option["upfId"]
        if demand.get("actualGnbId") and access.get("currentGnbId") and demand["actualGnbId"] != access["currentGnbId"]:
            yield "round", "gnb", key, demand["actualGnbId"], access["currentGnbId"]
        # Compare only the raw comparator. A pending/hysteretic verdict may legitimately differ from a window.
        for row in (demand.get("windowQos") or {}).get("metrics") or ():
            metric, value, target = row.get("key"), row.get("value"), row.get("target")
            if metric in ("rate", "loss", "rtt_p95") and evidence.number(value) and evidence.number(target):
                met = value >= target if metric == "rate" else value <= target
                if type(row.get("met")) is bool and row["met"] != met:
                    yield "round", metric, key, (value, target, row["met"]), (value, target, met)


async def reconcile(view, by_id, facts, excluded, record, refresh, together):
    groups = {}
    for cid in (*facts, *excluded):
        for source, field, key, expected, other in disputed(view, by_id[cid], facts.get(cid)):
            owner = ("smf", key) if source == "smf" else ("round", view.round_id)
            groups.setdefault(owner, []).append((cid, field, key, expected, other))
    if not groups:
        return

    async def read(owner, claims):
        source, subject = owner
        keys = {(field, key) for _, field, key, _, _ in claims}
        values = {}
        call_id = None
        if refresh:
            try:
                with agent_gateway.call("read", f"{source}.reconcile", roundId=view.round_id) as gate:
                    call_id = gate.id
                    values = await refresh(source, subject, keys) or {}
                    if not keys <= values.keys():
                        gate.settle("failed", "missing_evidence")
            except agent_gateway.GatewayUnavailable:
                raise
            except Exception:
                values = {}
        return dict(source=source, callId=call_id, capturedAt=time.time()), values

    work = await together(*(read(owner, claims) for owner, claims in groups.items()))
    record["rechecks"] = []
    for (receipt, values), claims in zip(work, groups.values()):
        for cid, field, key, expected, other in claims:
            value = values.get((field, key))
            resolved = value is not None and value == expected and (
                type(value) is type(expected) or (evidence.number(value) and evidence.number(expected)))
            row = dict(receipt, candidateId=cid, field=field, resourceId=key, expected=expected, conflicting=other,
                       authoritative=value, resolved=resolved, snapshotVersion=view.version)
            record["rechecks"].append(row)
            if not resolved and (cid in facts or excluded[cid]["reason"] == "insufficient_evidence"):
                agent = DOMAIN_OF[by_id[cid]["kind"]]
                excluded[cid] = dict(agent=agent, reason="evidence_conflict")
                facts.pop(cid, None)
