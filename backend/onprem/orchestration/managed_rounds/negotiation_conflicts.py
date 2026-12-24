"""Conflict checks use resource membership from the snapshot, never a model's claimed scope."""
from itertools import combinations

from backend.onprem.agents.tools import evidence
from backend.onprem.orchestration.managed_rounds.action_candidates import (OVERLOAD, POLICED_PERCENT, current_ambr_kbps,
                                                                         session_of)


def _path(demand):
    return {f"{kind}:{key}" for kind, key in (("gnb", demand.get("actualGnbId") or demand.get("expectedGnbId")),
                                              ("upf", demand.get("upfId")), ("site", demand.get("applicationSite"))) if key}


def conflicts(view, proposals, by_id, protected):
    paths = {}
    for demand in view.demands.values():
        path = paths.setdefault(demand.get("ueId"), set())
        path.update(_path(demand))
        site = (view.upf_slots.get(demand.get("upfId")) or {}).get("site")
        if site:
            path.add(f"site:{site}")

    scopes, result = {}, {}
    for agent, rows in proposals.items():
        for item in rows:
            cid = item["candidateId"]
            candidate = by_id[cid]
            params = candidate["params"]
            affected = set(item["affectedUeIds"])
            resources = {r for ue in affected for r in paths.get(ue, ())}
            for key, kind in (("gnb", "gnb"), ("upf", "upf"), ("slot", "upf"), ("site", "site"),
                              ("facility", "facility"), ("deployment", "deployment")):
                if params.get(key):
                    resources.add(f"{kind}:{params[key]}")
            expected = candidate.get("expected") if isinstance(candidate.get("expected"), dict) else {}
            slot = view.upf_slots.get(params.get("slot") or params.get("upf")) or {}
            for site in (slot.get("site"), expected.get("site"), expected.get("applicationsMoveTo")):
                if site:
                    resources.add(f"site:{site}")
            if candidate["kind"] == "reattach_ue":
                demand = view.demands.get(params.get("demandId")) or {}
                cell = (demand.get("accessOptions") or {}).get("currentGnbId")
                if cell:
                    resources.add(f"gnb:{cell}")
            scopes[cid] = affected, resources
            protected_paths = {ue: sorted(resources & paths.get(ue, set())) for ue in protected}
            overlaps = {ue: ids for ue, ids in protected_paths.items() if ids or ue in affected}
            result[cid] = dict(agent=agent, resourceIds=sorted(resources), protectedUeIds=sorted(overlaps),
                               protectedResources=overlaps, sharedResources={}, mutuallyExclusive=[])

    for left, right in combinations(scopes, 2):
        left_ues, left_resources = scopes[left]
        right_ues, right_resources = scopes[right]
        shared = left_resources & right_resources
        # One UE's session may be rebuilt by a radio move. Also exclude two writes to one named slot/NF.
        exclusive = left_ues & right_ues or any(r.startswith(("deployment:", "facility:")) for r in shared)
        a, b = by_id[left]["params"], by_id[right]["params"]
        exclusive = exclusive or (a.get("slot") and a["slot"] in (b.get("upf"), b.get("slot"))) or (
            b.get("slot") and b["slot"] == a.get("upf"))
        for cid, other in ((left, right), (right, left)):
            if shared:
                result[cid]["sharedResources"][other] = sorted(shared)
            if exclusive:
                result[cid]["mutuallyExclusive"].append(other)
    return result


def low_risk(view, candidate, facts, gaps, scope):
    """An isolated flow start or measured policing relief. A quota floor alone does not establish headroom."""
    kind, params = candidate["kind"], candidate["params"]
    if (kind not in ("update_qos", "start_service_flows") or params.get("restrict") or scope["protectedUeIds"]
            or scope["sharedResources"] or scope["mutuallyExclusive"]):
        return False
    key = params["demandId"]
    demand = view.demands[key]
    cell = view.gnb_load.get(demand.get("actualGnbId")) or {}
    quota = facts["quota"]
    if (not facts["upf"]["serving"] or facts["sessionPath"]["demandIds"] != [key]
            or not demand.get("qualityTargets") or demand.get("state") == "failed"
            or not all(evidence.number(x) and 0 <= x < OVERLOAD for x in (
                cell.get("utilization"), cell.get("measuredUtilization"), quota["utilization"]))
            or not all(evidence.number(x) and x > 0 for x in (
                quota["minimumAmbrKbps"], quota["capacityMbps"], cell.get("capacityMbps"), demand.get("offeredBps")))):
        return False
    for resource in (cell, view.upf_load[demand["upfId"]]):
        if resource.get("bottleneck") == "congested" or resource.get("overCapacity") or resource.get("overloaded"):
            return False
        ratios = (resource["utilization"], resource.get("measuredUtilization"),
                  (resource.get("tcMeasured") or {}).get("utilization"))
        if any(not evidence.number(v) or v < 0 or (OVERLOAD - v) * resource["capacityMbps"] * 1e6 < demand["offeredBps"]
               for v in ratios if v is not None):
            return False
    if kind == "start_service_flows":
        return demand.get("trafficStarted") is False
    for row in view.demands.values():
        if row.get("ueId") != demand["ueId"]:
            continue
        verdict = row.get("roundVerdict") or {}
        if verdict.get("pending") or set(verdict.get("failedMetrics") or ()) != {"rate"}:
            return False
        if any(m.get("key") != "rate" and m.get("met") is not True for m in (row.get("windowQos") or {}).get("metrics") or ()):
            return False
    policed = facts["upf"]["policedPercent"]
    level = params.get("uplinkKbps")
    current = demand.get("currentAmbrKbps")
    if current is None:
        current = current_ambr_kbps(view.history, view.demands, session_of(demand))
    return (demand.get("trafficStarted") is True and evidence.number(policed) and POLICED_PERCENT <= policed <= 100
            and evidence.number(level) and level == params.get("downlinkKbps") and level >= quota["minimumAmbrKbps"]
            and evidence.number(current) and level > current
            and any(i["demandId"] == key and i["metric"] == "rate" and i["confirmed"] and i["gap"] > 0
                    and evidence.number(i["sampledAt"]) for i in gaps["issues"]))
