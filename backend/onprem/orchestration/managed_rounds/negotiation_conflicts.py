"""Conflict checks use resource membership from the snapshot, never a model's claimed scope."""
from itertools import combinations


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
