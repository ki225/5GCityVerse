import asyncio
import json
from collections import Counter
from contextlib import AsyncExitStack, asynccontextmanager
from http.client import HTTPException

from backend.onprem.domain.capacity.pod_requests import pod_spec_requests
from backend.onprem.domain.evidence.registration import BINARY, SOCKET
from backend.onprem.governance.managed_actions import SCALABLE_NF_TYPES, STATEFUL_NF_TYPES
from backend.onprem.runtime.resources.upf_control import NativeSmfUpfClient


@asynccontextmanager
async def idle_upf(context, slot):
    """Hold every UE lock while proving that `slot` serves no session, so the caller can retire it."""
    async with AsyncExitStack() as locks:
        for ue in sorted(binding.ue_id for binding in context.bootstrap_commission.bindings):
            await locks.enter_async_context(context.resource_locks.hold("ue:" + ue, timeout=None))
        await _require_idle_upf(context, slot)
        yield


async def _require_idle_upf(context, slot):
    smf = context.city_observation_configuration.sessions
    client = NativeSmfUpfClient(smf["smfOrigin"], timeout=smf["requestTimeoutSeconds"])
    timeout = context.bootstrap_commission.registration.control_timeout_ms
    cache = context.kube_cache
    limit = asyncio.Semaphore(4)  # Local choice: few parallel execs, so the evidence does not age out.
    checked = set()

    async def require_elsewhere(supi, session, owner):
        serving = await asyncio.to_thread(client.select_session, dict(supi=supi, pduSessionId=session))
        if serving["name"] == slot or serving["name"] not in smf["targets"]:
            raise RuntimeError(f"UPF retirement blocked: {owner} is served by {serving['name']}")

    async def check(binding):
        resident = context.city_bootstrap.residents.get(binding.ue_id, {})
        if resident.get("state") != "registered":
            raise RuntimeError(f"UPF retirement blocked: {binding.ue_id} is not registered")
        pod = cache.get("Pod", resident["podName"], uid=resident["podUid"])
        if not pod or pod["metadata"].get("deletionTimestamp") or pod.get("status", {}).get("phase") != "Running":
            raise RuntimeError(f"UPF retirement blocked: {binding.ue_id} Pod is unavailable")
        native = json.loads(await cache.client.run(
            "exec", "-i", resident["podName"], "-c", "ue", "--", BINARY, "ue-control", "status",
            "--socket", SOCKET, "--timeout-ms", str(timeout), timeout=timeout / 1000 + 1))
        if native["supi"] != binding.supi or native["registrationState"] != "registered":
            raise RuntimeError(f"UPF retirement blocked: {binding.ue_id} registration is unknown")
        if native["sessionState"] == "absent":
            return
        if native["sessionState"] != "active":
            raise RuntimeError(f"UPF retirement blocked: {binding.ue_id} session is {native['sessionState']}")
        await require_elsewhere(binding.supi, native["nextPduSessionId"], binding.ue_id)
        checked.add((binding.supi, str(native["nextPduSessionId"])))

    async def bounded(binding):
        async with limit:
            await check(binding)

    try:
        async with asyncio.TaskGroup() as group:  # The first failure or a cancel stops and awaits the rest.
            for binding in context.bootstrap_commission.bindings:
                group.create_task(bounded(binding))
    except BaseExceptionGroup as failures:
        raise failures.exceptions[0]
    # SM contexts no resident claims (e.g. a replaced Pod's) may still be served by the slot.
    for supi, session in sorted(await asyncio.to_thread(client.session_inventory) - checked):
        await require_elsewhere(supi, int(session), f"unclaimed session {session}")
    # TS 29.244 §6.3: PFCP sessions are state held per UPF. Local heuristic: the SMF's view of this UPF is a second
    # veto; it must be complete with every active and in-flight list present and empty. PFCP association is not
    # required, so an unassociated UPF (failed activation) with no session can still be retired.
    view = await asyncio.to_thread(client.upf_view, slot)  # Rejects another target's view.
    if view["complete"] is not True or any(view.get(k) != [] for k in (
            "sessions", "inflight_session_keys", "active_session_keys", "active_pfcp_seids")):
        raise RuntimeError(f"UPF retirement blocked: SMF does not prove {slot} has no session")


async def upf_ready(context, slot):
    """Wait for the SMF's live view to prove `slot` can take sessions; TimeoutError otherwise."""
    smf = context.city_observation_configuration.sessions
    if slot not in smf["targets"]:
        raise RuntimeError(f"No configured SMF target for {slot}")
    # TS 29.244 §6.2.6: PFCP sessions need an established association; TS 23.501 §6.3.3: UPF selection.
    flags = ("complete", "registered", "pfcp_associated", "accepting", "services_complete")
    client = NativeSmfUpfClient(smf["smfOrigin"], timeout=min(smf["requestTimeoutSeconds"], 5))
    async with asyncio.timeout(20):  # Local bound; an outer deadline or cancel still wins.
        while True:
            try:
                view = await asyncio.to_thread(client.upf_view, slot)  # Rejects another target's view.
                if all(view[k] for k in flags):
                    return dict(source=view["source"], targetId=view["target_id"], **{k: True for k in flags})
            except (OSError, ValueError, HTTPException):
                pass
            await asyncio.sleep(1)


def nf_role(labels):
    if labels.get("cityverse.io/role") in ("ran", "ue") or "cityverse.io/cell-id" in labels:
        return None
    role = labels.get("nf") or labels.get("cityverse.io/component")
    if not role and labels.get("cityverse.io/role") == "core":
        role = labels.get("app.kubernetes.io/name")
    return role


def nf_replicas(cache, sites):
    if not cache or "Deployment" not in cache.synced or "Deployment" in cache.errors:
        return None
    counts = {site: Counter() for site in sites}
    for obj in cache.list("Deployment"):
        try:
            labels = obj["spec"]["template"]["metadata"].get("labels", {})
            nf = str(nf_role(labels) or "").upper()
            if nf not in SCALABLE_NF_TYPES | STATEFUL_NF_TYPES:
                continue
            site = labels.get("cityverse.io/compute-site-id", labels.get("cityverse.io/site"))
            replicas = obj["spec"]["replicas"]
            if labels.get("cityverse.io/site", site) != site or type(replicas) is not int or replicas < 0:
                return None
            counts[site][nf] += replicas
        except (AttributeError, KeyError, TypeError):
            return None
    return counts


def resource_headroom(compiled, cache, counts):
    city = compiled["city"]
    envelope = city.get("hostEnvelope")
    if not envelope:
        return None
    if "Pod" not in cache.synced or "Pod" in cache.errors:
        return {}
    components = compiled["compiledCity"]["coreComponents"]
    units = {c["nfType"]: c["resources"] for c in components if c["kind"] == "nf"}
    central = compiled["bootstrap"]["centralSiteId"]
    budgets = {site: dict(row["admissionBudget"]) for site, row in city["sites"].items()}
    host = dict(envelope)
    for metric in ("cpuMillicores", "memoryBytes"):
        host[metric] = int(host[metric]) - sum(int(envelope[k][metric])
                                               for k in ("systemReserve", "ranReserve", "ueReserve"))
        for site, budget in budgets.items():
            charge = sum(int(units[nf][metric]) * n for nf, n in counts[site].items())
            if site == central:
                charge += sum(int(c["resources"][metric]) * c["count"] for c in components if c["kind"] != "nf")
            budget[metric] = int(budget[metric]) - charge
            host[metric] -= charge
    for pod in cache.list("Pod"):
        labels = pod["metadata"].get("labels", {})
        if "cityverse.io/application-target" in labels:
            request = pod_spec_requests(pod["spec"])
            for metric, amount in (("cpuMillicores", request.cpu_millicores), ("memoryBytes", request.memory_bytes)):
                budgets[labels["cityverse.io/site"]][metric] -= amount
                host[metric] -= amount
    return {(site, nf): min((budget[k] if envelope["allowOvercommit"] else min(host[k], budget[k])) // int(v)
                            for k, v in request.items() if int(v) > 0)
            for site, budget in budgets.items() for nf, request in units.items() if any(request.values())}


def nf_costs(context, options):
    unknown = dict(status="unknown", totalCost=None, sites={}, options={})
    commission = getattr(context, "bootstrap_commission", None)
    cache = context.kube_cache
    if not commission:
        return unknown
    policies = commission.compiled["city"]["sites"]
    used = nf_replicas(cache, policies)
    if used is None:
        return unknown
    sites, total = {}, 0
    for site, policy in policies.items():
        limit, count = policy.get("maxNfPods"), used[site].total()
        if type(limit) is not int or limit < 0:
            return unknown
        cost = count / limit if limit else None
        if cost is not None and total is not None:
            total += cost
        elif not limit and count:
            total = None
        sites[site] = dict(tier=policy.get("tier"), maxNfPods=limit, usedNfPods=count,
                           freeNfPods=max(0, limit - count), cost=None if cost is None else round(cost, 6))
    priced = {}
    for name, counts in options.items():
        try:
            obj = cache.get("Deployment", name)
            labels = obj["spec"]["template"]["metadata"]["labels"]
            site = labels.get("cityverse.io/compute-site-id", labels.get("cityverse.io/site"))
            nf = nf_role(labels).upper()
            current, limit = obj["spec"]["replicas"], sites[site]["maxNfPods"]
            priced[name] = []
            for replicas in counts:
                delta = (replicas - current) / limit if limit else None
                priced[name].append(dict(
                    replicas=replicas, siteId=site, nfType=nf,
                    deltaCost=None if delta is None else round(delta, 6),
                    totalCost=None if delta is None or total is None else round(total + delta, 6)))
        except (AttributeError, KeyError, TypeError):
            return unknown
    return dict(status="known", totalCost=None if total is None else round(total, 6),
                sites=sites, options=priced)
