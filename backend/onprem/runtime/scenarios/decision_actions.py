"""Actuate a single model-selected change against the running round's native resources."""

import asyncio
import json

from backend.onprem.core.operation_step import operation_step
from backend.onprem.governance.managed_actions import scale_rejection
from backend.onprem.runtime.scenarios.nf_inventory import nf_costs, nf_replicas, nf_role, require_idle_upf, resource_headroom


def scale_options(context, providers):
    commission = getattr(context, "bootstrap_commission", None)
    cache = context.kube_cache
    spec = providers.get("kubernetes_scale") or {}
    if not commission or not spec:
        return {}
    compiled = commission.compiled
    city = compiled["city"]
    used = nf_replicas(cache, city["sites"])
    if used is None:
        return {}
    try:
        headroom = resource_headroom(compiled, cache, used)
    except (ValueError, TypeError, KeyError):
        return {}
    configured = spec.get("deployments", {})
    options = {}
    components = [(c["name"], c.get("nfType"), None) for c in compiled["compiledCity"]["coreComponents"]
                  if c["kind"] == "nf" and not scale_rejection(c.get("nfType"))]
    components += [(u["name"], "UPF", u["site"]) for u in city.get("upfs", ()) if u["replicas"] == 0]
    for key, nf, slot_site in components:
        core = None if slot_site else city["core"].get(key)
        name = key if core or slot_site else spec.get("core_deployments", {}).get(key, "free5gc-" + key)
        if configured.get(name, configured.get(key)) != nf:
            continue
        site = slot_site or (core["site"] if core else compiled["bootstrap"]["centralSiteId"])
        policy = city["sites"].get(site, {})
        if nf not in policy.get("allowedNfTypes", ()) or policy.get("deploymentEligibility") != "requires-runtime-admission":
            continue
        obj = cache.get("Deployment", name)
        if not obj or obj["metadata"].get("deletionTimestamp"):
            continue
        labels = obj["spec"]["template"]["metadata"].get("labels", {})
        if slot_site and (labels.get("cityverse.io/role") != "upf" or labels.get("app.kubernetes.io/name") != name):
            continue
        if (obj["metadata"].get("name", name) != name or nf_role(labels) != nf.lower()
                or labels.get("cityverse.io/compute-site-id", labels.get("cityverse.io/site")) != site
                or labels.get("cityverse.io/site", site) != site):
            continue
        limits = policy.get("instanceLimits")
        if not isinstance(limits, dict) or any(type(n) is not int or n < 0 for n in limits.values()):
            continue
        budget = policy.get("maxNfPods", sum(limits.values()))
        if type(budget) is not int or budget < 0:
            continue
        current = obj["spec"]["replicas"]
        upper = min(limits.get(nf, 0) - used[site][nf] + current,
                    budget - used[site].total() + current,
                    spec.get("max_replicas", 3))
        if headroom is not None:
            upper = min(upper, current + headroom.get((site, nf), 0))
        lower = max(1, spec.get("min_replicas", 1))
        if slot_site:
            counts = [1 - current] if current == 1 or (current == 0 and upper >= 1) else []
        else:
            counts = [n for n in range(lower, max(upper + 1, current)) if n != current]
        if counts:
            options[name] = counts
    return options


def action_catalog(context, config):
    catalog = {}
    if scale_options(context, config):
        catalog["scale_nf"] = "kubernetes_scale"
    return catalog


class DecisionActions:
    def __init__(self, context, config, *, recheck, deployment=None):
        self.recheck = recheck
        self.deployment = deployment
        self.context = context
        self.config = config
        self.cache = context.kube_cache

    async def undo(self, run, body, applied):
        self.deployment = (applied["deploymentUid"], applied["generation"], applied["readyReplicas"])
        action = dict(deployment=applied["deployment"], replicas=applied["previousReplicas"])
        return await self.scale(action, run=run, body=body, undo=applied)

    async def scale(self, action, *, run=None, body=None, undo=None):
        spec = self.config["kubernetes_scale"]
        name, count = action["deployment"], action["replicas"]
        async with self.context.resource_locks.hold("nf-capacity"):
            if type(count) is not int or count not in scale_options(self.context, self.config).get(name, ()):
                raise ValueError("Invalid Deployment or replica count")

            async def observe():
                return json.loads(await self.cache.client.run("get", "deployment", name, "-o", "json"))

            async def resize(obj, replicas):
                await self.cache.client.run(
                    "scale",
                    "deployment",
                    name,
                    "--replicas=" + str(replicas),
                    "--current-replicas=" + str(obj["spec"]["replicas"]),
                    "--resource-version=" + obj["metadata"]["resourceVersion"],
                )

            async def ready(replicas, generation):
                def converged(cache):
                    obj = cache.get("Deployment", name, uid=uid)
                    if not obj:
                        return False
                    status = obj.get("status", {})
                    return (
                        obj["spec"]["replicas"] == replicas
                        and obj["metadata"]["generation"] >= generation
                        and status.get("observedGeneration", 0) >= obj["metadata"]["generation"]
                        and all(
                            status.get(key, 0) == replicas
                            for key in ("replicas", "updatedReplicas", "readyReplicas")
                        )
                    )

                with operation_step(f"deployment-ready {name}"):
                    await self.cache.wait_for(converged, spec.get("ready_timeout_seconds", 120))

            async def finish(task):
                cancelled = None
                while not task.done():
                    try:
                        await asyncio.wait([task])
                    except asyncio.CancelledError as error:
                        cancelled = error
                return cancelled

            async def restore():
                try:
                    current = await observe()
                except Exception:
                    return "unknown"
                meta = current["metadata"]
                if (meta["uid"], meta["generation"], current["spec"]["replicas"]) != (uid, owned, count):
                    return "skipped"
                if previous == 0 and spec["deployments"].get(name) == "UPF":
                    if routes:
                        from backend.onprem.runtime.scenarios.upf_routing import reroute
                        await reroute(self.context, run, body, name, restore=routes)
                    await require_idle_upf(self.context, name)
                await resize(current, previous)
                await ready(previous, owned + 1)
                return "success"

            write = previous = None
            routes = {}
            jobs = {}
            cost_before = nf_costs(self.context, {})["totalCost"]
            try:
                before = await observe()
                previous, uid = before["spec"]["replicas"], before["metadata"]["uid"]
                await self.recheck()
                cached = self.cache.get("Deployment", name, uid=uid)
                if not cached or before["spec"]["template"] != cached["spec"]["template"]:
                    raise RuntimeError("Deployment template differs from approved NF")
                if (uid, before["metadata"]["generation"], previous) != self.deployment:
                    raise RuntimeError("Deployment changed since approval")
                if count == 0:
                    if undo and undo.get("previousUpfs"):
                        from backend.onprem.runtime.scenarios.upf_routing import reroute
                        await reroute(self.context, run, body, name, restore=undo["previousUpfs"])
                    await require_idle_upf(self.context, name)
                    await self.recheck()
                    before = await observe()
                    if (before["metadata"]["uid"], before["metadata"]["generation"], before["spec"]["replicas"]) != self.deployment:
                        raise RuntimeError("UPF changed during session verification")
                owned = before["metadata"]["generation"] + (count != previous)
                write = asyncio.create_task(resize(before, count))
                if cancelled := await finish(write):
                    raise cancelled
                write.result()
                await ready(count, owned)
                if count and spec["deployments"].get(name) == "UPF" and run is not None:
                    from backend.onprem.runtime.scenarios.upf_routing import reroute
                    from backend.onprem.runtime.ue.direct_gnb import ready_upfs
                    slots = self.context.bootstrap_commission.compiled["city"]["upfs"]
                    await self.cache.wait_for(lambda c: "Pod" in c.synced and "Pod" not in c.errors
                                             and name in ready_upfs(slots, c.list("Pod")), 15)
                    goals = (body or {}).get("managementGoals")
                    if undo is None and (goals is None or goals.get("allowReconnect") is True):
                        routes = await reroute(self.context, run, body, name)
                        if routes:
                            snapshot = await asyncio.to_thread(self.context.round_coordinator.direct.store.current, run)
                            jobs = {row["demandId"]: row["jobId"] for row in snapshot["startupReceipt"]["demands"]
                                    if row["ueId"] in routes}
            except (Exception, asyncio.CancelledError) as error:
                failure = error
                status = "skipped" if write is None or count == previous else "unknown"
                if write and not write.cancelled() and not write.exception() and count != previous:
                    compensation = asyncio.create_task(restore())
                    failure = await finish(compensation) or error
                    status = "failure" if compensation.cancelled() or compensation.exception() else compensation.result()
                failure.safe_evidence = dict(status=status, deployment=name, previousReplicas=previous)
                raise failure
            return dict(deployment=name, readyReplicas=count, previousReplicas=previous,
                        previousUpfs=routes, deploymentUid=uid, generation=owned, replacementJobs=jobs,
                        totalCostBefore=cost_before, totalCostAfter=nf_costs(self.context, {})["totalCost"])

    async def execute(self, run, body, action):
        if set(action) != {"kind", "deployment", "replicas"} or action["kind"] != "scale_nf":
            raise ValueError("Only configured NF replica changes are allowed")
        return await self.scale(action, run=run, body=body)
