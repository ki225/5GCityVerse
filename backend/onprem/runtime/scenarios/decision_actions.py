"""Actuate a single model-selected change against the running round's native resources."""

import asyncio
import json

from backend.onprem.core.operation_step import operation_step
from backend.onprem.governance.managed_actions import scale_rejection


def scale_options(context, providers):
    commission = getattr(context, "bootstrap_commission", None)
    cache = context.kube_cache
    spec = providers.get("kubernetes_scale") or {}
    if not commission or not spec or not cache or "Deployment" not in cache.synced or "Deployment" in cache.errors:
        return {}
    compiled = commission.compiled
    city = compiled["city"]
    configured = spec.get("deployments", {})
    options = {}
    for component in compiled["compiledCity"]["coreComponents"]:
        nf = component.get("nfType")
        if component["kind"] != "nf" or scale_rejection(nf):
            continue
        key = component["name"]
        core = city["core"].get(key)
        name = key if core else "free5gc-" + key
        if configured.get(name, configured.get(key)) != nf:
            continue
        site = core["site"] if core else compiled["bootstrap"]["centralSiteId"]
        policy = city["sites"].get(site, {})
        if nf not in policy.get("allowedNfTypes", ()) or policy.get("deploymentEligibility") != "requires-runtime-admission":
            continue
        obj = cache.get("Deployment", name)
        if not obj or obj["metadata"].get("deletionTimestamp"):
            continue
        labels = obj["spec"]["template"]["metadata"].get("labels", {})
        role = labels.get("nf") or labels.get("cityverse.io/component")
        if not role and labels.get("cityverse.io/role") == "core":
            role = labels.get("app.kubernetes.io/name")
        if (obj["metadata"].get("name", name) != name or labels.get("cityverse.io/role") in ("ran", "ue")
                or role != nf.lower() or labels.get("cityverse.io/compute-site-id", labels.get("cityverse.io/site")) != site
                or labels.get("cityverse.io/site", site) != site or "cityverse.io/cell-id" in labels):
            continue
        upper = min(policy["instanceLimits"].get(nf, 0), spec.get("max_replicas", 3))
        lower = max(1, spec.get("min_replicas", 1))
        counts = [n for n in range(lower, upper + 1) if n != obj["spec"]["replicas"]]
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

    async def scale(self, action):
        spec = self.config["kubernetes_scale"]
        name, count = action["deployment"], action["replicas"]
        if type(count) is not int or count not in scale_options(self.context, self.config).get(name, ()):
            raise ValueError("Invalid Deployment or replica count")
        async with self.context.resource_locks.hold("deployment:" + name):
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
                await resize(current, previous)
                await ready(previous, owned + 1)
                return "success"

            write = previous = None
            try:
                before = await observe()
                previous, uid = before["spec"]["replicas"], before["metadata"]["uid"]
                await self.recheck()
                cached = self.cache.get("Deployment", name, uid=uid)
                if not cached or before["spec"]["template"] != cached["spec"]["template"]:
                    raise RuntimeError("Deployment template differs from approved NF")
                if (uid, before["metadata"]["generation"], previous) != self.deployment:
                    raise RuntimeError("Deployment changed since approval")
                owned = before["metadata"]["generation"] + (count != previous)
                write = asyncio.create_task(resize(before, count))
                if cancelled := await finish(write):
                    raise cancelled
                write.result()
                await ready(count, owned)
            except (Exception, asyncio.CancelledError) as error:
                failure = error
                status = "skipped" if write is None or count == previous else "unknown"
                if write and not write.cancelled() and not write.exception() and count != previous:
                    compensation = asyncio.create_task(restore())
                    failure = await finish(compensation) or error
                    status = "failure" if compensation.cancelled() or compensation.exception() else compensation.result()
                failure.safe_evidence = dict(status=status, deployment=name, previousReplicas=previous)
                raise failure
            return dict(deployment=name, readyReplicas=count, previousReplicas=previous)

    async def execute(self, run, body, action):
        if set(action) != {"kind", "deployment", "replicas"} or action["kind"] != "scale_nf":
            raise ValueError("Only configured NF replica changes are allowed")
        return await self.scale(action)
