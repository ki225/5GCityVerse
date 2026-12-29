"""Actuate a single model-selected change against the running round's resources."""

import asyncio
import json
import logging
from contextlib import nullcontext

from backend.onprem.core.operation_step import operation_step
from backend.onprem.domain.intents.management_goals import startup_contention
from backend.onprem.governance.managed_actions import scale_rejection
from backend.onprem.runtime.resources.kube_cache import TRANSIENT_FAILURES, KubectlError, failure_category
from backend.onprem.runtime.scenarios.nf_inventory import (
    idle_upf, nf_costs, nf_replicas, nf_role, resource_headroom, upf_ready)


LOG = logging.getLogger("uvicorn.error.scenario_ai")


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


async def _observe(cache, name):
    return json.loads(await cache.client.run("get", "deployment", name, "-o", "json"))


async def _resize(cache, name, obj, replicas):
    await cache.client.run(
        "scale",
        "deployment",
        name,
        "--replicas=" + str(replicas),
        "--current-replicas=" + str(obj["spec"]["replicas"]),
        "--resource-version=" + obj["metadata"]["resourceVersion"],
    )


async def _ready(cache, name, uid, replicas, generation, timeout):
    def converged(cache):
        obj = cache.get("Deployment", name, uid=uid)
        if not obj:
            return False
        status = obj.get("status", {})
        return (
            obj["spec"]["replicas"] == replicas
            and obj["metadata"]["generation"] >= generation
            and status.get("observedGeneration", 0) >= obj["metadata"]["generation"]
            and all(status.get(key, 0) == replicas for key in ("replicas", "updatedReplicas", "readyReplicas"))
        )

    with operation_step(f"deployment-ready {name}"):
        await cache.wait_for(converged, timeout)


def scale_debts(decisions):
    """Replica changes an experiment still owes its Deployments, from the durable decision records.

    Local cleanup policy. `baseline` is the count before the uninterrupted chain of our writes;
    `owned` is the (uid, generation, replicas) our last proven write left behind, or None.
    `unproven` marks a change that may have been written: it is verified but never undone by us.
    `uid` is the Deployment that unproven change targeted.
    """
    debts = {}

    def note(name, before, uid, generation, replicas):
        debt = debts.get(name)
        if not debt or not debt["owned"] or (debt["owned"][0], debt["owned"][2]) != (uid, before):
            # Someone else set this count: restore to theirs. A later write never proves an earlier unproven one.
            kept = {key: debt[key] for key in ("unproven", "uid") if debt and key in debt}
            debt = debts[name] = dict(kept, baseline=before)
        debt["owned"] = (uid, generation, replicas)

    for decision in decisions:
        choice, receipt = decision.get("choice") or {}, decision.get("readback") or {}
        if receipt.get("deploymentUid"):
            name, uid = receipt["deployment"], receipt["deploymentUid"]
            count = receipt["readyReplicas"]
            note(name, receipt["previousReplicas"], uid, receipt["generation"], count)
            rollback = decision.get("rollback") or {}
            if rollback.get("status") == "success":
                undone = rollback["readback"]
                note(name, count, undone["deploymentUid"], undone["generation"], undone["readyReplicas"])
            elif (rollback.get("diagnostic") or {}).get("status") == "success":
                debts[name]["owned"] = (uid, receipt["generation"] + 2, count)  # Undo was itself undone.
        elif choice.get("kind") == "scale_nf" and decision.get("deploymentBefore"):
            # No receipt (failure, cancel or crash). An "applying" record alone proves no write.
            evidence = decision.get("diagnostic") or {}
            uid, generation, previous = decision["deploymentBefore"]
            if evidence.get("written") is False or choice["replicas"] == previous:
                continue
            if evidence.get("acknowledged") or evidence.get("status") in ("success", "failure"):
                undone = evidence.get("status") == "success"
                note(choice["deployment"], previous, uid, generation + (2 if undone else 1),
                     previous if undone else choice["replicas"])
            else:
                debt = debts.setdefault(choice["deployment"], dict(baseline=previous, owned=None))
                debt["unproven"] = True
                debt.setdefault("uid", uid)
    return {name: debt for name, debt in debts.items()
            if debt.get("unproven") or debt["owned"][2] != debt["baseline"]}


async def restore_scale(context, name, debt, release):
    """Put one Deployment back to its pre-experiment count, never overwriting an outside change.

    A live count already equal to the baseline needs no write, so retries and manual repair converge.
    `release` must first move PDU sessions off a UPF slot that goes back to zero.
    Returns False when there is no proven write and nothing to repair, so nothing may be called restored.
    """
    cache, baseline = context.kube_cache, debt["baseline"]
    if not debt["owned"] or debt["owned"][2] == baseline:
        obj = await _observe(cache, name)
        meta, live = obj["metadata"], obj["spec"]["replicas"]
        if debt.get("unproven") and meta["uid"] != debt["uid"]:
            raise RuntimeError(
                f"{name} was replaced (UID {meta['uid']}, expected {debt['uid']}) while a change is unproven; "
                f"nothing was written. Check the replacement and the replacing actor before releasing this round")
        if live != baseline:
            raise RuntimeError(
                f"{name} has replicas {live} but no proof this experiment wrote it; "
                f"set replicas to {baseline} and retry cleanup")
        if debt.get("unproven"):
            try:
                await _ready(cache, name, meta["uid"], baseline, meta["generation"], 120)
            except TimeoutError:
                raise TimeoutError(
                    f"{name} is set to {baseline} replicas but not ready; fix its Pods and retry cleanup") from None
        return False
    slots = context.bootstrap_commission.compiled["city"].get("upfs", ())
    retiring = baseline == 0 and any(slot["name"] == name for slot in slots)

    async with context.resource_locks.hold("nf-capacity"):
        def owned(obj):
            meta, live = obj["metadata"], obj["spec"]["replicas"]
            if live != baseline and (meta["uid"], meta["generation"], live) != tuple(debt["owned"]):
                raise RuntimeError(
                    f"{name} was changed outside this experiment (replicas {live}, generation {meta['generation']}; "
                    f"expected {debt['owned'][2]}, {debt['owned'][1]}); set replicas to {baseline} and retry cleanup")
            return obj

        obj = owned(await _observe(cache, name))
        if retiring:
            await release(name)
        async with idle_upf(context, name) if retiring else nullcontext():
            if retiring:
                obj = owned(await _observe(cache, name))
            generation = obj["metadata"]["generation"]
            if obj["spec"]["replicas"] != baseline:
                await _resize(cache, name, obj, baseline)
                generation += 1
            await _ready(cache, name, obj["metadata"]["uid"], baseline, generation, 120)
    return True

def action_catalog(context, config):
    catalog = {}
    if scale_options(context, config):
        catalog["scale_nf"] = "kubernetes_scale"
    return catalog


class DecisionActions:
    def __init__(self, context, config, *, recheck, deployment=None, control_revision=None):
        self.recheck = recheck
        self.control_revision = control_revision
        self.deployment = deployment
        self.context = context
        self.config = config
        self.cache = context.kube_cache
        self.write_started = False

    async def undo(self, run, body, applied, *, resumed=False):
        if resumed:
            name, uid, previous = applied["deployment"], applied["deploymentUid"], applied["previousReplicas"]
            generation = applied["generation"] + 1
            obj = await _observe(self.cache, name)
            live = (obj["metadata"]["uid"], obj["metadata"]["generation"], obj["spec"]["replicas"])
            if live == (uid, generation, previous):
                # The undo was written before a restart: only wait for it, never write twice.
                await _ready(self.cache, name, uid, previous, generation,
                             self.config["kubernetes_scale"].get("ready_timeout_seconds", 120))
                return dict(deployment=name, readyReplicas=previous, previousReplicas=applied["readyReplicas"],
                            deploymentUid=uid, generation=generation)
        self.deployment = (applied["deploymentUid"], applied["generation"], applied["readyReplicas"])
        action = dict(deployment=applied["deployment"], replicas=applied["previousReplicas"])
        return await self.scale(action, run=run, body=body, undo=applied)

    async def scale(self, action, *, run=None, body=None, undo=None, startup=False):
        spec = self.config["kubernetes_scale"]
        name, count = action["deployment"], action["replicas"]
        async with self.context.resource_locks.hold("nf-capacity"):
            if type(count) is not int or count not in scale_options(self.context, self.config).get(name, ()):
                invalid = ValueError("Invalid Deployment or replica count")
                invalid.safe_evidence = dict(status="skipped", deployment=name, written=False)
                raise invalid

            def observe():
                return _observe(self.cache, name)

            def resize(obj, replicas):
                return _resize(self.cache, name, obj, replicas)

            def ready(replicas, generation):
                return _ready(self.cache, name, uid, replicas, generation, spec.get("ready_timeout_seconds", 120))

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
                retiring = previous == 0 and spec["deployments"].get(name) == "UPF"
                if retiring and routes:
                    from backend.onprem.runtime.scenarios.upf_routing import reroute
                    await reroute(self.context, run, body, name, restore=routes)
                async with idle_upf(self.context, name) if retiring else nullcontext():
                    await resize(current, previous)
                    await ready(previous, owned + 1)
                return "success"

            write = previous = None
            routes = {}
            jobs = {}
            retried = False
            upf_gate = None  # None: not gated; False: gate not passed; dict: the SMF readback that passed.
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
                policy = ((body or {}).get("managementGoals") or {}).get("qosPolicy")
                if policy and undo is None:
                    # Local policy: with a PCC consent, a 0→1 UPF start needs either the path trial or, before
                    # establishment (TS 23.501 §6.3.3), the exact combined startup consent of this run.
                    allowed = (startup_contention(body["managementGoals"])
                               and body["cityScenarioDefinition"]["scenarioRunId"] == run
                               if startup else policy.get("allowPathTrial") is True)
                    if not allowed or previous != 0 or count != 1 or spec["deployments"].get(name) != "UPF":
                        raise RuntimeError("Only one idle UPF may be started under this PCC consent")
                if count == 0 and undo and undo.get("previousUpfs"):
                    from backend.onprem.runtime.scenarios.upf_routing import reroute
                    try:
                        await reroute(self.context, run, body, name, restore=undo["previousUpfs"])
                    except KubectlError as error:
                        # reroute re-raises the original error only once every partial move is back and
                        # verified (a failed compensation is a plain RuntimeError). One retry, same deadline.
                        # Retry only a real move failure with positive proof that the routes are back.
                        evidence = getattr(error, "reroute_evidence", {})
                        if (failure_category(error) not in TRANSIENT_FAILURES
                                or evidence.get("routesRestored") is not True
                                or evidence.get("step") in (None, "precheck")):
                            raise
                        await self.recheck()
                        before = await observe()
                        if (before["metadata"]["uid"], before["metadata"]["generation"],
                                before["spec"]["replicas"]) != self.deployment:
                            raise
                        retried = True
                        LOG.warning("NF rollback reroute retry: %s", getattr(error, "reroute_evidence", {}))
                        await reroute(self.context, run, body, name, restore=undo["previousUpfs"])
                async with idle_upf(self.context, name) if count == 0 else nullcontext():
                    if count == 0:
                        await self.recheck()
                        before = await observe()
                        if (before["metadata"]["uid"], before["metadata"]["generation"], before["spec"]["replicas"]) != self.deployment:
                            raise RuntimeError("UPF changed during session verification")
                    owned = before["metadata"]["generation"] + (count != previous)
                    self.write_started = True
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
                    if undo is None:  # An undo moves no new UE, and gating it would block recovery.
                        upf_gate = False
                        upf_gate = await upf_ready(self.context, name)
                    goals = (body or {}).get("managementGoals")
                    if undo is None and (goals is None or goals.get("allowReconnect") is True):
                        routes = await reroute(self.context, run, body, name,
                                               control_revision=self.control_revision)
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
                failure.safe_evidence = dict(status=status, deployment=name, previousReplicas=previous,
                                             written=write is not None,
                                             acknowledged=bool(write and write.done() and not write.cancelled()
                                                               and not write.exception()),
                                             **getattr(failure, "reroute_evidence", {}),
                                             **({"upfReadiness": upf_gate} if upf_gate is not None else {}),
                                             **({"retried": True} if retried else {}))
                raise failure
            return dict(deployment=name, readyReplicas=count, previousReplicas=previous,
                        previousUpfs=routes, deploymentUid=uid, generation=owned, replacementJobs=jobs,
                        **({"retried": True} if retried else {}),
                        **({"upfReadiness": upf_gate} if upf_gate else {}),
                        totalCostBefore=cost_before, totalCostAfter=nf_costs(self.context, {})["totalCost"])

    async def execute(self, run, body, action):
        if set(action) != {"kind", "deployment", "replicas"} or action["kind"] != "scale_nf":
            raise ValueError("Only configured NF replica changes are allowed")
        try:
            return await self.scale(action, run=run, body=body)
        except (Exception, asyncio.CancelledError) as error:
            # Such as a timeout while waiting for the capacity lock: proof that no write was sent.
            if not self.write_started and not hasattr(error, "safe_evidence"):
                error.safe_evidence = dict(status="skipped", deployment=action["deployment"], written=False)
            raise
