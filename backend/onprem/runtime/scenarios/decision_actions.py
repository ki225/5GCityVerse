"""Actuate a single model-selected change against the running round's native resources."""

import asyncio
import json
import os
import socket
import stat
import time
from datetime import datetime, timezone
from uuid import uuid4

import msgspec

from backend.onprem.core.operation_step import operation_step
from backend.onprem.governance.managed_actions import scale_rejection
from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.domain.scenarios.spatial import application_limits
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.runtime.scenarios.demand_resources import DemandResources, labels
from backend.onprem.runtime.traffic.scenario_job import ScenarioJob
from backend.onprem.runtime.ue.direct_gnb import candidates, deploy, serving_topology
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency


def action_catalog(context, config):
    if not getattr(context, "bootstrap_commission", None) or not getattr(context, "kube_cache", None):
        return {}
    catalog = dict(
        start_service_flows="iperf",
        stop_service_flows="iperf",
        place_application="kubernetes",
        remove_application="kubernetes",
        reestablish_sessions="ue-control",
    )
    if candidates(context):
        catalog["deploy_gnb"] = "kubernetes"
    if len(deployed_gnb_cells(serving_topology(context))) > 1:
        catalog["reattach_ue"] = "ue-control"
    if any(scale_rejection(nf) is None for nf in config.get("kubernetes_scale", {}).get("deployments", {}).values()):
        catalog["scale_nf"] = "kubernetes_scale"
    socket_path = os.environ.get("CITYVERSE_MANAGED_QOS_SOCKET")
    try:
        qos_ready = bool(socket_path and stat.S_ISSOCK(os.stat(socket_path).st_mode))
    except OSError:
        qos_ready = False
    if config.get("qos") and qos_ready:
        catalog["update_qos"] = "smf-qer"
    return catalog


async def session_rates(row, supi, action):
    payload = dict(
        phase="direct",
        identity=dict(supi=supi, sessionId=row["pduSessionId"]),
        ratesKbps={"ul": action["uplinkKbps"], "dl": action["downlinkKbps"]},
    )

    def write():
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
            peer.settimeout(30)
            peer.connect(os.environ["CITYVERSE_MANAGED_QOS_SOCKET"])
            peer.sendall(json.dumps(payload).encode())
            raw = peer.recv(65536)
        if not raw:
            raise RuntimeError("SMF closed the direct QER request without readback")
        response = json.loads(raw)
        if response.get("error") or response.get("afterAmbrKbps") != payload["ratesKbps"]:
            raise RuntimeError(response.get("error") or "AMBR readback differs")
        return dict(response, pduSessionId=row["pduSessionId"], readbackAt=time.time())

    task = asyncio.create_task(asyncio.to_thread(write))
    try:
        return await asyncio.shield(task)
    finally:
        await task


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
        if scale_rejection(spec["deployments"].get(name)) or not spec.get("min_replicas", 1) <= count <= spec.get(
            "max_replicas", 3
        ):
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
        kind = action["kind"]
        if kind == "deploy_gnb":
            facility = action["facility"]
            direct = self.context.round_coordinator.direct
            result = await deploy(self.context, run, facility, self.recheck)
            current = await asyncio.to_thread(direct.store.current, run)
            if current["stage"] == "running" and run not in direct.stopping and any(
                    facility in r.get("coverageCandidates", ()) for r in current["startupReceipt"]["demands"]):
                await direct.execute(body, current["queueId"], reconcile=True, retry_failed=True, deployed=facility)
            return result
        if kind == "scale_nf":
            return await self.scale(action)
        direct = self.context.round_coordinator.direct
        definition = msgspec.convert(body["cityScenarioDefinition"], type=ScenarioDefinition)
        demands = {d.demand_id: d for d in definition.demands}
        demand = demands[action["demandId"]]
        ue = demand.ue_id
        participant = next(p for p in definition.participants if p.ue_id == ue)
        async with self.context.resource_locks.hold("ue:" + ue, timeout=None):
            current = await asyncio.to_thread(direct.store.current, run)
            if current["stage"] != "running" or run in direct.stopping:
                raise RuntimeError("Round has ended")
            rows = {r["demandId"]: r for r in current["startupReceipt"]["demands"] if r["ueId"] == ue}
            row = rows[demand.demand_id]
            config = await asyncio.to_thread(self.context.city_observation_configuration.scenario_resources)

            await self.recheck()

            def resources(r):
                return DemandResources(self.context, run, demands[r["demandId"]], participant, r, config,
                                       {demands[k].service_id for k in rows})

            async def save(r, **fields):
                await direct.save(run, r["demandId"], **fields)
                r.update(fields)

            async def stop(r):
                await direct.stop_monitor(run, r["demandId"])
                with operation_step("traffic-stop"):
                    await ScenarioJob(self.cache, r).stop()
                await save(
                    r,
                    state="traffic-stopped",
                    trafficStarted=False,
                    trafficStopped=True,
                    trafficLaunchPending=False,
                    receiverVerified=False,
                    measurementError=None,
                )

            async def start(r):
                if not r.get("latencyApplied") or r.get("latencyReleased"):
                    latency = ScenarioLatency(self.context, direct.store, run)
                    if latency.enabled:
                        with operation_step("latency-applied"):
                            targets = latency.targets(r)
                            await save(r, latencyTargets=targets, latencyReleased=False, latencyApplied=False)
                            await latency.reconcile(targets)
                            await save(r, latencyApplied=True, latencyAppliedAt=datetime.now(timezone.utc).isoformat())
                job = ScenarioJob(self.cache, r)
                await save(r, trafficLaunchPending=True)
                with operation_step("traffic-started"):
                    await save(r, **await job.start(), trafficStopped=False)
                with operation_step("traffic-active"):
                    try:
                        verified = await job.first_interval()
                    except Exception as error:
                        await save(r, state="failed", step="traffic-active", receiverVerified=False,
                                   reason=f"traffic-active: {error}")
                        raise
                    await save(r, state="traffic-active", reason=None, resumeTraffic=False, **verified)
                direct.monitor(run, r)

            ops = resources(row)
            if kind == "update_qos":
                binding = self.context.city_bootstrap.bindings[ue][1]
                return await session_rates(row, binding.supi, action)
            if kind == "start_service_flows":
                await start(row)
            elif kind == "stop_service_flows":
                await stop(row)
                await save(row, resumeTraffic=False)
            elif kind in ("remove_application", "place_application"):
                restart = row.get("resumeTraffic") or (
                    row.get("trafficStarted") and not row.get("trafficStopped")
                )
                site = action.get("site")
                if site:
                    limit = application_limits(ops.commission, demand.application_profile_ref).get(site, 0)
                    occupied = sum(1 for other in current["startupReceipt"]["demands"]
                                   if other is not row and other.get("applicationPodUid")
                                   and other.get("applicationSite") == site)
                    if occupied >= limit or row.get("applicationReady") and site == row.get("applicationSite"):
                        raise ValueError("Application site is unavailable or already in use")
                    node = self.site_node(ops, site)
                await save(row, resumeTraffic=bool(restart and site))
                if restart:
                    await stop(row)
                if row.get("latencyTargets") and not row.get("latencyReleased"):
                    await save(row, latencyReleased=True, latencyApplied=False)
                    await ScenarioLatency(self.context, direct.store, run).reconcile(row["latencyTargets"])
                with operation_step("application-remove"):
                    await self.remove_application(run, row)
                await save(
                    row,
                    applicationPodUid=None,
                    applicationServiceUid=None,
                    applicationReady=False,
                    state="application-removed",
                )
                if kind == "place_application":
                    await save(row, applicationSite=site, applicationNode=node)
                    for resource in ("Pod", "Service"):
                        with operation_step("application-" + resource.lower()):
                            await save(row, **await ops.create(resource))
                    with operation_step("application-ready"):
                        ready = await ops.ready()
                    if ready["applicationSite"] != site or ready["applicationNode"] != node:
                        raise RuntimeError("Application Pod readback differs from requested site or node")
                    await save(row, **ready, state="application-ready")
                    if restart:
                        await start(row)
            elif kind in ("reattach_ue", "reestablish_sessions"):
                destination = action.get("gnb") or row.get("actualGnbId") or row["expectedGnbId"]
                ops.target = next((c for c in ops.eligible if c["id"] == destination), None)
                if not ops.target:
                    raise ValueError("Target gNB cannot serve every demand for " + ue)
                if kind == "reattach_ue" and row.get("actualGnbId") == destination:
                    raise ValueError("UE already uses the requested gNB")
                active = [
                    r
                    for r in rows.values()
                    if r.get("resumeTraffic") or (r.get("trafficStarted") and not r.get("trafficStopped"))
                ]
                latency = ScenarioLatency(self.context, direct.store, run)
                for r in active:
                    await save(r, resumeTraffic=True)
                    await stop(r)
                for r in rows.values():
                    await save(r, latencyReleased=True)
                for r in rows.values():
                    with operation_step("latency-release"):
                        await latency.reconcile(r.get("latencyTargets", []))
                try:
                    with operation_step("reattach"):
                        replacement = await ops.reattach()
                except (Exception, asyncio.CancelledError):
                    resident = ops.resident_readback()
                    for r in rows.values():
                        await save(r, **resident, pduEstablished=bool(r.get("pduEstablished")
                                   and r.get("podUid") == resident["podUid"] and resident["registered"]))
                    raise
                nonce = "pdu-" + uuid4().hex
                for r in rows.values():
                    await save(r, **replacement, pduEstablished=False, expectedGnbId=destination,
                               sessionOperationId=nonce)
                for r in rows.values():
                    member = resources(r)
                    member.target = ops.target
                    with operation_step("placement"):
                        await save(r, **await member.placement())
                    with operation_step("pdu-selection"):
                        await save(r, **await member.select_upf())
                    with operation_step("session-active"):
                        await save(r, **await member.session())
                    if r in active:
                        await start(r)
            else:
                raise ValueError("Unknown round action " + kind)
            return dict(
                demandId=row["demandId"],
                ueId=ue,
                state=row["state"],
                podUid=row.get("podUid"),
                applicationPodUid=row.get("applicationPodUid"),
                applicationSite=row.get("applicationSite"),
                actualGnbId=row.get("actualGnbId"),
                pduSessionId=row.get("pduSessionId"),
                trafficStarted=row.get("trafficStarted"),
            )

    def site_node(self, ops, site):
        city = ops.commission.compiled["city"]
        if site not in city["sites"]:
            raise ValueError("Unknown application site")
        selector = city.get("placement", {})
        if selector.get("mode") == "colocated":
            nodes = self.cache.list("Node", selector.get("nodeSelector") or {})
        else:
            nodes = self.cache.list("Node", {"cityverse.io/site": site})
        names = sorted(n["metadata"]["name"] for n in nodes if not n.get("spec", {}).get("unschedulable"))
        if not names and site == ops.commission.compiled["bootstrap"]["centralSiteId"]:
            names = ops.template()[0]["node_ids"]
        if not names:
            raise ValueError("No schedulable node for application site " + site)
        return names[0]

    async def remove_application(self, run, row):
        selector = ",".join(k + "=" + v for k, v in labels(run, row["demandId"]).items())
        for kind in ("Service", "Pod"):
            await self.cache.client.run(
                "delete",
                kind,
                "-l",
                selector,
                "--ignore-not-found",
                "--wait=true",
                "--timeout=20s",
                "--grace-period=0",
                timeout=23,
            )
            await self.cache.wait_for(
                lambda c: kind in c.synced and not c.list(kind, labels(run, row["demandId"])), 20
            )
