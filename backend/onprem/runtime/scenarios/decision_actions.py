"""Actuate a single model-selected change against the running round's native resources."""

import asyncio
import json
import logging
from math import ceil
import os
import socket
import stat
import time
from uuid import uuid4

import msgspec

from backend.onprem.core.operation_step import logged_step, operation_step
from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.runtime.resources.kube_cache import KubectlError, KubectlTimeout
from backend.onprem.runtime.scenarios.demand_resources import DemandResources, labels
from backend.onprem.runtime.traffic.scenario_job import ScenarioJob, context_text, retry_timeouts
from backend.onprem.runtime.ue.direct_gnb import candidates, deploy, serving_topology
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency

LOG = logging.getLogger(__name__)

# Seconds a delete may wait for the object to disappear; a loaded node needs well over the default 20.
DELETE_WAIT = 40
# kubectl scale sets an absolute replica count, so repeating it after a timeout is harmless.
SCALE_TIMEOUTS = (20, 30, 45)


class ActionRejected(ValueError):
    """The action was refused by validation before anything was written, so it changed nothing (applied=False)."""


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
    if config.get("kubernetes_scale", {}).get("deployments"):
        catalog["scale_nf"] = "kubernetes_scale"
    socket_path = os.environ.get("CITYVERSE_MANAGED_QOS_SOCKET")
    try:
        qos_ready = bool(socket_path and stat.S_ISSOCK(os.stat(socket_path).st_mode))
    except OSError:
        qos_ready = False
    if config.get("qos") and qos_ready:
        catalog["update_qos"] = "smf-qer"
    return catalog


# Bytes on the wire per iperf datagram: scenario traffic sends -l 1200 UDP payloads, plus the 28-byte IP+UDP header.
UDP_PAYLOAD, UDP_HEADER = 1200, 28
# One echo probe packet (payload 28 + IP/UDP 28 bytes) per intervalMs, in each direction.
ECHO_PACKET_BYTES = 56
AMBR_HEADROOM = 1.25
AMBR_CEILING_KBPS = 500000


def minimum_ambr(row, rows):
    """Lowest session AMBR (decimal kbps) that does not throttle the demands sharing this UE's PDU session: the larger of the
    offered uplink / downlink with headers, plus the echo probe traffic, with 25% burst headroom."""
    offered = {"ul": 0, "dl": 0}
    echo = 0
    for peer in rows:
        if peer["ueId"] != row["ueId"] or peer.get("pduSessionId") != row.get("pduSessionId"):
            continue
        rate = peer.get("offeredBps")
        if not rate or peer.get("direction") not in offered:
            continue
        offered[peer["direction"]] += rate * (UDP_PAYLOAD + UDP_HEADER) / UDP_PAYLOAD
        spacing = (peer.get("echoProfile") or {}).get("intervalMs")
        if spacing:
            echo += ECHO_PACKET_BYTES * 8 * 1000 / spacing
    return max(1, ceil((max(offered.values()) + echo) * AMBR_HEADROOM / 1000))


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
        before = response.get("beforeAmbrKbps") or {}
        if any(type(before.get(k)) is not int for k in ("ul", "dl")):
            raise RuntimeError("SMF did not return both pre-change AMBR rates")
        return dict(response, pduSessionId=row["pduSessionId"], readbackAt=time.time())

    task = asyncio.create_task(asyncio.to_thread(write))
    try:
        return await asyncio.shield(task)
    finally:
        await task


class DecisionActions:
    def __init__(self, context, config):
        self.context = context
        self.config = config
        self.cache = context.kube_cache

    async def scale(self, action, run=None):
        spec = self.config["kubernetes_scale"]
        name, count = action["deployment"], action["replicas"]
        if name not in spec["deployments"] or not spec.get("min_replicas", 1) <= count <= spec.get(
            "max_replicas", 3
        ):
            raise ActionRejected("Invalid Deployment or replica count")
        async with self.context.resource_locks.hold("deployment:" + name):
            previous = self.cache.get("Deployment", name) or {}
            before = dict(
                replicas=(previous.get("spec") or {}).get("replicas"),
                readyReplicas=(previous.get("status") or {}).get("readyReplicas") or 0,
            )
            await retry_timeouts(
                lambda limit: self.cache.client.run("scale", "deployment", name, "--replicas=" + str(count), timeout=limit),
                SCALE_TIMEOUTS,
                "scale",
                context_text(run, deployment=name, replicas=count),
            )

            def converged(cache):
                obj = cache.get("Deployment", name)
                if not obj:
                    return False
                status = obj.get("status", {})
                return (
                    obj["spec"]["replicas"] == count
                    and status.get("observedGeneration", 0) >= obj["metadata"]["generation"]
                    and all(
                        status.get(key, 0) == count
                        for key in ("replicas", "updatedReplicas", "readyReplicas")
                    )
                )

            with operation_step(f"deployment-ready {name}"):
                await self.cache.wait_for(converged, spec.get("ready_timeout_seconds", 120))
            # Read back what the Deployment reports, not the requested count.
            status = (self.cache.get("Deployment", name) or {}).get("status") or {}
            after = dict(replicas=status.get("replicas"), readyReplicas=status.get("readyReplicas") or 0)
            return dict(deployment=name, readyReplicas=after["readyReplicas"], before=before, after=after)

    def pod_state(self, uid):
        """{uid, name, node} of the Pod with this uid from the watch; node/name None when it is gone, None without a uid."""
        if not uid:
            return None
        pod = next((p for p in self.cache.list("Pod") if p["metadata"].get("uid") == uid), None)
        return dict(uid=uid, name=pod["metadata"]["name"] if pod else None,
                    node=(pod["spec"].get("nodeName") if pod else None))

    def readback(self, row):
        return dict(
            uePod=self.pod_state(row.get("podUid")),
            applicationPod=self.pod_state(row.get("applicationPodUid")),
            applicationSite=row.get("applicationSite"),
            actualGnbId=row.get("actualGnbId"),
            pduSessionId=row.get("pduSessionId"),
            trafficStarted=row.get("trafficStarted"),
        )

    async def execute(self, run, body, action):
        kind = action["kind"]
        if kind == "deploy_gnb":
            return await deploy(self.context, run, action["facility"])
        if kind == "scale_nf":
            return await self.scale(action, run)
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

            def resources(r):
                return DemandResources(self.context, run, demands[r["demandId"]], participant, r, config)

            async def save(r, **fields):
                await direct.save(run, r["demandId"], **fields)
                r.update(fields)

            async def stop(r):
                await direct.stop_monitor(run, r["demandId"])
                with operation_step("traffic-stop"):
                    await ScenarioJob(self.cache, r, run).stop()
                await save(
                    r,
                    state="traffic-stopped",
                    trafficStarted=False,
                    trafficStopped=True,
                    trafficLaunchPending=False,
                    receiverVerified=False,
                    measurementError=None,
                )

            async def apply_latency(r):
                if not r.get("latencyApplied") or r.get("latencyReleased"):
                    latency = ScenarioLatency(self.context, direct.store, run)
                    if latency.enabled:
                        with operation_step("latency-applied"):
                            targets = latency.targets(r)
                            await save(r, latencyTargets=targets, latencyReleased=False, latencyApplied=False)
                            await latency.reconcile(targets)
                            await save(r, latencyApplied=True)

            async def start(r):
                # The tc re-apply takes a minute on a loaded host (tc-read / tc-apply retries on several Pods) and used to
                # run first, so a re-attached UE sent and measured nothing until it was done. It now runs beside the
                # traffic start; the action still ends only when both have, so appliedAt (which fences the "after" window)
                # is after the shaping and samples taken before it never count as post-action evidence.
                shaping = asyncio.create_task(apply_latency(r))
                try:
                    job = ScenarioJob(self.cache, r, run)
                    await save(r, trafficLaunchPending=True)
                    with operation_step("traffic-started"):
                        await save(r, **await job.start(), trafficStopped=False)
                    with operation_step("traffic-active"):
                        try:
                            verified = await job.first_interval()
                        except Exception as error:
                            # A stop request tears the UE Pods down under this wait: that is the stop, not a UE failure.
                            if run not in direct.stopping:
                                await save(r, state="failed", step="traffic-active", receiverVerified=False,
                                           reason=f"traffic-active: {error}")
                            raise
                        await save(r, state="traffic-active", reason=None, resumeTraffic=False, **verified)
                    direct.monitor(run, r)
                except BaseException:
                    shaping.cancel()
                    await asyncio.gather(shaping, return_exceptions=True)
                    raise
                await shaping

            ops = resources(row)
            before = self.readback(row)
            if kind == "update_qos":
                binding = self.context.city_bootstrap.bindings[ue][1]
                # Re-validated against the live rows: the model's schema only knew the floors at decision time.
                floor = minimum_ambr(row, rows.values())
                if floor > AMBR_CEILING_KBPS or any(
                    type(action[k]) is not int or not floor <= action[k] <= AMBR_CEILING_KBPS
                    for k in ("uplinkKbps", "downlinkKbps")
                ):
                    raise ActionRejected(f"Session AMBR must be between {floor} and {AMBR_CEILING_KBPS} kbps")
                return dict(await session_rates(row, binding.supi, action), minimumAmbrKbps=floor)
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
                    node = self.site_node(ops, site)
                await save(row, resumeTraffic=bool(restart and site))
                if restart:
                    await stop(row)
                with operation_step("application-remove"):
                    await self.remove_application(run, row)
                await save(
                    row,
                    applicationPodUid=None,
                    applicationServiceUid=None,
                    applicationReady=False,
                    state="application-removed",
                )
                if kind == "remove_application" and row.get("latencyApplied") and not row.get("latencyReleased"):
                    # The application's tc class on the UPF n6 interface outlives its Pod: reconcile now that the row no longer
                    # lists a ready application, which removes the class.
                    latency = ScenarioLatency(self.context, direct.store, run)
                    if latency.enabled:
                        with operation_step("latency-app-release"):
                            await latency.reconcile(row.get("latencyTargets", []))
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
                    if row.get("latencyApplied") and not row.get("latencyReleased"):
                        # The UPF-to-application delay follows the application: re-plan n6 for the new Pod IP/site.
                        latency = ScenarioLatency(self.context, direct.store, run)
                        if latency.enabled:
                            with operation_step("latency-app-segment"):
                                targets = latency.targets(row)
                                await save(row, latencyTargets=targets)
                                await latency.reconcile(targets)
                    if restart:
                        await start(row)
            elif kind in ("reattach_ue", "reestablish_sessions"):
                destination = action.get("gnb") or row.get("actualGnbId") or row["expectedGnbId"]
                ops.target = next(c for c in ops.cells if c["id"] == destination)
                if any(demands[k].service_id not in ops.target["serviceIds"] for k in rows):
                    raise ActionRejected("Target gNB cannot serve every demand for " + ue)
                if kind == "reattach_ue" and row.get("actualGnbId") == destination:
                    raise ActionRejected("UE already uses the requested gNB")
                active = [
                    r
                    for r in rows.values()
                    if r.get("resumeTraffic") or (r.get("trafficStarted") and not r.get("trafficStopped"))
                ]
                moved_at = time.monotonic()
                release = None
                try:
                    latency = ScenarioLatency(self.context, direct.store, run)

                    async def stop_active(r):
                        await save(r, resumeTraffic=True)
                        with logged_step("traffic-stop", context_text(run, r)):
                            await stop(r)

                    async def release_latency():
                        # The old tc shaping (gNB/UPF classes for the UE's old address) is released beside the traffic
                        # stop and the deregistration instead of before them; the new shaping is applied only after both
                        # (start() -> apply_latency), so nothing is shaped from stale state. Samples taken inside the
                        # action window never count as before/after evidence, so the brief unshaped stretch is not judged.
                        for r in rows.values():
                            await save(r, latencyReleased=True)
                        for r in rows.values():
                            try:
                                with logged_step("latency-release", context_text(run, r)):
                                    await latency.reconcile(r.get("latencyTargets", []))
                            except KubectlError as error:
                                # The re-attach replaces the UE Pod beside this release: shaping inside a Pod that is already
                                # gone needs no release, so a NotFound / container-not-found answer is the expected outcome.
                                if not any(k in str(error).lower() for k in ("notfound", "not found")):
                                    raise
                                LOG.info("latency-release of %s skipped, its Pod is already gone: %s", r["demandId"], str(error)[:200])

                    release = asyncio.create_task(release_latency())
                    await asyncio.gather(*(stop_active(r) for r in active))
                    LOG.info("reattach %s: traffic stopped %.1fs after the action began [%s]", ue,
                             time.monotonic() - moved_at, context_text(run, row))
                    try:
                        with logged_step("reattach", context_text(run, row)):
                            replacement = await ops.reattach()
                    except (Exception, asyncio.CancelledError):
                        await asyncio.gather(release, return_exceptions=True)
                        resident = ops.resident_readback()
                        for r in rows.values():
                            await save(r, **resident, pduEstablished=bool(r.get("pduEstablished")
                                       and r.get("podUid") == resident["podUid"] and resident["registered"]))
                        raise
                    await release
                    LOG.info("reattach %s: traffic stopped, tc released and re-registered %.1fs after the action began [%s]",
                             ue, time.monotonic() - moved_at, context_text(run, row))
                    nonce = "pdu-" + uuid4().hex
                    for r in rows.values():
                        await save(r, **replacement, pduEstablished=False, expectedGnbId=destination,
                                   sessionOperationId=nonce)
                    for r in rows.values():
                        member = resources(r)
                        member.target = ops.target
                        with logged_step("placement", context_text(run, r)):
                            await save(r, **await member.placement())
                        with logged_step("pdu-selection", context_text(run, r)):
                            await save(r, **await member.select_upf())
                        with logged_step("session-active", context_text(run, r)):
                            await save(r, **await member.session())
                        if r in active:
                            await start(r)
                except BaseException as error:
                    if release is not None and not release.done():
                        release.cancel()
                        await asyncio.gather(release, return_exceptions=True)
                    if not isinstance(error, Exception):
                        raise
                    # The UE's traffic was stopped for the move; if its PDU session is still up (the failure came
                    # before the replacement Pod or in a latency step), put the traffic back instead of leaving the
                    # UE silent. A failure inside the new registration cannot be resumed here and is only recorded.
                    for r in active:
                        if r.get("pduEstablished") and r.get("trafficStopped") and run not in direct.stopping:
                            try:
                                await start(r)
                            except Exception as resume_error:
                                LOG.warning("traffic resume after failed %s of %s: %s", kind, r["demandId"], resume_error)
                    raise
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
                before=before,
                after=self.readback(row),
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
            try:
                await self.cache.client.run(
                    "delete",
                    kind,
                    "-l",
                    selector,
                    "--ignore-not-found",
                    "--wait=true",
                    f"--timeout={DELETE_WAIT}s",
                    "--grace-period=0",
                    timeout=DELETE_WAIT + 5,
                    priority=True,
                )
            except KubectlTimeout:
                # The delete is issued before the wait, so a timeout on a busy node may only mean the wait was slow.
                if (await self.cache.client.run("get", kind, "-l", selector, "-o", "name", priority=True)).strip():
                    raise
            except KubectlError as error:
                if "not found" not in str(error).lower():
                    raise
            await self.cache.wait_for(
                lambda c: kind in c.synced and not c.list(kind, labels(run, row["demandId"])), 20
            )
