"""Read-only reconciliation of a managed write. Observing its target does not prove who wrote it."""
import asyncio
import json
import os
import socket
import time

from backend.onprem.core import agent_gateway
from backend.onprem.runtime.resources.kube_cache import KubectlTimeout
from backend.onprem.runtime.ue.direct_gnb import candidates


def smf_exchange(payload):
    inspect = payload["phase"] == "inspect"
    with (agent_gateway.attempt("unix", "smf.session_inspect" if inspect else "smf.session_rates"),
          socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer):
        peer.settimeout(5 if inspect else 30)
        peer.connect(os.environ["CITYVERSE_MANAGED_QOS_SOCKET"])
        peer.sendall(json.dumps(payload).encode())
        raw = peer.recv(65536)
    if not raw:
        raise RuntimeError("SMF closed the direct QER request without readback")
    return json.loads(raw)


def valid_rates(value):
    return isinstance(value, dict) and all(type(value.get(k)) is int and value[k] > 0 for k in ("ul", "dl"))


def confirmed(action, receipt):
    """Check component receipts against the selected operation before declaring installation."""
    if not isinstance(receipt, dict):
        return False
    kind = action["kind"]
    if kind == "update_qos":
        rates = receipt.get("afterAmbrKbps")
        return (valid_rates(receipt.get("beforeAmbrKbps")) and valid_rates(rates)
                and rates == dict(ul=action["uplinkKbps"], dl=action["downlinkKbps"]))
    if kind == "scale_nf":
        return receipt.get("component") == action["deployment"] and receipt.get("readyReplicas") == action["replicas"]
    if kind == "deploy_gnb":
        return receipt.get("facilityId") == action["facility"] and receipt.get("ready") is True
    if kind in ("deploy_upf", "drain_upf"):
        return receipt.get("slotId") == action["slot"] and receipt.get("state") == ("accepting" if kind == "deploy_upf" else "absent")
    if receipt.get("demandId") != action.get("demandId"):
        return False
    if kind == "steer_session":
        return (receipt.get("upf") or {}).get("smfSelected") == action["upf"]
    if kind == "reattach_ue":
        return receipt.get("actualGnbId") == action["gnb"] and bool(receipt.get("pduSessionId"))
    if kind == "place_application":
        return receipt.get("applicationSite") == action["site"] and bool(receipt.get("applicationPodUid"))
    if kind == "reestablish_sessions":
        return bool(receipt.get("pduSessionId"))
    return kind == "start_service_flows" and receipt.get("trafficStarted") is True


async def deployment(client, name):
    with agent_gateway.call("read", "deployment"):
        return json.loads(await client.run("get", "deployment", name, "-o", "json", timeout=5))


async def scale(client, name, count, prior, previous, guard, limits):
    """A lost acknowledgement permits another CAS only against the unchanged Deployment."""
    for attempt, limit in enumerate(limits):
        try:
            with agent_gateway.kubectl_retry(attempt):
                await client.run("scale", "deployment", name, "--replicas=" + str(count), *guard, timeout=limit)
            return
        except KubectlTimeout:
            live = await deployment(client, name)
            meta, desired = live["metadata"], live["spec"]["replicas"]
            if not prior.get("uid") or meta.get("uid") != prior["uid"]:
                raise
            if desired == count:
                return
            if (desired != previous or not guard or attempt + 1 == len(limits) or not meta.get("resourceVersion")
                    or type(prior.get("generation")) is not int or prior["generation"] < 1
                    or type(meta.get("generation")) is not int or meta["generation"] != prior["generation"]):
                raise
            guard = [guard[0], "--resource-version=" + meta["resourceVersion"]]


async def _observe(actions, run, action):
    kind = action["kind"]
    if kind in ("scale_nf", "deploy_gnb"):
        name = (actions.config["kubernetes_scale"]["deployments"][action["deployment"]]["deployment"]
                if kind == "scale_nf" else candidates(actions.context)[action["facility"]]["workload"])
        obj = await deployment(actions.cache.client, name)
        status = obj.get("status") or {}
        return dict(source="deployment", replicas=obj["spec"]["replicas"], ready=status.get("readyReplicas"),
                    generation=obj["metadata"]["generation"], observedGeneration=status.get("observedGeneration"))
    if kind in ("deploy_upf", "drain_upf"):
        state = await asyncio.to_thread(actions.upf_registry().smf().read, action["slot"])
        return dict(source="smf", **{k: state.get(k) for k in ("registered", "accepting", "pfcp_associated")})
    snapshot = await asyncio.to_thread(actions.context.round_coordinator.direct.store.current, run)
    row = next(r for r in snapshot["startupReceipt"]["demands"] if r["demandId"] == action["demandId"])
    if kind == "update_qos":
        binding = actions.context.city_bootstrap.bindings[row["ueId"]][1]
        reply = await asyncio.to_thread(smf_exchange, dict(phase="inspect",
                                        identity=dict(supi=binding.supi, sessionId=row["pduSessionId"])))
        rates = reply.get("observedAmbrKbps")
        if reply.get("error") or not valid_rates(rates):
            raise RuntimeError("AMBR unavailable")
        return dict(source="native_upf_qer", matches=rates == dict(ul=action["uplinkKbps"], dl=action["downlinkKbps"]),
                    observedAmbrKbps={k: rates[k] for k in ("ul", "dl")})
    after = actions.readback(row)
    return dict(source="pod_watch", uePresent=bool((after.get("uePod") or {}).get("node")),
                applicationPresent=bool((after.get("applicationPod") or {}).get("node")))


async def reconcile(actions, run, action):
    """Never repeat an unacknowledged operation. Do not interrupt cancellation or mask the original failure."""
    try:
        with agent_gateway.call("read", "action_readback", roundId=run):
            async with asyncio.timeout(6):
                result = await _observe(actions, run, action)
        return dict(result, checkedAt=time.time(), status="observed", resend=False)
    except Exception:
        return dict(checkedAt=time.time(), status="unknown", resend=False)
