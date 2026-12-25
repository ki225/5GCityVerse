import asyncio
import json
from collections import Counter

from backend.onprem.domain.evidence.registration import BINARY, SOCKET
from backend.onprem.governance.managed_actions import SCALABLE_NF_TYPES, STATEFUL_NF_TYPES
from backend.onprem.runtime.resources.upf_control import NativeSmfUpfClient


async def require_idle_upf(context, slot):
    smf = context.city_observation_configuration.sessions
    client = NativeSmfUpfClient(smf["smfOrigin"], timeout=smf["requestTimeoutSeconds"])
    timeout = context.bootstrap_commission.registration.control_timeout_ms
    cache = context.kube_cache
    for binding in context.bootstrap_commission.bindings:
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
            continue
        if native["sessionState"] != "active":
            raise RuntimeError(f"UPF retirement blocked: {binding.ue_id} session is {native['sessionState']}")
        serving = await asyncio.to_thread(
            client.select_session, dict(supi=binding.supi, pduSessionId=native["nextPduSessionId"]))
        if serving["name"] == slot or serving["name"] not in smf["targets"]:
            raise RuntimeError(f"UPF retirement blocked: {binding.ue_id} is served by {serving['name']}")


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
