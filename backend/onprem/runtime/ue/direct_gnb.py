"""Resolve deployed cells from the watch and deploy a rendered candidate gNB."""

import json

from backend.onprem.core import agent_gateway
from backend.onprem.runtime.resources.kube_cache import KubectlError
from backend.onprem.runtime.ue.gnb_deployment import FACILITY, manifests, ready, with_cells


def candidates(context):
    return getattr(context, "direct_gnb_cells", {})


def serving_topology(context):
    compiled = context.bootstrap_commission.compiled
    cells = candidates(context)
    if not cells:
        return compiled
    live = {
        p["metadata"]["labels"].get("app.kubernetes.io/name")
        for p in context.kube_cache.list("Pod", {"cityverse.io/component": "gnb"})
        if ready(p)
    }
    extra = [c for c in cells.values() if c["workload"] in live]
    return with_cells(compiled, extra) if extra else compiled


async def deploy(context, run, facility):
    cell = candidates(context)[facility]
    work = cell["workload"]
    cache = context.kube_cache
    async with context.resource_locks.hold("gnb:" + facility):
        def pods(c):
            return [dict(uid=p["metadata"]["uid"], name=p["metadata"]["name"], node=p["spec"].get("nodeName"))
                    for p in c.list("Pod", {FACILITY: facility, "app.kubernetes.io/name": work})]

        before = pods(cache)
        templates = context.direct_gnb_templates
        docs = manifests(context.bootstrap_commission, cell, templates)
        agent_gateway.begin_write()
        for doc in docs:
            kind, name = doc["kind"], doc["metadata"]["name"]
            try:
                await cache.client.run("create", "-f", "-", document=doc)
            except KubectlError as error:
                if "AlreadyExists" not in str(error):
                    raise
                obj = json.loads(await cache.client.run("get", kind, name, "-o", "json"))
                if kind == "ConfigMap":
                    matches = obj.get("data") == doc["data"]
                else:
                    matches = obj["spec"]["selector"] == doc["spec"]["selector"]
                if not matches:
                    raise RuntimeError(f"{kind}/{name} has a conflicting configuration") from None

        def serving(c):
            deployment = c.get("Deployment", work) or {}
            status = deployment.get("status", {})
            if (
                not status.get("readyReplicas")
                or status.get("observedGeneration") != deployment["metadata"]["generation"]
            ):
                return None
            addresses = {
                a.get("targetRef", {}).get("uid")
                for s in (c.get("Endpoints", work) or {}).get("subsets", [])
                for a in s.get("addresses", [])
            }
            return next(
                (
                    p
                    for p in c.list("Pod", {FACILITY: facility, "app.kubernetes.io/name": work})
                    if ready(p) and p["metadata"]["uid"] in addresses
                ),
                None,
            )

        pod = await cache.wait_for(serving, 120)
        return dict(facilityId=facility, workload=work, podUid=pod["metadata"]["uid"], ready=True,
                    nodeName=pod["spec"].get("nodeName"), before=before, after=pods(cache))
