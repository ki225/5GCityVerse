import asyncio
import math
import time

from backend.onprem.orchestration.observations.data_plane import enrich
from backend.onprem.agents.experience import guidance, summarize
from backend.onprem.agents.reviews import reviews
from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS, seconds
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.evidence.measurements import receiver_matches, receiver_time
from backend.onprem.domain.scenarios.assurance import assurance
from backend.onprem.orchestration.observations.service_planning import service_plans
from backend.onprem.runtime.ue.gnb_deployment import ready

MAX_NODES = 50
_KINDS = ("Pod", "Deployment", "StatefulSet", "Node")
_ROW_FIELDS = ("state", "podName", "applicationSite", "position", "expectedGnbId",
               "pduSessionId", "actualGnbId", "upfId", "direction", "offeredBps", "pduEstablished",
               "trafficStarted", "applicationReady", "applicationInstanceId")


def _condition(obj):
    return next((c["status"] == "True" for c in obj.get("status", {}).get("conditions", [])
                 if c["type"] == "Ready"), None)


def _freshness(stamp, now, max_age):
    observed = seconds(stamp, measurement=True)
    if observed is None or now - observed < -FUTURE_SKEW_SECONDS:
        return dict(status="unknown", observedAt=None, ageSeconds=None)
    age = max(0, now - observed)
    return dict(status="fresh" if age <= max_age else "stale", observedAt=observed, ageSeconds=round(age, 3))


def _source(cache, kind):
    if cache is None or kind not in cache.synced:
        return "unknown"
    return "stale" if kind in cache.errors else "fresh"


def _workloads(cache, usage, now):
    result = []
    for kind in ("Pod", "Deployment", "StatefulSet"):
        for obj in cache.list(kind) if cache is not None else ():
            meta, status = obj["metadata"], obj.get("status", {})
            labels = meta.get("labels", {})
            sample = usage.get(meta["name"]) if kind == "Pod" and _source(cache, kind) == "fresh" else None
            if sample:
                created = seconds(meta.get("creationTimestamp"), measurement=True)
                if ((created is not None and sample[0] < created) or
                        _freshness(sample[0], now, COMMISSION_MAX_AGE_SECONDS)["status"] != "fresh"):
                    sample = None
            row = dict(
                kind=kind, name=meta["name"], component=labels.get("cityverse.io/component"),
                site=labels.get("cityverse.io/site"), node=obj["spec"].get("nodeName"),
                phase=status.get("phase"), ready=_condition(obj), replicas=obj["spec"].get("replicas"),
                readyReplicas=status.get("readyReplicas"))
            if kind == "Pod":
                row["usage"] = dict(observedAt=sample[0], cpuM=sample[1], memoryBytes=sample[2]) if sample else None
            result.append(row)
    return result


def _topology(context):
    commission = getattr(context, "bootstrap_commission", None)
    if commission is None or context.kube_cache is None:
        return dict(status="unknown", gnbs=None, sites=None)
    city = commission.compiled
    live = {p["metadata"].get("labels", {}).get("app.kubernetes.io/name")
            for p in context.kube_cache.list("Pod", {"cityverse.io/component": "gnb"}) if ready(p)}
    source = _source(context.kube_cache, "Pod")
    gnbs = [dict(id=c["id"], ready=None if source == "unknown" or "workload" not in c else c["workload"] in live)
            for c in deployed_gnb_cells(city)]
    return dict(status=source, gnbs=gnbs, sites=sorted(city["city"]["sites"]))


def _nodes(cache):
    nodes = sorted(cache.list("Node"), key=lambda n: n["metadata"]["name"]) if cache is not None else []
    return dict(
        status=_source(cache, "Node"), truncated=len(nodes) > MAX_NODES,
        items=[dict(name=n["metadata"]["name"], ready=_condition(n),
                    allocatable={k: n.get("status", {}).get("allocatable", {}).get(k) for k in ("cpu", "memory")})
               for n in nodes[:MAX_NODES]])


def _probe(probe):
    if not probe:
        return None
    return dict({key: probe[key] for key in ("demandId", "observedAt", "windowStart", "windowEnd",
                                             "sent", "received", "late", "unseen", "lossRatio", "error")
                 if key in probe},
                rttMs={k: (probe.get("rttMs") or {}).get(k) for k in ("mean", "p95")})


def _interval(sample):
    if not sample:
        return None
    value = {key: sample.get(key) for key in (
        "sequence", "observedAt", "sampledAt", "direction", "receivedBytes", "nativeJobId")}
    for key in ("receiverInterval", "senderInterval", "receiverWindow"):
        if not sample.get(key):
            continue
        value[key] = {name: sample[key][name] for name in (
            "bits_per_second", "start", "end", "seconds", "closedAt",
            "packets", "lost_packets", "lost_percent", "jitter_ms") if name in sample[key]}
    if sample.get("downlink"):
        value["downlink"] = _interval(sample["downlink"])
    return dict(value, applicationProbe=_probe(sample.get("applicationProbe")))


async def decision_context(context, body, current, latest_rtt):
    store = context.round_coordinator.direct.store
    outcomes = await asyncio.to_thread(store.related_outcomes, current["roundId"])
    state = network_state(context, body, current, latest_rtt)
    enrich(context, current, state)
    state["memory"] = summarize(outcomes)
    state["agentReviews"] = reviews(context.agent_registry, state)
    state["guidance"] = guidance(state)
    return state


def network_state(context, body, current, latest_rtt, *, now=None):
    now = time.time() if now is None else now
    if not math.isfinite(now):
        raise ValueError("now must be finite")
    rows = {r["demandId"]: r for r in current["startupReceipt"]["demands"]}
    targets = body.get("qualityTargets", {})
    latest = {m["demandId"]: m for m in current.get("recentIntervals", [])}
    demands, metrics = {}, {}
    definition = body["cityScenarioDefinition"]
    for demand in definition["demands"]:
        key = demand["demandId"]
        row = rows[key]
        sample = latest.get(key) or row.get("receiverMeasurement")
        demands[key] = dict(demand, qualityTargets=targets.get(key, []), latestInterval=_interval(sample) if sample and receiver_matches(row, sample) else None,
                            measurementFailed=bool(row.get("measurementError")),
                            **{k: row.get(k) for k in _ROW_FIELDS})
        sample = sample or {}
        observed = receiver_time(sample)
        metrics[key] = _freshness(observed, now, COMMISSION_MAX_AGE_SECONDS)
        if not receiver_matches(row, sample):
            metrics[key]["status"] = "unknown"
    if getattr(context, "bootstrap_commission", None) and all(d.get("applicationProfileRef") for d in demands.values()):
        for key, options in service_plans(context, list(demands.values())).items():
            demands[key].update(options)
    cache = context.kube_cache
    return dict(
        demands=demands, assurance=assurance(current, targets, now=now), mode=current.get("agentMode", "automatic"),
        workloads=_workloads(cache, getattr(context, "pod_usage", {}), now),
        latestRttObservation=_probe(latest_rtt),
        roundId=current.get("roundId"), sequence=current.get("sequence"),
        metadata=dict(
            generatedAt=now, maxAgeSeconds=COMMISSION_MAX_AGE_SECONDS, metrics=metrics,
            latestRtt=_freshness((latest_rtt or {}).get("windowEnd", (latest_rtt or {}).get("observedAt")), now, COMMISSION_MAX_AGE_SECONDS),
            resources={kind: _source(cache, kind) for kind in _KINDS},
            topology=_topology(context), capacity=_nodes(cache)))
