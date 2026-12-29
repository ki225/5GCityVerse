import math

from backend.onprem.core import agent_gateway
from backend.onprem.domain.scenarios.decision_results import metric
from backend.onprem.domain.intents.quality_targets import target_met

LIMIT = 50
_INFEASIBLE = frozenset((
    "target_not_met", "deployment_unavailable", "pod_not_ready", "pod_missing",
    "gnb_mismatch", "gnb_not_ready", "pdu_not_established", "continuity_lost",
))
_RANK = dict(infeasible=0, unknown=1, feasible=2)


def _text(value):
    return value[:256] if isinstance(value, str) else None


def _number(value):
    return value if type(value) in (int, float) and -math.inf < value < math.inf else None


def _item(key, codes, **evidence):
    reasons = sorted(set(codes))
    assessment = "infeasible" if _INFEASIBLE.intersection(reasons) else "unknown" if reasons else "feasible"
    return dict(id=_text(key), assessment=assessment, reasons=reasons, **evidence)


def _live(demand, snapshot, key):
    if demand.get("state") != "traffic-active":
        return "not_live"
    if demand.get("measurementFailed"):
        return "measurement_failed"
    evidence = snapshot.get("assurance", {}).get("demands", {}).get(key, {})
    if evidence.get("status") == "unknown" and "no_targets" not in evidence["reasons"]:
        return "metric_stale" if "evidence_stale" in evidence["reasons"] else "metric_missing"
    status = snapshot["metadata"]["metrics"].get(key, {}).get("status")
    if status != "fresh" or not demand.get("latestInterval"):
        return "metric_stale" if status == "stale" else "metric_missing"


def _qos(snapshot):
    for key, demand in snapshot["demands"].items():
        problem = _live(demand, snapshot, key)
        targets = demand.get("qualityTargets") or []
        codes = [problem] if problem else [] if targets else ["no_targets"]
        rows = []
        for target in [] if problem else targets:
            value = _number(metric(target, demand["latestInterval"]))
            threshold = _number(target.get("threshold"))
            if value is None or threshold is None:
                codes.append("value_missing")
            elif not target_met(target, value):
                codes.append("target_not_met")
            rows.append(dict(metric=_text(target.get("metric")), direction=_text(target.get("direction")), value=value, threshold=threshold))
        yield _item(key, codes, targets=rows[:8])


def _resource(snapshot):
    sources = [snapshot["metadata"]["resources"].get(kind) for kind in ("Pod", "Deployment", "StatefulSet")]
    if any(status != "fresh" for status in sources):
        yield _item(None, ["resource_stale" if "stale" in sources else "resource_missing"])
        return
    workloads = snapshot["workloads"]
    if not workloads:
        yield _item(None, ["no_workloads"])
    for w in workloads:
        codes = []
        if w["kind"] == "Pod":
            if w.get("phase") != "Succeeded" and w.get("ready") is not True:
                codes.append("pod_not_ready")
        else:
            replicas, ready = _number(w.get("replicas")), _number(w.get("readyReplicas"))
            if replicas is None:
                codes.append("replicas_missing")
            elif (ready or 0) < replicas:
                codes.append("deployment_unavailable")
        yield _item(w["name"], codes, kind=w["kind"])
    pods = {w["name"] for w in workloads if w["kind"] == "Pod"}
    for key, demand in snapshot["demands"].items():
        name = demand.get("podName")
        if not name:
            yield _item(key, ["pod_unreported"], kind="Demand")
        elif name not in pods:
            yield _item(key, ["pod_missing"], kind="Demand")


def _ran(snapshot):
    topology = snapshot["metadata"]["topology"]
    status = topology.get("status")
    gnbs = {g["id"]: g.get("ready") for g in topology.get("gnbs") or []}
    for key, demand in snapshot["demands"].items():
        actual, expected = demand.get("actualGnbId"), demand.get("expectedGnbId")
        if status != "fresh":
            codes = ["topology_stale" if status == "stale" else "topology_missing"]
        elif not actual:
            codes = ["attachment_missing"]
        else:
            codes = ["gnb_mismatch"] if expected and expected != actual else []
            if gnbs.get(actual) is False:
                codes.append("gnb_not_ready")
            elif gnbs.get(actual) is not True:
                codes.append("gnb_unknown")
        yield _item(key, codes, actualGnbId=_text(actual), expectedGnbId=_text(expected))


def _core(snapshot):
    for key, demand in snapshot["demands"].items():
        established = demand.get("pduEstablished")
        problem = _live(demand, snapshot, key)
        codes = [problem] if problem else []
        if established is False:
            codes.append("pdu_not_established")
        elif established is not True or demand.get("pduSessionId") is None:
            codes.append("pdu_missing")
        rate = None
        if not problem:
            latest = demand["latestInterval"]
            legs = [latest, latest.get("downlink") or {}] if latest.get("direction") == "bidirectional" else [latest]
            rates = [_number((s.get("receiverWindow") or s.get("receiverInterval") or {}).get("bits_per_second"))
                     for s in legs]
            rate = min(rates) if None not in rates else None
            if rate is None:
                codes.append("value_missing")
            elif rate <= 0:
                codes.append("continuity_lost")
        yield _item(key, codes, pduEstablished=established if type(established) is bool else None,
                    receivedBps=rate)


_AGENTS = (("qos", "quality", _qos), ("resource", "availability", _resource),
           ("ran", "attachment", _ran), ("core", "continuity", _core))


def reviews(registry, snapshot):
    active = {agent["id"] for agent in registry.discover()}
    messages = []
    for sender, topic, review in _AGENTS:
        if sender not in active:
            continue
        with agent_gateway.call("agent", topic, roundId=snapshot.get("roundId"), agent=sender, phase="review"):
            items = sorted(review(snapshot), key=lambda i: _RANK[i["assessment"]])
        if not snapshot["demands"]:
            items.insert(0, _item(None, ["no_demands"]))
            items.sort(key=lambda i: _RANK[i["assessment"]])
        messages.append(dict(
            sender=sender, recipient="planner", topic=topic,
            assessment=items[0]["assessment"],
            reasons=sorted({code for i in items for code in i["reasons"]}),
            evidence=dict(items=items[:LIMIT], total=len(items), truncated=len(items) > LIMIT)))
    return messages
