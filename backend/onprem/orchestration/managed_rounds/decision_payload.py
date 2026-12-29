"""Model-facing view of the decision context, and the one safe model retry.

Local policy, not 3GPP. Fields are whitelisted so SUPI, positions, Pod names and raw error
text never reach the prompt; only the logical ueId names a UE. The input is not modified: guards and stored evidence keep the full view.
"""
import asyncio
from collections import Counter
from copy import copy

import httpx

from backend.onprem.agents.model.model_client import OpenAIClient
from backend.onprem.domain.intents.quality_targets import RTT_METRIC
from backend.onprem.domain.scenarios.decision_results import ECHO_WINDOW_MISMATCH
from backend.onprem.runtime.ue.service_paths import drop_directions

PAYLOAD_NOTES = (
    " Demands whose status is met and have no signals omit flow, rule, path and receiver detail."
    " agentReviews.findings lists only items that are not feasible, keyed assessment:reasons."
    " Omitted or null values were not reported here and must not be read as zero."
    " rttBudgetMs is the target minus modeled path RTT, before queueing and host overhead."
    " A negative margin cannot be fixed by rate limiting alone. Use only eligible path trials."
    " rttAttribution is listed per RTT miss: excessOverModelMs is measured P95 minus nominal modeled RTT and"
    " mixes jitter, queueing, host and application time, none measured separately. scope counts other UEs"
    " missing RTT now: co-occurrence, not cause; scope unknown means the peer evidence cannot say whether the"
    " miss is shared. dropDirections are shared UPF counters; an empty list does"
    " not rule out queueing delay, and null or unobserved is unknown."
    # Local policy, not 3GPP.
    " ueFlow (UE QoS report), installation (UPF rules) and dataPlane segments carry reason and freshness:"
    " stale means a sample exists but is too old, no_sample means none was collected, and any unknown status"
    " is unverified. A missing UE report does not imply absent UPF rules."
    " dataPlane host is node-wide CPU. upfResources is the whole UPF Pod (cpuM millicores, memoryBytes working set),"
    " sampled separately from host and interface counters; neither is UPF process usage, and kernel forwarding"
    " CPU may not be charged to the Pod."
    " smfView is the SMF's cached view of one UPF: registration, PFCP association, accepting and sessionCount."
    " n4Health (signals upf_n4_*) is a local reading of that association over n4Samples consecutive reads:"
    " suspect, association_lost, recovering, associated or unknown. It observes no heartbeats and does not"
    " show that traffic is lost or restored."
    " unassignedUpfs have no demand in this run. Only a positive idleObservedSeconds represents repeated "
    "empty inventories on one incarnation; an independent locked live check is still mandatory."
    " sessionCount is not capacity or load in bits. qerRates are installed MBR/GBR limits, not measured traffic."
    " bottleneck is a local co-occurrence hint, not proven cause. Interface counters are not bound to any"
    " UE, flow or rule; uplinkPackets is UE marking only and installedQfis is installation only."
    " If a change depends on unverified evidence, choose hold.")


def _pick(value, *keys):
    return None if value is None else {key: value.get(key) for key in keys}


# Local policy: only these codes leave; any other error text is "unknown".
PROBE_ERRORS = {"Application echo exec failed": "exec_failed",
                "Application echo probe failed": "probe_failed",
                ECHO_WINDOW_MISMATCH: "window_mismatch"}


def _receiver(sample):
    legs = []
    for leg in (sample, (sample or {}).get("downlink")):
        if leg:
            window = leg.get("receiverWindow") or leg.get("receiverInterval") or {}
            raw = leg.get("applicationProbe")
            probe = _pick(raw, "sent", "received", "late", "unseen", "lossRatio")
            if raw and "error" in raw:
                probe["error"] = PROBE_ERRORS.get(str(raw["error"]), "unknown")
            legs.append(dict(direction=leg.get("direction"), receivedBps=window.get("bits_per_second"),
                             lostPercent=window.get("lost_percent"), probe=probe))
    return legs or None


def _demand(demand, state, freshness):
    plane = demand.get("dataPlane") or {}
    signals = plane.get("signals", [])
    evidence = state.get("evidence") or {}
    row = dict(
        _pick(demand, "ueId", "serviceId","continuityRequirement", "state", "direction", "offeredBps",
              "applicationSite", "actualGnbId", "upfId", "pduEstablished", "measurementFailed"),
        status=state.get("status", "unknown"), reasons=state.get("reasons", []),
        freshness=_pick(freshness, "status", "ageSeconds"), evidenceAgeSeconds=evidence.get("ageSeconds"),
        incident=(state.get("incident") or {}).get("state"),
        consecutiveBreaches=state.get("consecutiveBreaches"), consecutiveMet=state.get("consecutiveMet"),
        targets=[_pick(t, "metric", "direction", "comparator", "threshold", "unit", "value", "status")
                 for t in state.get("targets", ())],
        signals=signals, bottleneck=plane.get("bottleneck"),
        **{key: _pick(plane.get(key), "status", "reason", "freshness", "ageSeconds")
           for key in ("ueFlow", "installation")})
    if row["status"] == "met" and not signals:
        return {key: value for key, value in row.items() if value is not None and value != []}
    qos = demand.get("qosFlows") or {}
    path = _pick(demand.get("path"), "status", "reasons", "selectedRttMs", "minimumRttMs", "echoLossRatio")
    limits = [t["threshold"] for t in row["targets"] if t["metric"] == RTT_METRIC and t["threshold"] is not None]
    if path and path["selectedRttMs"] is not None and limits:
        path["rttBudgetMs"] = round(min(limits) - path["selectedRttMs"], 3)
    return dict(
        row, expectedGnbId=demand.get("expectedGnbId"), eligibleGnbIds=demand.get("eligibleGnbIds"),
        causes=sorted({c["code"] for c in state.get("diagnosis", ())}),
        path=path,
        receiver=_receiver(demand.get("latestInterval")),
        qosFlows=dict(status=qos.get("status", "unknown"), defaultQfi=qos.get("defaultQfi"),
                      flows=[_pick(flow, "qfi", "fiveQi", "uplinkPackets", "gfbrUplinkKbps",
                                   "gfbrDownlinkKbps", "mfbrUplinkKbps", "mfbrDownlinkKbps")
                             for flow in qos["flows"]] if qos.get("flows") is not None else None),
        upfRules=_pick(demand.get("upfRules"), "installedQfis", "qosEnabled", "qerRates"))


def _review(message):
    findings = {}
    for item in message["evidence"]["items"]:
        if item["assessment"] == "feasible":
            continue
        kind = item.get("kind")
        # Pod names can carry UE identity, so only the workload kind is sent.
        findings.setdefault(item["assessment"] + ":" + ",".join(item["reasons"]), []).append(
            "Pod" if kind == "Pod" else item["id"])
    findings = {key: [name if count == 1 else f"{name} x{count}" for name, count in Counter(names).items()]
                for key, names in findings.items()}
    return dict(_pick(message, "sender", "topic", "assessment", "reasons"), findings=findings,
                **_pick(message["evidence"], "total", "truncated"))


def _workloads(workloads):
    not_ready = []
    for w in workloads:
        if w["kind"] == "Pod":
            if w.get("phase") != "Succeeded" and w.get("ready") is not True:
                not_ready.append(_pick(w, "kind", "component", "site", "phase"))
        elif w.get("replicas") is None or (w.get("readyReplicas") or 0) < w["replicas"]:
            not_ready.append(_pick(w, "kind", "name", "site", "replicas", "readyReplicas"))
    return dict(total=len(workloads), notReady=not_ready)


def _previous(decision):
    result = _pick(decision, "choice", "applied", "outcome", "improved", "errorCode")
    if decision.get("comparisons") is None:
        return result
    effects = dict(regressed=[], improved=[], stillUnmet=[], unmeasured=[])
    for key, comparison in decision["comparisons"].items():
        metrics = comparison["metrics"]
        changes = [m["deltaDeficit"] for m in metrics]
        if any(v is not None and v < 0 for v in changes):
            effects["regressed"].append(key)
        elif any(v is not None and v > 0 for v in changes):
            effects["improved"].append(key)
        if any(m["metAfter"] is False for m in metrics):
            effects["stillUnmet"].append(key)
        if not metrics or None in changes:
            effects["unmeasured"].append(key)
    return dict(result, effects=effects)


def rtt_attribution(demands, assurance, segments):
    """Per missed RTT target: modeled share, unexplained excess, and who else misses. Local, not causal."""
    states = assurance["demands"]
    judged = {}
    for key, demand in demands.items():
        found = [t for t in states.get(key, {}).get("targets", ())
                 if t["metric"] == RTT_METRIC and t["status"] in ("met", "violated") and t.get("value") is not None]
        if found:
            judged[key] = max(found, key=lambda t: t["value"] - t["threshold"])
    closed = {key: (states[key].get("evidence") or {}).get("observedAt") for key in judged}
    result = {}
    for key, target in judged.items():
        if target["status"] != "violated":
            continue
        demand, path = demands[key], demands[key].get("path") or {}
        peers, compared, apart = {}, set(), set()
        for other, item in judged.items():
            if demands[other]["ueId"] != demand["ueId"]:
                times = closed[key], closed[other]
                # Local policy: same 5 s tolerance as echo/receiver alignment; older windows are not peers.
                if None not in times and abs(times[0] - times[1]) > 5:
                    apart.add(demands[other]["ueId"])
                    continue
                compared.add(demands[other]["ueId"])
                upfs = demand.get("upfId"), demands[other].get("upfId")
                where = "unknownUpf" if not all(upfs) else "sameUpf" if upfs[0] == upfs[1] else "otherUpf"
                peers.setdefault((where, item["status"]), set()).add(demands[other]["ueId"])
        unmeasured = {demands[other]["ueId"] for other in demands.keys() - judged.keys()
                      if any(t["metric"] == RTT_METRIC for t in states.get(other, {}).get("targets", ()))}
        unmeasured = (unmeasured | (apart - compared)) - {demand["ueId"]}
        counts = {where + status.title(): len(ues) for (where, status), ues in sorted(peers.items())}
        same, other = counts.get("sameUpfViolated"), counts.get("otherUpfViolated")
        upf, gnb = ((segments or {}).get(kind, {}).get(demand.get(field), {})
                    for kind, field in (("upf", "upfId"), ("gnb", "actualGnbId")))
        fresh = upf.get("status") == "observed" and upf.get("freshness") == "fresh"
        classes = ((demand.get("dataPlane") or {}).get("bottleneck") or {}).get("classification", "")
        radio = gnb.get("interfaces", {}).get("n3", {})
        modeled, floor = path.get("selectedRttMs"), path.get("minimumRttMs")
        if other:
            scope = "shared_across_upfs"
        elif unmeasured or counts.get("unknownUpfViolated") or not (same or any(k.endswith("Met") for k in counts)):
            scope = "unknown"
        else:
            scope = "shared_same_upf" if same else "no_other_ue_missing"
        result[key] = dict(
            observedP95Ms=target["value"], thresholdMs=target["threshold"], modeledRttMs=modeled,
            excessOverModelMs=None if modeled is None else round(target["value"] - modeled, 3),
            modeledHeadroomMs=None if modeled is None else round(target["threshold"] - modeled, 3),
            modeledBestPathGainMs=None if modeled is None or floor is None else round(modeled - floor, 3),
            scope=scope,
            peers=counts, unmeasuredPeers=len(unmeasured),
            dropDirections=sorted(drop_directions(upf)) if fresh else None,
            gnbDrops=bool(radio.get("rxDrops") or radio.get("txDrops"))
            if radio and gnb.get("freshness") == "fresh" else None,
            host="contended" if fresh and "host_contention" in classes
            else "not_flagged" if fresh and (upf.get("host") or {}).get("status") == "observed" else "unobserved")
    return result


def compact_context(data):
    """Bounded prompt view of a decision_context() result plus the runner's additions."""
    metadata, assurance = data["metadata"], data["assurance"]
    rtt = data.get("latestRttObservation")
    attribution = rtt_attribution(data["demands"], assurance, data.get("dataPlane"))
    value = dict(
        demands={key: dict(_demand(d, assurance["demands"].get(key, {}), metadata["metrics"].get(key)),
                           **({"rttAttribution": attribution[key]} if key in attribution else {}))
                 for key, d in data["demands"].items()},
        assurance=_pick(assurance, "status", "needsRenegotiation"),
        mode=data.get("mode"),
        agentReviews=[_review(m) for m in data["agentReviews"]],
        workloads=_workloads(data["workloads"]),
        latestRttObservation=rtt and dict(
            _pick(rtt, "demandId", "sent", "received", "late", "unseen", "lossRatio", "rttMs"),
            failed=bool(rtt.get("error"))),
        metadata=dict(
            resources=metadata["resources"], latestRtt=_pick(metadata["latestRtt"], "status", "ageSeconds"),
            topology=metadata["topology"],
            capacity=dict(_pick(metadata["capacity"], "status", "truncated"),
                          items=[_pick(n, "ready", "allocatable") for n in metadata["capacity"]["items"]])),
        dataPlane={kind: {key: _pick(v, "status", "reason", "freshness", "ageSeconds", "seconds", "interfaces",
                                     "scope", "source", "host", "upfResources", "smfView", "sessionCount",
                                     "idleObservedSeconds", "pfcpAssociated", "accepting", "registered",
                                     "n4Health", "n4Samples")
                          for key, v in segments.items()}
                   for kind, segments in data.get("dataPlane", {}).items()},
        previousDecisions=[_previous(d) for d in data.get("previousDecisions", ())],
        **{key: data[key] for key in ("memory", "guidance", "observationLimits", "nfDeployment") if key in data})
    value["observationLimits"] = value.get("observationLimits", "") + PAYLOAD_NOTES
    if "management" in data:
        management = data["management"]
        # recovery is already on each demand row.
        value["management"] = dict(
            {k: v for k, v in management.items() if k not in ("recovery", "subintents")},
            subintents=[_pick(s, "demandId", "priority", "goals", "violations") for s in management["subintents"]])
    return value


async def request_structured(client, prompt, instructions, *, name, schema, enum_only=False):
    """Retry only a refused or failed connection: nothing was sent, and the call writes nothing.

    The caller's per-model and overall timeouts bound every attempt and the backoff.
    enum_only: the schema has no free text, and the caller owns the retry.
    """
    # Local policy: spend less of the evidence lifetime on reasoning, without changing other users of the client.
    if type(client) is OpenAIClient:
        if client.reasoning_effort == "medium":
            client = copy(client)
            client.reasoning_effort = "low"
        if not enum_only:
            instructions += (" Limit each reason to two brief sentences in Traditional Chinese, up to 120 characters."
                             " Cite the decisive measurement or missing evidence and group similar demands.")
    retries = 0 if enum_only else getattr(client, "max_retries", 0)
    for attempt in range(retries + 1):
        try:
            return await client.structured(prompt, instructions, name=name, schema=schema)
        except httpx.ConnectError:
            if attempt >= retries:
                raise
            await asyncio.sleep(getattr(client, "retry_backoff_seconds", 1) * (attempt + 1))


def model_failure_source(error, expired):
    if expired:
        return "decision_deadline"
    if isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout)):
        return "model_connect"
    if isinstance(error, (TimeoutError, httpx.TimeoutException)) or "timed out" in str(error).lower():
        return "model_request"
    return "model_transport" if isinstance(error, httpx.TransportError) else None
