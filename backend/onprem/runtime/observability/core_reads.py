"""Read tools over Prometheus for the decision loop: the 5G core user plane, site load and host pressure.

Sources (infrastructure/onprem/observability/prometheus.yaml):
- SMF PFCP usage reports (URR) per PDU session, measured at the UPF before and after QoS enforcement
  (backend/onprem/images/smf-image/managed/context/usage_metrics.go).
- kubelet cAdvisor container CPU and memory, summed per virtual site through the Pod's cityverse.io/site label.
- node-exporter host CPU, pressure stall information and available memory.

Every reader returns plain dicts for the model input and never raises. When Prometheus cannot be reached the result is
dict(available=False, error=...) and a decision still runs on the receiver samples alone. The queries are fixed here;
the model never writes PromQL.
"""
import asyncio
import json
import logging
import os
import time

import httpx

from backend.onprem.runtime.observability.link_verdict import cell_verdict

LOG = logging.getLogger("uvicorn.error.core_reads")

PROMETHEUS_URL_ENV = "CITYVERSE_PROMETHEUS_URL"
PROMETHEUS_SERVICE = "/api/v1/namespaces/cityverse-observability/services/prometheus"
NETWORK_NAMESPACE = "free5gc-onprem"
RATE_WINDOW = "30s"  # six 5 s periodic usage reports
QUERY_TIMEOUT_SECONDS = 3
DISCOVERY_TIMEOUT_SECONDS = 5
SITE_LABELS = ("cityverse.io/site", "cityverse.io/compute-site-id")
TC_SERIES_LABELS = "role, id, interface, direction, classid, parent, peer"
RATE_WINDOW_SECONDS = 30
DROP_SAT = 0.9  # a strict row (LINK_SERIES) is congested only when sent / its own ceil reaches this
READ_ERRORS = (httpx.HTTPError, OSError, TimeoutError, asyncio.TimeoutError, ValueError, RuntimeError)  # a read that failed
UNEXPECTED_ERRORS = {}  # {where: count} of errors that are programming errors, not failed reads (logged as warnings)


def unexpected_error(error, where):
    """A read helper failed with something that is not a failed read (a TypeError, a KeyError: a bug). Under pytest it is raised so
    the test fails; in service it is counted in UNEXPECTED_ERRORS and logged as a warning, and the reader falls back to the model."""
    if "PYTEST_CURRENT_TEST" in os.environ:
        raise error
    UNEXPECTED_ERRORS[where] = UNEXPECTED_ERRORS.get(where, 0) + 1
    LOG.warning("%s_unexpected_error count=%s %s", where, UNEXPECTED_ERRORS[where], repr(error)[:200])

# Which tc classes stand for one direction of a link (docs/cell-measured-load-design-2026-12-06.md 4.3, 4.5).
# Adding a row is all it takes to cover another link; the exporter and the scrape stay as they are.
#   own=True : the class lives on the subject's own Pod (role, id=subject). own=False: on any Pod of `role`, and the
#              class must serve the subject as its peer (the gNB downlink is shaped on the UPF, one class per gNB).
#   parent   : classid of the parent HTB class. sent and ceil come from it; dropped, backlog and overlimits from the
#              classes below it, because the kernel counts a tail drop (in the netem under a leaf) only in the leaf.
#              None = the matching classes are leaves and every counter comes from them.
#   strict   : the row stands for one capacity of a path with two limits (a gNB's downlink class has the cell ceil under the UPF's
#              parent class): its drops count as congestion only when this row's own sent / ceil is near full (DROP_SAT).
# A UPF n3 sum without a peer filter would count parent and children twice: never write such a row.
LINK_SERIES = (
    dict(subject="gnb", direction="uplink", role="gnb", interface="n3", own=True, parent="cafe:2"),
    dict(subject="gnb", direction="downlink", role="upf", interface="n3", own=False, parent=None, strict=True),
    # A UPF's capacity (docs/upf-capacity-design-2026-12-06.md 5): the parent class cafe:2 of n6 (uplink) and of n3 (downlink).
    dict(subject="upf", direction="uplink", role="upf", interface="n6", own=True, parent="cafe:2", strict=True),
    dict(subject="upf", direction="downlink", role="upf", interface="n3", own=True, parent="cafe:2", strict=True),
)

CORE_NOTE = (
    "coreObservations come from the 5G core and the host, not from the UE receivers. demands[].upfUsage is the UPF's own "
    f"count of the demand's PDU session from PFCP usage reports over the last {RATE_WINDOW}: offered* is measured before "
    "QoS enforcement, delivered* after it, policedPercent is the share the session QER dropped (0 when no QER limits the "
    "session); it includes the GTP-U tunnel's IP/UDP headers, so it reads a few percent above the receiver rate. "
    "coreObservations.upfs sums the sessions per UPF (N4 address upfNode). coreObservations.sites is the CPU (cores) "
    "and memory of the Pods of each virtual site; all sites share one host, so host.cpuBusyPercent and "
    "host.cpuPressurePercent (time some task waited for CPU) say whether a latency spike can come from the host rather "
    "than the network. available=false means these readings are missing, not zero."
)


def _round(value, digits=2):
    return None if value is None else round(value, digits)


class PrometheusReads:
    """Fixed instant queries against one Prometheus server."""

    def __init__(self, base_url, *, timeout=QUERY_TIMEOUT_SECONDS, transport=None):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.transport = transport

    async def query(self, client, expr):
        """[(labels, value)] of one instant query. Raises on transport or Prometheus errors."""
        response = await client.get(self.base_url + "/api/v1/query", params=dict(query=expr))
        response.raise_for_status()
        body = response.json()
        if body.get("status") != "success":
            raise RuntimeError(body.get("error") or "Prometheus query failed")
        return [(row["metric"], float(row["value"][1])) for row in body["data"]["result"]]

    async def session_usage(self, client):
        """{(supi, pduSessionId): dict(upfNode, offered*/delivered* Mbps, policedPercent, lastReportAgeSeconds)}."""
        rates = await self.query(client, (
            "sum by (supi, pdu_session_id, upf_node, measurement, direction) "
            f"(rate(free5gc_smf_pdu_session_volume_bytes_total[{RATE_WINDOW}])) * 8 / 1e6"))
        ages = await self.query(client, (
            "time() - max by (supi, pdu_session_id) (free5gc_smf_pdu_session_last_usage_report_timestamp_seconds)"))
        # After a steer the window holds the old and the new upf_node of one session: the node that carries the rate is the
        # session's (the old one reads 0); equal rates keep the later series.
        by_node = {}
        for labels, mbps in rates:
            key = (labels.get("supi", ""), labels.get("pdu_session_id", ""))
            row = by_node.setdefault((key, labels.get("upf_node")), dict(upfNode=labels.get("upf_node")))
            point = "offered" if labels.get("measurement") == "before_qos" else "delivered"
            row[point + ("Uplink" if labels.get("direction") == "uplink" else "Downlink") + "Mbps"] = mbps
        sessions = {}
        for (key, _), row in by_node.items():
            total = sum(v for k, v in row.items() if k != "upfNode")
            kept = sessions.get(key)
            if kept is None or total >= sum(v for k, v in kept.items() if k != "upfNode"):
                sessions[key] = row
        for labels, age in ages:
            key = (labels.get("supi", ""), labels.get("pdu_session_id", ""))
            if key in sessions:
                sessions[key]["lastReportAgeSeconds"] = round(age, 1)
        for row in sessions.values():
            offered = (row.get("offeredUplinkMbps") or 0) + (row.get("offeredDownlinkMbps") or 0)
            delivered = (row.get("deliveredUplinkMbps") or 0) + (row.get("deliveredDownlinkMbps") or 0)
            row["policedPercent"] = round(max(0.0, offered - delivered) / offered * 100, 1) if offered > 0 else 0.0
            for name in ("offeredUplinkMbps", "offeredDownlinkMbps", "deliveredUplinkMbps", "deliveredDownlinkMbps"):
                row[name] = _round(row.get(name, 0.0))
        return sessions

    async def pod_usage(self, client):
        """{pod: dict(cpuCores, memoryMiB)} of the city's Pods."""
        selector = f'namespace="{NETWORK_NAMESPACE}", container!="", container!="POD"'
        cpu = await self.query(client, f"sum by (pod) (rate(container_cpu_usage_seconds_total{{{selector}}}[{RATE_WINDOW}]))")
        memory = await self.query(client, f"sum by (pod) (container_memory_working_set_bytes{{{selector}}})")
        pods = {}
        for labels, value in cpu:
            pods.setdefault(labels.get("pod"), {})["cpuCores"] = value
        for labels, value in memory:
            pods.setdefault(labels.get("pod"), {})["memoryMiB"] = value / 2**20
        return pods

    async def host(self, client):
        """dict(cpuBusyPercent, cpuPressurePercent, memoryAvailableMiB) of the single host."""
        queries = dict(
            cpuBusyPercent=f'(1 - avg(rate(node_cpu_seconds_total{{mode="idle"}}[{RATE_WINDOW}]))) * 100',
            cpuPressurePercent=f"max(rate(node_pressure_cpu_waiting_seconds_total[{RATE_WINDOW}])) * 100",
            memoryAvailableMiB="max(node_memory_MemAvailable_bytes) / 1048576",
        )
        values = await asyncio.gather(*(self.query(client, q) for q in queries.values()))
        return {name: _round(rows[0][1], 1) if rows else None for name, rows in zip(queries, values)}

    async def tc_links(self, client):
        """({(role, id, interface, direction, classid, parent, peer): dict(sentMbps, sentPkts, drops, backlogBytes,
        backlogPkts, minBacklogBytes10s, overlimitsPerS, ceilMbps)}, {(role, id, interface): ageSeconds}) of the
        cityverse_tc_* series (backend/onprem/operations/collectors/tc_stats.py)."""
        by, w = TC_SERIES_LABELS, RATE_WINDOW
        fields = dict(
            sentMbps=f"sum by ({by}) (rate(cityverse_tc_sent_bytes_total[{w}])) * 8 / 1e6",
            sentPkts=f"sum by ({by}) (increase(cityverse_tc_sent_packets_total[{w}]))",
            drops=f"sum by ({by}) (increase(cityverse_tc_dropped_packets_total[{w}]))",
            backlogBytes=f"sum by ({by}) (cityverse_tc_backlog_bytes)",
            backlogPkts=f"sum by ({by}) (cityverse_tc_backlog_packets)",
            minBacklogBytes10s=f"min_over_time((sum by ({by}) (cityverse_tc_backlog_bytes))[10s:5s])",
            overlimitsPerS=f"sum by ({by}) (rate(cityverse_tc_overlimits_total[{w}]))",
            ceilMbps=f"max by ({by}) (cityverse_tc_class_ceil_bps) / 1e6",
        )
        ages_query = "time() - max by (role, id, interface) (cityverse_tc_last_read_timestamp_seconds)"
        results = await asyncio.gather(*(self.query(client, q) for q in fields.values()), self.query(client, ages_query))
        rows = {}
        for name, result in zip(fields, results[:-1]):
            for labels, value in result:
                key = tuple(labels.get(k, "") for k in ("role", "id", "interface", "direction", "classid", "parent", "peer"))
                rows.setdefault(key, {})[name] = value
        ages = {(l.get("role", ""), l.get("id", ""), l.get("interface", "")): v for l, v in results[-1]}
        return rows, ages

    async def read_all(self):
        """(sessions, pods, host); each is an Exception when its queries failed."""
        async with httpx.AsyncClient(timeout=self.timeout, transport=self.transport) as client:
            return await asyncio.gather(self.session_usage(client), self.pod_usage(client), self.host(client),
                                        return_exceptions=True)


async def prometheus_url(context):
    """Base URL of the city's Prometheus: CITYVERSE_PROMETHEUS_URL, else the ClusterIP of the Service (looked up once
    through the shared kubectl client and cached on the context). None when neither is available."""
    configured = os.environ.get(PROMETHEUS_URL_ENV)
    if configured:
        return configured
    cached = getattr(context, "_prometheus_url", None)
    if cached:
        return cached
    client = getattr(getattr(context, "kube_cache", None), "client", None)
    if client is None:
        return None
    try:
        service = json.loads(await client.run("get", "--raw", PROMETHEUS_SERVICE, timeout=DISCOVERY_TIMEOUT_SECONDS))
        ip = service["spec"]["clusterIP"]
        port = next(p["port"] for p in service["spec"]["ports"] if p.get("name") == "web")
    except Exception as error:
        LOG.info("prometheus_discovery_failed %s", str(error)[:200] or type(error).__name__)
        return None
    url = f"http://{ip}:{port}"
    try:
        context._prometheus_url = url
    except AttributeError:
        pass
    return url


def _supi_of(context):
    bindings = getattr(getattr(context, "city_bootstrap", None), "bindings", None) or {}
    result = {}
    for ue, value in bindings.items():
        binding = value[1] if isinstance(value, tuple) else value
        supi = getattr(binding, "supi", None)
        if supi:
            result[ue] = supi
    return result


def _upf_names(context):
    """{N4 address: UPF id} of the shared UPF and the declared UPF slots, so a usage report's upf_node names the slot."""
    try:
        compiled = context.bootstrap_commission.compiled
        names = {slot["n4Ip"]: slot["id"] for slot in compiled["city"].get("upfSlots") or ()}
        shared = compiled["bootstrap"]["upf"]
        if shared.get("n4Address") and shared.get("name"):
            names[shared["n4Address"]] = shared["name"]
        return names
    except Exception:
        return {}


def _site_of(context):
    cache = getattr(context, "kube_cache", None)
    if cache is None:
        return {}
    result = {}
    for pod in cache.list("Pod"):
        labels = pod["metadata"].get("labels", {})
        site = next((labels[k] for k in SITE_LABELS if labels.get(k)), None)
        result[pod["metadata"]["name"]] = site or "other"
    return result


def _site_view(pods, site_of):
    sites = {}
    for pod, usage in pods.items():
        site = site_of.get(pod, "other")
        row = sites.setdefault(site, dict(cpuCores=0.0, memoryMiB=0.0, pods=0))
        row["cpuCores"] += usage.get("cpuCores") or 0.0
        row["memoryMiB"] += usage.get("memoryMiB") or 0.0
        row["pods"] += 1
    return {site: dict(cpuCores=round(r["cpuCores"], 3), memoryMiB=round(r["memoryMiB"]), pods=r["pods"])
            for site, r in sorted(sites.items())}


async def core_observations(context, demands, *, reads=None):
    """(coreObservations, {demandId: upfUsage}) for the decision input. Never raises."""
    started = time.monotonic()
    if reads is None:
        url = await prometheus_url(context)
        if not url:
            return dict(available=False, error="Prometheus not found (cityverse-observability/prometheus)"), {}
        reads = PrometheusReads(url)
    try:
        sessions, pods, host = await reads.read_all()
    except Exception as error:  # httpx client setup itself
        sessions = pods = host = error
    errors = {name: str(value)[:200] or type(value).__name__
              for name, value in (("sessions", sessions), ("sites", pods), ("host", host)) if isinstance(value, Exception)}
    if len(errors) == 3:
        return dict(available=False, error="; ".join(f"{k}: {v}" for k, v in errors.items())), {}
    sessions = {} if isinstance(sessions, Exception) else sessions
    pods = {} if isinstance(pods, Exception) else pods

    supi_of = _supi_of(context)
    usage, upfs = {}, {}
    for demand_id, demand in demands.items():
        supi = supi_of.get(demand.get("ueId"))
        if not supi:
            continue
        session = demand.get("pduSessionId")
        match = sessions.get((supi, str(session))) if session is not None else None
        if match is None:  # session id unknown: the UE's only active session
            own = [row for (s, _), row in sessions.items() if s == supi]
            match = own[0] if len(own) == 1 else None
        if match is not None:
            usage[demand_id] = dict(match)
    for (supi, _), row in sessions.items():
        upf = upfs.setdefault(row.get("upfNode"), dict(upfNode=row.get("upfNode"), sessions=0, uplinkMbps=0.0,
                                                        downlinkMbps=0.0, upfIds=set()))
        upf["sessions"] += 1
        upf["uplinkMbps"] += row.get("deliveredUplinkMbps") or 0.0
        upf["downlinkMbps"] += row.get("deliveredDownlinkMbps") or 0.0
    for demand_id, row in usage.items():
        upf_id = demands[demand_id].get("upfId")
        if upf_id and row.get("upfNode") in upfs:
            upfs[row["upfNode"]]["upfIds"].add(upf_id)
    names = _upf_names(context)
    upf_view = [dict(u, uplinkMbps=round(u["uplinkMbps"], 2), downlinkMbps=round(u["downlinkMbps"], 2),
                     upfIds=sorted(u["upfIds"]), **({"upfId": names[node]} if node in names else {}))
                for node, u in sorted(upfs.items(), key=lambda item: str(item[0]))]
    result = dict(available=True, source="prometheus", rateWindow=RATE_WINDOW, upfs=upf_view,
                  sites=_site_view(pods, _site_of(context)), host=None if isinstance(host, Exception) else host,
                  readSeconds=round(time.monotonic() - started, 2))
    if errors:
        result["partialErrors"] = errors
    return result, usage


def _direction_row(series, rows, ages, subject_id, peers, delays):
    """One direction of one link from the tc rows, or a row of Nones (verdict unknown) when no series matches."""
    role, interface, parent = series["role"], series["interface"], series["parent"]
    sent, below = [], []
    drop_sat = DROP_SAT if series.get("strict") else None
    for (r_role, r_id, r_if, _direction, classid, r_parent, r_peer), row in rows.items():
        if r_role != role or r_if != interface or (series["own"] and r_id != subject_id):
            continue
        r_peer = r_peer or peers.get((r_role, r_id, r_if, classid), "")
        if not series["own"] and r_peer != subject_id:
            continue
        entry = (classid, r_id, row)
        if parent is None:
            sent.append(entry)
            below.append(entry)
        elif classid == parent:
            sent.append(entry)
        elif r_parent == parent:
            below.append(entry)
    if not sent:
        return dict(sentMbps=None, rateMbps=None, capacityMbps=None, utilization=None, drops=None, sentPkts=None,
                    dropPct=None, backlogBytes=None, backlogPkts=None, minBacklogBytes10s=None, overlimitsPerS=None,
                    netemDelayMs=None, ageS=None, windowS=RATE_WINDOW_SECONDS, classes=[], dropSat=drop_sat)

    def total(entries, name):
        values = [row.get(name) for _, _, row in entries if row.get(name) is not None]
        return sum(values) if values else None
    sent_mbps = total(sent, "sentMbps")
    sent_pkts = total(sent, "sentPkts")
    drops = total(below, "drops")
    ceils = [row["ceilMbps"] for _, _, row in sent if row.get("ceilMbps")]
    capacity = max(ceils) if ceils and max(ceils) < 1e4 else None  # a 10 Gbit class has no capacity limit to measure
    delay_values = [delays[(role, r_id, interface, classid)] for classid, r_id, _ in below
                    if (role, r_id, interface, classid) in delays]
    seen = [ages.get((role, r_id, interface)) for _, r_id, _ in sent]   # a pod without an age (exporter gone) makes the row stale
    # sentPkts counts the packets the class sent, drops the ones lost below it: loss share of everything offered.
    offered = (sent_pkts or 0) + (drops or 0)
    out = dict(
        sentMbps=_round(sent_mbps, 3), rateMbps=_round(sent_mbps, 3), capacityMbps=capacity,
        utilization=_round(sent_mbps / capacity, 3) if capacity and sent_mbps is not None else None,
        drops=None if drops is None else round(drops), sentPkts=None if sent_pkts is None else round(sent_pkts),
        dropPct=_round(100 * drops / offered, 3) if drops is not None and offered > 0 else 0.0,
        backlogBytes=total(below, "backlogBytes"), backlogPkts=total(below, "backlogPkts"),
        minBacklogBytes10s=total(below, "minBacklogBytes10s"), overlimitsPerS=_round(total(below, "overlimitsPerS"), 3),
        netemDelayMs=max(delay_values) if delay_values else None,
        ageS=None if not seen or None in seen else _round(max(seen), 1), dropSat=drop_sat, windowS=RATE_WINDOW_SECONDS,
        classes=sorted({classid for classid, _, _ in sent + below}))
    return out


async def link_loads(reads, subjects, *, peers=None, delays=None):
    """{(role, id): LinkLoad} measured by tc for the given subjects [("gnb", "gnb-2"), ...]. Never raises; {} on failure.

    peers  {(role, id, interface, classid): peer id}: which peer a class serves while the exporter does not label it
           (derived from latency_rules.desired_state by the caller). A `peer` label from the exporter wins.
    delays {(role, id, interface, classid): netem delay ms}: needed by the standing-queue rule of link_verdict.
    LinkLoad: the worse direction's rateMbps, capacityMbps, utilization, dropPct, backlogPkts, windowS; `directions`
    (uplink/downlink rows, same fields plus the inputs of link_verdict.classify); `bottleneck` (congested | marginal |
    not_congested | unknown, fail-open readers treat unknown as no evidence); `classes` for evidence."""
    try:
        async with httpx.AsyncClient(timeout=reads.timeout, transport=reads.transport) as client:
            rows, ages = await reads.tc_links(client)
    except READ_ERRORS as error:
        LOG.info("tc_links_failed %s", str(error)[:200] or type(error).__name__)
        return {}
    except Exception as error:
        unexpected_error(error, "tc_links")
        return {}
    peers, delays = peers or {}, delays or {}
    result = {}
    for kind, subject_id in subjects:
        directions = {s["direction"]: _direction_row(s, rows, ages, subject_id, peers, delays)
                      for s in LINK_SERIES if s["subject"] == kind}
        if not directions:
            continue
        worst = max(directions.values(), key=lambda d: (d["utilization"] is not None, d["utilization"] or 0.0))
        result[(kind, subject_id)] = dict(
            **{k: worst[k] for k in ("rateMbps", "capacityMbps", "utilization", "dropPct", "backlogPkts", "windowS")},
            directions=directions, bottleneck=cell_verdict(directions),
            classes=sorted({c for d in directions.values() for c in d["classes"]}))
    return result
