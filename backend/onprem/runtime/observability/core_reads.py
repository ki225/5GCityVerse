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

LOG = logging.getLogger("uvicorn.error.core_reads")

PROMETHEUS_URL_ENV = "CITYVERSE_PROMETHEUS_URL"
PROMETHEUS_SERVICE = "/api/v1/namespaces/cityverse-observability/services/prometheus"
NETWORK_NAMESPACE = "free5gc-onprem"
RATE_WINDOW = "30s"  # six 5 s periodic usage reports
QUERY_TIMEOUT_SECONDS = 3
DISCOVERY_TIMEOUT_SECONDS = 5
SITE_LABELS = ("cityverse.io/site", "cityverse.io/compute-site-id")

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
        sessions = {}
        for labels, mbps in rates:
            key = (labels.get("supi", ""), labels.get("pdu_session_id", ""))
            row = sessions.setdefault(key, dict(upfNode=labels.get("upf_node")))
            point = "offered" if labels.get("measurement") == "before_qos" else "delivered"
            row[point + ("Uplink" if labels.get("direction") == "uplink" else "Downlink") + "Mbps"] = mbps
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
