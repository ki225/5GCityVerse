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
from math import isfinite
import os
import time

import httpx

from backend.onprem.core import agent_gateway
from backend.onprem.runtime.observability.control_plane_verdict import explain_nf, worst as worst_verdict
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
# Control plane (docs/control-plane-load-design-2026-12-06.md 4, 6; verdict rules and their B0 evidence in control_plane_verdict.py).
# The cAdvisor series are sparse (the job is scraped every 10 s but a container shows a sample about every 15-20 s: a 30 s rate over
# udr came back empty while it was idle), so CPU and throttle use a 60 s window; the NF's own SBI metrics (5 s scrape) use RATE_WINDOW.
CPU_WINDOW = "60s"
CPU_WINDOW_SECONDS = 60
# Core NFs, listed by the name that is the same in all three places that matter: the container name in cAdvisor
# (container="<nf>", which also keeps sidecars such as amf-evidence and the pause container out), the nf_type label of the NF's SBI
# metrics, and the key of the NF in commission. The `app` label of the NF metrics is NOT consistent (free5gc-amf, free5gc-udr,
# smf, nssf; read from up{job="free5gc-nf"} on the cluster), so SBI rows are joined by nf_type and never by app. smf and nssf
# export no free5gc_sbi_* series at all (checked on the cluster), so their sbi fields stay None.
CONTROL_PLANE_NFS = ("amf", "smf", "nrf", "udm", "udr", "ausf", "pcf", "nssf")
# container_spec_cpu_quota is the limit as the kernel enforces it: it is what throttling is measured against and it exists for every
# container the cityverse scrape keeps, while the Pod spec would need the kube cache (not available to a bare PrometheusReads) and
# would miss an in-place resize that the kubelet has not applied. cAdvisor's container_spec_cpu_period is not in the scrape
# whitelist (absent on the cluster), so the period is the CFS default of 100000 us that Kubernetes uses for every container
# limit (a 50m limit is quota 5000 in the B0 data, a 2 core limit 200000): limitCores = quota / 100000.
CFS_PERIOD_US = 100000
SBI_SLOW_LE = "0.05"  # the largest finite bucket of the SBI duration histograms (0.0001 ... 0.05, +Inf): no p95 is possible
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
    "coreObservations.upfs sums the sessions per UPF (upfId; other-upf-N is one without a known id). coreObservations.sites is the CPU (cores) "
    "and memory of the Pods of each virtual site; all sites share one host, so host.cpuBusyPercent and "
    "host.cpuPressurePercent (time some task waited for CPU) say whether a latency spike can come from the host rather "
    "than the network. available=false means these readings are missing, not zero. coreObservations.controlPlane is one row "
    "per core NF (amf, smf, nrf, udm, udr, ausf, pcf, nssf): cpuUtil (cpu / limit), throttleRatio (share of CPU periods the "
    "container was throttled, the sign of a CPU-starved NF), SBI error and slow (over 50 ms) ratios and a verdict (ok, busy, "
    "saturated, unknown = not read, never ok). For registration risk, a busy or saturated AMF or registration-path NF makes "
    "actions that re-register a UE (reattach_ue, steer_session, reestablish_sessions) slower or less reliable. "
    "scale_nf adds one replica only for a saturated eligible NF."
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
        with agent_gateway.attempt("http", "prometheus.query") as attempt:
            response = await client.get(self.base_url + "/api/v1/query", params=dict(query=expr), headers=attempt.headers)
            response.raise_for_status()
            body = response.json()
            if body.get("status") != "success":
                raise RuntimeError(body.get("error") or "Prometheus query failed")
        return [(row["metric"], value) for row in body["data"]["result"]
                if isfinite(value := float(row["value"][1]))]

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
            if labels.get("measurement") not in ("before_qos", "after_qos") or labels.get("direction") not in ("uplink", "downlink"):
                continue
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
        # A missing before/after counter is not a zero rate or evidence of QER drops.
        sessions = {key: row for key, row in sessions.items()
                    if all(("offered" + side in row) == ("delivered" + side in row)
                           for side in ("UplinkMbps", "DownlinkMbps"))}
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

    async def control_plane(self, client):
        """The controlPlane dict (see build_control_plane). Raises on a failed cAdvisor query; a failed SBI or AMF query leaves
        those fields None and is listed under `partialErrors`."""
        w, c = RATE_WINDOW, CPU_WINDOW
        nfs = "|".join(CONTROL_PLANE_NFS)
        cadvisor = f'namespace="{NETWORK_NAMESPACE}", container=~"{nfs}"'
        sbi = f'path!="/", nf_type=~"{nfs}"'
        by = "sum by (container, pod)"
        queries = dict(
            cpu=f"{by} (rate(container_cpu_usage_seconds_total{{{cadvisor}}}[{c}]))",
            quota=f"max by (container, pod) (container_spec_cpu_quota{{{cadvisor}}})",
            throttled=f"{by} (increase(container_cpu_cfs_throttled_periods_total{{{cadvisor}}}[{c}]))",
            periods=f"{by} (increase(container_cpu_cfs_periods_total{{{cadvisor}}}[{c}]))",
            sbiRate=f"sum by (nf_type) (rate(free5gc_sbi_inbound_request_total{{{sbi}}}[{w}]))",
            sbiErrors=f'sum by (nf_type) (rate(free5gc_sbi_inbound_request_total{{{sbi}, status_code!~"2.*"}}[{w}]))',
            sbiFast=f'sum by (nf_type) (rate(free5gc_sbi_inbound_request_duration_seconds_bucket{{{sbi}, le="{SBI_SLOW_LE}"}}[{w}]))',
            sbiCount=f"sum by (nf_type) (rate(free5gc_sbi_inbound_request_duration_seconds_count{{{sbi}}}[{w}]))",
            registrations=f'sum(rate(free5gc_nas_msg_received_total{{name="RegistrationRequest"}}[{w}]))',
            registered='sum(free5gc_amf_business_ue_gmm_state_count{gmm_state="Registered"})',
        )
        results = dict(zip(queries, await asyncio.gather(*(self.query(client, q) for q in queries.values()),
                                                        return_exceptions=True)))
        for name in ("cpu", "quota", "throttled", "periods"):
            if isinstance(results[name], Exception):
                raise results[name]
        errors = {name: str(value)[:200] or type(value).__name__ for name, value in results.items()
                  if isinstance(value, Exception)}
        return build_control_plane({k: v for k, v in results.items() if not isinstance(v, Exception)}, errors)

    async def read_all(self):
        """(sessions, pods, host, controlPlane); each is an Exception when its queries failed."""
        async with httpx.AsyncClient(timeout=self.timeout, transport=self.transport) as client:
            return await asyncio.gather(self.session_usage(client), self.pod_usage(client), self.host(client),
                                        self.control_plane(client), return_exceptions=True)


def build_control_plane(results, errors=None):
    """controlPlane from the raw query results {name: [(labels, value)]} (names as in PrometheusReads.control_plane; a name that
    failed is absent and listed in `errors`).

    dict(available, rateWindow, cpuWindow, nfs=[row], worst, partialErrors?). available=False with no cAdvisor series for any NF.
    A row: nf, pods, cpuCores, limitCores, cpuUtil, throttleRatio, cfsPeriods (periods in the window the ratio rests on), sbiRps,
    sbiRequests (requests in the window), sbiErrorRatio (non-2xx, `GET /` probes excluded), sbiSlowRatio (share over 50 ms),
    verdict, reason; the amf row also has registrationsPerSec and registeredUes. Any reading that is missing is None, never 0."""
    def by_container(name):
        table = {}
        for labels, value in results.get(name) or ():
            if labels.get("container") in CONTROL_PLANE_NFS and labels.get("pod"):
                table.setdefault(labels["container"], {})[labels["pod"]] = value
        return table

    def by_type(name):
        return {labels["nf_type"]: value for labels, value in results.get(name) or () if labels.get("nf_type")}
    cpu, quota, throttled, periods = (by_container(n) for n in ("cpu", "quota", "throttled", "periods"))
    rate, failed, fast, count = (by_type(n) for n in ("sbiRate", "sbiErrors", "sbiFast", "sbiCount"))
    rows = []
    for nf in CONTROL_PLANE_NFS:
        pods = set(cpu.get(nf, ())) | set(quota.get(nf, ()))
        usage = None if not pods or any(p not in cpu.get(nf, ()) for p in pods) else sum(cpu[nf][p] for p in pods)
        # a limit of 0 (cAdvisor's "no quota") or a pod without a quota reading leaves the limit unknown
        limit = None if not pods or any(quota.get(nf, {}).get(p, 0) <= 0 for p in pods) else \
            sum(quota[nf][p] for p in pods) / CFS_PERIOD_US
        # During a rollout the two counters may cover different replicas.
        cycles, limited = periods.get(nf, {}), throttled.get(nf, {})
        total_periods = sum(cycles.values()) if pods and cycles.keys() == pods else None
        ratio = sum(limited.values()) / total_periods if total_periods and limited.keys() == pods else None
        requests = rate.get(nf)
        sbi_count = count.get(nf)
        row = dict(nf=nf, pods=len(pods), cpuCores=_round(usage, 4), limitCores=_round(limit, 3),
                   cpuUtil=_round(usage / limit, 3) if usage is not None and limit else None,
                   throttleRatio=_round(min(1.0, ratio), 3) if ratio is not None else None,
                   cfsPeriods=None if total_periods is None else round(total_periods),
                   sbiRps=_round(requests, 2),
                   sbiRequests=None if requests is None else round(requests * RATE_WINDOW_SECONDS),
                   sbiErrorRatio=_round(min(1.0, failed.get(nf, 0.0) / requests), 3)
                   if requests and "sbiErrors" in results else None,
                   sbiSlowRatio=_round(min(1.0, max(0.0, 1 - fast[nf] / sbi_count)), 3)
                   if sbi_count and nf in fast else None)
        row["verdict"], row["reason"] = explain_nf(row)
        if nf == "amf":
            registrations, registered = results.get("registrations"), results.get("registered")
            row["registrationsPerSec"] = _round(registrations[0][1], 2) if registrations else None
            row["registeredUes"] = round(registered[0][1]) if registered else None
        rows.append(row)
    if not any(row["pods"] for row in rows):
        return dict(available=False, error="no cAdvisor series for the core NF containers")
    result = dict(available=True, rateWindow=RATE_WINDOW, cpuWindow=CPU_WINDOW, nfs=rows,
                  worst=worst_verdict(row["verdict"] for row in rows))
    if errors:
        result["partialErrors"] = errors
    return result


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
        with agent_gateway.call("read", "prometheus.discovery"):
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


@agent_gateway.managed("read", "core.observations")
async def core_observations(context, demands, *, reads=None):
    """(coreObservations, {demandId: upfUsage}) for the decision input. Never raises."""
    started = time.monotonic()
    if reads is None:
        url = await prometheus_url(context)
        if not url:
            agent_gateway.current().settle("failed", "prometheus_not_found")
            return dict(available=False, error="Prometheus not found (cityverse-observability/prometheus)"), {}
        reads = PrometheusReads(url)
    try:
        sessions, pods, host, control_plane = await reads.read_all()
    except Exception as error:  # httpx client setup itself
        sessions = pods = host = control_plane = error
    errors = {name: str(value)[:200] or type(value).__name__
              for name, value in (("sessions", sessions), ("sites", pods), ("host", host)) if isinstance(value, Exception)}
    if len(errors) == 3:
        agent_gateway.current().settle("failed", "prometheus_unavailable")
        return dict(available=False, error="; ".join(f"{k}: {v}" for k, v in errors.items())), {}
    sessions = {} if isinstance(sessions, Exception) else sessions
    pods = {} if isinstance(pods, Exception) else pods
    if isinstance(control_plane, Exception):  # not one of the three that make the core unavailable, but a failed read
        errors["controlPlane"] = str(control_plane)[:200] or type(control_plane).__name__
        control_plane = dict(available=False, error=errors["controlPlane"])

    supi_of = _supi_of(context)
    usage, upfs = {}, {}
    for demand_id, demand in demands.items():
        supi = supi_of.get(demand.get("ueId"))
        if not supi:
            continue
        session = demand.get("pduSessionId")
        match = sessions.get((supi, str(session))) if session is not None else None
        if session is None:  # session id unknown: the UE's only active session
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
                  controlPlane=control_plane,
                  readSeconds=round(time.monotonic() - started, 2))
    if errors:
        result["partialErrors"] = errors
        agent_gateway.current().note(partialErrors=sorted(errors))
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
        values = [row.get(name) for _, _, row in entries]
        return sum(values) if values and None not in values else None
    sent_mbps = total(sent, "sentMbps")
    sent_pkts = total(sent, "sentPkts")
    drops = total(below, "drops")
    ceils = [row["ceilMbps"] for _, _, row in sent if row.get("ceilMbps")]
    capacity = max(ceils) if ceils and max(ceils) < 1e4 else None  # a 10 Gbit class has no capacity limit to measure
    delay_values = [delays[(role, r_id, interface, classid)] for classid, r_id, _ in below
                    if (role, r_id, interface, classid) in delays]
    seen = [ages.get((role, r_id, interface)) for _, r_id, _ in sent]   # a pod without an age (exporter gone) makes the row stale
    # sentPkts counts the packets the class sent, drops the ones lost below it: loss share of everything offered.
    offered = sent_pkts + drops if sent_pkts is not None and drops is not None else None
    out = dict(
        sentMbps=_round(sent_mbps, 3), rateMbps=_round(sent_mbps, 3), capacityMbps=capacity,
        utilization=_round(sent_mbps / capacity, 3) if capacity and sent_mbps is not None else None,
        drops=None if drops is None else round(drops), sentPkts=None if sent_pkts is None else round(sent_pkts),
        dropPct=_round(100 * drops / offered, 3) if offered else None,
        backlogBytes=total(below, "backlogBytes"), backlogPkts=total(below, "backlogPkts"),
        minBacklogBytes10s=total(below, "minBacklogBytes10s"), overlimitsPerS=_round(total(below, "overlimitsPerS"), 3),
        netemDelayMs=max(delay_values) if delay_values else None,
        ageS=None if not seen or None in seen else _round(max(seen), 1), dropSat=drop_sat, windowS=RATE_WINDOW_SECONDS,
        classes=sorted({classid for classid, _, _ in sent + below}))
    return out


@agent_gateway.managed("read", "core.link_loads")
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
        agent_gateway.current().settle("failed", type(error).__name__)
        LOG.info("tc_links_failed %s", str(error)[:200] or type(error).__name__)
        return {}
    except Exception as error:
        agent_gateway.current().settle("failed", type(error).__name__)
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
