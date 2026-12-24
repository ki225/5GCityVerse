"""Site admission budget: what each virtual site has requested (Pod requests) against city.sites[s].admissionBudget.

One pure judgement, used by the candidates, validate() and the executors. The usage is the sum of the requests of the Pods
that carry the site's label (deterministic, what render-time validation and the scheduler also count), never the measured
CPU: Prometheus is lag and noise, and a measured value is far below the budget anyway. Whatever cannot be known (the Pod list,
a container without a request, an application template) makes the site "unknown" and the judgement refuses; it never counts
as 0.
"""
from backend.onprem.domain.capacity.pod_requests import pod_spec_requests, resource_quantity

SITE_LABELS = ("cityverse.io/site", "cityverse.io/compute-site-id")
SLOT_LABEL = "app.kubernetes.io/name"
TERMINAL_PHASES = ("Succeeded", "Failed")
MIB = 1024 * 1024


def spec_requests(spec):
    """(cpu millicores, memory bytes) of a Pod spec; ValueError when a container that runs beside the Pod has no cpu or memory
    request (the scheduler would count it as 0, which here is an unknown, not a size)."""
    running = list(spec.get("containers") or []) + [c for c in spec.get("initContainers") or [] if c.get("restartPolicy") == "Always"]
    for container in running:
        requests = (container.get("resources") or {}).get("requests") or {}
        missing = [k for k in ("cpu", "memory") if requests.get(k) in (None, "")]
        if missing:
            raise ValueError(f"container {container.get('name')} has no {'/'.join(missing)} request")
    result = pod_spec_requests(spec)
    return result.cpu_millicores, result.memory_bytes


def site_of(pod):
    labels = (pod.get("metadata") or {}).get("labels") or {}
    return next((labels[k] for k in SITE_LABELS if labels.get(k)), None)


def application_requests(applications, row):
    """(cpu millicores, memory bytes) of the application Pod of this demand row, None when the template cannot be read."""
    try:
        slot = applications["slots"][row["slotId"]]
        return spec_requests(applications["templates"][slot["template_id"]]["pod"]["spec"])
    except (KeyError, TypeError, ValueError):
        return None


def _slot_needs(compiled, pods):
    """{slotId: (cpu, memory)} one deployed slot Pod asks for. The compiled declaration is the main container only; the slot
    template shares the shared UPF's pod shape (an evidence sidecar beside the UPF), so the shared UPF's own Pod is the
    better size when it is in the cache."""
    city = (compiled or {}).get("city") or {}
    shared = (((compiled or {}).get("bootstrap") or {}).get("upf") or {}).get("name")
    floor = (0, 0)
    for pod in pods or ():
        if (pod.get("metadata") or {}).get("labels", {}).get(SLOT_LABEL) == shared and (pod.get("status") or {}).get("phase") not in TERMINAL_PHASES:
            try:
                floor = spec_requests(pod["spec"])
            except (KeyError, ValueError):
                pass
            break
    needs = {}
    for slot in city.get("upfSlots") or ():
        try:
            requests = (slot.get("resources") or {}).get("requests") or {}
            declared = (resource_quantity(requests["cpu"], cpu=True), resource_quantity(requests["memory"]))
            needs[slot["id"]] = (max(declared[0], floor[0]), max(declared[1], floor[1]))
        except (KeyError, ValueError):
            needs[slot["id"]] = None
    return needs


def budget_view(compiled, pods, slot_view, rows, applications=None):
    """The per-site budget state at one moment.

    pods = the Pod list of the kube cache (None when there is none); slot_view = the slot registry view {slotId: dict(site, state)};
    rows = the demand rows (their applicationSite counts the applications of a site); applications = the commissioned
    application catalog ({slots, templates}) for the size of one application Pod.
    Returns dict(sites={site: dict(budgetMillicores, budgetMemoryBytes, maxApplications, applications, requestedMillicores,
    requestedMemoryBytes, unknown)}, appNeed={demandId: (cpu, memory) | None}, slotNeed={slotId: (cpu, memory) | None}).
    requested* is None, and unknown names the reason, when the site's requests cannot be known."""
    sites = ((compiled or {}).get("city") or {}).get("sites") or {}
    used = {s: [0, 0] for s in sites}
    unknown = {}
    needs = _slot_needs(compiled, pods)
    if pods is None:
        unknown = {s: "the Pod list is not available" for s in sites}
    else:
        live = set()
        for pod in pods:
            site = site_of(pod)
            if site not in sites or (pod.get("status") or {}).get("phase") in TERMINAL_PHASES:
                continue
            live.add(((pod.get("metadata") or {}).get("labels") or {}).get(SLOT_LABEL))
            try:
                cpu, memory = spec_requests(pod.get("spec") or {})
            except ValueError as error:
                unknown.setdefault(site, f"Pod {(pod.get('metadata') or {}).get('name')}: {error}")
                continue
            used[site][0] += cpu
            used[site][1] += memory
        # A slot that is not absent holds its place from the moment it is deploying, before its Pod exists.
        for slot_id, slot in (slot_view or {}).items():
            site = slot.get("site")
            if site not in sites or slot.get("state") in (None, "absent") or slot_id in live:
                continue
            need = needs.get(slot_id)
            if need is None:
                unknown.setdefault(site, f"the requests of slot {slot_id} are not declared")
            else:
                used[site][0] += need[0]
                used[site][1] += need[1]
    placed = {}
    for row in (rows.values() if isinstance(rows, dict) else rows or ()):
        if row.get("applicationSite"):
            placed[row["applicationSite"]] = placed.get(row["applicationSite"], 0) + 1
    result = {}
    for site, value in sites.items():
        budget = value.get("admissionBudget") or {}
        known = site not in unknown
        result[site] = dict(budgetMillicores=budget.get("cpuMillicores"),
                            budgetMemoryBytes=int(budget["memoryBytes"]) if budget.get("memoryBytes") is not None else None,
                            maxApplications=budget.get("maxApplicationInstances") or 0, applications=placed.get(site, 0),
                            requestedMillicores=used[site][0] if known else None,
                            requestedMemoryBytes=used[site][1] if known else None, unknown=unknown.get(site))
    app_need = {}
    for row in (rows.values() if isinstance(rows, dict) else rows or ()):
        app_need[row.get("demandId")] = application_requests(applications, row) if applications else None
    return dict(sites=result, appNeed=app_need, slotNeed=needs)


def _mib(value):
    return f"{value / MIB:g} MiB"


def room(view, site, cpu=0, memory=0, apps=0):
    """None when the site can take this much more, else the reason it cannot (apps, then CPU, then memory; an unknown request or
    usage refuses). cpu / memory None = the size of what is added is unknown."""
    row = ((view or {}).get("sites") or {}).get(site)
    if row is None:
        return f"site {site} has no admission budget"
    if apps and row["maxApplications"] - row["applications"] < apps:
        return f"site {site} has {max(row['maxApplications'] - row['applications'], 0)} free application places, {apps} needed"
    if cpu is None or memory is None:
        return f"site {site}: the requests of what is added are unknown"
    if not (cpu or memory):
        return None
    if row["unknown"]:
        return f"site {site} requests unknown: {row['unknown']}"
    if cpu and row["budgetMillicores"] is not None and row["requestedMillicores"] + cpu > row["budgetMillicores"]:
        return (f"site {site} CPU budget: {row['requestedMillicores']}m in use + {cpu}m requested > {row['budgetMillicores']}m")
    if memory and row["budgetMemoryBytes"] is not None and row["requestedMemoryBytes"] + memory > row["budgetMemoryBytes"]:
        return (f"site {site} memory budget: {_mib(row['requestedMemoryBytes'])} in use + {_mib(memory)} requested "
                f"> {_mib(row['budgetMemoryBytes'])}")
    return None


def with_claims(view, site, claims):
    """The view with (apps, cpu, memory) claims of other running actions added to the site's usage.

    ponytail: a claim stays until its action ends, so a Pod that already runs counts twice for that long; the other action is
    then refused once too often, never once too few."""
    row = view["sites"].get(site)
    if not claims or row is None:
        return view
    apps, cpu, memory = (sum(claim[i] or 0 for claim in claims) for i in range(3))
    held = dict(row, applications=row["applications"] + apps)
    if not row["unknown"]:
        held.update(requestedMillicores=row["requestedMillicores"] + cpu, requestedMemoryBytes=row["requestedMemoryBytes"] + memory)
    return dict(view, sites={**view["sites"], site: held})


def moving_need(view, rows, site):
    """(count, cpu, memory) of the applications among these demand rows that would move to `site`; cpu / memory None when one
    of their sizes is unknown."""
    count, cpu, memory = 0, 0, 0
    for row in rows:
        if not row.get("applicationSite") or row["applicationSite"] == site:
            continue
        count += 1
        need = ((view or {}).get("appNeed") or {}).get(row.get("demandId"))
        if need is None or cpu is None:
            cpu = memory = None
        else:
            cpu += need[0]
            memory += need[1]
    return count, cpu, memory


def move_room(view, site, rows):
    """The reason these demand rows' applications cannot move to `site`, None when they can."""
    count, cpu, memory = moving_need(view, rows, site)
    return room(view, site, cpu, memory, count) if count else None


def context_view(context, slot_view, rows):
    """budget_view of the running city: the compiled city, the kube cache's Pods (None when there is no cache or it cannot be
    listed), the commissioned application catalog (None when it cannot be read)."""
    try:
        pods = list(context.kube_cache.list("Pod"))
    except Exception:
        pods = None
    try:
        applications = context.city_observation_configuration.scenario_resources()["applications"]
    except Exception:
        applications = None
    return budget_view(context.bootstrap_commission.compiled, pods, slot_view, rows, applications)
