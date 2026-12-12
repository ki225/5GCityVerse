"""Per-demand gNB and application-site options with the nominal RTT of the latency model (no I/O, never raises)."""
import logging
from dataclasses import replace
from types import SimpleNamespace

from backend.onprem.domain.city.definitions import distance_m
from backend.onprem.domain.intents.quality_targets import rate_direction
from backend.onprem.runtime.observability.link_verdict import CONGESTED, NOT_CONGESTED, UNKNOWN, classify, explain
from backend.onprem.runtime.ue import latency_model as lm
from backend.onprem.runtime.ue import latency_rules as lr
from backend.onprem.runtime.ue.latency_reconcile import build_topology

LOG = logging.getLogger("uvicorn.error.access_options")


def _directions(demand):
    value = rate_direction(demand.get('direction'))
    return ('uplink',) if value == 'UL' else ('downlink',) if value == 'DL' else ('uplink', 'downlink')


def _measured_bps(demand):
    window = demand.get('windowQos') or {}
    if window.get('stale'):
        return None
    for metric in window.get('metrics') or []:
        value = metric.get('value')
        if metric.get('key') == 'rate' and type(value) in (int, float) and 0 <= value < float('inf'):
            return value
    return None


def _ratio(bps, capacity_bps):
    # Eligibility compares these values with capacity and headroom limits.
    return None if not capacity_bps else bps / capacity_bps


def tc_summary(link_load):
    """The compact, decision-facing form of one core_reads.link_loads entry (rates, drops and a verdict per direction), or
    None when no direction was measured. The raw rows stay in the Prometheus readings, not in the decision input."""
    directions = {}
    for name, row in ((link_load or {}).get('directions') or {}).items():
        if row.get('sentMbps') is None:
            continue
        directions[name] = dict({k: row.get(k) for k in ('sentMbps', 'capacityMbps', 'utilization', 'drops', 'dropPct', 'ageS')},
                                bottleneck=classify(row))
        note = explain(row)
        if note:
            directions[name]['note'] = note
    if not directions:
        return None
    return dict({k: link_load.get(k) for k in ('rateMbps', 'capacityMbps', 'utilization', 'dropPct', 'backlogPkts', 'windowS')},
                directions=directions)


def tc_context(compiled, bindings, demands, gnb_ids=None):
    """(subjects, peers, delays) to read the tc counters of the deployed gNBs with core_reads.link_loads.

    peers {(role, id, interface, classid): peer id} and delays {(role, id, interface, classid): netem delay ms} come from
    latency_rules.desired_state, the plan the latency actuator applies, so a class id means what the actuator made it mean
    (the exporter cannot label the peer yet). UPF subjects (docs/upf-capacity-design-2026-12-06.md) are added to `subjects`
    here and need no other change. demands must be {demandId: demand}: any other type is a programming error and raises
    TypeError. ([], {}, {}) when the plan cannot be built from the city (logged)."""
    if not isinstance(demands, dict):
        raise TypeError(f'tc_context needs {{demandId: demand}}, got {type(demands).__name__}')
    try:
        model, enabled = lm.load_latency_model(compiled)
        if gnb_ids is None:
            from backend.onprem.domain.city.startup import deployed_gnb_cells
            gnb_ids = [c['id'] for c in deployed_gnb_cells(compiled)]
        subjects = [('gnb', g) for g in gnb_ids]
        slots = [s['id'] for s in ((compiled or {}).get('city') or {}).get('upfSlots') or []]
        # a UPF with a capacity has the parent class cafe:2 the exporter counts; one without has nothing to measure
        subjects += [('upf', u) for u in _upf_ids(compiled) if enabled and lm.upf_capacity_bps(model, compiled, u)]
        topo = build_topology(SimpleNamespace(compiled=compiled, bindings=bindings), {'items': []}, {}, slots)
        ues = {}
        for d in demands.values():
            ues.setdefault(d.get('ueId'), lr.UeNode(d.get('ueId'), None, None, None, d.get('actualGnbId') or d.get('expectedGnbId'),
                                                    d.get('upfId')))
        topo = lr.Topology(tuple(ues.values()), tuple(replace(g, pod=f'gnb:{g.gnb_id}') for g in topo.gnbs),
                           tuple(replace(u, pod=f'upf:{u.upf_id}') for u in topo.upfs))
        plans, _ = lr.desired_state(model, topo)
    except Exception as error:
        LOG.warning("tc_context_failed %s: %s", type(error).__name__, str(error)[:200])
        return [], {}, {}
    peers, delays = {}, {}
    for plan in plans.values():
        if plan.role not in ('gnb', 'upf'):
            continue
        ident = plan.pod.split(':', 1)[1]
        for iface in plan.interfaces:
            for rule in iface.classes:
                key = (plan.role, ident, iface.dev, f'{lr.HTB_HANDLE}{rule.minor:x}')
                peers[key] = rule.peer
                delays[key] = rule.netem.delay_us / 1000
    return subjects, peers, delays


def _carries_traffic(demand):
    # Match action_candidates.running even when a failed start left the flag set.
    return demand.get('trafficStarted') is not False and demand.get('state') != 'failed'


def gnb_loads(compiled, demands, gnb_ids=None, tc=None):
    """{gnbId: load} of every deployed gNB (or gnb_ids): the offered rate of the demands attached to it against the cell
    capacity of the latency model. Capacity is per direction, so utilization is the larger of the two directions.
    Demands whose traffic is not started are left out. measured* fields appear only where a demand has a measured rate.
    tc = core_reads.link_loads result {('gnb', id): LinkLoad}: tcMeasured (compact tc counters of the cell) and
    bottleneck (congested | marginal | not_congested | unknown) are added; utilization stays the model's offered/capacity.
    Never raises; {} when the cells cannot be read."""
    try:
        model, enabled = lm.load_latency_model(compiled)
        capacity = lm.cell_capacity_bps(model) if enabled else None
        if gnb_ids is None:
            from backend.onprem.domain.city.startup import deployed_gnb_cells
            gnb_ids = [c['id'] for c in deployed_gnb_cells(compiled)]
    except Exception:
        return {}
    loads = {g: dict(gnbId=g, capacityMbps=capacity / 1e6 if capacity else None, demandIds=[],
                     offeredUplinkBps=0, offeredDownlinkBps=0, measuredUplinkBps=None, measuredDownlinkBps=None)
             for g in gnb_ids}
    incomplete = set()
    for key, d in demands.items():
        load = loads.get(d.get('actualGnbId') or d.get('expectedGnbId'))
        if load is None or not _carries_traffic(d):
            continue
        load['demandIds'].append(key)
        measured = _measured_bps(d)
        if measured is None:
            incomplete.add(load['gnbId'])
        for direction in _directions(d):
            name = direction.capitalize()
            load['offered' + name + 'Bps'] += d.get('offeredBps') or 0
            if measured is not None:
                load['measured' + name + 'Bps'] = (load['measured' + name + 'Bps'] or 0) + measured
    for load in loads.values():
        load['offeredBps'] = max(load['offeredUplinkBps'], load['offeredDownlinkBps'])
        load['utilization'] = _ratio(load['offeredBps'], capacity)
        measured = [v for v in (load['measuredUplinkBps'], load['measuredDownlinkBps']) if v is not None]
        # Growing sample coverage must not look like a rising load to the forecaster.
        load['measuredUtilization'] = _ratio(max(measured), capacity) if measured and load['gnbId'] not in incomplete else None
        load['overCapacity'] = None if capacity is None else load['offeredBps'] > capacity
    for gnb_id, load in loads.items():
        link = (tc or {}).get(('gnb', gnb_id))
        load['tcMeasured'] = tc_summary(link)
        load['bottleneck'] = (link or {}).get('bottleneck') or UNKNOWN
    return loads


UPF_OVERLOAD = 1.0  # UPF utilization above this saturates its capacity


def _upf_ids(compiled):
    """The shared UPF followed by every declared slot."""
    shared = (((compiled or {}).get('bootstrap') or {}).get('upf') or {}).get('name')
    slots = [s['id'] for s in ((compiled or {}).get('city') or {}).get('upfSlots') or []]
    return [u for u in dict.fromkeys([shared, *slots]) if u]


def upf_overloaded(utilization, bottleneck):
    """Is a UPF over its capacity? The tc verdict decides when it has one (congested: yes, not_congested: no, whatever the
    offered rate says); marginal, unknown or no reading fall back to the offered rate against the capacity."""
    if bottleneck == CONGESTED:
        return True
    if bottleneck == NOT_CONGESTED:
        return False
    return utilization is not None and utilization > UPF_OVERLOAD


def _by_direction(demand):
    bps = demand.get('offeredBps') or 0
    return {name.capitalize(): bps for name in _directions(demand)}


def upf_loads(compiled, demands, upf_ids=None, measured=None):
    """{upfId: load} of the shared UPF and every slot (or upf_ids): the offered rate of the started demands served by it
    against its capacity (docs/upf-capacity-design-2026-12-06.md 4.1). Capacity is per direction, so utilization is the larger
    direction. A demand's serving UPF is its upfId, else the shared UPF. No capacity (off, or latency model disabled) gives
    capacityMbps / utilization None. measured = core_reads.link_loads result {('upf', id): LinkLoad}: tcMeasured and
    bottleneck (congested | marginal | not_congested | unknown) are added, and overloaded follows upf_overloaded.

    Per UE (all in the load row): ueBps {ueId: {Uplink, Downlink}} on this UPF, afterLeaving {ueId: utilization once that UE
    leaves}, ifMoved {ueId: utilization if all the UE's started demands were served here (the current one: utilization)},
    utilizationIfDrained (a slot only: the shared UPF's utilization if this slot's load went back to it).
    Never raises; {} when the city cannot be read."""
    try:
        model, enabled = lm.load_latency_model(compiled)
        shared = (((compiled or {}).get('bootstrap') or {}).get('upf') or {}).get('name')
        ids = list(upf_ids) if upf_ids is not None else _upf_ids(compiled)
        caps = {u: (lm.upf_capacity_bps(model, compiled, u) if enabled else None) for u in ids}
    except Exception:
        return {}
    loads = {u: dict(upfId=u, capacityMbps=caps[u] / 1e6 if caps[u] else None, demandIds=[], ueBps={},
                     offeredUplinkBps=0, offeredDownlinkBps=0) for u in ids}
    ue_total = {}
    for key, d in demands.items():
        if not _carries_traffic(d):
            continue
        added = _by_direction(d)
        mine = ue_total.setdefault(d.get('ueId'), {'Uplink': 0, 'Downlink': 0})
        for name, bps in added.items():
            mine[name] += bps
        load = loads.get(d.get('upfId') or shared)
        if load is None:
            continue
        load['demandIds'].append(key)
        row = load['ueBps'].setdefault(d.get('ueId'), {'Uplink': 0, 'Downlink': 0})
        for name, bps in added.items():
            row[name] += bps
            load['offered' + name + 'Bps'] += bps

    def worst(load, plus=None, minus=None):
        return max(load['offered' + k + 'Bps'] + (plus or {}).get(k, 0) - (minus or {}).get(k, 0) for k in ('Uplink', 'Downlink'))
    for u, load in loads.items():
        cap = caps[u]
        load['offeredBps'] = worst(load)
        load['offeredMbps'] = round(load['offeredBps'] / 1e6, 3)
        load['utilization'] = _ratio(load['offeredBps'], cap)
        load['overCapacity'] = None if cap is None else load['offeredBps'] > cap
        load['afterLeaving'] = {e: _ratio(worst(load, minus=b), cap) for e, b in load['ueBps'].items()}
        load['ifMoved'] = {e: load['utilization'] if e in load['ueBps'] else _ratio(worst(load, plus=total), cap)
                           for e, total in ue_total.items()}
        link = (measured or {}).get(('upf', u))
        load['tcMeasured'] = tc_summary(link)
        load['bottleneck'] = (link or {}).get('bottleneck') or UNKNOWN
        load['overloaded'] = upf_overloaded(load['utilization'], load['bottleneck'])
    head = loads.get(shared)
    for u, load in loads.items():
        back = None
        if head is not None and u != shared and caps.get(shared):
            back = _ratio(worst(head, plus={k: load['offered' + k + 'Bps'] for k in ('Uplink', 'Downlink')}), caps[shared])
        load['utilizationIfDrained'] = back
    return loads


def upf_core_view(core, loads):
    """coreObservations.upfs[] gain capacityMbps, urrUtilization (the larger URR direction over the capacity; the URR counts
    what entered the UPF, so it can exceed 1) and tcMeasured where the UPF is known by id. Edits and returns `core`."""
    for row in (core or {}).get('upfs') or []:
        load = (loads or {}).get(row.get('upfId'))
        if load is None:
            continue
        cap = load['capacityMbps']
        row.update(capacityMbps=cap, tcMeasured=load['tcMeasured'],
                   urrUtilization=None if not cap else round(max(row.get('uplinkMbps') or 0, row.get('downlinkMbps') or 0) / cap, 3))
    # A UPF the tc counters measure but no session report names (an accepting slot before its first session) still gets its row.
    if isinstance((core or {}).get('upfs'), list):
        named = {row.get('upfId') for row in core['upfs']}
        for upf_id, load in sorted((loads or {}).items()):
            if upf_id not in named and load.get('tcMeasured') is not None:
                core['upfs'].append(dict(upfNode=None, upfId=upf_id, sessions=0, uplinkMbps=0.0, downlinkMbps=0.0, upfIds=[],
                                         capacityMbps=load['capacityMbps'], urrUtilization=0.0 if load['capacityMbps'] else None,
                                         tcMeasured=load['tcMeasured']))
    return core


def _moved_utilization(loads, gnb_id, ue_demands, current, capacity_mbps):
    """Utilization of gnb_id if the UE with ue_demands (its started demands) were attached to it."""
    load = loads.get(gnb_id)
    if load is None or not capacity_mbps:
        return None
    if gnb_id == current:
        return load['utilization']
    added = {'Uplink': 0, 'Downlink': 0}
    for d in ue_demands:
        if not _carries_traffic(d):
            continue
        for direction in _directions(d):
            added[direction.capitalize()] += d.get('offeredBps') or 0
    worst = max(load['offered' + k + 'Bps'] + v for k, v in added.items())
    return _ratio(worst, capacity_mbps * 1e6)


DEPLOYED_UPF_STATES = ('registered', 'accepting', 'draining')


def access_options(compiled, bindings, demands, upf_slots=None, measured=None):
    """{demandId: dict(current, options)} for demands = {demandId: demand dict with position / serviceIds / gNB ids}.

    upf_slots = {slotId: dict(state=...)} from the slot registry. When the city declares UPF slots every demand also
    gets upfOptions: the shared UPF and every slot (deployed or not) with the model RTT through that UPF from the
    current gNB (same model; the application site and the access segment are unchanged).

    measured = core_reads.link_loads result: when given (even empty), every gNB option also carries bottleneck and tcMeasured
    (evidence beside utilization; nothing here chooses by it). Without it the options are exactly as before.

    Uses the same topology builder and latency_model functions as the latency actuator, so modelRttMs equals the
    nominal RTT the tc rules realise. modelRttMs is null when the model is disabled or inputs are missing.
    """
    try:
        model, enabled = lm.load_latency_model(compiled)
        slot_defs = list(((compiled or {}).get('city') or {}).get('upfSlots') or [])
        topo = build_topology(SimpleNamespace(compiled=compiled, bindings=bindings), {'items': []}, {},
                              [s['id'] for s in slot_defs])
        gnbs = {g.gnb_id: g for g in topo.gnbs}
        upfs = {u.upf_id: u for u in topo.upfs}
        from backend.onprem.domain.city.startup import deployed_gnb_cells
        cells = {c['id']: c for c in deployed_gnb_cells(compiled)}
    except Exception:
        return {}

    city = ((compiled or {}).get('city') or {})
    sites = {k: v for k, v in (city.get('sites') or {}).items() if isinstance(v, dict) and 'position' in v}
    central = ((compiled or {}).get('bootstrap') or {}).get('centralSiteId')

    def rtt(position, gnb_id, upf_id=None, site=None):
        gnb = gnbs.get(gnb_id)
        upf = upfs.get(upf_id or (gnb.upf_id if gnb else None))
        if not enabled or gnb is None or upf is None or position is None:
            return dict(upfId=upf.upf_id if upf else None, tier=upf.tier if upf else None,
                        accessM=None, backhaulM=None, modelRttMs=None)
        try:
            access_m = distance_m(position, gnb.position)
            backhaul_m = distance_m(gnb.position, upf.position)
            app_m = distance_m(upf.position, sites[site]['position']) if site in sites else 0.0
            return dict(upfId=upf.upf_id, tier=upf.tier, accessM=round(access_m, 1), backhaulM=round(backhaul_m, 1),
                        modelRttMs=round(lm.rtt_ms(model, access_m, backhaul_m, upf.tier, app_m), 2))
        except Exception:
            return dict(upfId=upf.upf_id, tier=upf.tier, accessM=None, backhaulM=None, modelRttMs=None)

    def _app_m(row, gnb_id, site_id):
        upf = upfs.get(row.get('upfId'))
        if upf is None or site_id not in sites:
            return None
        try:
            return round(distance_m(upf.position, sites[site_id]['position']), 1)
        except Exception:
            return None

    served = {}
    for d in demands.values():
        if d.get('upfId'):
            served.setdefault(d['upfId'], set()).add(d.get('ueId'))
    link_sites = {l['targetId']: l.get('computeSiteId') for l in (city.get('n3Links') or [])
                  if l.get('direction') == 'uplink'}
    states = upf_slots or {}
    used_at = {}
    for d in demands.values():
        if d.get('applicationSite'):
            used_at[d['applicationSite']] = used_at.get(d['applicationSite'], 0) + 1

    def upf_options_for(d, position, current, site, own):
        gnb = gnbs.get(current)
        shared = gnb.upf_id if gnb else None
        serving = d.get('upfId') or shared
        entries = [(shared, link_sites.get(shared), True, True)] if shared else []
        for slot in slot_defs:
            state = (states.get(slot['id']) or {}).get('state', 'absent')
            entries.append((slot['id'], slot['site'], state in DEPLOYED_UPF_STATES, state == 'accepting'))
        rows = []
        for upf_id, upf_site, deployed, accepting in entries:
            row = rtt(position, current, upf_id, site)
            # Moving the application to the UPF's site removes the UPF-to-application segment; the default site of the
            # shared UPF is always open, any other site needs admissionBudget.maxApplicationInstances > 0.
            maximum = ((sites.get(upf_site) or {}).get('admissionBudget') or {}).get('maxApplicationInstances') or 0
            allowed = bool(upf_site) and (upf_id == shared or maximum > 0)
            with_app = rtt(position, current, upf_id, upf_site)['modelRttMs'] if allowed else None
            load = upf_rows.get(upf_id) or {}
            ue = d.get('ueId')
            now = upf_id == serving
            ue_bps = (load.get('ueBps') or {}).get(ue)
            rows.append(dict(upfId=upf_id, site=upf_site, tier=row['tier'] or (sites.get(upf_site) or {}).get('tier'),
                             deployed=deployed, accepting=accepting, current=upf_id == serving,
                             sessions=len(served.get(upf_id, ())), modelRttMs=row['modelRttMs'],
                             modelRttMsWithApp=with_app, appSite=upf_site, appSiteAllowed=allowed,
                             appSiteFree=None if upf_id == shared else maximum - used_at.get(upf_site, 0),
                             appsToMove=sum(1 for x in own if x.get('applicationSite') and x['applicationSite'] != upf_site),
                             capacityMbps=load.get('capacityMbps'), utilization=load.get('utilization'),
                             utilizationIfMoved=(load.get('ifMoved') or {}).get(ue),
                             utilizationAfterLeaving=(load.get('afterLeaving') or {}).get(ue) if now else None,
                             ueLoadMbps=round(max(ue_bps.values()) / 1e6, 3) if now and ue_bps else None,
                             overloaded=load.get('overloaded'), bottleneck=load.get('bottleneck', UNKNOWN),
                             measured=load.get('tcMeasured')))
        return rows

    loads = gnb_loads(compiled, demands, list(cells), measured)
    upf_rows = upf_loads(compiled, demands, None, measured)
    result = {}
    ue_demands = {}
    for key, d in demands.items():
        ue_demands.setdefault(d.get('ueId'), []).append(d)
    for key, d in demands.items():
        raw = d.get('position')
        try:
            position = (raw['x'], raw['y']) if isinstance(raw, dict) else tuple(raw[:2]) if raw else None
        except Exception:
            position = None
        needed = {x.get('serviceId') for x in ue_demands.get(d.get('ueId'), [])}
        current = d.get('actualGnbId') or d.get('expectedGnbId')
        site = d.get('applicationSite') or central
        options = []
        for gnb_id, cell in cells.items():
            missing = sorted(s for s in needed if s not in (cell.get('serviceIds') or ()))
            cap_mbps = (loads.get(gnb_id) or {}).get('capacityMbps')
            options.append(dict(gnbId=gnb_id, eligible=not missing, current=gnb_id == current,
                                ineligibleReason=("cannot serve " + ", ".join(missing)) if missing else None,
                                capacityMbps=cap_mbps, utilization=(loads.get(gnb_id) or {}).get('utilization'),
                                utilizationIfMoved=_moved_utilization(loads, gnb_id, ue_demands.get(d.get('ueId'), []),
                                                                      current, cap_mbps),
                                **rtt(position, gnb_id, d.get('upfId') if gnb_id == current else None, site),
                                **({} if measured is None else dict(bottleneck=(loads.get(gnb_id) or {}).get('bottleneck', UNKNOWN),
                                                                    tcMeasured=(loads.get(gnb_id) or {}).get('tcMeasured')))))
        current_option = next((o for o in options if o['current']), None)
        site_options = []
        for site_id in sorted(sites):
            row = rtt(position, current, d.get('upfId'), site_id)
            site_options.append(dict(site=site_id, tier=sites[site_id].get('tier'), current=site_id == site,
                                     appM=_app_m(row, current, site_id), modelRttMs=row['modelRttMs']))
        best = None
        for o in options:
            if not o['eligible']:
                continue
            for site_id in sites:
                value = rtt(position, o['gnbId'], d.get('upfId') if o['current'] else None, site_id)['modelRttMs']
                if value is not None and (best is None or value < best['modelRttMs']):
                    best = dict(gnbId=o['gnbId'], site=site_id, modelRttMs=value)
        if slot_defs:
            upf_options = upf_options_for(d, position, current, site, ue_demands.get(d.get('ueId'), []))
        result[key] = dict(
            currentGnbId=current,
            currentSite=site,
            currentModelRttMs=current_option['modelRttMs'] if current_option else None,
            options=options,
            siteOptions=site_options,
            bestCombination=best,
            **(dict(upfOptions=upf_options) if slot_defs else {}),
        )
    return result


def access_note(compiled, kinds=None):
    """The AI-facing explanation of the latency model, with the coefficients read from the model itself."""
    try:
        model, _ = lm.load_latency_model(compiled)
    except Exception:
        model = lm.DEFAULT_LATENCY_MODEL
    tiers = model.tier_ms
    cell = ''
    if model.cell_capacity_mbps > 0:
        cell = (
            f" Every gNB has a shared cell capacity of {model.cell_capacity_mbps:g} Mbit/s per direction that all UEs "
            "under it share (gnbLoad: offeredUplinkBps / offeredDownlinkBps summed over its demands, utilization = the "
            "larger direction over the capacity, measured* only where a rate was measured). Near or above utilization 1 "
            "the queue in front of the cell fills: RTT of every demand on that gNB rises (up to about "
            f"{model.cell_queue_ms:g} ms extra) and packets are dropped, which the modelRttMs numbers do not include. "
            "accessOptions.options[].utilization and utilizationIfMoved give a gNB's load now and with this UE's demands "
            "added. reattach_ue to a gNB with low utilizationIfMoved spreads the load"
            + ("; update_qos with restrict lowers the AMBR of a lower-priority session so a higher-priority UE that misses its target "
            "has room on the shared cell, and without restrict raises a session AMBR that the QER is policing" if kinds is not None and 'update_qos' in kinds else "")
            + ". Do not move a UE to a gNB whose utilizationIfMoved is not clearly lower than its current one."
            " gnbLoad.tcMeasured and gnbLoad.bottleneck are what the tc queues of the cell counted over the last 30 s (rates, "
            "drops and a verdict per direction): congested = packets are dropped or a queue stands at the capacity, "
            "not_congested = the cell is idle or well below capacity, unknown = nothing was measured (then utilization, which "
            "is only offered rate over capacity, is all there is). When bottleneck is not_congested the cell is not why a UE "
            "misses its target: do not give congestion as the reason, and no restriction of another UE is offered for it. "
            "A restriction (AMBR of the UPF) only relieves downlink congestion: uplink packets have passed the cell when the "
            "UPF drops them. reattach candidates show bottleneck and tcMeasured of the current and the target gNB as evidence.")
    upf = ''
    slots = ((compiled or {}).get('city') or {}).get('upfSlots') or []
    upf_cap = ''
    if model.upf_capacity_mbps > 0 or any(isinstance(s, dict) and s.get('capacityMbps') for s in slots):
        upf_cap = (" Every UPF has a capacity per direction (upfOptions[].capacityMbps; the shared UPF and each slot) that all "
                   "sessions on it share: utilization is the offered rate of the UEs served by it over that capacity, "
                   "utilizationIfMoved the UPF's utilization with this UE's started demands added and utilizationAfterLeaving "
                   "(on the UE's own UPF) without them. Near or above 1 the queue in front of the UPF fills and packets are "
                   "dropped, which modelRttMs and modelRttMsWithApp do not include. measured and bottleneck are what the tc "
                   "queues of the UPF counted over the last 30 s; overloaded follows them: congested = overloaded, "
                   "not_congested = not overloaded however high the offered rate is, otherwise the offered rate decides. "
                   "A steer_session or deploy_upf with expected.purpose relief moves one lower-priority, small UE off an "
                   "overloaded UPF to a UPF that stays at or below 0.8 after the move, one UE per decision.")
    if kinds is not None and {'deploy_upf', 'steer_session', 'drain_upf'} & set(kinds):
        upf = (" demands[].accessOptions.upfOptions lists the shared UPF and every UPF slot with the model RTT through it "
               "(deployed: the UPF runs; accepting: it takes sessions; sessions: UEs on it). modelRttMs keeps the application "
               "where it is; modelRttMsWithApp puts the application at the UPF's site too (null when that site allows no "
               "application): a UPF away from the application adds the application segment, so a slot only helps with the "
               "application beside it. steer_session moves a UE's PDU session to a deployed accepting UPF and its "
               "applications to that UPF's site (appSiteFree application places must cover appsToMove), deploy_upf starts "
               "a slot (about 1-2 minutes, a UE still needs a steer_session to use it) and drain_upf moves the sessions "
               "and the applications back and removes the slot." + upf_cap)
    return (
        "Simulated latency is "
        f"RTT = 2 * (accessM*{model.a_ms_per_m:g} + backhaulM*{model.b_ms_per_m:g} + tierMs + appM*{model.app_ms_per_m:g}) ms; "
        f"accessM = UE-to-gNB distance, backhaulM = gNB-to-UPF distance, tierMs = UPF tier "
        f"(edge {tiers['edge']:g} / distributed {tiers['distributed']:g} / central {tiers['central']:g} ms), "
        "appM = distance from the serving UPF's site to the site the application is placed on (0 when they are the same site). "
        "demands[].accessOptions.options lists each deployed gNB with its model RTT (modelRttMs); siteOptions lists each "
        "application site (place_application) with the model RTT it would give with the current gNB; bestCombination is the "
        "lowest modelRttMs over eligible gNBs and sites. reattach_ue changes the gNB, place_application changes the site, "
        "and both change RTT (not loss or rate). A measured rtt_p95 far above currentModelRttMs is host jitter that no "
        "change can fix. Act only when the RTT target is missed and the current choice has a clearly higher modelRttMs "
        "than another gNB or site; prefer the cheaper change (place_application restarts only that demand's application), "
        "otherwise hold." + upf + cell
    )
