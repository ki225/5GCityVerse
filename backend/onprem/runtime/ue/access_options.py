"""Per-demand gNB and application-site options with the nominal RTT of the latency model (no I/O, never raises)."""
from types import SimpleNamespace

from backend.onprem.domain.city.definitions import distance_m
from backend.onprem.runtime.ue import latency_model as lm
from backend.onprem.runtime.ue.latency_reconcile import build_topology


def _directions(demand):
    value = demand.get('direction')
    return ('uplink',) if value in ('ul', 'uplink') else ('downlink',) if value in ('dl', 'downlink') else ('uplink', 'downlink')


def _measured_bps(demand):
    for metric in (demand.get('windowQos') or {}).get('metrics') or []:
        value = metric.get('value')
        if metric.get('key') == 'rate' and type(value) in (int, float):
            return value
    return None


def _ratio(bps, capacity_bps):
    return None if not capacity_bps else round(bps / capacity_bps, 3)


def gnb_loads(compiled, demands, gnb_ids=None):
    """{gnbId: load} of every deployed gNB (or gnb_ids): the offered rate of the demands attached to it against the cell
    capacity of the latency model. Capacity is per direction, so utilization is the larger of the two directions.
    Demands whose traffic is not started are left out. measured* fields appear only where a demand has a measured rate.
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
    for key, d in demands.items():
        load = loads.get(d.get('actualGnbId') or d.get('expectedGnbId'))
        if load is None or d.get('trafficStarted') is False:
            continue
        load['demandIds'].append(key)
        measured = _measured_bps(d)
        for direction in _directions(d):
            name = direction.capitalize()
            load['offered' + name + 'Bps'] += d.get('offeredBps') or 0
            if measured is not None:
                load['measured' + name + 'Bps'] = (load['measured' + name + 'Bps'] or 0) + measured
    for load in loads.values():
        load['offeredBps'] = max(load['offeredUplinkBps'], load['offeredDownlinkBps'])
        load['utilization'] = _ratio(load['offeredBps'], capacity)
        measured = [v for v in (load['measuredUplinkBps'], load['measuredDownlinkBps']) if v is not None]
        load['measuredUtilization'] = _ratio(max(measured), capacity) if measured else None
        load['overCapacity'] = None if capacity is None else load['offeredBps'] > capacity
    return loads


def _moved_utilization(loads, gnb_id, ue_demands, current, capacity_mbps):
    """Utilization of gnb_id if the UE with ue_demands (its started demands) were attached to it."""
    load = loads.get(gnb_id)
    if load is None or not capacity_mbps:
        return None
    if gnb_id == current:
        return load['utilization']
    added = {'Uplink': 0, 'Downlink': 0}
    for d in ue_demands:
        if d.get('trafficStarted') is False:
            continue
        for direction in _directions(d):
            added[direction.capitalize()] += d.get('offeredBps') or 0
    worst = max(load['offered' + k + 'Bps'] + v for k, v in added.items())
    return _ratio(worst, capacity_mbps * 1e6)


def access_options(compiled, bindings, demands):
    """{demandId: dict(current, options)} for demands = {demandId: demand dict with position / serviceIds / gNB ids}.

    Uses the same topology builder and latency_model functions as the latency actuator, so modelRttMs equals the
    nominal RTT the tc rules realise. modelRttMs is null when the model is disabled or inputs are missing.
    """
    try:
        model, enabled = lm.load_latency_model(compiled)
        topo = build_topology(SimpleNamespace(compiled=compiled, bindings=bindings), {'items': []}, {})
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

    loads = gnb_loads(compiled, demands, list(cells))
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
                                **rtt(position, gnb_id, d.get('upfId') if gnb_id == current else None, site)))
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
        result[key] = dict(
            currentGnbId=current,
            currentSite=site,
            currentModelRttMs=current_option['modelRttMs'] if current_option else None,
            options=options,
            siteOptions=site_options,
            bestCombination=best,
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
            + ("; update_qos lowers the rate of an eMBB demand so the shared cell is no longer saturated" if kinds is not None and 'update_qos' in kinds else "")
            + ". Do not move a UE to a gNB whose utilizationIfMoved is not clearly lower than its current one.")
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
        "otherwise hold." + cell
    )
