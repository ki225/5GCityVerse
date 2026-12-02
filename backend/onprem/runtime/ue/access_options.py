"""Per-demand gNB attachment options with the nominal RTT of the latency model (no I/O, never raises)."""
from types import SimpleNamespace

from backend.onprem.domain.city.definitions import distance_m
from backend.onprem.runtime.ue import latency_model as lm
from backend.onprem.runtime.ue.latency_reconcile import build_topology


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

    def rtt(position, gnb_id, upf_id=None):
        gnb = gnbs.get(gnb_id)
        upf = upfs.get(upf_id or (gnb.upf_id if gnb else None))
        if not enabled or gnb is None or upf is None or position is None:
            return dict(upfId=upf.upf_id if upf else None, tier=upf.tier if upf else None,
                        accessM=None, backhaulM=None, modelRttMs=None)
        try:
            access_m = distance_m(position, gnb.position)
            backhaul_m = distance_m(gnb.position, upf.position)
            return dict(upfId=upf.upf_id, tier=upf.tier, accessM=round(access_m, 1), backhaulM=round(backhaul_m, 1),
                        modelRttMs=round(lm.rtt_ms(model, access_m, backhaul_m, upf.tier), 2))
        except Exception:
            return dict(upfId=upf.upf_id, tier=upf.tier, accessM=None, backhaulM=None, modelRttMs=None)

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
        options = []
        for gnb_id, cell in cells.items():
            missing = sorted(s for s in needed if s not in (cell.get('serviceIds') or ()))
            options.append(dict(gnbId=gnb_id, eligible=not missing, current=gnb_id == current,
                                ineligibleReason=("cannot serve " + ", ".join(missing)) if missing else None,
                                **rtt(position, gnb_id, d.get('upfId') if gnb_id == current else None)))
        result[key] = dict(
            currentGnbId=current,
            currentModelRttMs=next((o['modelRttMs'] for o in options if o['current']), None),
            options=options,
        )
    return result
