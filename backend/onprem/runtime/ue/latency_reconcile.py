"""Desired-state reconcile of the segmented latency actuator over kubectl exec.

Every tc change is one typed NETWORK_LATENCY mutation (kubectl exec into the Pod's own network
namespace, since the N3/N6 ipvlan slaves cannot be shaped from the host
master) that owns no allocation state. Reads use the PROBE read port.

reconcile(): live Pods + topology source (default: compiled city) + scenario
positions -> latency_rules.desired_state -> per Pod (one lock per Pod, Pods in
parallel): read tc state, compare, re-apply only on drift. A Pod whose UID and
plan equal the last applied result is not re-read (cache); a restarted Pod has a
new UID, so its lost rules are found ('missing') and replayed. A root qdisc
outside the feature's handle namespace is foreign: never touched, applied=False.
A missing tc/netem never raises: the Pod record says applied=False and why.
"""
import json

from backend.onprem.runtime.ue import latency_model as lm
from backend.onprem.runtime.ue import latency_rules as lr

# Per exec; override per driver with latency_read_timeout / latency_apply_timeout.


def _running(pod):
    meta = pod.get('metadata') or {}
    return meta.get('deletionTimestamp') is None and (pod.get('status') or {}).get('phase') == 'Running'


def _single(pods, predicate):
    found = [p for p in pods if predicate(p)]
    return found[0] if len(found) == 1 else None


def _container(pod, preferred):
    names = [c.get('name') for c in (pod.get('spec') or {}).get('containers', ())]
    return preferred if preferred in names else (names[0] if names else None)


def build_topology(commission, pods, positions, slots=()):
    """Topology from the compiled city (gNB/UPF positions, N3 links, site tiers), live Pods and scenario positions.

    slots: ids of declared UPF slots (compiled city.upfSlots) to add as UPFs beside the ones the N3 links name. The
    gNBs keep their linked UPF as the default; a UE served by a slot UPF gets its classes through ue.serving_upf_id."""
    from backend.onprem.domain.city.startup import deployed_gnb_cells
    city = commission.compiled['city']
    sites = city.get('sites') or {}
    links = city.get('n3Links') or []
    items = [p for p in (pods or {}).get('items', ()) if _running(p)]
    model = lm.load_latency_model(commission.compiled)[0]
    capacity = lambda upf_id: lm.upf_capacity_bps(model, commission.compiled, upf_id)
    app = lambda p: ((p.get('metadata') or {}).get('labels') or {}).get('app.kubernetes.io/name')
    upfs = {}
    for link in links:
        if link.get('direction') == 'uplink' and link['targetId'] not in upfs:
            site = sites.get(link.get('computeSiteId')) or {}
            if 'position' not in site or 'tier' not in site:
                continue
            pod = _single(items, lambda p, name=link['targetId']: app(p) == name)
            upfs[link['targetId']] = lr.UpfNode(link['targetId'], pod and pod['metadata']['name'],
                pod and _container(pod, link['targetId']), site['tier'], tuple(site['position']), link['peerIp'],
                capacity(link['targetId']))
    for slot in city.get('upfSlots') or ():
        site = sites.get(slot.get('site')) or {}
        if slot['id'] in (slots or ()) and slot['id'] not in upfs and 'position' in site:
            pod = _single(items, lambda p, name=slot['id']: app(p) == name)
            upfs[slot['id']] = lr.UpfNode(slot['id'], pod and pod['metadata']['name'], pod and _container(pod, slot['id']),
                site.get('tier') or slot.get('tier'), tuple(site['position']), slot['n3Ip'], capacity(slot['id']))
    gnbs, workloads = [], {}
    for cell in deployed_gnb_cells(commission.compiled):
        workload = cell['workload']
        workloads[workload] = cell['id']
        up = [l for l in links if l.get('direction') == 'uplink' and l['sourceId'] == workload]
        down = [l for l in links if l.get('direction') == 'downlink' and l['targetId'] == workload]
        addresses = {l['peerIp'] for l in down}
        if not up or len(addresses) != 1:
            continue
        pod = _single(items, lambda p: app(p) == workload)
        gnbs.append(lr.GnbNode(cell['id'], pod and pod['metadata']['name'], pod and _container(pod, workload),
                               tuple(cell['position']), addresses.pop(), up[0]['targetId'] if len(up) == 1 else None))
    by_supi = {b.supi: b.ue_id for b in commission.bindings}
    ues = []
    for pod in items:
        annotations = pod['metadata'].get('annotations') or {}
        try:
            (supi,) = json.loads(annotations.get('cityverse.io/supis', '[]'))
            endpoint = json.loads(annotations['cityverse.io/spatial-access'])['endpoint']
        except (KeyError, TypeError, ValueError):
            supi, endpoint = None, None
        ue_id = by_supi.get(supi)
        if ue_id is None:
            continue
        ues.append(lr.UeNode(ue_id, pod['metadata']['name'], (pod.get('status') or {}).get('podIP'),
                             positions.get(ue_id), workloads.get(endpoint)))
    return lr.Topology(tuple(ues), tuple(gnbs), tuple(upfs.values()))
