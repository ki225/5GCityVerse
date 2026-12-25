from __future__ import annotations
from datetime import datetime
from datetime import timezone
import hashlib
import json

def timestamp(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat()

def unknown_nodes(reason):
    return [dict(mapNodeId=node, status='unknown', reason=reason, observedAt=None,
                 evidenceRef=None, scenario=None, slice=None, shared=True, callId=None, cycle=None)
            for node in NODE_IDS]

NODE_IDS = ('gnb','amf','smf','pcf','nssf','udm-ausf','nrf','upf','dn')
SLICES=('embb','urllc','mmtc','v2x')
def project_topology(inventory, *, observed_at, demands=()):
    if not isinstance(inventory, dict) or not isinstance(inventory.get('items'), list):
        raise ValueError('Invalid topology Pod inventory')
    grouped = {}
    served = {}
    for row in demands:
        for node, field in (('gnb', 'actualGnbId'), ('upf', 'upfId')):
            if row.get(field) and row.get('serviceId') in SLICES:
                served.setdefault((node, row[field]), set()).add(row['serviceId'])
    for pod in inventory['items']:
        meta, state = pod.get('metadata', {}), pod.get('status', {})
        if meta.get('deletionTimestamp'):
            continue
        labels = meta.get('labels', {})
        app = labels.get('app.kubernetes.io/name', '')
        nf = labels.get('nf') or (app.removeprefix('free5gc-') if app.startswith('free5gc-') else app)
        key = None
        if nf in ('amf', 'smf', 'pcf', 'nssf', 'nrf', 'udm', 'ausf'):
            key = (nf, None)
        for prefix, node in (('gnb-', 'gnb'), ('upf-', 'upf'), ('n6-', 'dn')):
            if app.startswith(prefix) and app[len(prefix):] in SLICES:
                key = (node, app[len(prefix):])
        shared = None
        if labels.get('cityverse.io/role') == 'upf' or app == 'upf-shared':
            shared = ('upf', app)
        elif labels.get('cityverse.io/cell-id'):
            shared = ('gnb', labels['cityverse.io/cell-id'])
        if (key is None and not shared) or not isinstance(meta.get('uid'), str) or not meta['uid']:
            continue
        ready = any(c.get('type') == 'Ready' and c.get('status') == 'True'
                    for c in state.get('conditions', []))
        keys = [(shared[0], service) for service in served.get(shared, (None,))] if shared else [key]
        for group in keys:
            grouped.setdefault(group, []).append(dict(podUid=meta['uid'], pod=meta.get('name'),
                phase=state.get('phase'), ready=ready))
    nodes = []
    for node in NODE_IDS:
        services = SLICES if node in ('gnb', 'upf', 'dn') else (None,)
        if node in ('gnb', 'upf') and (node, None) in grouped:
            services += (None,)
        for slice_id in services:
            required = ('udm', 'ausf') if node == 'udm-ausf' else (node,)
            groups = [grouped.get((name, slice_id), []) for name in required]
            pods = [p for group in groups for p in group]
            if any(not group for group in groups):
                status, reason = 'unknown', 'pod_inventory_incomplete'
            elif all(p['phase'] == 'Running' and p['ready'] for p in pods):
                status, reason = 'running', 'pod_ready'
            else:
                status, reason = 'error', 'pod_not_ready'
            material = dict(node=node, slice=slice_id, observedAt=timestamp(observed_at), pods=pods)
            digest = hashlib.sha256(json.dumps(material, sort_keys=True).encode()).hexdigest()
            nodes.append(dict(mapNodeId=node, status=status, reason=reason,
                observedAt=timestamp(observed_at), evidenceRef='topology-pods:'+digest,
                scenario=None, slice=slice_id, shared=True, callId=None, cycle=None,
                source='kubernetes-pod-readiness', pods=pods))
    return nodes
