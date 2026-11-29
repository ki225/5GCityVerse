from copy import deepcopy
from backend.onprem.domain.city.startup import deployed_gnb_cells
FACILITY = 'cityverse.io/cell-id'
import hashlib
import json
from infrastructure.onprem.city_compiler.deployment.ran_configuration import configuration

def planned_cells(compiled):
    cells = compiled['city']['gnbs']
    active = deployed_gnb_cells(compiled)
    bootstrap = compiled['bootstrap']
    site = bootstrap['centralSiteId']
    links = {(r['fromId'], r['toId']) for r in compiled['compiledCity']['connectivity']
             if r['interface'] == 'N3' and r['reachable']}
    candidates = sorted((c for c in cells if 'networkIndex' not in c
                         and (c['id'], site) in links and (site, c['id']) in links), key=lambda c: c['id'])
    ids = {c['networkIndex'] for c in active}
    hosts = {c['n3Host'] for c in active}
    indexes = (i for i in range(1, 201) if i not in ids)
    addresses = (i for i in range(31, 231) if i not in hosts)
    return {c['id']: dict(c, networkIndex=i, n3Host=h) for c, i, h in zip(candidates, indexes, addresses)}

def with_cells(compiled, cells):
    """An observation overlay. The bootstrap commission and its digest stay immutable."""
    values = deepcopy(compiled)
    bootstrap, city = values['bootstrap'], values['city']
    cells = {c['id']: c for c in cells}
    city['gnbs'] = [cells.get(c['id'], c) for c in city['gnbs']]
    bootstrap['additionalGnbIds'] = [*bootstrap.get('additionalGnbIds', []), *sorted(cells)]
    transport = bootstrap['upf']
    for cell in cells.values():
        for up in (True, False):
            src, dst = (cell['workload'], transport['name']) if up else (transport['name'], cell['workload'])
            city['n3Links'].append(dict(sourceId=src, targetId=dst, plane='N3', interface='n3',
                direction='uplink' if up else 'downlink', cellId=cell['id'], computeSiteId=bootstrap['centralSiteId'],
                tier='central', peerIp=transport['n3Subnet'] + '.' + ('10' if up else str(cell['n3Host']))))
    return values

def ready(pod):
    meta, status = pod.get('metadata', {}), pod.get('status', {})
    return (bool(meta.get('uid')) and not meta.get('deletionTimestamp') and status.get('phase') == 'Running'
            and any(c.get('type') == 'Ready' and c.get('status') == 'True' for c in status.get('conditions', [])))

def protocol_id(cell):
    # Bootstrap indexes use "00035" + decimal index. Give dynamically created
    # cells a disjoint, six-hex-digit identity across the full 200-slot range.
    return f"{0x100000 + cell['networkIndex']:06x}"

def _json(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)

def manifests(commission, cell, templates):
    values = commission.compiled
    bootstrap = values['bootstrap']
    source = deployed_gnb_cells(values)[0]['workload']
    work = cell['workload']
    cm, service, deploy = (deepcopy(templates[k, n]) for k, n in
                            [('ConfigMap', source+'-config'), ('Service', source), ('Deployment', source)])
    for doc, name in ((cm, work+'-config'), (service, work), (deploy, work)):
        meta = doc['metadata']
        if meta['namespace'] != commission.namespace:
            raise ValueError('Foreign commissioned RAN namespace')
        meta['name'] = name
    values = dict(values, city=dict(values['city'], gnbs=[cell]))
    config = configuration(values, cell['id'])
    config['gnb']['gnbId'] = protocol_id(cell)
    cm['data'] = {'gnb.json': _json(config)}
    service['spec']['selector']['app.kubernetes.io/name'] = work
    deploy['metadata']['labels'].update({FACILITY: cell['id'], 'cityverse.io/site': cell['id']})
    template = deploy['spec']['template']
    deploy['spec']['selector']['matchLabels']['app.kubernetes.io/name'] = work
    template['metadata']['labels'].update(deploy['metadata']['labels'])
    template['metadata']['labels']['app.kubernetes.io/name'] = work
    for meta in (template['metadata'], deploy['metadata']):
        meta.setdefault('annotations', {}).update({'cityverse.io/map-object': cell['id'],
            'cityverse.io/position-m': _json(cell['position'])})
    annotations = template['metadata']['annotations']
    annotations['checksum/config'] = hashlib.sha256(cm['data']['gnb.json'].encode()).hexdigest()
    transport = bootstrap['upf']
    annotations['k8s.v1.cni.cncf.io/networks'] = _json([
        dict(name='n2', interface='n2', ips=[config['gnb']['ranN2Ip']+'/24']),
        dict(name=transport['n3Network'], interface='n3', ips=[config['gnb']['ranN3Ip']+'/24'])])
    (container,) = [c for c in template['spec']['containers'] if c['name'] == source]
    container['name'] = work
    (volume,) = [v for v in template['spec']['volumes'] if v['name'] == 'config']
    volume['configMap']['name'] = cm['metadata']['name']
    return cm, service, deploy
