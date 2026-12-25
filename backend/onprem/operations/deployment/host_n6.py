"""Commission or repair the single-node shared-UPF N6 return path."""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import subprocess
import tempfile

import yaml

from backend.onprem.core.config_files import require


def read_json(path):
    return json.loads(Path(path).read_bytes())


def output(*argv):
    return subprocess.check_output(argv, text=True, timeout=15)


def n6_plan(documents):
    nads = {}
    assigned = set()
    sources = []
    for doc in documents:
        if not doc:
            continue
        if doc['kind'] == 'NetworkAttachmentDefinition':
            nad = json.loads(doc['spec']['config'])
            if nad.get('master') == 'cv-n6-embb':
                require(nad['type'] == 'ipvlan' and nad['mode'] == 'l2' and nad['ipam'] == {'type':'static'},
                        'Expected the shared static L2 N6 attachment')
                nads[doc['metadata']['name']] = nad
        pod = doc if doc['kind'] == 'Pod' else doc.get('spec', {}).get('template', {})
        annotations = pod.get('metadata', {}).get('annotations', {})
        for attachment in json.loads(annotations.get('k8s.v1.cni.cncf.io/networks', '[]')):
            for raw in attachment.get('ips', []):
                addr = ipaddress.ip_interface(raw)
                assigned.add(addr.ip)
                if attachment.get('interface') == 'n6' and doc['kind'] in ('Pod','Deployment'):
                    sources.append((attachment['name'], addr))
    require(len(nads) == 1 and sources, 'Expected rendered shared-UPF N6 sources')
    name, upf = next(((name, ip) for name, ip in sources if int(ip.ip) % 256 == 10), (None, None))
    require(name in nads and upf.version == 4 and upf.network.prefixlen == 24
            and all(other == name and addr.network == upf.network for other, addr in sources),
            'UPF does not belong to the rendered shared N6 attachment')
    require(len({addr.ip for _, addr in sources}) == len(sources), 'UPF N6 addresses must be distinct')
    gateway, anchor = upf.network.network_address + 1, upf.network.broadcast_address - 1
    require(gateway not in assigned and anchor not in assigned, 'Reserved N6 host address used by a workload')
    return str(upf.ip), str(gateway), str(anchor)


def verify_cluster_use(kube, owner, anchor):
    nads = kube.call(['get','network-attachment-definitions.k8s.cni.cncf.io','--all-namespaces','-o','json'])
    for nad in nads['items']:
        config = json.loads(nad['spec']['config'])
        if any(c.get('master') == 'cv-n6-embb' for c in config.get('plugins',[config])):
            require(nad['metadata']['namespace'] == owner['namespace']
                    and nad['metadata'].get('labels',{}).get('cityverse.io/commission-owner') == owner['id'],
                    'Another network attachment uses the N6 parent')
    # Multus also allows a Pod to request a NAD in another namespace.
    pods = kube.call(['get','pods','--all-namespaces','-o','json'])
    for pod in pods['items']:
        raw = pod['metadata'].get('annotations',{}).get('k8s.v1.cni.cncf.io/networks', '')
        if raw.lstrip().startswith(('[','{')):
            attachments = json.loads(raw)
            if isinstance(attachments, dict):
                attachments = [attachments]
            matches = [n for n in attachments if n.get('namespace', pod['metadata']['namespace']) == owner['namespace']]
            require(not any(str(ipaddress.ip_interface(ip).ip) == anchor for n in matches for ip in n.get('ips',[])),
                    'A pending or installed Pod requests the reserved N6 parent address')


def configure(state, plan, apply):
    upf, gateway, anchor = plan
    manifest = read_json(state/'links.json')
    require(manifest['bootId'] == Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
            'Host boot differs from the commissioned link receipt')
    parent, gw = 'cv-n6-embb', 'cv-gw-embb'
    links = {r['ifname']:r for r in json.loads(output('ip','-j','-d','link','show'))}
    for name, kind in ((parent, 'dummy'), (gw, 'ipvlan')):
        row = links.get(name, {})
        require(bool(row), 'Commissioned N6 host link is missing: '+name)
        require(row['ifindex'] == manifest['links'].get(name) and row.get('linkinfo', {}).get('info_kind') == kind
                and 'UP' in row['flags'], 'Expected the original project-owned N6 host links')
    require(links[gw].get('link') == parent and links[gw]['linkinfo']['info_data']['mode'] == 'l2'
            and links[gw]['linkinfo']['info_data'].get('bridge') is True, 'N6 gateway parent or mode changed')
    recorded = dict(parent=parent, ifindex=links[parent]['ifindex'], address=anchor+'/32', scope='host')
    require('n6Parent' not in manifest or manifest['n6Parent'] == recorded,
            'The installation records a different N6 parent address')
    addrs = {r['ifname']:r['addr_info'] for r in json.loads(output('ip','-j','-4','addr','show'))}
    require([(a['local'],a['prefixlen']) for a in addrs.get(gw,())] == [(gateway,24)],
            'N6 gateway address differs from the UPF attachment')
    known = addrs.get(parent, [])
    require(not known or len(known) == 1 and known[0]['local'] == anchor
            and known[0]['prefixlen'] == 32 and known[0]['scope'] == 'host'
            and known[0].get('noprefixroute') is True, 'Foreign IPv4 address on N6 parent')
    require(not any(a['local'] == anchor for name,rows in addrs.items() if name != parent for a in rows),
            'Reserved N6 parent address is assigned elsewhere on this host')
    # NADs use static IPAM. The dummy is private to this node, so actual
    # sibling interfaces live in local network namespaces, including CNI pins.
    host_ns = os.stat('/proc/self/ns/net').st_ino
    namespaces = {os.stat(p).st_ino:str(p) for p in Path('/run/netns').glob('*')}
    for line in output('lsns','-nr','-t','net','-o','NS,PID').splitlines():
        ns, pid = line.split()
        namespaces.setdefault(int(ns), '/proc/'+pid+'/ns/net')
    for ns,path in namespaces.items():
        if ns == host_ns:
            continue
        try:
            rows = json.loads(output('nsenter','--net='+path,'ip','-j','-4','addr','show'))
        except subprocess.CalledProcessError:
            if not Path(path).exists():
                continue
            raise
        require(not any(a['local'] == anchor for r in rows for a in r['addr_info']),
                'Reserved N6 parent address is used by another network namespace')
    require(int(Path('/proc/sys/net/ipv4/ip_forward').read_text()) == 1, 'Host IPv4 forwarding is required')
    rpf = max(int(Path('/proc/sys/net/ipv4/conf',dev,'rp_filter').read_text()) for dev in ('all',parent))
    require(rpf != 1, 'Strict reverse-path filtering conflicts with the N6 ipvlan sibling return route')
    print(f'{"Verify" if known else "Reserve"} {anchor}/32 scope host noprefixroute on {parent} '
          f'ifindex={links[parent]["ifindex"]}', flush=True)
    if apply and not known:
        current = json.loads(output('ip','-j','link','show','dev',parent))
        require(len(current) == 1 and current[0]['ifindex'] == recorded['ifindex'],
                'N6 parent changed during address setup')
        subprocess.run(['ip','addr','add',anchor+'/32','dev',parent,'scope','host','noprefixroute'], check=True)
    if apply or known:
        output('ip','-4','route','get',gateway,'from',upf,'iif',parent)
        print('Verified host IPv4 source validation for N6 ingress', flush=True)
    if apply and 'n6Parent' not in manifest:
        with tempfile.NamedTemporaryFile(dir=state, delete=False) as new:
            new.write(json.dumps(dict(manifest,n6Parent=recorded), indent=2).encode())
            new.flush()
            os.fsync(new.fileno())
        os.replace(new.name, state/'links.json')


def main():
    import fcntl
    from backend.onprem.operations.deployment.commission_city import Cluster, OWNER
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path, required=True)
    parser.add_argument('--kubeconfig', type=Path, required=True)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    state = args.state_dir.resolve(strict=True)
    require(os.geteuid() == 0 and state.stat().st_uid == 0 and not state.stat().st_mode & 0o077,
            'Expected a private root-owned installation state on this node')
    with (state/'commission.lock').open('r') as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        owner, receipt = read_json(state/'ownership.json'), read_json(state/'namespace.json')
        kube = Cluster(args.kubeconfig,owner['context'],owner['namespace'])
        ns = kube.get('Namespace',owner['namespace'])['metadata']
        require(kube.get('Namespace','kube-system')['metadata']['uid'] == receipt['clusterUid']
                and ns['uid'] == receipt['uid'] and ns['labels'].get(OWNER) == owner['id']
                and any(n['metadata']['uid'] == owner['nodeUid'] for n in kube.call(['get','nodes','-o','json'])['items']),
                'Installed namespace, cluster or node owner changed')
        env = read_json(state/'environment.json')
        root = read_json(env['CITYVERSE_DEPLOYMENT_SOURCES_FILE'])
        pre = read_json(root['deploymentPlan']['path'])
        manifests = Path(pre['renderedManifest']['path']).resolve(strict=True)
        require(manifests.is_relative_to(state), 'Expected the installed deployment render')
        plan = n6_plan(list(yaml.safe_load_all(manifests.read_bytes())))
        verify_cluster_use(kube, owner, plan[2])
        configure(state, plan, args.apply)


if __name__ == '__main__':
    main()
