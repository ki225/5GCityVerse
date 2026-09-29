"""Create the dedicated four-VM kubeadm lab under WSL root. No existing VM is removed."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import concurrent.futures
import socket
import socketserver
import select
import base64
import shlex
import signal
import yaml

CACHE = Path('/mnt/d/projects/5GCityVerse/.cache/kubeadm-lab')
NODES = [('cv5g-cp', 11, 2048, 2), ('cv5g-core', 12, 3072, 3), ('cv5g-upf', 13, 2048, 2), ('cv5g-ran', 14, 4096, 4)]
MULTUS_IMAGE = 'ghcr.io/k8snetworkplumbingwg/multus-cni:v4.2.2-thick@sha256:a60a21ee1d00c9f215b0b2fa03b3d5e384ab7ddb9ea0d231d36aef220e95a69c'
GTP5G_VERSION = '0.10.1'
GTP5G_COMMIT = 'f6892995e4be4ecec06362505bb54af5b2525897'
GTP5G_SOURCE = '/home/ubuntu/cityverse-gtp5g-v' + GTP5G_VERSION
MULTUS_INSTALLER_COMMAND = [
    'sh',
    '-c',
    '''set -eu
src_root="${MULTUS_SRC_ROOT:-/usr/src/multus-cni/bin}"
dst_root="${MULTUS_DST_ROOT:-/host/opt/cni/bin}"
install_atomic() {
  src="$1"
  dst="$2"
  dir="$(dirname "$dst")"
  base="$(basename "$dst")"
  tmp="$(mktemp "$dir/.${base}.tmp.XXXXXX")"
  cleanup() { rm -f "$tmp"; }
  trap cleanup EXIT INT TERM
  cp -p "$src" "$tmp"
  chmod --reference="$src" "$tmp"
  mv -f "$tmp" "$dst"
  trap - EXIT INT TERM
}
install_atomic "$src_root/multus-shim" "$dst_root/multus-shim"
install_atomic "$src_root/passthru" "$dst_root/passthru"''',
]
OLD_MULTUS_INSTALLER_COMMAND = [
    'sh',
    '-c',
    'cp /usr/src/multus-cni/bin/multus-shim /host/opt/cni/bin/multus-shim && cp /usr/src/multus-cni/bin/passthru /host/opt/cni/bin/passthru',
]


def run(*args, check=True, input=None):
    result = subprocess.run(args, capture_output=True, text=True, input=input)
    if check and result.returncode:
        print(result.stdout, end='')
        print(result.stderr, file=sys.stderr, end='')
        raise SystemExit('command failed (status ' + str(result.returncode) + '); arguments omitted')
    return result.stdout


def ensure_link(name, *create):
    if subprocess.run(['ip', 'link', 'show', name], capture_output=True).returncode:
        run('ip', 'link', 'add', name, *create)
    run('ip', 'link', 'set', name, 'up')


def firewall(table, chain, *rule):
    if subprocess.run(['iptables', '-t', table, '-C', chain, *rule], capture_output=True).returncode:
        run('iptables', '-t', table, '-I', chain, *rule)


def prepare_network():
    for bridge in ('cv5g-mgmt', 'cv5g-data', 'cv5g-dn'):
        ensure_link(bridge, 'type', 'bridge')
    run('ip', 'address', 'replace', '192.168.240.1/24', 'dev', 'cv5g-mgmt')
    run('sysctl', '-w', 'net.ipv4.ip_forward=1')
    firewall('nat', 'POSTROUTING', '-s', '192.168.240.0/24', '!', '-d', '192.168.240.0/24', '-j', 'MASQUERADE')
    firewall('filter', 'FORWARD', '-i', 'cv5g-mgmt', '-j', 'ACCEPT')
    firewall('filter', 'FORWARD', '-o', 'cv5g-mgmt', '-m', 'conntrack', '--ctstate', 'ESTABLISHED,RELATED', '-j', 'ACCEPT')


def cloud_config(name, ip, public_key):
    return {'hostname': name, 'manage_etc_hosts': True, 'ssh_pwauth': False,
            'users': [{'name': 'ubuntu', 'groups': ['adm', 'sudo'], 'shell': '/bin/bash', 'sudo': 'ALL=(ALL) NOPASSWD:ALL', 'ssh_authorized_keys': [public_key]}],
            'package_update': True,
            'packages': ['containerd', 'curl', 'gpg', 'ca-certificates', 'iptables', 'conntrack', 'socat', 'ipset'],
            'write_files': [
                {'path': '/etc/modules-load.d/cityverse.conf', 'content': 'overlay\nbr_netfilter\nsctp\n'},
                {'path': '/etc/crictl.yaml', 'content': 'runtime-endpoint: unix:///run/containerd/containerd.sock\nimage-endpoint: unix:///run/containerd/containerd.sock\ntimeout: 10\n'},
                {'path': '/etc/sysctl.d/99-cityverse.conf', 'content': 'net.ipv4.ip_forward=1\nnet.bridge.bridge-nf-call-iptables=1\nnet.bridge.bridge-nf-call-ip6tables=1\n'},
                {'path': '/etc/default/kubelet', 'defer': True, 'content': 'KUBELET_EXTRA_ARGS=--node-ip=192.168.240.' + str(ip) + '\n'},
            ],
            'runcmd': [
                ['modprobe', 'overlay'], ['modprobe', 'br_netfilter'], ['modprobe', 'sctp'], ['sysctl', '--system'], ['swapoff', '-a'],
                ['sh', '-ec', 'mkdir -p /etc/containerd; containerd config default > /etc/containerd/config.toml; sed -i "s/SystemdCgroup = false/SystemdCgroup = true/" /etc/containerd/config.toml; systemctl restart containerd'],
                ['sh', '-ec', 'mkdir -p /etc/apt/keyrings; curl -fsSL https://pkgs.k8s.io/core:/stable:/v1.34/deb/Release.key | gpg --dearmor -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg; echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/v1.34/deb/ /" > /etc/apt/sources.list.d/kubernetes.list; apt-get update; DEBIAN_FRONTEND=noninteractive apt-get -o Dpkg::Options::=--force-confold install -y kubelet=1.34.12-1.1 kubeadm=1.34.12-1.1 kubectl=1.34.12-1.1; apt-mark hold kubelet kubeadm kubectl; systemctl enable kubelet'],
            ]}


def network_config(index, ip):
    ethernets = {}
    for nic, label in enumerate(('mgmt0', 'data0', 'dn0')):
        cfg = {'match': {'macaddress': f'52:54:00:5a:{index:02x}:{nic:02x}'}, 'set-name': label, 'dhcp4': False, 'optional': True}
        if nic == 0:
            cfg.update(addresses=[f'192.168.240.{ip}/24'], routes=[{'to': 'default', 'via': '192.168.240.1'}], nameservers={'addresses': ['1.1.1.1', '8.8.8.8']})
        ethernets[label] = cfg
    vlans = {'cvn2': {'id': 202, 'link': 'data0', 'optional': True}, 'cvn4': {'id': 204, 'link': 'data0', 'optional': True}}
    for index, slice_name in enumerate(('embb', 'urllc', 'mmtc', 'v2x'), 1):
        vlans['cvn3' + str(index)] = {'id': 230 + index, 'link': 'data0', 'optional': True}
        vlans['cvn6' + str(index)] = {'id': 260 + index, 'link': 'dn0', 'optional': True}
    return {'version': 2, 'ethernets': ethernets, 'vlans': vlans}


def create():
    if os.geteuid() != 0:
        raise SystemExit('Run as WSL root')
    CACHE.mkdir(parents=True, exist_ok=True)
    image = CACHE / 'jammy.img'
    expected = next(line.split()[0] for line in (CACHE / 'SHA256SUMS').read_text().splitlines() if line.endswith('jammy-server-cloudimg-amd64.img'))
    if hashlib.file_digest(image.open('rb'), 'sha256').hexdigest() != expected:
        raise SystemExit('Ubuntu cloud image checksum mismatch')
    key = CACHE / 'id_ed25519'
    if not key.exists():
        run('ssh-keygen', '-t', 'ed25519', '-N', '', '-f', str(key), '-C', 'cityverse-kubeadm-lab')
    public_key = key.with_suffix('.pub').read_text().strip()
    prepare_network()
    for index, (name, ip, memory, cpus) in enumerate(NODES, 1):
        disk = CACHE / (name + '.qcow2')
        if not disk.exists():
            run('qemu-img', 'create', '-f', 'qcow2', '-F', 'qcow2', '-b', str(image), str(disk), '24G')
        user = CACHE / (name + '-user.yaml')
        meta = CACHE / (name + '-meta.yaml')
        network = CACHE / (name + '-network.yaml')
        seed = CACHE / (name + '-seed.img')
        user.write_text('#cloud-config\n' + yaml.safe_dump(cloud_config(name, ip, public_key)))
        meta.write_text(yaml.safe_dump({'instance-id': name + '-v1', 'local-hostname': name}))
        network.write_text(yaml.safe_dump(network_config(index, ip)))
        if not seed.exists():
            run('cloud-localds', '--network-config=' + str(network), str(seed), str(user), str(meta))
        pid = CACHE / (name + '.pid')
        if pid.exists() and Path('/proc/' + pid.read_text().strip()).exists():
            print(name + ' already running')
            continue
        command = ['qemu-system-x86_64', '-name', name, '-enable-kvm', '-cpu', 'host', '-smp', str(cpus), '-m', str(memory),
                   '-drive', f'file={disk},if=virtio,cache=writeback,format=qcow2', '-drive', f'file={seed},if=virtio,format=raw,readonly=on',
                   '-display', 'none', '-serial', 'file:' + str(CACHE / (name + '-serial.log')), '-monitor', 'none', '-daemonize', '-pidfile', str(pid)]
        for nic, bridge in enumerate(('cv5g-mgmt', 'cv5g-data', 'cv5g-dn')):
            tap = f'cv5g{index}n{nic}'
            if subprocess.run(['ip', 'link', 'show', tap], capture_output=True).returncode:
                run('ip', 'tuntap', 'add', 'dev', tap, 'mode', 'tap')
            run('ip', 'link', 'set', tap, 'master', bridge)
            run('ip', 'link', 'set', tap, 'up')
            command += ['-netdev', f'tap,id=net{nic},ifname={tap},script=no,downscript=no', '-device', f'virtio-net-pci,netdev=net{nic},mac=52:54:00:5a:{index:02x}:{nic:02x}']
        run(*command)
        print(name + ' started at 192.168.240.' + str(ip))


def ssh_node(ip, command, input=None):
    # DrvFS permissions do not satisfy OpenSSH StrictModes; a mode0600 RAM copy
    # exists only for the duration of this subprocess. Persisted material stays D:.
    with tempfile.NamedTemporaryFile(dir='/dev/shm', prefix='cv5g-key-') as identity:
        identity.write((CACHE / 'id_ed25519').read_bytes())
        identity.flush()
        return run('ssh', '-i', identity.name, '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
                   '-o', 'StrictHostKeyChecking=accept-new', '-o', 'UserKnownHostsFile=' + str(CACHE / 'known_hosts'),
                   'ubuntu@192.168.240.' + str(ip), command, input=input)


def init_cluster():
    for _, ip, _, _ in NODES:
        print(ssh_node(ip, 'command -v kubeadm && systemctl is-active containerd').strip(), flush=True)
    print('initializing control plane', flush=True)
    ssh_node(11, 'sudo test -f /etc/kubernetes/admin.conf || sudo kubeadm init --kubernetes-version=v1.34.12 --apiserver-advertise-address=192.168.240.11 --apiserver-cert-extra-sans=127.0.0.1,localhost --pod-network-cidr=10.244.0.0/16 --node-name=cv5g-cp')
    join = ssh_node(11, 'sudo kubeadm token create --print-join-command').strip()
    if not join.startswith('kubeadm join 192.168.240.11:6443 '):
        raise SystemExit('unexpected join target')
    for name, ip, _, _ in NODES[1:]:
        print('joining ' + name, flush=True)
        ssh_node(ip, 'sudo test -f /etc/kubernetes/kubelet.conf || sudo ' + join + ' --node-name=' + name)
    kubectl = 'sudo kubectl --kubeconfig=/etc/kubernetes/admin.conf '
    ssh_node(11, 'curl -fsSL https://github.com/flannel-io/flannel/releases/download/v0.28.9/kube-flannel.yml -o /tmp/cityverse-flannel.yaml && ' + kubectl + 'apply -f /tmp/cityverse-flannel.yaml')
    install_multus()
    for name, role in [('cv5g-core', 'core'), ('cv5g-upf', 'upf'), ('cv5g-ran', 'ran')]:
        ssh_node(11, kubectl + 'label node ' + name + ' cityverse.io/role=' + role + ' --overwrite')
    if (ssh_node(13, 'modinfo -F version gtp5g 2>/dev/null || true').strip() == GTP5G_VERSION and
            ssh_node(13, 'cat /sys/module/gtp5g/version 2>/dev/null || true').strip() == GTP5G_VERSION):
        ssh_node(11, kubectl + 'label node cv5g-upf cityverse.io/gtp5g-ready=true --overwrite')
    raw = ssh_node(11, 'sudo cat /etc/kubernetes/admin.conf')
    config = yaml.safe_load(raw)
    config['clusters'][0]['name'] = 'cityverse-kubeadm-lab'
    config['contexts'][0]['name'] = 'cityverse-kubeadm-lab'
    config['contexts'][0]['context']['cluster'] = 'cityverse-kubeadm-lab'
    config['current-context'] = 'cityverse-kubeadm-lab'
    (CACHE / 'kubeconfig.wsl').write_text(yaml.safe_dump(config))
    config['clusters'][0]['cluster']['server'] = 'https://127.0.0.1:16443'
    (CACHE / 'kubeconfig').write_text(yaml.safe_dump(config))
    print(ssh_node(11, kubectl + 'get nodes -o wide'), flush=True)


def repair_packages():
    """Resume only this lab's interrupted Kubernetes package configuration."""
    for _, ip, _, _ in NODES:
        command = cloud_config('unused', ip, 'unused')['runcmd'][-1][2]
        command = command.replace('curl -fsSL', 'curl --retry 4 --retry-all-errors -fsSL').replace('gpg --dearmor', 'gpg --batch --yes --dearmor')
        import shlex
        ssh_node(ip, 'sudo DEBIAN_FRONTEND=noninteractive dpkg --force-confold --configure -a')
        ssh_node(ip, 'sudo sh -ec ' + shlex.quote(command))
        audit = ssh_node(ip, 'sudo dpkg --audit')
        if audit.strip():
            raise SystemExit('dpkg audit not clean for node ' + str(ip))
        expected = 'KUBELET_EXTRA_ARGS=--node-ip=192.168.240.' + str(ip)
        if ssh_node(ip, 'cat /etc/default/kubelet').strip() != expected:
            raise SystemExit('unexpected kubelet node IP configuration')
        print(str(ip) + ': dpkg audit clean; ' + ssh_node(ip, 'kubeadm version -o short').strip(), flush=True)


def install_multus():
    kubectl = 'sudo kubectl --kubeconfig=/etc/kubernetes/admin.conf '
    ssh_node(11, 'curl --retry 4 --retry-all-errors -fsSL https://raw.githubusercontent.com/k8snetworkplumbingwg/multus-cni/v4.2.2/deployments/multus-daemonset-thick.yml -o /tmp/cityverse-multus.yaml')
    # The release manifest still references snapshot-thick. Deterministic image
    # composition pins both containers without changing checked-in upstream source.
    docs = list(yaml.safe_load_all(ssh_node(11, 'cat /tmp/cityverse-multus.yaml')))
    pin_multus_manifest(docs)
    encoded = base64.b64encode(yaml.safe_dump_all(docs).encode()).decode()
    code = 'import base64; from pathlib import Path; Path("/tmp/cityverse-multus-pinned.yaml").write_bytes(base64.b64decode(' + repr(encoded) + '))'
    ssh_node(11, 'python3 -c ' + shlex.quote(code))
    print(ssh_node(11, kubectl + 'apply -f /tmp/cityverse-multus-pinned.yaml'), flush=True)


def pin_multus_manifest(docs):
    matched = 0
    for doc in docs:
        if doc and doc.get('kind') == 'DaemonSet':
            pod = doc['spec']['template']['spec']
            for container in pod.get('containers', []) + pod.get('initContainers', []):
                container['image'] = MULTUS_IMAGE
            for init in pod.get('initContainers', []):
                if init.get('name') == 'install-multus-binary':
                    if init.get('command') != OLD_MULTUS_INSTALLER_COMMAND:
                        raise ValueError('unexpected Multus installer command shape')
                    init['command'] = list(MULTUS_INSTALLER_COMMAND)
                    matched += 1
    if matched != 1:
        raise ValueError('expected exactly one Multus installer command, found ' + str(matched))


class ApiRelay(socketserver.BaseRequestHandler):
    def handle(self):
        with socket.create_connection(('192.168.240.11', 6443), timeout=10) as upstream:
            peers = [self.request, upstream]
            while True:
                ready, _, _ = select.select(peers, [], [], 60)
                for source in ready:
                    data = source.recv(65536)
                    if not data:
                        return
                    peers[1 if source is peers[0] else 0].sendall(data)


def api_relay():
    # TLS remains end-to-end; no certificate, credentials, or payload are logged.
    class Server(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True
    with Server(('127.0.0.1', 16443), ApiRelay) as server:
        server.serve_forever()


def start_relay():
    pidfile = CACHE / 'api-relay.pid'
    if pidfile.exists() and Path('/proc/' + pidfile.read_text().strip()).exists():
        print('API relay already running')
        return
    with (CACHE / 'api-relay.log').open('a') as log:
        proc = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), 'relay'],
                                stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
    pidfile.write_text(str(proc.pid))
    print('Started loopback API relay on 127.0.0.1:16443')


def configure_lab():
    """Install task-owned local storage and persist verified guest settings."""
    for _, ip, _, _ in NODES:
        text = 'runtime-endpoint: unix:///run/containerd/containerd.sock\nimage-endpoint: unix:///run/containerd/containerd.sock\ntimeout: 10\n'
        code = 'from pathlib import Path; Path("/etc/crictl.yaml").write_text(' + repr(text) + ')'
        ssh_node(ip, 'sudo python3 -c ' + shlex.quote(code))
    code = 'from pathlib import Path; Path("/etc/modules-load.d/cityverse-gtp5g.conf").write_text("gtp5g\\n")'
    ssh_node(13, 'sudo python3 -c ' + shlex.quote(code))
    ssh_node(12, 'sudo install -d -m 0770 -o 999 -g 999 /var/lib/cityverse-mongodb')
    encoded = base64.b64encode(Path(__file__).with_name('lab-storage.yaml').read_bytes()).decode()
    code = 'import base64; from pathlib import Path; Path("/tmp/cityverse-storage.yaml").write_bytes(base64.b64decode(' + repr(encoded) + '))'
    ssh_node(11, 'python3 -c ' + shlex.quote(code))
    kubectl = 'sudo kubectl --kubeconfig=/etc/kubernetes/admin.conf '
    print(ssh_node(11, kubectl + 'apply --dry-run=server -f /tmp/cityverse-storage.yaml'))
    print(ssh_node(11, kubectl + 'apply -f /tmp/cityverse-storage.yaml'))
    ssh_node(11, kubectl + 'create namespace free5gc-onprem --dry-run=client -o yaml | ' + kubectl + 'apply -f -')
    ssh_node(11, kubectl + 'label namespace free5gc-onprem cityverse.io/platform=kubeadm --overwrite')


def stop_lab():
    """Gracefully power off only the four named guests; retain every disk/key."""
    for name, ip, _, _ in reversed(NODES):
        pidfile = CACHE / (name + '.pid')
        if pidfile.exists() and Path('/proc/' + pidfile.read_text().strip()).exists():
            ssh_node(ip, 'sudo shutdown -h +1')
            print(name + ': guest shutdown scheduled in one minute; disk retained')
    pidfile = CACHE / 'api-relay.pid'
    if pidfile.exists():
        pid = int(pidfile.read_text().strip())
        command = Path('/proc/' + str(pid) + '/cmdline')
        if command.exists() and str(Path(__file__).resolve()).encode() in command.read_bytes() and b'\x00relay\x00' in command.read_bytes():
            os.kill(pid, signal.SIGTERM)
            print('Stopped task-owned loopback API relay')


def check_ran_networks():
    """Host-admin namespace checks; NOT UE TUN/PDU-session evidence."""
    code = '''import json,subprocess
tasks=subprocess.check_output(['ctr','-n','k8s.io','tasks','ls'],text=True).splitlines()[1:]
results=[]
for line in tasks:
 fields=line.split()
 if len(fields)<2: continue
 info=json.loads(subprocess.check_output(['ctr','-n','k8s.io','containers','info',fields[0]],text=True))
 name=info.get('Labels',{}).get('io.kubernetes.container.name','')
 if not name.startswith('gnb-'): continue
 index=['embb','urllc','mmtc','v2x'].index(name[4:])+1
 for interface,destination in [('n2','172.22.2.10'),('n3','172.22.'+str(30+index)+'.10')]:
  result=subprocess.run(['nsenter','-t',fields[1],'-n','--','ping','-I',interface,'-c','2','-W','2',destination],capture_output=True,text=True)
  results.append({'container':name,'interface':interface,'destination':destination,'exit':result.returncode,'output':result.stdout[-200:],'error':result.stderr[-200:]})
print(json.dumps({'check':'host-admin network namespace ICMP; not UE traffic','results':results},indent=2))
if len(results)!=8 or any(item['exit'] for item in results): raise SystemExit(1)
'''
    print(ssh_node(14, 'sudo python3 -c ' + shlex.quote(code)))


def check_core_networks():
    """Read-only N4/N6 and representative cross-slice connectivity observations."""
    names = ['embb', 'urllc', 'mmtc', 'v2x']
    checks = {
        12: [{'container': 'smf', 'interface': 'n4', 'destination': '172.22.4.' + str(21+i), 'expected': 'reachable'} for i in range(4)],
        13: [{'container': 'upf-' + name, 'interface': 'n6', 'destination': '172.22.' + str(61+i) + '.20', 'expected': 'reachable'} for i, name in enumerate(names)] +
            [{'container': 'upf-embb', 'interface': 'n6', 'destination': '172.22.62.20', 'expected': 'unreachable', 'crossSlice': True}],
        14: [{'container': 'gnb-embb', 'interface': 'n3', 'destination': '172.22.32.10', 'expected': 'unreachable', 'crossSlice': True}],
    }
    combined = []
    for ip, targets in checks.items():
        code = 'targets=' + repr(targets) + '\n' + '''import json,subprocess
tasks=subprocess.check_output(['ctr','-n','k8s.io','tasks','ls'],text=True).splitlines()[1:]
pids={}
for line in tasks:
 fields=line.split()
 if len(fields)<2: continue
 info=json.loads(subprocess.check_output(['ctr','-n','k8s.io','containers','info',fields[0]],text=True))
 name=info.get('Labels',{}).get('io.kubernetes.container.name','')
 if name: pids[name]=fields[1]
results=[]
for target in targets:
 result=dict(target)
 if target['container'] not in pids:
  result['error']='container not found';results.append(result);continue
 prefix=['nsenter','-t',pids[target['container']],'-n','--']
 for key,args in [('route',['ip','-j','route','get',target['destination']]),('boundRoute',['ip','-j','route','get',target['destination'],'oif',target['interface']]),('ping',['ping','-I',target['interface'],'-c','2','-W','2',target['destination']])]:
  observed=subprocess.run(prefix+args,capture_output=True,text=True)
  result[key]={'exit':observed.returncode,'stdout':observed.stdout,'stderr':observed.stderr}
 results.append(result)
print(json.dumps(results))
'''
        observed = json.loads(ssh_node(ip, 'sudo python3 -c ' + shlex.quote(code)))
        combined.extend({'node': '192.168.240.' + str(ip), **item} for item in observed)
    report = {'check': 'host-admin namespace route/ICMP; not UE/PDU evidence or security-isolation proof', 'results': combined}
    (CACHE / 'core-network-checks.json').write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    if len(combined) != 10 or any('error' in item for item in combined):
        raise SystemExit('network observation incomplete')


def build_gtp5g():
    loaded = ssh_node(13, 'cat /sys/module/gtp5g/version 2>/dev/null || true').strip()
    if loaded and loaded != GTP5G_VERSION:
        raise SystemExit('Different gtp5g module loaded; explicit clean-workload maintenance required, never hot-unload here')
    if loaded and ssh_node(13, 'cat /proc/gtp5g/qos').strip() != 'QoS Enable: 0':
        raise SystemExit('Active QoS gate; do not provision during a policy test')
    print('installing UPF guest build dependencies', flush=True)
    ssh_node(13, 'sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y build-essential git libmnl-dev linux-headers-$(uname -r)')
    print('building official pinned gtp5g v' + GTP5G_VERSION, flush=True)
    ssh_node(13, 'test -d ' + GTP5G_SOURCE + ' || git clone --depth 1 --branch v' + GTP5G_VERSION + ' https://github.com/free5gc/gtp5g.git ' + GTP5G_SOURCE)
    if ssh_node(13, 'git -C ' + GTP5G_SOURCE + ' rev-parse HEAD').strip() != GTP5G_COMMIT:
        raise SystemExit('Official gtp5g source revision mismatch')
    if ssh_node(13, 'git -C ' + GTP5G_SOURCE + ' status --porcelain').strip():
        raise SystemExit('Refusing modified official gtp5g source')
    ssh_node(13, 'cd ' + GTP5G_SOURCE + ' && make -j2')
    if loaded:
        candidate = ssh_node(13, 'modinfo -F srcversion ' + GTP5G_SOURCE + '/gtp5g.ko').strip()
        if candidate != ssh_node(13, 'cat /sys/module/gtp5g/srcversion').strip():
            raise SystemExit('Built/loaded gtp5g mismatch; explicit maintenance required')
    ssh_node(13, 'cd ' + GTP5G_SOURCE + ' && sudo make install')
    if (ssh_node(13, 'modinfo -F version gtp5g').strip() != GTP5G_VERSION or
            ssh_node(13, 'cat /sys/module/gtp5g/version').strip() != GTP5G_VERSION or
            ssh_node(13, 'cat /proc/gtp5g/qos').strip() != 'QoS Enable: 0'):
        raise SystemExit('Installed/loaded module or default QoS readback mismatch')
    ssh_node(11, 'sudo kubectl --kubeconfig=/etc/kubernetes/admin.conf label node cv5g-upf cityverse.io/gtp5g-ready=true --overwrite')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['create', 'ssh', 'init', 'gtp5g', 'repair-packages', 'relay', 'start-relay', 'configure', 'multus', 'stop', 'check-ran-networks', 'check-core-networks'])
    parser.add_argument('--node', type=int, choices=[11, 12, 13, 14])
    parser.add_argument('--command')
    args = parser.parse_args()
    if args.action == 'create':
        create()
    elif args.action == 'init':
        init_cluster()
    elif args.action == 'gtp5g':
        build_gtp5g()
    elif args.action == 'repair-packages':
        repair_packages()
    elif args.action == 'relay':
        api_relay()
    elif args.action == 'start-relay':
        start_relay()
    elif args.action == 'configure':
        configure_lab()
    elif args.action == 'multus':
        install_multus()
    elif args.action == 'stop':
        stop_lab()
    elif args.action == 'check-ran-networks':
        check_ran_networks()
    elif args.action == 'check-core-networks':
        check_core_networks()
    else:
        print(ssh_node(args.node, args.command))
