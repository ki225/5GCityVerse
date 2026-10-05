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
import secrets
import re
import yaml

CACHE = Path('/mnt/d/projects/5GCityVerse/.cache/kubeadm-lab')
PROC_ROOT = Path('/proc')
MEMINFO = Path('/proc/meminfo')
NODES = [('cv5g-cp', 11, 3072, 4), ('cv5g-upf', 13, 2048, 2), ('cv5g-ran', 14, 3072, 4)]
NODE_SLOTS = {'cv5g-cp': 1, 'cv5g-upf': 3, 'cv5g-ran': 4}
VM_HEADROOM_MIB = 2048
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


def owned_pid(pidfile, role, name=None, disk=None):
    """Reject stale or reused PIDs; a PID alone never proves lab ownership."""
    if not pidfile.exists() and not pidfile.is_symlink():
        return None
    if not pidfile.is_file() or pidfile.is_symlink():
        raise SystemExit('invalid lab PID file: ' + pidfile.name)
    raw = pidfile.read_text().strip()
    if not raw.isdecimal() or int(raw) <= 1:
        raise SystemExit('invalid lab PID: ' + pidfile.name)
    proc = PROC_ROOT / raw
    if not proc.exists():
        raise SystemExit('stale lab PID file: ' + pidfile.name)
    try:
        argv = [part.decode() for part in (proc / 'cmdline').read_bytes().split(b'\x00') if part]
    except (OSError, UnicodeError):
        raise SystemExit('unreadable lab PID owner: ' + pidfile.name) from None
    script = str(Path(__file__).resolve())
    if role == 'relay':
        valid = (len(argv) == 3 and Path(argv[0]).resolve() == Path(sys.executable).resolve()
                 and argv[1:] == [script, 'relay'])
    elif role == 'vm':
        valid = (argv and Path(argv[0]).name == 'qemu-system-x86_64'
                 and any(argv[i:i+2] == ['-name', name] for i in range(len(argv)-1))
                 and any(argv[i:i+2] == ['-pidfile', str(pidfile)] for i in range(len(argv)-1))
                 and any(argv[i] == '-drive' and ('file=' + str(disk) + ',') in argv[i+1]
                         for i in range(len(argv)-1)))
    else:
        raise ValueError('unknown lab PID role')
    if not valid:
        raise SystemExit('lab PID belongs to another process: ' + pidfile.name)
    return int(raw)


def refuse_unclaimed_vm(disk):
    """An absent PID file must not authorize a second writer of one qcow2."""
    for proc in PROC_ROOT.iterdir():
        if not proc.name.isdecimal():
            continue
        try:
            argv = [part.decode() for part in (proc / 'cmdline').read_bytes().split(b'\x00') if part]
        except (OSError, UnicodeError):
            continue
        if (argv and Path(argv[0]).name == 'qemu-system-x86_64'
                and any(argv[i] == '-drive' and ('file=' + str(disk) + ',') in argv[i+1]
                        for i in range(len(argv)-1))):
            raise SystemExit('unclaimed lab VM disk owner: ' + disk.name)


def available_memory_mib():
    rows = MEMINFO.read_text().splitlines()
    matches = [row for row in rows if row.startswith('MemAvailable:')]
    if len(matches) != 1:
        raise SystemExit('MemAvailable unavailable')
    parts = matches[0].split()
    if len(parts) != 3 or parts[2] != 'kB' or not parts[1].isdecimal():
        raise SystemExit('MemAvailable invalid')
    return int(parts[1]) // 1024


def preflight_create():
    """Check the full four-VM set before changing host networking or files."""
    states = {}
    for name, _, _, _ in NODES:
        files = [CACHE / (name + suffix) for suffix in
                 ('.qcow2', '-user.yaml', '-meta.yaml', '-network.yaml', '-seed.img')]
        present = [path.exists() for path in files]
        if any(path.is_symlink() for path in files) or (any(present) and not all(present)):
            raise SystemExit('partial or linked lab guest files: ' + name)
        states[name] = owned_pid(CACHE / (name + '.pid'), 'vm', name, files[0])
        if states[name] is None:
            refuse_unclaimed_vm(files[0])
    required = sum(memory for name, _, memory, _ in NODES if states[name] is None) + VM_HEADROOM_MIB
    if any(value is None for value in states.values()) and available_memory_mib() < required:
        raise SystemExit('insufficient WSL MemAvailable for all pending lab guests plus headroom')
    return states


def verify_retained_identity(manifest_path, expected_manifest_sha256):
    """Read-only, exact disk/seed identity check for the three retained guests.

    The expected manifest digest must come from an independent review. This
    check does not authorize booting guests or claim their workloads are fenced.
    """
    def digest(path):
        if path.is_symlink() or not path.is_file():
            raise SystemExit('retained identity file missing or linked: ' + path.name)
        with path.open('rb') as stream:
            return hashlib.file_digest(stream, 'sha256').hexdigest()

    if (not isinstance(expected_manifest_sha256, str)
            or len(expected_manifest_sha256) != 64
            or any(char not in '0123456789abcdef' for char in expected_manifest_sha256)):
        raise SystemExit('reviewed retained identity manifest SHA256 required')
    if manifest_path is None:
        raise SystemExit('reviewed retained identity manifest required')
    manifest_path = Path(manifest_path)
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise SystemExit('retained identity file missing or linked: ' + manifest_path.name)
    manifest_raw = manifest_path.read_bytes()
    if hashlib.sha256(manifest_raw).hexdigest() != expected_manifest_sha256:
        raise SystemExit('retained identity manifest SHA256 drift')
    try:
        manifest = json.loads(manifest_raw)
    except (UnicodeError, ValueError):
        raise SystemExit('retained identity manifest invalid') from None
    names = {name for name, _, _, _ in NODES}
    if (not isinstance(manifest, dict)
            or set(manifest) != {'schemaVersion', 'guests'}
            or manifest['schemaVersion'] != 'cityverse.kvm-retained-identity/v1'
            or not isinstance(manifest['guests'], dict)
            or set(manifest['guests']) != names):
        raise SystemExit('retained identity manifest guest set invalid')
    observed = {}
    for name, _, _, _ in NODES:
        expected = manifest['guests'][name]
        if (not isinstance(expected, dict)
                or set(expected) != {'diskSha256', 'seedSha256'}
                or any(not isinstance(value, str) or len(value) != 64
                       or any(char not in '0123456789abcdef' for char in value)
                       for value in expected.values())):
            raise SystemExit('retained identity manifest entry invalid: ' + name)
        disk = digest(CACHE / (name + '.qcow2'))
        seed = digest(CACHE / (name + '-seed.img'))
        if disk != expected['diskSha256'] or seed != expected['seedSha256']:
            raise SystemExit('retained guest disk/seed identity drift: ' + name)
        observed[name] = {'diskSha256': disk, 'seedSha256': seed}
    return {'schemaVersion': 'cityverse.kvm-retained-identity-readback/v1',
            'reviewedManifestSha256': expected_manifest_sha256, 'guests': observed,
            'workloadFence': 'unverified', 'startupAuthorized': False}


def recovery_preboot(manifest_path, expected_manifest_sha256):
    """Fail closed: retained identity cannot stop kubelet on a booted guest."""
    verify_retained_identity(manifest_path, expected_manifest_sha256)
    raise SystemExit('recovery preboot blocked: no independently verified no-workload startup fence')


def _qemu_img(*args):
    result = subprocess.run(['qemu-img', *args], capture_output=True, text=True)
    if result.returncode:
        raise SystemExit('qemu-img recovery preparation failed')
    return result.stdout


def _assert_recovery_guests_off():
    """Stale PID files may remain, but no retained QEMU process may be live."""
    if not PROC_ROOT.is_dir():
        raise SystemExit('recovery process inventory unavailable')
    names = {name for name, _, _, _ in NODES}
    for name in names:
        pidfile = CACHE / (name + '.pid')
        if pidfile.exists() or pidfile.is_symlink():
            if pidfile.is_symlink() or not pidfile.is_file():
                raise SystemExit('recovery VM PID file invalid: ' + name)
            raw = pidfile.read_text().strip()
            if not raw.isdecimal() or int(raw) <= 1:
                raise SystemExit('recovery VM PID file invalid: ' + name)
            if (PROC_ROOT / raw).exists():
                raise SystemExit('recovery VM PID still live: ' + name)
    for proc in PROC_ROOT.iterdir():
        if not proc.name.isdecimal():
            continue
        try:
            argv = [part.decode() for part in (proc / 'cmdline').read_bytes().split(b'\x00') if part]
        except (OSError, UnicodeError):
            raise SystemExit('recovery process inventory incomplete') from None
        # QEMU supports multiple equivalent -name/-drive syntaxes (and blockdev
        # JSON). Rather than parsing a mutable CLI, require this dedicated host
        # to have no QEMU VM at all during source verification and overlay prep.
        if argv and Path(argv[0]).name.startswith(('qemu-system-', 'qemu-kvm')):
            raise SystemExit('recovery retained guest still running or QEMU ownership ambiguous')


def prepare_recovery_overlays(manifest_path, reviewed_sha256, recovery_id, *, apply=False):
    """Describe a blocked COW recovery plan without changing the lab host.

    Applying overlays is disabled until an independently verified host snapshot
    and path-pinning protocol exists. Hash/process checks followed by qemu-img
    path opens cannot establish that the bytes inspected are the bytes used.
    """
    if apply:
        raise SystemExit('recovery overlay apply blocked: no verified source snapshot and path-pinning protocol')
    if not isinstance(recovery_id, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,63}', recovery_id):
        raise SystemExit('recovery ID invalid')
    if (not isinstance(reviewed_sha256, str) or len(reviewed_sha256) != 64
            or any(char not in '0123456789abcdef' for char in reviewed_sha256)):
        raise SystemExit('reviewed recovery source manifest SHA256 required')
    if manifest_path is None:
        raise SystemExit('reviewed recovery source manifest required')
    manifest_path = Path(manifest_path)
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise SystemExit('recovery source manifest missing or linked')
    raw = manifest_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != reviewed_sha256:
        raise SystemExit('recovery source manifest SHA256 drift')
    try:
        source = json.loads(raw)
    except (UnicodeError, ValueError):
        raise SystemExit('recovery source manifest invalid') from None
    names = [name for name, _, _, _ in NODES]
    if (not isinstance(source, dict) or set(source) != {'schemaVersion', 'backing', 'guests'}
            or source['schemaVersion'] != 'cityverse.kvm-recovery-sources/v1'
            or not isinstance(source['backing'], dict)
            or set(source['backing']) != {'sha256'}
            or not isinstance(source['guests'], dict)
            or set(source['guests']) != set(names)):
        raise SystemExit('recovery source manifest shape invalid')
    def expected_hash(value):
        return (isinstance(value, str) and len(value) == 64
                and all(char in '0123456789abcdef' for char in value))
    if not expected_hash(source['backing']['sha256']):
        raise SystemExit('recovery backing hash invalid')
    for name in names:
        row = source['guests'][name]
        if (not isinstance(row, dict) or set(row) != {'diskSha256', 'seedSha256'}
                or any(not expected_hash(value) for value in row.values())):
            raise SystemExit('recovery guest hash invalid: ' + name)
    if CACHE.is_symlink() or not CACHE.is_dir():
        raise SystemExit('recovery workspace missing or linked')
    paths = {'backing': CACHE / 'jammy.img',
             **{name: (CACHE / (name + '.qcow2'), CACHE / (name + '-seed.img'))
                for name in names}}
    def file_hash(path):
        if path.is_symlink() or not path.is_file():
            raise SystemExit('recovery source missing or linked: ' + path.name)
        with path.open('rb') as stream:
            return hashlib.file_digest(stream, 'sha256').hexdigest()
    def assert_source_identity():
        if file_hash(paths['backing']) != source['backing']['sha256']:
            raise SystemExit('recovery backing identity drift')
        for name in names:
            disk, seed = paths[name]
            if (file_hash(disk) != source['guests'][name]['diskSha256']
                    or file_hash(seed) != source['guests'][name]['seedSha256']):
                raise SystemExit('recovery guest disk/seed identity drift: ' + name)
    assert_source_identity()
    root = CACHE / 'recovery-overlays'
    target = root / recovery_id
    if root.is_symlink() or target.is_symlink() or target.exists():
        raise SystemExit('recovery overlay path already exists or linked')
    plan = {'schemaVersion': 'cityverse.kvm-recovery-overlay-plan/v1',
            'reviewedSourceManifestSha256': reviewed_sha256,
            'recoveryId': recovery_id,
            'sourceState': 'byte-verified-at-read-time',
            'overlayState': 'not-created',
            'overlays': {name: str(target / (name + '.qcow2')) for name in names},
            'offlineGuestServiceSuppression': {
                'state': 'unverified',
                'inspect': ['enabled kubelet/containerd and other NF autostart units',
                            'static Pod manifests and restart mechanisms'],
                'required': ['mask all discovered workload launchers in overlays',
                             'verify masks and base-disk hashes after offline edit']},
            'isolatedBoot': {'state': 'not_authorized', 'network': 'no NIC before service proof',
                             'required': ['independent no-workload process readback',
                                          'separate reviewed ingress fence']},
            'startupAuthorized': False}
    return plan


def create():
    if os.geteuid() != 0:
        raise SystemExit('Run as WSL root')
    states = preflight_create()
    image = CACHE / 'jammy.img'
    expected = next(line.split()[0] for line in (CACHE / 'SHA256SUMS').read_text().splitlines() if line.endswith('jammy-server-cloudimg-amd64.img'))
    with image.open('rb') as source:
        if hashlib.file_digest(source, 'sha256').hexdigest() != expected:
            raise SystemExit('Ubuntu cloud image checksum mismatch')
    CACHE.mkdir(parents=True, exist_ok=True)
    key = CACHE / 'id_ed25519'
    if not key.exists():
        run('ssh-keygen', '-t', 'ed25519', '-N', '', '-f', str(key), '-C', 'cityverse-kubeadm-lab')
    public_key = key.with_suffix('.pub').read_text().strip()
    prepare_network()
    for name, ip, memory, cpus in NODES:
        # Keep the retained guests' original tap names and NIC MAC addresses.
        index = NODE_SLOTS[name]
        disk = CACHE / (name + '.qcow2')
        if not disk.exists():
            run('qemu-img', 'create', '-f', 'qcow2', '-F', 'qcow2', '-b', str(image), str(disk), '24G')
        user = CACHE / (name + '-user.yaml')
        meta = CACHE / (name + '-meta.yaml')
        network = CACHE / (name + '-network.yaml')
        seed = CACHE / (name + '-seed.img')
        if not seed.exists():
            user.write_text('#cloud-config\n' + yaml.safe_dump(cloud_config(name, ip, public_key)))
            meta.write_text(yaml.safe_dump({'instance-id': name + '-v1', 'local-hostname': name}))
            network.write_text(yaml.safe_dump(network_config(index, ip)))
            run('cloud-localds', '--network-config=' + str(network), str(seed), str(user), str(meta))
        pid = CACHE / (name + '.pid')
        if states[name] is not None:
            if owned_pid(pid, 'vm', name, disk) != states[name]:
                raise SystemExit('lab VM owner changed: ' + name)
            print(name + ' already running')
            continue
        if pid.exists() or pid.is_symlink():
            raise SystemExit('lab VM PID appeared before launch: ' + name)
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
    ssh_node(11, kubectl + 'taint node cv5g-cp node-role.kubernetes.io/control-plane- || true')
    for name, role in [('cv5g-cp', 'core'), ('cv5g-upf', 'upf'), ('cv5g-ran', 'ran')]:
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
    matched_memory = 0
    for doc in docs:
        if doc and doc.get('kind') == 'DaemonSet':
            pod = doc['spec']['template']['spec']
            for container in pod.get('containers', []) + pod.get('initContainers', []):
                container['image'] = MULTUS_IMAGE
                if container.get('name') == 'kube-multus':
                    limits = container.get('resources', {}).get('limits', {})
                    if limits.get('memory') != '50Mi':
                        raise ValueError('unexpected Multus memory limit')
                    limits['memory'] = '256Mi'
                    matched_memory += 1
            for init in pod.get('initContainers', []):
                if init.get('name') == 'install-multus-binary':
                    if init.get('command') != OLD_MULTUS_INSTALLER_COMMAND:
                        raise ValueError('unexpected Multus installer command shape')
                    init['command'] = list(MULTUS_INSTALLER_COMMAND)
                    matched += 1
    if matched != 1:
        raise ValueError('expected exactly one Multus installer command, found ' + str(matched))
    if matched_memory != 1:
        raise ValueError('expected exactly one Multus memory limit, found ' + str(matched_memory))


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
    if owned_pid(pidfile, 'relay') is not None:
        print('API relay already running')
        return
    try:
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 16443))
    except OSError:
        raise SystemExit('loopback API relay port already owned') from None
    try:
        with socket.create_connection(('192.168.240.11', 6443), timeout=2):
            pass
    except OSError:
        raise SystemExit('control-plane API target unavailable; relay not started') from None
    with (CACHE / 'api-relay.log').open('a') as log:
        proc = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), 'relay'],
                                stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
    pidfile.write_text(str(proc.pid))
    print('Started loopback API relay on 127.0.0.1:16443')


def configure_qos_persistence():
    """Install the boot gate only; live QoS changes require separate maintenance."""
    loaded = ssh_node(13, 'cat /sys/module/gtp5g/version 2>/dev/null || true').strip()
    if not loaded:
        # configure may precede gtp5g on a fresh node: do not block kubeadm
        # startup with a required service whose module has not been installed.
        print('QoS boot gate deferred until verified gtp5g installation', flush=True)
        return False
    if loaded != GTP5G_VERSION:
        raise SystemExit('QoS boot gate requires loaded pinned gtp5g module')
    files = [('gtp5g_qos.py', '/usr/local/libexec/cityverse-gtp5g-qos.py'),
             ('cityverse-gtp5g-qos.service', '/etc/systemd/system/cityverse-gtp5g-qos.service')]
    for local, remote in files:
        encoded = base64.b64encode(Path(__file__).with_name(local).read_bytes()).decode()
        code = ('import base64; from pathlib import Path; p=Path(' + repr(remote) + '); '
                'p.parent.mkdir(parents=True, exist_ok=True); '
                'p.with_suffix(p.suffix+".before-cityverse-qos").write_bytes(p.read_bytes()) if p.exists() else None; '
                'p.write_bytes(base64.b64decode(' + repr(encoded) + ')); p.chmod(0o644)')
        ssh_node(13, 'sudo python3 -c ' + shlex.quote(code))
    ssh_node(13, 'sudo systemctl daemon-reload')
    ssh_node(13, 'sudo systemctl enable cityverse-gtp5g-qos.service')
    return True


def configure_lab():
    """Install task-owned local storage and persist verified guest settings."""
    for _, ip, _, _ in NODES:
        text = 'runtime-endpoint: unix:///run/containerd/containerd.sock\nimage-endpoint: unix:///run/containerd/containerd.sock\ntimeout: 10\n'
        code = 'from pathlib import Path; Path("/etc/crictl.yaml").write_text(' + repr(text) + ')'
        ssh_node(ip, 'sudo python3 -c ' + shlex.quote(code))
    code = 'from pathlib import Path; Path("/etc/modules-load.d/cityverse-gtp5g.conf").write_text("gtp5g\\n")'
    ssh_node(13, 'sudo python3 -c ' + shlex.quote(code))
    configure_qos_persistence()
    ssh_node(11, 'sudo install -d -m 0770 -o 999 -g 999 /var/lib/cityverse-mongodb /var/lib/cityverse-af-callback')
    encoded = base64.b64encode(Path(__file__).with_name('lab-storage.yaml').read_bytes()).decode()
    code = 'import base64; from pathlib import Path; Path("/tmp/cityverse-storage.yaml").write_bytes(base64.b64decode(' + repr(encoded) + '))'
    ssh_node(11, 'python3 -c ' + shlex.quote(code))
    kubectl = 'sudo kubectl --kubeconfig=/etc/kubernetes/admin.conf '
    ssh_node(11, kubectl + 'taint node cv5g-cp node-role.kubernetes.io/control-plane- || true')
    for name, role in [('cv5g-cp', 'core'), ('cv5g-upf', 'upf'), ('cv5g-ran', 'ran')]:
        ssh_node(11, kubectl + 'label node ' + name + ' cityverse.io/role=' + role + ' --overwrite')
    print(ssh_node(11, kubectl + 'apply --dry-run=server -f /tmp/cityverse-storage.yaml'))
    print(ssh_node(11, kubectl + 'apply -f /tmp/cityverse-storage.yaml'))
    ssh_node(11, kubectl + 'create namespace free5gc-onprem --dry-run=client -o yaml | ' + kubectl + 'apply -f -')
    ssh_node(11, kubectl + 'label namespace free5gc-onprem cityverse.io/platform=kubeadm --overwrite')


def capture_key_document(key):
    """Build the one-time capture authentication Secret without exposing bytes."""
    if not isinstance(key, bytes) or len(key) != 32:
        raise ValueError('capture key must be exactly 32 random bytes')
    return {'apiVersion': 'v1', 'kind': 'Secret',
            'metadata': {'name': 'cityverse-policy-capture-key', 'namespace': 'free5gc-onprem',
                         'labels': {'app.kubernetes.io/part-of': 'cityverse',
                                    'cityverse.io/lifecycle': 'explicit-commissioning'}},
            'type': 'Opaque', 'immutable': True,
            'data': {'key': base64.b64encode(key).decode()}}


def provision_capture_key():
    """Explicitly commission, validate, and never rotate the capture key."""
    kubectl = 'sudo kubectl --kubeconfig=/etc/kubernetes/admin.conf '
    existing = ssh_node(11, kubectl + '-n free5gc-onprem get secret cityverse-policy-capture-key -o json --ignore-not-found')
    if existing.strip():
        document = json.loads(existing)
        encoded = document.get('data', {}).get('key')
        try:
            decoded = base64.b64decode(encoded, validate=True)
        except (TypeError, ValueError):
            raise SystemExit('existing capture key Secret is malformed; refusing replacement') from None
        if document.get('immutable') is not True or len(decoded) != 32:
            raise SystemExit('existing capture key Secret violates immutable 32-byte contract; refusing replacement')
        print(json.dumps({'secret': 'cityverse-policy-capture-key', 'status': 'retained',
                          'uid': document['metadata']['uid'], 'sha256': hashlib.sha256(decoded).hexdigest()}))
        return
    key = secrets.token_bytes(32)
    manifest = json.dumps(capture_key_document(key))
    ssh_node(11, kubectl + 'create -f -', input=manifest)
    observed = json.loads(ssh_node(11, kubectl + '-n free5gc-onprem get secret cityverse-policy-capture-key -o json'))
    decoded = base64.b64decode(observed.get('data', {}).get('key'), validate=True)
    if observed.get('immutable') is not True or decoded != key:
        raise SystemExit('capture key Secret readback mismatch')
    print(json.dumps({'secret': 'cityverse-policy-capture-key', 'status': 'created',
                      'uid': observed['metadata']['uid'], 'sha256': hashlib.sha256(decoded).hexdigest()}))


def stop_lab():
    """Gracefully power off only the named guests; retain every disk/key."""
    owners = {name: owned_pid(CACHE / (name + '.pid'), 'vm', name,
                              CACHE / (name + '.qcow2')) for name, _, _, _ in NODES}
    relay = owned_pid(CACHE / 'api-relay.pid', 'relay')
    for name, ip, _, _ in reversed(NODES):
        if owners[name] is not None:
            if owned_pid(CACHE / (name + '.pid'), 'vm', name,
                         CACHE / (name + '.qcow2')) != owners[name]:
                raise SystemExit('lab VM owner changed before stop: ' + name)
            ssh_node(ip, 'sudo shutdown -h +1')
            print(name + ': guest shutdown scheduled in one minute; disk retained')
    if relay is not None:
        if owned_pid(CACHE / 'api-relay.pid', 'relay') != relay:
            raise SystemExit('lab relay owner changed before stop')
        os.kill(relay, signal.SIGTERM)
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
    report = json.loads(ssh_node(14, 'sudo python3 -c ' + shlex.quote(code)))
    print(json.dumps(report, indent=2))
    return report


def check_core_networks():
    """Read-only N4/N6 and representative cross-slice connectivity observations."""
    names = ['embb', 'urllc', 'mmtc', 'v2x']
    checks = {
        11: [{'container': 'smf', 'interface': 'n4', 'destination': '172.22.4.' + str(21+i), 'expected': 'reachable'} for i in range(4)],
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
    for item in combined:
        expected_exit = 0 if item['expected'] == 'reachable' else 1
        if item['ping']['exit'] != expected_exit:
            raise SystemExit('network observation result mismatch')
    return report


def full_preflight():
    """Combine bounded namespace checks; this is still not UE traffic evidence."""
    ran = check_ran_networks()
    core = check_core_networks()
    print(json.dumps({'preflight': 'passed', 'hostPrerequisites': 'passed',
                      'routeVerification': 'passed', 'crossPodConnectivity': 'passed',
                      'ranChecks': len(ran['results']), 'coreChecks': len(core['results']),
                      'trafficAcceptance': 'not_run'}, indent=2))


def build_gtp5g():
    # Never use this installer to reset an enabled live policy kernel. Disabling
    # QoS/module maintenance requires independently verified zero UE resources.
    # The QoS=0 check below is NOT proof of zero UEs: callers still need the
    # separate cold-node/maintenance procedure before invoking any rebuild.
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
    configure_qos_persistence()
    ssh_node(11, 'sudo kubectl --kubeconfig=/etc/kubernetes/admin.conf label node cv5g-upf cityverse.io/gtp5g-ready=true --overwrite')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['create', 'ssh', 'init', 'gtp5g', 'repair-packages', 'relay', 'start-relay', 'configure', 'capture-key', 'multus', 'stop', 'check-ran-networks', 'check-core-networks', 'full-preflight', 'verify-retained-identity', 'recovery-preboot', 'prepare-recovery-overlays'])
    parser.add_argument('--node', type=int, choices=[11, 13, 14])
    parser.add_argument('--command')
    parser.add_argument('--identity-manifest', type=Path)
    parser.add_argument('--identity-sha256')
    parser.add_argument('--recovery-id')
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    if args.action == 'create':
        create()
    elif args.action == 'verify-retained-identity':
        print(json.dumps(verify_retained_identity(args.identity_manifest,
                                                  args.identity_sha256), indent=2))
    elif args.action == 'recovery-preboot':
        recovery_preboot(args.identity_manifest, args.identity_sha256)
    elif args.action == 'prepare-recovery-overlays':
        print(json.dumps(prepare_recovery_overlays(args.identity_manifest,
            args.identity_sha256, args.recovery_id, apply=args.apply), indent=2))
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
    elif args.action == 'capture-key':
        provision_capture_key()
    elif args.action == 'multus':
        install_multus()
    elif args.action == 'stop':
        stop_lab()
    elif args.action == 'check-ran-networks':
        check_ran_networks()
    elif args.action == 'check-core-networks':
        check_core_networks()
    elif args.action == 'full-preflight':
        full_preflight()
    else:
        print(ssh_node(args.node, args.command))
