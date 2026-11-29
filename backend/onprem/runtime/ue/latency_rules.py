"""Pure desired-state rules of the segmented latency actuator (no I/O).

Input: the live topology (UE scenario position, serving gNB, gNB->UPF mapping,
UPF tier). Output: per Pod and interface the tc state it must hold. Every Pod
of a managed role gets a plan for all its managed interfaces, so a segment that
is no longer wanted is cleared rather than forgotten.

Segment placement (traffic UE -> gNB -> UPF -> central receiver and back):

  segment                    Pod  interface  direction  match
  access uplink              UE   ueTun0     uplink     root netem (PDU traffic only)
  access downlink            gNB  eth0       downlink   per UE: dst=UE Pod IP, UDP (UE<->gNB data plane)
  backhaul uplink            gNB  n3         uplink     per UPF: dst=UPF N3 IP
  backhaul+tier downlink     UPF  n3         downlink   per gNB: dst=gNB N3 IP
  tier uplink                UPF  n6         uplink     root netem

Delay, jitter and loss share one netem qdisc per segment. Own handles: root
netem cafd:, HTB root cafe: (unclassified traffic is sent directly), u32 filters
at prio 7. Class minor N (stable hash of the peer id, never of its address)
pairs with netem handle N: and filter 800::N; a filter is deleted and re-added
on apply because `tc filter replace` does not change an existing u32 match.
A root qdisc outside this namespace (not a kernel default) is foreign: never
replaced or deleted, reported as foreign-qdisc.
"""
from backend.onprem.domain.city.definitions import distance_m
from dataclasses import dataclass, field
import hashlib
import ipaddress
import json
import re

from backend.onprem.runtime.ue import latency_model as lm

MANAGED = {'ue': ('ueTun0',), 'gnb': ('eth0', 'n3'), 'upf': ('n3', 'n6')}
NETEM_LIMIT = 10000
HTB_RATE = '10gbit'
# Handle namespace owned by this feature: only these roots are ever replaced or deleted.
ROOT_NETEM_HANDLE = 'cafd:'
HTB_HANDLE = 'cafe:'
FILTER_PRIO = '7'
DEFAULT_ROOT_KINDS = ('noqueue', 'pfifo_fast', 'fq_codel', 'mq', 'pfifo', 'bfifo', 'fq')
FIRST_MINOR = 0x100
MAX_MINOR = 0xfff
UDP = 17


@dataclass(frozen=True)
class UeNode:
    ue_id: str
    pod: str | None
    pod_ip: str | None
    position: tuple | None          # scenario position (x, y) in metres; None when no scenario places the UE
    serving_gnb_id: str | None
    serving_upf_id: str | None = None   # observed SMF/kernel assignment, if different from bootstrap
    serving_session_keys: tuple = ()


@dataclass(frozen=True)
class GnbNode:
    gnb_id: str
    pod: str | None
    container: str | None
    position: tuple
    n3_ip: str
    upf_id: str | None


@dataclass(frozen=True)
class UpfNode:
    upf_id: str
    pod: str | None
    container: str | None
    tier: str
    position: tuple
    n3_ip: str


@dataclass(frozen=True)
class Topology:
    ues: tuple = ()
    gnbs: tuple = ()
    upfs: tuple = ()


@dataclass(frozen=True)
class Netem:
    delay_us: int
    jitter_us: int = 0
    loss_pct: float = 0.0


@dataclass(frozen=True)
class ClassRule:
    minor: int
    dst: str
    proto: int | None
    netem: Netem
    peer: str            # UE id, UPF id or gNB id the class shapes traffic towards
    segment: str


@dataclass(frozen=True)
class InterfacePlan:
    dev: str
    root: Netem | None = None
    classes: tuple = ()
    segment: str | None = None       # segment of a root netem
    wait: bool = False               # the device appears asynchronously (ueTun0 per PDU session)

    @property
    def mode(self):
        return 'root' if self.root is not None else 'classful' if self.classes else 'clear'


@dataclass(frozen=True)
class PodPlan:
    pod: str
    container: str
    role: str
    interfaces: tuple = field(default_factory=tuple)


def netem_for(model, delay_ms, loss_fraction=0.0):
    delay_us = round(delay_ms * 1000)
    return Netem(delay_us, round(delay_us * model.jitter_ratio), round(loss_fraction * 100, 4))


def _segment(name, pod, dev, direction, netem):
    return dict(segment=name, pod=pod, interface=dev, direction=direction, delayUs=netem.delay_us,
                jitterUs=netem.jitter_us, lossPct=netem.loss_pct)


def desired_state(model, topology):
    """(plans {pod: PodPlan}, ue records) for the whole topology; recomputed from scratch on every call."""
    gnbs = {g.gnb_id: g for g in topology.gnbs}
    upfs = {u.upf_id: u for u in topology.upfs}
    eth0 = {g.gnb_id: [] for g in topology.gnbs}
    routes = {g.gnb_id: {g.upf_id} & upfs.keys() for g in topology.gnbs}
    records = []
    ue_roots = {}
    for ue in sorted(topology.ues, key=lambda u: u.ue_id):
        gnb = gnbs.get(ue.serving_gnb_id)
        upf = upfs.get(ue.serving_upf_id or gnb.upf_id) if gnb is not None else None
        if gnb is not None and upf is not None:
            routes[gnb.gnb_id].add(upf.upf_id)
        reason = ('UE scenario position unavailable' if ue.position is None
                  else 'serving gNB unknown' if gnb is None
                  else 'serving gNB has no UPF' if upf is None
                  else 'UE Pod IP unavailable' if not ue.pod_ip else None)
        record = dict(ueId=ue.ue_id, pod=ue.pod, servingGnbId=ue.serving_gnb_id,
                      upfId=upf.upf_id if upf else None, tier=upf.tier if upf else None)
        if ue.serving_session_keys:
            record['sessionKeys'] = list(ue.serving_session_keys)
        if reason is not None:
            records.append(dict(record, reason=reason, rttMs=None, segments=[]))
            continue
        access_m = distance_m(ue.position, gnb.position)
        backhaul_m = distance_m(gnb.position, upf.position)
        access = netem_for(model, lm.access_ms(model, access_m), lm.access_loss(model, access_m))
        backhaul = netem_for(model, lm.backhaul_ms(model, backhaul_m))
        downlink = netem_for(model, lm.backhaul_ms(model, backhaul_m) + lm.tier_ms(model, upf.tier))
        tier = netem_for(model, lm.tier_ms(model, upf.tier))
        if ue.pod:
            ue_roots[ue.pod] = access
        eth0[gnb.gnb_id].append((ue, access))
        records.append(dict(record, reason=None, positionSource='scenario-definition', position=list(ue.position),
            accessM=round(access_m, 3), backhaulM=round(backhaul_m, 3),
            oneWayMs=round(lm.one_way_ms(model, access_m, backhaul_m, upf.tier), 4),
            rttMs=round(lm.rtt_ms(model, access_m, backhaul_m, upf.tier), 4),
            accessLossPct=round(lm.access_loss(model, access_m) * 100, 4),
            echoLossPct=round(lm.echo_loss(model, access_m) * 100, 4),
            segments=[_segment('access-uplink', ue.pod, 'ueTun0', 'uplink', access),
                      _segment('backhaul-uplink', gnb.pod, 'n3', 'uplink', backhaul),
                      _segment('tier-uplink', upf.pod, 'n6', 'uplink', tier),
                      _segment('backhaul-tier-downlink', upf.pod, 'n3', 'downlink', downlink),
                      _segment('access-downlink', gnb.pod, 'eth0', 'downlink', access)]))
    plans = {}
    for ue in topology.ues:
        if ue.pod:
            root = ue_roots.get(ue.pod)
            plans[ue.pod] = PodPlan(ue.pod, 'ue', 'ue', (InterfacePlan(
                'ueTun0', root, segment='access-uplink' if root else None, wait=True),))
    upf_n3 = {u.upf_id: [] for u in topology.upfs}
    for gnb in sorted(topology.gnbs, key=lambda g: g.gnb_id):
        peers = [upfs[key] for key in sorted(routes[gnb.gnb_id])]
        for upf in peers:
            upf_n3[upf.upf_id].append((gnb, upf))
        if not gnb.pod:
            continue
        access_classes = _classes(((ue.pod_ip, UDP, netem, ue.ue_id) for ue, netem in eth0[gnb.gnb_id]),
                                  'access-downlink')
        backhaul_classes = _classes(((upf.n3_ip, None, netem_for(model, lm.backhaul_ms(
            model, distance_m(gnb.position, upf.position))), upf.upf_id) for upf in peers), 'backhaul-uplink')
        plans[gnb.pod] = PodPlan(gnb.pod, gnb.container or gnb.gnb_id, 'gnb',
                                 (InterfacePlan('eth0', classes=access_classes), InterfacePlan('n3', classes=backhaul_classes)))
    for upf in sorted(topology.upfs, key=lambda u: u.upf_id):
        if not upf.pod:
            continue
        served = upf_n3[upf.upf_id]
        down = _classes(((gnb.n3_ip, None, netem_for(model, lm.backhaul_ms(model, distance_m(gnb.position, upf.position))
                          + lm.tier_ms(model, upf.tier)), gnb.gnb_id) for gnb, _ in served), 'backhaul-tier-downlink')
        tier = netem_for(model, lm.tier_ms(model, upf.tier)) if served else None
        plans[upf.pod] = PodPlan(upf.pod, upf.container or upf.upf_id, 'upf', (
            InterfacePlan('n3', classes=down), InterfacePlan('n6', tier, segment='tier-uplink' if tier else None)))
    return plans, records


def peer_minor(peer, taken):
    """Stable class minor for a peer id (UE / UPF / gNB id), independent of its address."""
    span = MAX_MINOR - FIRST_MINOR + 1
    start = int(hashlib.sha256(peer.encode()).hexdigest(), 16) % span
    for step in range(span):
        minor = FIRST_MINOR + (start + step) % span
        if minor not in taken:
            return minor
    raise ValueError('too many latency classes on one interface')


def _classes(rows, segment):
    rows = sorted(rows, key=lambda row: row[3])  # by peer id: minors never follow addresses
    if len({row[0] for row in rows}) != len(rows) or len({row[3] for row in rows}) != len(rows):
        raise ValueError('two latency peers share one destination address or id')
    taken, result = set(), []
    for dst, proto, netem, peer in rows:
        minor = peer_minor(peer, taken)
        taken.add(minor)
        result.append(ClassRule(minor, str(ipaddress.IPv4Address(dst)), proto, netem, peer, segment))
    return tuple(sorted(result, key=lambda r: r.minor))


def clear_plan(pod, container, role):
    return PodPlan(pod, container, role, tuple(InterfacePlan(dev, wait=False) for dev in MANAGED[role]))


# ---- tc command generation -------------------------------------------------

def _netem_args(netem):
    args = ['netem', 'limit', str(NETEM_LIMIT), 'delay', f'{netem.delay_us}us']
    if netem.jitter_us:
        args.append(f'{netem.jitter_us}us')
    if netem.loss_pct:
        args += ['loss', 'random', f'{netem.loss_pct:g}%']
    return args


def _filter_ref(dev, minor):
    return ['dev', dev, 'parent', HTB_HANDLE, 'protocol', 'ip', 'prio', FILTER_PRIO, 'handle', f'800::{minor:x}', 'u32']


def root_command(iface):
    """The root qdisc of an owned interface (root netem cafd: or htb cafe:); None for clear."""
    if iface.mode == 'root':
        return ['tc', 'qdisc', 'replace', 'dev', iface.dev, 'root', 'handle', ROOT_NETEM_HANDLE, *_netem_args(iface.root)]
    if iface.mode == 'classful':
        return ['tc', 'qdisc', 'replace', 'dev', iface.dev, 'root', 'handle', HTB_HANDLE, 'htb', 'default', '0',
                'direct_qlen', str(NETEM_LIMIT)]
    return None


def class_commands(dev, rule):
    """tc argv for one class. A u32 filter is deleted and re-added: `filter replace` keeps an existing match."""
    minor = f'{rule.minor:x}'
    match = ['match', 'ip', 'dst', rule.dst + '/32']
    if rule.proto is not None:
        match += ['match', 'ip', 'protocol', str(rule.proto), '0xff']
    return [
        ['tc', 'class', 'replace', 'dev', dev, 'parent', HTB_HANDLE, 'classid', HTB_HANDLE + minor, 'htb',
         'rate', HTB_RATE, 'ceil', HTB_RATE, 'quantum', '60000'],
        ['tc', 'qdisc', 'replace', 'dev', dev, 'parent', HTB_HANDLE + minor, 'handle', minor + ':', *_netem_args(rule.netem)],
        ['tc', 'filter', 'del', *_filter_ref(dev, rule.minor)],
        ['tc', 'filter', 'add', *_filter_ref(dev, rule.minor), *match, 'flowid', HTB_HANDLE + minor]]


def _quote(word):
    return word if re.fullmatch(r'[A-Za-z0-9_./:%+-]+', word) else "'" + word.replace("'", "'\\''") + "'"


def _line(argv):
    return ' '.join(_quote(word) for word in argv)


READBACK = ('for d in "$@"; do if ip link show dev "$d" >/dev/null 2>&1; then echo "== $d"; '
            'tc qdisc show dev "$d" || exit 1; echo "## filter"; tc filter show dev "$d" parent ' + HTB_HANDLE
            + ' 2>/dev/null || true; else echo "== $d missing"; fi; done\n')
_KNOWN_ROOTS = '|'.join([f'"netem {ROOT_NETEM_HANDLE}"', f'"htb {HTB_HANDLE}"']
                        + [f'"{kind} 0:"' for kind in DEFAULT_ROOT_KINDS] + ['""'])


def apply_script(plan):
    """One POSIX sh script bringing every managed interface of the Pod to its plan, then reading back.

    Only the feature's own root (netem cafd: / htb cafe:) or a kernel default root
    is ever replaced or deleted; any other root is reported as foreign-qdisc and
    left alone. Exit 0 only when every tc command succeeded.
    """
    lines = ['set -u', 'fail=0']
    for iface in plan.interfaces:
        dev = iface.dev
        lines.append(f'# {dev}: {iface.mode}')
        if iface.wait and iface.mode != 'clear':
            lines.append(f'i=0; while ! ip link show dev {dev} >/dev/null 2>&1; do i=$((i+1)); '
                         f'[ "$i" -le 50 ] || break; sleep 0.1; done')
        body = [f'qdiscs=$(tc qdisc show dev {dev}) || exit 1',
                """r=$(printf '%s\\n' "$qdiscs" | awk '$1 == "qdisc" && $4 == "root" {print $2, $3}')""",
                f'case "$r" in {_KNOWN_ROOTS}) own=1;; *) own=0; echo "foreign-qdisc {dev} $r" >&2; fail=1;; esac',
                'if [ "$own" = 1 ]; then']
        if iface.mode == 'clear':
            body.append(f'  case "$r" in "netem {ROOT_NETEM_HANDLE}"|"htb {HTB_HANDLE}") '
                        f'tc qdisc del dev {dev} root || fail=1;; esac')
        else:
            root = _line(root_command(iface)) + ' || fail=1'
            if iface.mode == 'classful':
                # HTB has no change operation: the classful root is replaced only when it is not already ours.
                body.append(f'  [ "$r" = "htb {HTB_HANDLE}" ] || {root}')
            else:
                body.append('  ' + root)
            for rule in iface.classes:
                for argv in class_commands(dev, rule):
                    body.append('  ' + _line(argv) + (' 2>/dev/null || true' if argv[2] == 'del' else ' || fail=1'))
            if iface.mode == 'classful':
                keep = ' ' + ' '.join(f'{HTB_HANDLE}{r.minor:x}' for r in iface.classes) + ' '
                body += [
                    f'  keep="{keep}"',
                    f'  for h in $(tc filter show dev {dev} parent {HTB_HANDLE} 2>/dev/null | '
                    f'sed -n "s/.* fh \\(800::[0-9a-f]*\\) .*/\\1/p"); do '
                    f'case "$keep" in *" {HTB_HANDLE}${{h#800::}} "*) ;; *) tc filter del dev {dev} parent {HTB_HANDLE} '
                    f'protocol ip prio {FILTER_PRIO} handle "$h" u32 || fail=1;; esac; done',
                    f'  for c in $(tc class show dev {dev} | awk \'$2=="htb" {{print $3}}\'); do '
                    f'case "$keep" in *" $c "*) ;; *) tc class del dev {dev} classid "$c" || fail=1;; esac; done']
        body.append('fi')
        lines.append(f'if ip link show dev {dev} >/dev/null 2>&1; then')
        lines += ['  ' + b for b in body]
        if iface.wait and iface.mode != 'clear':
            lines.append(f'else echo "{dev} absent" >&2; fail=1; fi')
        else:
            lines.append('fi')
    lines.append('set -- ' + ' '.join(i.dev for i in plan.interfaces))
    lines.append(READBACK.rstrip('\n'))
    lines.append('exit "$fail"')
    return '\n'.join(lines) + '\n'


def read_script(plan):
    return 'set -u\nset -- ' + ' '.join(i.dev for i in plan.interfaces) + '\n' + READBACK


# ---- readback parsing and comparison --------------------------------------

_TIME = re.compile(r'^([0-9.]+)(s|ms|us|ns)$')
_SCALE = {'s': 1_000_000, 'ms': 1000, 'us': 1, 'ns': 0.001}


def _us(token):
    match = _TIME.match(token or '')
    return None if match is None else float(match.group(1)) * _SCALE[match.group(2)]


def _parse_netem(words):
    delay = jitter = 0.0
    loss = 0.0
    if 'delay' in words:
        i = words.index('delay')
        delay = _us(words[i + 1]) or 0.0
        if i + 2 < len(words) and _us(words[i + 2]) is not None:
            jitter = _us(words[i + 2])
    if 'loss' in words:
        i = words.index('loss')
        token = words[i + 1]
        if token == 'random':
            token = words[i + 2]
        loss = float(token.rstrip('%'))
    return (delay, jitter, loss)


def parse_readback(text):
    """{dev: {present, root: (kind, handle[, d, j, l]) | None, classes: {minor: (d, j, l)}, filters: {minor: set}}}"""
    state, dev, section, current = {}, None, 'qdisc', None
    for raw in (text or '').splitlines():
        line = raw.strip()
        if raw.startswith('== '):
            parts = raw[3:].split()
            dev, section, current = parts[0], 'qdisc', None
            state[dev] = dict(present=len(parts) == 1, root=None, classes={}, filters={})
            continue
        if dev is None or not line:
            continue
        if line == '## filter':
            section = 'filter'
            continue
        words = line.split()
        if section == 'qdisc' and words[0] == 'qdisc' and len(words) > 3:
            kind, handle = words[1], words[2]
            if words[3] == 'root':
                state[dev]['root'] = (kind, handle, *_parse_netem(words)) if kind == 'netem' else (kind, handle)
            elif words[3] == 'parent' and kind == 'netem' and words[4].startswith(HTB_HANDLE):
                state[dev]['classes'][int(words[4][len(HTB_HANDLE):], 16)] = _parse_netem(words)
        elif section == 'filter':
            flows = [i for i, w in enumerate(words) if w.lstrip('*') == 'flowid']  # iproute2 prints '*flowid'
            if words[0] == 'filter' and flows and 'fh' in words and flows[0] + 1 < len(words):
                flow = words[flows[0] + 1]
                current = int(flow[len(HTB_HANDLE):], 16) if flow.startswith(HTB_HANDLE) else None
                if current is not None:
                    state[dev]['filters'].setdefault(current, set())
            elif words[0] == 'match' and current is not None:
                state[dev]['filters'][current].add(' '.join(words[1:4]))
    return state


def root_owner(root):
    """'own' (this feature's handle namespace), 'default' (kernel default root) or 'foreign'."""
    if root is None:
        return 'default'
    if tuple(root[:2]) in (('netem', ROOT_NETEM_HANDLE), ('htb', HTB_HANDLE)):
        return 'own'
    return 'default' if root[0] in DEFAULT_ROOT_KINDS and root[1] == '0:' else 'foreign'


def _close(observed, netem):
    delay, jitter, loss = observed
    def near(value, want):
        return abs(value - want) <= max(2.0, 0.01 * want)
    return near(delay, netem.delay_us) and near(jitter, netem.jitter_us) and abs(loss - netem.loss_pct) <= max(
        0.0005, 0.02 * netem.loss_pct)


def expected_matches(rule):
    matches = {f'{int(ipaddress.IPv4Address(rule.dst)):08x}/ffffffff at 16'}
    if rule.proto is not None:
        matches.add(f'00{rule.proto:02x}0000/00ff0000 at 8')
    return matches


def compare(plan, state):
    """(in_sync, drift): drift None, 'missing' (no own rule left), 'changed', 'device-absent' or 'foreign'."""
    problems, own_seen = [], False
    for iface in plan.interfaces:
        observed = state.get(iface.dev)
        if observed is None or not observed['present']:
            if iface.mode != 'clear':
                problems.append('device-absent')
            continue
        root = observed['root']
        owner = root_owner(root)
        if owner == 'foreign':
            problems.append('foreign')
            continue
        own_seen = own_seen or owner == 'own'
        if iface.mode == 'clear':
            if owner == 'own':
                problems.append('changed')
        elif iface.mode == 'root':
            if not (owner == 'own' and root[0] == 'netem' and _close(root[2:], iface.root)):
                problems.append('changed')
        else:
            want = {r.minor: r for r in iface.classes}
            if not (owner == 'own' and root[0] == 'htb' and set(observed['classes']) == set(want)
                    and set(observed['filters']) == set(want)
                    and all(_close(observed['classes'][m], r.netem) and observed['filters'][m] == expected_matches(r)
                            for m, r in want.items())):
                problems.append('changed')
    if not problems:
        return True, None
    if 'foreign' in problems:
        return False, 'foreign'
    if set(problems) == {'device-absent'}:
        return False, 'device-absent'
    expected_rules = any(i.mode != 'clear' for i in plan.interfaces)
    return False, 'missing' if expected_rules and not own_seen else 'changed'


def foreign_roots(state):
    return {dev: ' '.join(s['root'][:2]) for dev, s in state.items()
            if s['present'] and root_owner(s['root']) == 'foreign'}


# ---- serialisation (mutation target <-> plan) -----------------------------

def plan_to_json(plan):
    def netem(n):
        return None if n is None else dict(delayUs=n.delay_us, jitterUs=n.jitter_us, lossPct=n.loss_pct)
    return dict(pod=plan.pod, container=plan.container, role=plan.role, interfaces=[dict(
        dev=i.dev, root=netem(i.root), segment=i.segment, wait=i.wait, classes=[dict(
            minor=r.minor, dst=r.dst, proto=r.proto, netem=netem(r.netem), peer=r.peer, segment=r.segment)
            for r in i.classes]) for i in plan.interfaces])


def plan_from_json(raw):
    def netem(n):
        return None if n is None else Netem(int(n['delayUs']), int(n['jitterUs']), float(n['lossPct']))
    if raw['role'] not in MANAGED or [i['dev'] for i in raw['interfaces']] != list(MANAGED[raw['role']]):
        raise ValueError('latency plan must cover exactly the managed interfaces of its role')
    return PodPlan(raw['pod'], raw['container'], raw['role'], tuple(InterfacePlan(
        i['dev'], netem(i['root']), tuple(ClassRule(int(r['minor']), str(ipaddress.IPv4Address(r['dst'])),
            None if r['proto'] is None else int(r['proto']), netem(r['netem']), r['peer'], r['segment'])
            for r in i['classes']), i['segment'], bool(i['wait'])) for i in raw['interfaces']))


def plan_digest(plan):
    return hashlib.sha256(json.dumps(plan_to_json(plan), sort_keys=True, separators=(',', ':')).encode()).hexdigest()
