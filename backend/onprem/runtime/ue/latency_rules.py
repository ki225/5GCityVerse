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
  tier uplink                UPF  n6         uplink     root netem; classful when an application is placed:
                                                           per application Pod IP (dst) tier + 2 * app delay,
                                                           default class = tier only

The UPF-to-application segment (place_application) is the distance between the UPF site and the application
site times appMsPerMetre. Application Pods have no NET_ADMIN, so both directions of that segment (2 * app delay) are
applied on the one hop every request crosses, the UPF n6 uplink, in a class matched on the application Pod IP; the
class owns its tier share too, and unmatched traffic falls into the default class (tier only), so nothing loses
its previous delay. An application on the UPF's own site (the default) adds 0 and yields the old root netem.

Shared cell capacity (model.cell_capacity_mbps, 0 = off): the gNB n3 uplink HTB is root cafe: -> one parent class
cafe:2 (rate = ceil = capacity) -> the per-UPF classes (rate floor 1 Mbit, ceil = capacity, so they borrow from the
parent) -> netem; the UPF n3 downlink has one class per gNB with rate = ceil = capacity (each gNB its own share). The
netem under a capacity-limited class gets limit = burst + ceil(rate/8/NETEM_PACKET_BYTES * (queue_ms + delay + jitter)/1000) packets (at least NETEM_MIN_LIMIT): queue_ms
of line-rate bytes waiting plus the packets held in the netem delay line, so overload gives queueing delay up to about
queue_ms and tail drop beyond it, not an unbounded queue. Without capacity the classes keep rate 10gbit, limit 10000.

UPF capacity (model.upf_capacity_mbps or the slot's own value, 0 = off; UpfNode.capacity_bps): a served UPF
gets the same shape on both directions. Uplink on n6 is always classful: root cafe: -> parent cafe:2 (rate = ceil =
capacity) -> the default class and the application classes (rate floor 1 Mbit, ceil = capacity). Downlink on n3 gets
the parent cafe:2 (rate = ceil = capacity) above the per-gNB classes, whose ceil stays the cell capacity (capacity
itself when the cell limit is off), so the backends reading a gNB's downlink ceiling still see the cell figure. With
the UPF capacity off the commands are exactly the ones without this feature.

Delay, jitter and loss share one netem qdisc per segment. Own handles: root
netem cafd:, HTB root cafe: (unclassified traffic is sent directly), u32 filters
at prio 7. Class minor N (stable hash of the peer id, never of its address)
pairs with netem handle N: and filter 800::N; a filter is deleted and re-added
on apply because `tc filter replace` does not change an existing u32 match.
A root qdisc outside this namespace (not a kernel default) is foreign: never
replaced or deleted, reported as foreign-qdisc.
"""
from backend.onprem.domain.city.definitions import distance_m
from dataclasses import dataclass, field, replace
import hashlib
import ipaddress
import math
import re

from backend.onprem.runtime.ue import latency_model as lm

MANAGED = {'ue': ('ueTun0',), 'gnb': ('eth0', 'n3'), 'upf': ('n3', 'n6')}
NETEM_LIMIT = 10000
HTB_RATE = '10gbit'
HTB_BPS = 10_000_000_000
# Handle namespace owned by this feature: only these roots are ever replaced or deleted.
ROOT_NETEM_HANDLE = 'cafd:'
HTB_HANDLE = 'cafe:'
FILTER_PRIO = '7'
DEFAULT_ROOT_KINDS = ('noqueue', 'pfifo_fast', 'fq_codel', 'mq', 'pfifo', 'bfifo', 'fq')
FIRST_MINOR = 0x100
MAX_MINOR = 0xfff
DEFAULT_MINOR = 1   # catch-all class (htb default) of a classful interface; below FIRST_MINOR, never a peer
UDP = 17
CELL_PARENT_MINOR = 2   # shared parent class of a capacity-limited gNB n3 uplink (below FIRST_MINOR, never a peer)
CHILD_FLOOR_BPS = 1_000_000
MIN_CHILD_BPS = 1000   # smallest class rate used when many classes share a small parent
MTU_BYTES = 1500
# Real UDP traffic is mostly smaller than the MTU and arrives in bursts, so a limit sized in MTU packets filled up (tail
# drop) at about 0.7 utilisation. The limit counts packets of this size plus a burst allowance, with a floor.
NETEM_PACKET_BYTES = 700
NETEM_BURST_PACKETS = 32
NETEM_MIN_LIMIT = 100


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
    capacity_bps: int | None = None   # UPF throughput limit per direction; None = no limit


@dataclass(frozen=True)
class AppNode:
    app_id: str             # demand id: stable peer id of the n6 class
    ue_id: str
    ip: str | None          # application Pod N6 address (traffic destination)
    site: str | None
    position: tuple | None  # application site position (x, y) in metres


@dataclass(frozen=True)
class Topology:
    ues: tuple = ()
    gnbs: tuple = ()
    upfs: tuple = ()
    apps: tuple = ()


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
class Capacity:
    rate_bps: int
    queue_ms: float
    parent: bool = False   # classes hang under one shared parent class (gNB n3) instead of each being capped alone
    parent_bps: int | None = None   # rate of that parent class when it differs from rate_bps (UPF n3 downlink)
    children: int = 0               # classes under the parent (UPF only): their rate floors never sum above its rate

    @property
    def parent_rate(self):
        return self.parent_bps or self.rate_bps

    @property
    def effective_bps(self):
        return min(self.rate_bps, self.parent_rate) if self.parent else self.rate_bps


@dataclass(frozen=True)
class InterfacePlan:
    dev: str
    root: Netem | None = None
    classes: tuple = ()
    default: Netem | None = None     # catch-all class of a classful interface (traffic no class matches)
    segment: str | None = None       # segment of a root netem
    wait: bool = False               # the device appears asynchronously (ueTun0 per PDU session)
    capacity: Capacity | None = None  # shared cell capacity of a classful interface

    @property
    def mode(self):
        if self.root is not None:
            return 'root'
        return 'classful' if self.classes or (self.default is not None and self.capacity is not None) else 'clear'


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
    ue_apps = {}   # upf id -> [(AppNode, one-way app delay ms)]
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
        app_rows = []
        for app in sorted((a for a in topology.apps if a.ue_id == ue.ue_id), key=lambda a: a.app_id):
            if not app.ip or app.position is None:
                continue
            app_m = distance_m(upf.position, app.position)
            app_rows.append(dict(appId=app.app_id, site=app.site, ip=app.ip, appM=round(app_m, 3),
                                 appOneWayMs=round(lm.app_ms(model, app_m), 4),
                                 rttMs=round(lm.rtt_ms(model, access_m, backhaul_m, upf.tier, app_m), 4)))
            ue_apps.setdefault(upf.upf_id, []).append((app, lm.app_ms(model, app_m)))
        records.append(dict(record, reason=None, apps=app_rows, positionSource='scenario-definition', position=list(ue.position),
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
    cap_bps = lm.cell_capacity_bps(model)
    cap = Capacity(cap_bps, model.cell_queue_ms, parent=True) if cap_bps else None
    cap_down = Capacity(cap_bps, model.cell_queue_ms) if cap_bps else None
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
                                 (InterfacePlan('eth0', classes=access_classes), InterfacePlan('n3', classes=backhaul_classes, capacity=cap)))
    for upf in sorted(topology.upfs, key=lambda u: u.upf_id):
        if not upf.pod:
            continue
        served = upf_n3[upf.upf_id]
        down = _classes(((gnb.n3_ip, None, netem_for(model, lm.backhaul_ms(model, distance_m(gnb.position, upf.position))
                          + lm.tier_ms(model, upf.tier)), gnb.gnb_id) for gnb, _ in served), 'backhaul-tier-downlink')
        tier = netem_for(model, lm.tier_ms(model, upf.tier)) if served else None
        limit = upf.capacity_bps if served and upf.capacity_bps else None
        down_cap = cap_down if limit is None else Capacity(cap_bps or limit, model.cell_queue_ms, parent=True, parent_bps=limit)
        up_cap = None if limit is None else Capacity(limit, model.cell_queue_ms, parent=True)
        apps = ue_apps.get(upf.upf_id, []) if served else []
        if any(delay > 0 for _, delay in apps):
            tier_ms = lm.tier_ms(model, upf.tier)
            n6 = InterfacePlan('n6', default=tier, classes=_classes(
                ((app.ip, None, netem_for(model, tier_ms + 2 * delay), app.app_id) for app, delay in apps),
                'tier-app-uplink'), capacity=up_cap)
        elif limit is not None:
            n6 = InterfacePlan('n6', default=tier, capacity=up_cap)
        else:
            n6 = InterfacePlan('n6', tier, segment='tier-uplink' if tier else None)
        if limit is not None:  # rate floors of the children must fit in the parent (n6 also has the default class)
            down_cap = replace(down_cap, children=len(down))
            n6 = replace(n6, capacity=replace(up_cap, children=len(n6.classes) + 1))
        plans[upf.pod] = PodPlan(upf.pod, upf.container or upf.upf_id, 'upf', (InterfacePlan('n3', classes=down, capacity=down_cap), n6))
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

def netem_limit(capacity, netem):
    """Packet limit of a capacity-limited class: queue_ms of line-rate packets plus those in the delay line."""
    if capacity is None:
        return NETEM_LIMIT
    per_ms = capacity.effective_bps / 8 / NETEM_PACKET_BYTES / 1000
    return max(NETEM_MIN_LIMIT, NETEM_BURST_PACKETS
               + math.ceil(per_ms * (capacity.queue_ms + (netem.delay_us + netem.jitter_us) / 1000)))


def _netem_args(netem, limit=NETEM_LIMIT):
    args = ['netem', 'limit', str(limit), 'delay', f'{netem.delay_us}us']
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
        default = f'{DEFAULT_MINOR:x}' if iface.default is not None else '0'
        return ['tc', 'qdisc', 'replace', 'dev', iface.dev, 'root', 'handle', HTB_HANDLE, 'htb', 'default', default,
                'direct_qlen', str(NETEM_LIMIT)]
    return None


def _bit(bps):
    return f'{int(bps)}bit'


def class_rates(capacity):
    """(parent minor or None, rate bps, ceil bps) of a peer class."""
    if capacity is None:
        return None, HTB_BPS, HTB_BPS
    if capacity.parent:
        floor = CHILD_FLOOR_BPS
        if capacity.children:
            floor = max(MIN_CHILD_BPS, min(floor, capacity.parent_rate // capacity.children))
        return CELL_PARENT_MINOR, min(floor, capacity.parent_rate), capacity.rate_bps
    return None, capacity.rate_bps, capacity.rate_bps


def parent_command(dev, capacity):
    return ['tc', 'class', 'replace', 'dev', dev, 'parent', HTB_HANDLE, 'classid', f'{HTB_HANDLE}{CELL_PARENT_MINOR:x}',
            'htb', 'rate', _bit(capacity.parent_rate), 'ceil', _bit(capacity.parent_rate)]


def class_commands(dev, rule, capacity=None):
    """tc argv for one class. A u32 filter is deleted and re-added: `filter replace` keeps an existing match."""
    minor = f'{rule.minor:x}'
    parent, rate, ceil = class_rates(capacity)
    parent = HTB_HANDLE if parent is None else f'{HTB_HANDLE}{parent:x}'
    match = ['match', 'ip', 'dst', rule.dst + '/32']
    if rule.proto is not None:
        match += ['match', 'ip', 'protocol', str(rule.proto), '0xff']
    return [
        ['tc', 'class', 'replace', 'dev', dev, 'parent', parent, 'classid', HTB_HANDLE + minor, 'htb',
         'rate', _bit(rate) if capacity else HTB_RATE, 'ceil', _bit(ceil) if capacity else HTB_RATE, 'quantum', '60000'],
        ['tc', 'qdisc', 'replace', 'dev', dev, 'parent', HTB_HANDLE + minor, 'handle', minor + ':',
         *_netem_args(rule.netem, netem_limit(capacity, rule.netem))],
        ['tc', 'filter', 'del', *_filter_ref(dev, rule.minor)],
        ['tc', 'filter', 'add', *_filter_ref(dev, rule.minor), *match, 'flowid', HTB_HANDLE + minor]]


def default_commands(dev, netem, capacity=None):
    minor = f'{DEFAULT_MINOR:x}'
    if capacity is None:
        return [
            ['tc', 'class', 'replace', 'dev', dev, 'parent', HTB_HANDLE, 'classid', HTB_HANDLE + minor, 'htb',
             'rate', HTB_RATE, 'ceil', HTB_RATE, 'quantum', '60000'],
            ['tc', 'qdisc', 'replace', 'dev', dev, 'parent', HTB_HANDLE + minor, 'handle', minor + ':', *_netem_args(netem)]]
    parent, rate, ceil = class_rates(capacity)
    return [
        ['tc', 'class', 'replace', 'dev', dev, 'parent', HTB_HANDLE if parent is None else f'{HTB_HANDLE}{parent:x}',
         'classid', HTB_HANDLE + minor, 'htb', 'rate', _bit(rate), 'ceil', _bit(ceil), 'quantum', '60000'],
        ['tc', 'qdisc', 'replace', 'dev', dev, 'parent', HTB_HANDLE + minor, 'handle', minor + ':',
         *_netem_args(netem, netem_limit(capacity, netem))]]


def _quote(word):
    return word if re.fullmatch(r'[A-Za-z0-9_./:%+-]+', word) else "'" + word.replace("'", "'\\''") + "'"


def _line(argv):
    return ' '.join(_quote(word) for word in argv)


READBACK = ('for d in "$@"; do if ip link show dev "$d" >/dev/null 2>&1; then echo "== $d"; '
            'tc qdisc show dev "$d" || exit 1; echo "## filter"; tc filter show dev "$d" parent ' + HTB_HANDLE
            + ' 2>/dev/null || true; echo "## class"; tc class show dev "$d" 2>/dev/null || true; else echo "== $d missing"; fi; done\n')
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
                # HTB has no change operation: the classful root is replaced only when it is not already ours,
                # or when its class tree has the other shape (a parent class cannot be added under live classes).
                parented = iface.capacity is not None and iface.capacity.parent
                shape = (f"$4==\"root\" && $3!=\"{HTB_HANDLE}{CELL_PARENT_MINOR:x}\"" if parented
                         else f"$3==\"{HTB_HANDLE}{CELL_PARENT_MINOR:x}\" || $5==\"{HTB_HANDLE}{CELL_PARENT_MINOR:x}\"")
                body += [f"  wrong=0; tc class show dev {dev} | awk '$2==\"htb\" && ({shape}) {{f=1}} END {{exit !f}}' && wrong=1",
                         f'  if [ "$r" = "htb {HTB_HANDLE}" ] && [ "$wrong" = 0 ]; then :; else',
                         f'    [ "$r" != "htb {HTB_HANDLE}" ] || tc qdisc del dev {dev} root || fail=1',
                         f'    {root}', '  fi']
                if parented:
                    body.append('  ' + _line(parent_command(dev, iface.capacity)) + ' || fail=1')
            else:
                body.append('  ' + root)
            if iface.mode == 'classful' and iface.default is not None:
                for argv in default_commands(dev, iface.default, iface.capacity):
                    body.append('  ' + _line(argv) + ' || fail=1')
            for rule in iface.classes:
                for argv in class_commands(dev, rule, iface.capacity):
                    body.append('  ' + _line(argv) + (' 2>/dev/null || true' if argv[2] == 'del' else ' || fail=1'))
            if iface.mode == 'classful':
                minors = ([r.minor for r in iface.classes] + ([DEFAULT_MINOR] if iface.default is not None else [])
                          + ([CELL_PARENT_MINOR] if iface.capacity is not None and iface.capacity.parent else []))
                keep = ' ' + ' '.join(f'{HTB_HANDLE}{m:x}' for m in minors) + ' '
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


_RATE = re.compile(r'^([0-9.]+)([KMGkmg]?)bit$')
_RATE_SCALE = {'': 1, 'k': 1e3, 'm': 1e6, 'g': 1e9}


def _bps(token):
    match = _RATE.match(token or '')
    return None if match is None else float(match.group(1)) * _RATE_SCALE[match.group(2).lower()]


def parse_readback(text):
    """{dev: {present, root: (kind, handle[, d, j, l]) | None, classes: {minor: (d, j, l)}, filters: {minor: set},
    limits: {minor: netem packet limit}, rates: {minor: (rate bps, ceil bps)}, parents: {minor: 'root' | parent minor}}}"""
    state, dev, section, current = {}, None, 'qdisc', None
    for raw in (text or '').splitlines():
        line = raw.strip()
        if raw.startswith('== '):
            parts = raw[3:].split()
            dev, section, current = parts[0], 'qdisc', None
            state[dev] = dict(present=len(parts) == 1, root=None, classes={}, filters={}, limits={}, rates={}, parents={})
            continue
        if dev is None or not line:
            continue
        if line in ('## filter', '## class'):
            section = line[3:]
            continue
        words = line.split()
        if section == 'class':
            if words[0] == 'class' and len(words) > 4 and words[1] == 'htb' and words[2].startswith(HTB_HANDLE):
                minor = int(words[2][len(HTB_HANDLE):], 16)
                state[dev]['parents'][minor] = ('root' if words[3] == 'root' else int(words[4][len(HTB_HANDLE):], 16)
                                                if words[3] == 'parent' and words[4].startswith(HTB_HANDLE) else None)
                rate = _bps(words[words.index('rate') + 1]) if 'rate' in words else None
                ceil = _bps(words[words.index('ceil') + 1]) if 'ceil' in words else None
                state[dev]['rates'][minor] = (rate, ceil)
            continue
        if section == 'qdisc' and words[0] == 'qdisc' and len(words) > 3:
            kind, handle = words[1], words[2]
            if words[3] == 'root':
                state[dev]['root'] = (kind, handle, *_parse_netem(words)) if kind == 'netem' else (kind, handle)
            elif words[3] == 'parent' and kind == 'netem' and words[4].startswith(HTB_HANDLE):
                minor = int(words[4][len(HTB_HANDLE):], 16)
                state[dev]['classes'][minor] = _parse_netem(words)
                if 'limit' in words and words.index('limit') + 1 < len(words):
                    state[dev]['limits'][minor] = int(words[words.index('limit') + 1])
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


def _rate_near(observed, want):
    return observed is not None and abs(observed - want) <= 0.01 * want


def _capacity_in_sync(iface, observed):
    """Class shape (parent class, rates, queue limits) of a classful interface equals what its capacity plan sets."""
    capacity = iface.capacity
    parent, rate, ceil = class_rates(capacity)
    parented = capacity is not None and capacity.parent
    rates, parents = observed.get('rates', {}), observed.get('parents', {})
    if (CELL_PARENT_MINOR in rates) != parented:
        return False
    if parented and not all(_rate_near(v, capacity.parent_rate) for v in rates[CELL_PARENT_MINOR]):
        return False
    if capacity is not None and iface.default is not None:  # the default class of a capacity-limited interface
        got = rates.get(DEFAULT_MINOR)
        if observed.get('limits', {}).get(DEFAULT_MINOR) != netem_limit(capacity, iface.default):
            return False
        if rates and (got is None or not _rate_near(got[0], rate) or not _rate_near(got[1], ceil)
                      or parents.get(DEFAULT_MINOR) != (parent if parent is not None else 'root')):
            return False
    for rule in iface.classes:
        got = rates.get(rule.minor)
        if observed.get('limits', {}).get(rule.minor) != netem_limit(capacity, rule.netem):
            return False
        if rates and (got is None or not _rate_near(got[0], rate) or not _rate_near(got[1], ceil)
                      or parents.get(rule.minor) != (parent if parent is not None else 'root')):
            return False
    return True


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
            default = {DEFAULT_MINOR} if iface.default is not None else set()
            if not (owner == 'own' and root[0] == 'htb' and _capacity_in_sync(iface, observed)
                    and set(observed['classes']) == set(want) | default
                    and set(observed['filters']) == set(want)
                    and all(_close(observed['classes'][m], r.netem) and observed['filters'][m] == expected_matches(r)
                            for m, r in want.items())
                    and (iface.default is None or _close(observed['classes'][DEFAULT_MINOR], iface.default))):
                problems.append('changed')
    if not problems:
        return True, None
    if 'foreign' in problems:
        return False, 'foreign'
    if set(problems) == {'device-absent'}:
        return False, 'device-absent'
    expected_rules = any(i.mode != 'clear' for i in plan.interfaces)
    return False, 'missing' if expected_rules and not own_seen else 'changed'


# ---- serialisation (mutation target <-> plan) -----------------------------
