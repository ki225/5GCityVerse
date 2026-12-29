import math

from backend.onprem.domain.city.definitions import distance_m
from backend.onprem.domain.intents.quality_targets import (
    LOSS_METRIC, RATE_METRIC, RTT_METRIC, is_loss_target, is_rate_target, is_rtt_target, target_met)
from backend.onprem.domain.scenarios.assurance import WINDOWS
from backend.onprem.runtime.ue.latency_model import echo_loss, load_latency_model, rtt_ms


# Local policy: projected RTT this close to the preferred path counts as equivalent.
EQUIVALENT_RTT_MS = 1.0


def rtt_breaches(state):
    """Consecutive fresh measured windows, up to the latest, that missed an RTT target (assurance demand state)."""
    return max((t['consecutiveBreaches'] for t in state.get('targets', ()) if t['metric'] == RTT_METRIC), default=0)


def drop_directions(upf):
    """Traffic directions with counted drops in one UPF segment; shared counters, not any one UE's."""
    drops = set()
    for interface, egress, ingress in (('n6', 'UL', 'DL'), ('n3', 'DL', 'UL')):
        sample = upf.get('interfaces', {}).get(interface, {})
        if sample.get('rxDrops') and sample.get('rxPackets'):
            drops.add(ingress)
        if ((sample.get('txDrops') and sample.get('txPackets'))
                or (sample.get('policeDrops') and sample.get('policePackets'))):
            drops.add(egress)
    return drops


def relief_target(state, demand, segments, trial=None):
    """Local evidence for a reversible trial, not a causal diagnosis.

    UL crosses N3 ingress then N6 egress at the UPF, DL the reverse. Echo
    loss is round-trip, so it cannot by itself localize the direction.
    """
    upf = segments.get('upf', {}).get(demand.get('upfId'), {})
    gnb = segments.get('gnb', {}).get(demand.get('actualGnbId'), {})
    if any(v.get('status') != 'observed' or v.get('freshness') != 'fresh' for v in (upf, gnb)):
        return None
    radio = gnb.get('interfaces', {}).get('n3', {})
    if radio.get('rxDrops') != 0 or radio.get('txDrops') != 0:
        return None
    drops = drop_directions(upf)
    if not drops:
        return None
    for target in sorted(state.get('targets', ()), key=lambda t: -t['consecutiveBreaches']):
        metric, direction = target['metric'], target.get('direction')
        if trial and (trial.get('measuredMetric'), trial.get('measuredDirection')) != (metric, direction):
            continue
        if (target['status'] == 'violated' and target['consecutiveBreaches'] >= WINDOWS
                and (metric == LOSS_METRIC or metric == RATE_METRIC and direction in drops)):
            return target
    return None


def trial_supported(row, state, demand, segments):
    """Whether live evidence still backs one projectedPaths row (local policy)."""
    if row.get('capacityTrial'):
        return relief_target(state, demand, segments, row) is not None
    return rtt_breaches(state) >= WINDOWS


def _uplinks(topology, cell):
    ready = cell.get('readyUpfs')
    return [link for link in topology['city']['n3Links']
            if link['direction'] == 'uplink' and link['sourceId'] == cell['workload']
            and (ready is None or link['targetId'] in ready)]


def serving_link(topology, cell, current_upf=None):
    links = [link for link in _uplinks(topology, cell) if not current_upf or link['targetId'] == current_upf]
    if len(links) < 2:
        return links[0] if links else None
    model, _ = load_latency_model(topology)
    sites = topology['city']['sites']
    central = sites[topology['bootstrap']['centralSiteId']]['position']

    def rank(link):
        site = sites[link['computeSiteId']]
        rtt = rtt_ms(model, 0, distance_m(cell['position'], site['position']), site['tier'],
                     distance_m(site['position'], central))
        shared = topology['bootstrap'].get('upf', {}).get('name')
        return rtt, link['targetId'] != shared, link['targetId']
    return min(links, key=rank)


def balanced_link(topology, cell, application_site, loads, weights=None, incoming=None, estimates=None):
    """Least-loaded UPF among `loads` (the eligible ones) whose path is equivalent to the preferred one.

    3GPP TS 23.501 §6.3.3 lets the SMF weigh UPF load, location, DNN and S-NSSAI in UPF selection; the
    ranking, the equivalence margin and session count as the load are local policy, not proof of capacity.
    """
    # Local policy: the reference is the nominal ranking's best among `loads`, never an ineligible UPF.
    preferred = serving_link(topology, dict(cell, readyUpfs=loads))
    model, enabled = load_latency_model(topology)
    sites = topology['city']['sites']
    # A demand whose application is not created yet will be placed centrally.
    application_site = application_site or topology['bootstrap']['centralSiteId']

    def projected(link):
        site = sites[link['computeSiteId']]
        return rtt_ms(model, 0, distance_m(cell['position'], site['position']), site['tier'],
                      distance_m(site['position'], sites[application_site]['position']))

    found = []
    for link in _uplinks(topology, cell):
        rtt = projected(link) if enabled else None
        # Without a latency model only UPFs at the preferred compute site are provably equivalent.
        same = (rtt <= projected(preferred) + EQUIVALENT_RTT_MS if enabled
                else link['computeSiteId'] == preferred['computeSiteId'])
        if link['targetId'] in loads and same:
            found.append((loads[link['targetId']], rtt or 0, link != preferred, link['targetId'], link, rtt))
    def rank(item):
        if not weights:
            return item[:4]
        assigned = weights[item[3]]
        offered = [a + b for a, b in zip(assigned, incoming, strict=True)]
        excess = (estimates or {}).get(item[3], {}).get('addedExcessBps', 0)
        return excess, max(offered), sum(assigned), *item[:4]

    found.sort(key=rank)
    candidates = [dict(upfId=item[3], sessions=item[0], projectedRttMs=item[5],
                       **(estimates or {}).get(item[3], {}),
                       **(dict(assignedDemandBps=sum(weights[item[3]]), assignedUlBps=weights[item[3]][0],
                               assignedDlBps=weights[item[3]][1]) if weights else {})) for item in found]
    return (found[0][4] if found else None), candidates


def evaluate_path(topology, position, active, site, targets, offered_bps, *, current_gnb=None,
                  current_upf=None, max_rate_kbps=None, registered_gnb=None):
    model, enabled = load_latency_model(topology)
    city = topology['city']
    ue = (position.x, position.y)
    if current_gnb is None and active:
        current_gnb = active[0]['id']

    def judge(cell, link):
        upf = city['sites'][link['computeSiteId']]
        rtt = loss = None
        if enabled:
            segments = (distance_m(ue, cell['position']), distance_m(cell['position'], upf['position']))
            service = distance_m(upf['position'], city['sites'][site]['position'])
            rtt = rtt_ms(model, *segments, upf['tier'], service)
            loss = echo_loss(model, *segments, service)
        rate = offered_bps if max_rate_kbps is None else min(offered_bps, max_rate_kbps * 1000)
        failed, unknown = [], False
        for target in targets:
            if is_rate_target(target):
                reason, value = 'rate_exceeded', rate * math.sqrt(1 - (loss or 0))
            elif is_rtt_target(target):
                reason, value = 'rtt_exceeded', rtt
            elif is_loss_target(target):
                reason, value = 'loss_exceeded', loss
            else:
                continue
            if value is not None and not target_met(target, value):
                failed.append(reason)
            elif not enabled:
                unknown = True
        failed = list(dict.fromkeys(failed))
        return dict(gnb=cell['id'], upf=link['targetId'], upfSite=link['computeSiteId'], rtt=rtt, loss=loss,
                    failed=failed, unknown=unknown and not failed)

    path, live = None, []
    for cell in active if site else ():
        live += [judge(cell, link) for link in _uplinks(topology, cell)]
        if cell['id'] == current_gnb:
            link = serving_link(topology, cell, current_upf)
            path = link and judge(cell, link)
    status, reasons = 'maintain', []
    if not path:
        status, reasons = 'negotiate', ['no_application_site' if not site else 'no_coverage']
    elif path['failed']:
        status, reasons = 'negotiate', path['failed']
    elif path['unknown']:
        status, reasons = 'unknown', ['latency_model_disabled']
    elif registered_gnb and registered_gnb != current_gnb:
        status, reasons = 'adjust', ['automatic_association']
    return dict(status=status, reasons=reasons, gnbId=path and current_gnb, applicationSite=site,
                selectedUpfId=path and path['upf'], selectedUpfSite=path and path['upfSite'],
                minimumRttMs=min((p['rtt'] for p in live if p['rtt'] is not None), default=None),
                selectedRttMs=path and path['rtt'], echoLossRatio=path and path['loss'])
