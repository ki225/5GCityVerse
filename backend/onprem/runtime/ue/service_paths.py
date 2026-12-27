import math

from backend.onprem.domain.city.definitions import distance_m
from backend.onprem.domain.intents.quality_targets import (
    RTT_METRIC, is_loss_target, is_rate_target, is_rtt_target, target_met)
from backend.onprem.runtime.ue.latency_model import echo_loss, load_latency_model, rtt_ms


def rtt_breaches(state):
    """Consecutive fresh measured windows, up to the latest, that missed an RTT target (assurance demand state)."""
    return max((t['consecutiveBreaches'] for t in state.get('targets', ()) if t['metric'] == RTT_METRIC), default=0)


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
