import math

from backend.onprem.domain.city.definitions import distance_m
from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target, target_met
from backend.onprem.runtime.ue.latency_model import echo_loss, load_latency_model, rtt_ms


def serving_link(topology, cell, current_upf=None):
    city = topology['city']
    links = [link for link in city['n3Links']
             if link['direction'] == 'uplink' and link['sourceId'] == cell['workload']
             and (not current_upf or link['targetId'] == current_upf)]

    def rank(link):
        return distance_m(cell['position'], city['sites'][link['computeSiteId']]['position']), link['targetId']
    return min(links, key=rank, default=None)


def evaluate_path(topology, position, active, site, targets, offered_bps, *, current_gnb=None,
                  current_upf=None, max_rate_kbps=None, registered_gnb=None):
    model, enabled = load_latency_model(topology)
    city = topology['city']
    ue = (position.x, position.y)
    if current_gnb is None and active:
        current_gnb = active[0]['id']

    def judge(cell, upf):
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
        return dict(gnb=cell['id'], rtt=rtt, loss=loss, failed=failed,
                    unknown=unknown and not failed)

    paths = []
    for cell in active:
        link = serving_link(topology, cell, current_upf if cell['id'] == current_gnb else None)
        if link and site:
            paths.append(judge(cell, city['sites'][link['computeSiteId']]))
    path = next((p for p in paths if p['gnb'] == current_gnb), None)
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
                minimumRttMs=min((p['rtt'] for p in paths if p['rtt'] is not None), default=None),
                selectedRttMs=path and path['rtt'], echoLossRatio=path and path['loss'])
