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


def evaluate_path(topology, position, active, planned, sites, targets, offered_bps, *, current_gnb=None,
                  current_site=None, allow_reattach=True, max_rate_kbps=None, current_upf=None):
    model, enabled = load_latency_model(topology)
    city = topology['city']
    ue = (position.x, position.y)
    if current_gnb is None and active:
        current_gnb = active[0]['id']
    if current_site is None and sites:
        current_site = sites[0]
    cells = [(c, False) for c in active if allow_reattach or c['id'] == current_gnb]
    if allow_reattach or (not active and not current_gnb):
        cells += [(c, True) for c in planned]

    def upf_site(cell, is_planned):
        if is_planned:
            return city['sites'][topology['bootstrap']['centralSiteId']]
        link = serving_link(topology, cell, current_upf if cell['id'] == current_gnb else None)
        return city['sites'][link['computeSiteId']] if link else None

    def judge(cell, is_planned, upf, site):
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
        return dict(gnb=cell['id'], site=site, planned=is_planned, rtt=rtt, loss=loss, failed=failed,
                    unknown=unknown and not failed)

    paths = []
    for cell, is_planned in cells:
        upf = upf_site(cell, is_planned)
        if upf:
            paths += [judge(cell, is_planned, upf, site) for site in sites]
    paths.sort(key=lambda p: (p['gnb'] != current_gnb, p['gnb'] != current_gnb or p['site'] != current_site))

    def result(status, reasons, path=None):
        rtts = [p for p in paths if p['rtt'] is not None]
        return dict(status=status, reasons=reasons,
                    minimumRttMs=min((p['rtt'] for p in rtts if not p['planned']), default=None),
                    bestRttMs=min((p['rtt'] for p in rtts), default=None),
                    gnbId=path and path['gnb'], applicationSite=path and path['site'],
                    deploy=bool(path and path['planned'] and status == 'adjust'),
                    echoLossRatio=path and path['loss'])

    if not paths:
        return result('negotiate', ['no_application_site' if not sites else 'no_coverage'])
    first = paths[0]
    current = first if (first['gnb'], first['site']) == (current_gnb, current_site) else None
    feasible = next((p for p in paths if not p['failed'] and not p['unknown']), None)
    if feasible:
        if feasible is current:
            return result('maintain', [], feasible)
        if current:
            reasons = current['failed']
        else:
            reasons = ['no_application_site' if current_site not in sites else 'no_coverage']
        return result('adjust', reasons, feasible)
    unknown = next((p for p in paths if p['unknown']), None)
    if unknown:
        return result('unknown', ['latency_model_disabled'], unknown)
    return result('negotiate', first['failed'], first)
