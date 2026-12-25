from collections import defaultdict

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.city.startup import deployed_gnb_cells, selected_gnb
from backend.onprem.domain.scenarios.spatial import application_limits
from backend.onprem.runtime.ue.direct_gnb import available_cells
from backend.onprem.runtime.ue.service_paths import evaluate_path


def service_plans(context, demands):
    commission = context.bootstrap_commission
    cache = context.kube_cache
    fresh = cache and 'Pod' in cache.synced and 'Pod' not in cache.errors
    topology = commission.compiled
    central = topology['bootstrap']['centralSiteId']
    by_ue = defaultdict(list)
    for demand in demands:
        by_ue[demand['ueId']].append(demand)
    limits = {ref: application_limits(commission, ref) for ref in {d['applicationProfileRef'] for d in demands}}
    sessions = {s.id: (s.sst, s.sd, s.dnn) for s in commission.city.profile(
        commission.city.definition.service_catalog_ref, 'services').services}
    results = {}
    for group in by_ue.values():
        required = {d['serviceId'] for d in group}
        position = group[0].get('position')
        conflict = len({sessions[s] for s in required}) > 1
        active = []
        if fresh and position:
            point = Position(position['x'], position['y'])
            active = available_cells(context, topology, point, required)
        for d in group:
            current = d.get('applicationSite') or central
            caps = limits[d['applicationProfileRef']]
            unavailable = caps.get(current, 0) < len(demands)
            if conflict or unavailable or not fresh or not position:
                reason = ('session_conflict' if conflict else 'no_application_site' if unavailable
                          else 'inventory_unknown' if not fresh else 'position_unknown')
                plan = dict(status='negotiate' if conflict or unavailable else 'unknown', reasons=[reason],
                            gnbId=None, applicationSite=None, minimumRttMs=None, selectedRttMs=None,
                            selectedUpfId=None, selectedUpfSite=None, echoLossRatio=None)
            else:
                plan = evaluate_path(topology, point, active, current, d['qualityTargets'], d['offeredBps'],
                                     current_gnb=d.get('actualGnbId'), current_upf=d.get('upfId'),
                                     registered_gnb=d.get('registeredGnbId'))
            results[d['demandId']] = dict(path=plan, eligibleGnbIds=[c['id'] for c in active])
    return results


def draft_paths(context, source, resolved):
    roster = {u['ueId']: u.get('position') for u in source['cityDefinition']['ueRoster']}
    startup = context.city_demand_workspace.authority.catalog.get('startup')
    if not startup:
        return {}
    mappings = startup['services']
    commission = context.bootstrap_commission
    cells = deployed_gnb_cells(commission.compiled)

    def registered(ue):
        layout = roster[ue]
        if layout:
            return selected_gnb(commission.city.definition.bootstrap, cells, Position(layout['x'], layout['y']))['id']

    demands = [dict(d, registeredGnbId=registered(d['ueId']), position=d.get('position') or roster[d['ueId']],
                    applicationProfileRef=mappings[d['serviceId']]['applicationProfileRef'],
                    offeredBps=d['resolvedTraffic']['targetSendRateBps'],
                    qualityTargets=d['resolvedQualityProfile']['targets']) for d in resolved['serviceDemands']]
    return {key: entry['path'] for key, entry in service_plans(context, demands).items()}
