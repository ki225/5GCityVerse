from collections import Counter, defaultdict

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.domain.scenarios.spatial import application_limits
from backend.onprem.runtime.ue.direct_gnb import available_cells, serving_topology
from backend.onprem.runtime.ue.service_paths import evaluate_path


def service_plans(context, demands, *, drafting=False):
    commission = context.bootstrap_commission
    cache = context.kube_cache
    fresh = cache and 'Pod' in cache.synced and 'Pod' not in cache.errors
    topology = serving_topology(context) if fresh else commission.compiled
    central = topology['bootstrap']['centralSiteId']
    by_ue = defaultdict(list)
    for demand in demands:
        by_ue[demand['ueId']].append(demand)
    occupied = Counter(d.get('applicationSite') for d in demands if d.get('applicationReady'))
    limits = {ref: application_limits(commission, ref) for ref in {d['applicationProfileRef'] for d in demands}}
    sessions = {s.id: (s.sst, s.sd, s.dnn) for s in commission.city.profile(
        commission.city.definition.service_catalog_ref, 'services').services}
    results = {}
    for group in by_ue.values():
        required = {d['serviceId'] for d in group}
        protected = any(d.get('continuityRequirement') != OBSERVE_CONTINUITY for d in group)
        position = group[0].get('position')
        conflict = len({sessions[s] for s in required}) > 1
        active, planned = [], []
        if fresh and position:
            point = Position(position['x'], position['y'])
            active, planned = available_cells(context, topology, point, required)
        for d in group:
            current = d.get('applicationSite') or central
            caps = limits[d['applicationProfileRef']]
            sites = [key for key, cap in caps.items()
                     if (key == current or not protected) and (
                         occupied[key] < cap or key == current and d.get('applicationReady'))]
            sites.sort(key=lambda key: (key != current, key))
            if drafting and caps.get(central, 0) < len(demands):
                sites = []
            if conflict or not sites or not fresh or not position:
                reason = ('session_conflict' if conflict else 'no_application_site' if not sites
                          else 'inventory_unknown' if not fresh else 'position_unknown')
                plan = dict(status='negotiate' if conflict or not sites else 'unknown', reasons=[reason],
                            gnbId=None, applicationSite=None, deploy=False, minimumRttMs=None,
                            bestRttMs=None, echoLossRatio=None)
            else:
                plan = evaluate_path(topology, point, active, planned, sites, d['qualityTargets'], d['offeredBps'],
                                     current_gnb=d.get('actualGnbId'), current_site=current,
                                     current_upf=d.get('upfId'), allow_reattach=not protected)
            results[d['demandId']] = dict(path=plan, eligibleGnbIds=[c['id'] for c in active],
                                          deployableGnbIds=[c['id'] for c in planned], applicationSiteIds=sites)
    return results


def draft_paths(context, source, resolved):
    roster = {u['ueId']: u.get('position') for u in source['cityDefinition']['ueRoster']}
    startup = context.city_demand_workspace.authority.catalog.get('startup')
    if not startup:
        return {}
    mappings = startup['services']
    demands = [dict(d, position=d.get('position') or roster[d['ueId']],
                    applicationProfileRef=mappings[d['serviceId']]['applicationProfileRef'],
                    offeredBps=d['resolvedTraffic']['targetSendRateBps'],
                    qualityTargets=d['resolvedQualityProfile']['targets']) for d in resolved['serviceDemands']]
    return {key: entry['path'] for key, entry in service_plans(context, demands, drafting=True).items()}
