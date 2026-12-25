from collections import defaultdict

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.runtime.scenarios.nf_inventory import nf_costs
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


def deployment_plan(context, demands, assurance, options):
    costs = nf_costs(context, options)
    if costs['status'] != 'known':
        return costs, {} if getattr(context, 'bootstrap_commission', None) else options
    topology = context.bootstrap_commission.compiled
    cells = {c['id']: c for c in deployed_gnb_cells(topology)}
    protected = {d['ueId'] for d in demands.values() if d.get('continuityRequirement') != OBSERVE_CONTINUITY
                 or d.get('state') != 'traffic-active'}
    serving = {d.get('upfId') for d in demands.values()}
    used_sites = set()
    eligible = {}
    for name, changes in sorted(costs['options'].items()):
        for change in changes:
            if change['deltaCost'] is None or (assurance.get('status') == 'met' and change['deltaCost'] >= 0):
                continue
            if change['nfType'] == 'UPF':
                if name in serving:
                    continue
                if change['replicas']:
                    site = change['siteId']
                    if site in used_sites:
                        continue
                    gains = {}
                    for key, d in demands.items():
                        cell = cells.get(d.get('actualGnbId'))
                        before = d.get('path', {}).get('selectedRttMs')
                        if (not cell or before is None or d['ueId'] in protected
                                or assurance['demands'].get(key, {}).get('status') != 'violated'):
                            continue
                        after = evaluate_path(topology, Position(**d['position']), [cell], d['applicationSite'],
                                              d['qualityTargets'], d['offeredBps'], current_upf=name)
                        if after['selectedRttMs'] is not None and after['selectedRttMs'] < before:
                            gains[key] = dict(beforeRttMs=before, afterRttMs=after['selectedRttMs'],
                                              remainingLimits=after['reasons'])
                    if not gains:
                        continue
                    change['projectedPaths'] = gains
                    used_sites.add(site)
            eligible.setdefault(name, []).append(change['replicas'])
    costs['options'] = {name: [c for c in costs['options'][name] if c['replicas'] in counts]
                        for name, counts in eligible.items()}
    return costs, eligible
