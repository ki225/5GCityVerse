from collections import defaultdict
import time

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.domain.intents.quality_targets import (
    RATE_METRIC, RTT_METRIC, comparable_p95, is_rtt_target, offered_load, path_identity)
from backend.onprem.domain.scenarios.assurance import WINDOWS
from backend.onprem.runtime.scenarios.nf_inventory import nf_costs
from backend.onprem.domain.city.startup import deployed_gnb_cells, selected_gnb
from backend.onprem.domain.scenarios.spatial import application_limits
from backend.onprem.orchestration.observations.data_plane import N4_FAULTS
from backend.onprem.runtime.ue.direct_gnb import available_cells, ready_upfs
from backend.onprem.runtime.ue.service_paths import (
    evaluate_path, relief_target, rtt_breaches)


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
                    direction=d['resolvedTraffic']['direction'],
                    qualityTargets=d['resolvedQualityProfile']['targets']) for d in resolved['serviceDemands']]
    paths = {key: entry['path'] for key, entry in service_plans(context, demands).items()}
    coordinator = getattr(context, 'round_coordinator', None)
    history = coordinator.direct.store.probe_history() if coordinator else []
    load, now = offered_load(demands), time.time()
    for d in demands:
        path = paths.get(d['demandId'])
        if not path or not any(is_rtt_target(t) for t in d['qualityTargets']):
            continue
        row = dict(gnbId=path['gnbId'], upfId=path['selectedUpfId'],
                   applicationSite=path['applicationSite'], position=d['position'], offeredBps=d['offeredBps'])
        identity = path_identity(row, d['ueId'], d['serviceId'], commission.city.config_revision, load)
        path['measuredP95RttMs'] = comparable_p95(history, identity, now, WINDOWS) if path['gnbId'] else None
    return paths


def _route_gains(context, topology, cells, demands, assurance, protected, name, segments):
    """Per UE, nominal gains for UEs that reroute() could really move to slot `name` once it is ready."""
    sessions = getattr(getattr(context, 'city_observation_configuration', None), 'sessions', None)
    ready = ready_upfs(topology['city'].get('upfs', ()), context.kube_cache.list('Pod'))
    if sessions is not None:
        if name not in sessions['targets']:
            return {}
        ready = [upf for upf in ready if upf in sessions['targets']]
    gains = {}
    for ue in {d['ueId'] for d in demands.values()} - protected:
        group = {key: d for key, d in demands.items() if d['ueId'] == ue}
        if len({(d.get('actualGnbId'), d.get('upfId')) for d in group.values()}) != 1:
            continue
        # Local policy: no trial away from a UPF whose N4 control is in doubt, however weak its traffic.
        serving = segments.get('upf', {}).get(next(iter(group.values())).get('upfId'), {})
        if serving.get('smfView', {}).get('n4Health') in N4_FAULTS:
            continue
        moves, faster = [], True
        for key, d in group.items():
            cell = cells.get(d.get('actualGnbId'))
            before = d.get('path', {}).get('selectedRttMs')
            if not cell or before is None or cell['id'] not in d.get('eligibleGnbIds', ()):
                break
            args = (topology, Position(**d['position']), [dict(cell, readyUpfs=ready + [name])],
                    d['applicationSite'], d['qualityTargets'], d['offeredBps'])
            after = evaluate_path(*args, current_gnb=cell['id'], current_upf=name)
            if after['selectedRttMs'] is None or after['selectedRttMs'] > before:
                break
            # An RTT trial also needs the slot to be the preferred path and strictly nearer for every demand.
            faster = faster and after['selectedRttMs'] < before and evaluate_path(*args)['selectedUpfId'] == name
            moves.append((key, d, before, after))
        else:
            found = {}
            for key, d, before, after in moves:
                state = assurance['demands'].get(key, {})
                nominal = dict(beforeRttMs=before, afterRttMs=after['selectedRttMs'],
                               remainingLimits=after['reasons'])
                if faster and rtt_breaches(state) >= WINDOWS:
                    measured = max((t for t in state['targets'] if t['metric'] == RTT_METRIC),
                                   key=lambda t: t['consecutiveBreaches'])
                    gain, gap = before - after['selectedRttMs'], measured['value'] - measured['threshold']
                    # Local heuristic: modeled gain taken off a measured P95 gap; a ranking aid, not a prediction.
                    found[key] = dict(nominal, measuredP95RttMs=measured['value'],
                                      thresholdMs=measured['threshold'],
                                      consecutiveBreaches=measured['consecutiveBreaches'],
                                      estimatedGainMs=gain, measuredGapMs=gap,
                                      estimatedRemainingGapMs=max(0, gap - gain))
                elif measured := relief_target(state, d, segments):
                    # Local policy: relief trial; no rate or loss gain is modeled, so none is reported.
                    found[key] = dict(nominal, capacityTrial=True, measuredMetric=measured['metric'],
                                      measuredDirection=measured['direction'],
                                      measuredValue=measured['value'], threshold=measured['threshold'],
                                      consecutiveBreaches=measured['consecutiveBreaches'])
            if found:
                gains[ue] = found, len(group)
    return gains


def _impact(found):
    """Local ranking: RTT gaps the modeled gain covers, then worst measured gap (so partial RTT relief stays
    ahead of relief trials, which report none), breaching demands, persistence and modeled gain."""
    rows = found.values()
    return (sum(r.get('estimatedRemainingGapMs') == 0 for r in rows),
            max(r.get('measuredGapMs', 0) for r in rows), len(found), max(r['consecutiveBreaches'] for r in rows),
            max(r.get('estimatedGainMs', 0) for r in rows))


def _remaining_load(demands, segments, upf, moved, direction):
    """Local heuristic, not 3GPP or capacity: configured load left on `upf` without UE `moved`; None if uncertain."""
    sample = segments.get('upf', {}).get(upf, {})
    leg = sample.get('interfaces', {}).get('n3' if direction == 'DL' else 'n6', {})
    smf = sample.get('smfView', {})
    ceiling = leg.get('ipv4EgressCeilingBps')
    rows = [d for d in demands.values() if d.get('upfId') == upf]
    sessions = {(d['ueId'], d.get('pduSessionId')) for d in rows}
    # A session count that differs from the known demands means traffic of unknown size shares the limiter.
    if not (sample.get('status') == 'observed' and sample.get('freshness') == 'fresh'
            and leg.get('policeDrops') and leg.get('policePackets') and ceiling
            and smf.get('status') == 'observed' and smf.get('freshness') == 'fresh'
            and not smf.get('reason') and smf.get('n4Health') == 'associated'
            and smf.get('pfcpAssociated') is True and smf.get('sessionCount') == len(sessions)
            and all(session is not None for _, session in sessions)):
        return None
    if any(d.get('state') != 'traffic-active' or d.get('direction') not in ('ul', 'dl', 'bidirectional')
           or d.get('offeredBps') is None for d in rows):
        return None
    load = sum(d['offeredBps'] for d in rows
               if d['ueId'] != moved and d['direction'] in (direction.lower(), 'bidirectional'))
    # Local policy: 5% headroom for headers and probes, as in contention.strict_fits.
    return dict(direction=direction, remainingOfferedBps=load, ipv4EgressCeilingBps=ceiling,
                fitsWithHeadroom=1.05 * load <= ceiling)


def _canary(demands, assurance, gains, segments):
    """(UE, estimate or None). Local ranking: _impact, unless same-UPF rate relief trials differ in what they free."""
    def impact(ue):
        return _impact(gains[ue][0])

    first = max(sorted(gains), key=impact)
    upfs = {d['ueId']: d.get('upfId') for d in demands.values()}
    for direction in ('DL', 'UL'):
        group = [ue for ue in sorted(gains) if upfs[ue] == upfs[first]
                 and all(row.get('capacityTrial') for row in gains[ue][0].values())
                 and any(t['metric'] == RATE_METRIC and t.get('direction') == direction and t['status'] == 'violated'
                         and t['consecutiveBreaches'] >= WINDOWS
                         for key in gains[ue][0] for t in assurance['demands'][key].get('targets', ()))]
        if first not in group or len(group) < 2:
            continue
        estimates = {ue: _remaining_load(demands, segments, upfs[first], ue, direction) for ue in group}
        if None in estimates.values():
            continue
        fits = [ue for ue in group if estimates[ue]['fitsWithHeadroom']]
        chosen = max(fits, key=impact) if fits else first
        return chosen, estimates[chosen]
    return first, None


def deployment_plan(context, demands, assurance, options, segments=None):
    """`segments` is the decision context's dataPlane; without it no capacity trial is offered."""
    costs = nf_costs(context, options)
    if costs['status'] != 'known':
        return costs, {} if getattr(context, 'bootstrap_commission', None) else options
    topology = context.bootstrap_commission.compiled
    cells = {c['id']: c for c in deployed_gnb_cells(topology)}
    protected = {d['ueId'] for d in demands.values() if d.get('continuityRequirement') != OBSERVE_CONTINUITY
                 or d.get('state') != 'traffic-active'}
    serving = {d.get('upfId') for d in demands.values()}
    routes = {}  # site -> its best-ranked path trial; a tie keeps the first slot by name
    eligible = {}
    missed = {t['metric'] for s in assurance.get('demands', {}).values() for t in s.get('targets', ())
              if t['status'] == 'violated'}
    for name, changes in sorted(costs['options'].items()):
        for change in changes:
            if change['deltaCost'] is None or (assurance.get('status') == 'met' and change['deltaCost'] >= 0):
                continue
            # Local policy: every target is a user-plane measurement; more control-plane replicas do not fix one.
            if missed and change['nfType'] != 'UPF' and change['deltaCost'] > 0:
                continue
            if change['nfType'] == 'UPF':
                if name in serving:
                    continue
                if not change['replicas']:
                    idle = (segments or {}).get('unassignedUpfs', {}).get(name, {})
                    if (idle.get('status') != 'observed' or idle.get('freshness') != 'fresh'
                            or idle.get('sessionCount') != 0 or not idle.get('idleObservedSeconds')):
                        continue
                    change.update(idleObservedSeconds=idle['idleObservedSeconds'], sessionCount=0,
                                  inventoryAgeSeconds=idle['ageSeconds'])
                else:
                    site = change['siteId']
                    gains = _route_gains(context, topology, cells, demands, assurance, protected, name,
                                         segments or {})
                    if not gains:
                        continue
                    # Local policy: a nominal gain neither proves nor rules out a fix, so only one UE (the
                    # canary) is listed; measurement verification keeps or rolls back the move.
                    chosen, estimate = _canary(demands, assurance, gains, segments or {})
                    found, interrupted = gains[chosen]
                    score = _impact(found)
                    if site in routes and score <= routes[site][0]:
                        continue
                    if estimate:
                        change['canaryLoadEstimate'] = estimate
                    change.update(
                        projectedPaths=found, canaryUeCount=1, affectedUeCount=len(gains),
                        affectedDemandCount=sum(len(rows) for rows, _ in gains.values()),
                        interruptedDemandCount=interrupted,
                        # The replica write is local to Kubernetes. The move re-registers the UE and
                        # re-establishes its PDU sessions (3GPP TS 23.502 §4.2.2.3.2, §4.2.2.2.2,
                        # §4.3.2.2.1); the SMF changes UPF state over N4 (TS 29.244 §7.5).
                        sessionChange='pdu_session_reestablishment',
                        interruptionRisks=['traffic_stopped', 'ue_reregistration', 'all_ue_pdu_sessions_replaced',
                                           'second_interruption_on_rollback'])
                    routes[site] = score, name, change['replicas']
                    continue
            eligible.setdefault(name, []).append(change['replicas'])
    for _, name, replicas in routes.values():
        eligible.setdefault(name, []).append(replicas)
    costs['options'] = {name: [c for c in costs['options'][name] if c['replicas'] in counts]
                        for name, counts in sorted(eligible.items())}

    def rank(item):
        # Path trials first, largest measured impact first; other options keep their name order.
        found = next((c['projectedPaths'] for c in item[1] if c.get('projectedPaths')), None)
        return (0, [-v for v in _impact(found)]) if found else (1, [])

    costs['options'] = dict(sorted(costs['options'].items(), key=rank))
    return costs, {name: eligible[name] for name in costs['options']}
