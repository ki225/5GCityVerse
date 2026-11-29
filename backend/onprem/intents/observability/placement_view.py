"""Model-facing placement facts: where a workload could be located, and how far UEs are from each gNB.

Pure projections over facility rows that come from the city definition (the
same facilities the city catalog and the frontend city map list). Nothing here
holds coordinates of its own; unknown stays "unknown" and is never invented.
"""
from math import isfinite

from backend.onprem.intents.planning.placement import UPF_TIERS

MAX_FACILITIES = 64
MAX_UE_ROWS = 64
MAX_GNBS_PER_UE = 16

def latency_model(configured=None):
    """Latency-model block for the view; numbers come only from runtime.ue.latency_model.

    Defaults are DEFAULT_LATENCY_MODEL, overridden by the operator `latencyModel`
    configuration through the canonical validator. An invalid configuration
    falls back to the defaults and says so in `status`.
    """
    from backend.onprem.runtime.ue.latency_model import DEFAULT_LATENCY_MODEL, model_from_config
    status, enabled, model = 'defaults', False, DEFAULT_LATENCY_MODEL
    if configured is not None:
        try:
            model, enabled = model_from_config(configured)
            status = 'configured'
        except (ValueError, TypeError):
            status = 'defaults-invalid-configuration'
    return {'status': status, 'enabled': enabled, **model.as_config(),
        'formula': 'one-way ms = access_m*aMsPerMetre + backhaul_m*bMsPerMetre + tierMs[upf tier]; rtt = 2*one-way'}


def _headroom(cap, accounted):
    if not isinstance(cap, dict) or not isinstance(accounted, dict):
        return {'status': 'unknown'}
    try:
        return {'status': 'known',
            'cpuMillicores': int(cap['cpuMillicores']) - int(accounted['cpuMillicores']),
            'memoryBytes': int(cap['memoryBytes']) - int(accounted['memoryBytes'])}
    except (KeyError, TypeError, ValueError):
        return {'status': 'unknown'}


def _point(position):
    try:
        x, y = float(position['x']), float(position['y'])
    except (KeyError, TypeError, ValueError):
        return None
    return {'x': x, 'y': y} if isfinite(x) and isfinite(y) else None


def placement_options(facilities, sites, gnb_status, serving=None):
    """Every catalog facility with tier, position, deployment status and headroom.

    facilities: city-definition rows (id, kind, position, allowedNfLimits).
    sites: resourceCarrying sites (siteId, deploymentStatus, resourceCap, accountedResources).
    gnb_status: gNB facility id -> deployed / not-deployed / unknown.
    serving: ueId -> serving gNB facility id (None when UE attachment is not observed). A deployed gNB that
    serves no UE is reported as deployed-not-serving, which is also what a gNB left behind by a failed
    deploy_gnb looks like (it is counted as deployed and consumes the RAN reserve; remove it manually).
    """
    by_site = {row['siteId']: row for row in sites}
    rows = []
    for facility in facilities[:MAX_FACILITIES]:
        kind, site = facility['kind'], by_site.get(facility['id'])
        if kind == 'gnb':
            status = gnb_status.get(facility['id'], 'unknown')
            headroom, nf_types = {'status': 'unknown', 'reason': 'gnb-uses-shared-host-resources'}, []
            count = (sum(1 for gnb_id in serving.values() if gnb_id == facility['id'])
                     if isinstance(serving, dict) else 'unknown')
            service = ('deployed-serving' if status == 'deployed' and count not in (0, 'unknown')
                       else 'deployed-not-serving' if status == 'deployed' and count == 0
                       else status)
        else:
            raw = site.get('deploymentStatus') if site else None
            status = 'deployed' if raw == 'observed' else raw if raw == 'not-deployed' else 'unknown'
            headroom = (_headroom(site.get('resourceCap'), site.get('accountedResources'))
                if site else {'status': 'unknown'})
            nf_types = sorted({limit['nfType'] for limit in facility.get('allowedNfLimits') or ()
                if isinstance(limit, dict) and 'nfType' in limit})
        row = {'facilityId': facility['id'], 'kind': kind, 'position': _point(facility.get('position')),
            'deploymentStatus': status, 'headroom': headroom, 'allowedNfTypes': nf_types}
        if kind == 'gnb':
            row.update(servingUeCount=count if status == 'deployed' else 0 if status == 'not-deployed' else 'unknown',
                       serviceState=service)
        rows.append(row)
    return {'unit': 'm', 'source': 'city-definition-facilities', 'facilities': rows,
        'facilityCount': len(facilities), 'truncated': len(facilities) > MAX_FACILITIES,
        'placementRule': 'a workload location must be one of these facilities; gNB locations only kind=gnb, '
            'UPF locations only central/distributed/edge'}


def _observed_upfs(context):
    quality = context.get('dataQuality', {})
    complete = quality.get('completeCensus', {})
    state = context.get('observedCityState', {})
    if (quality.get('identitiesConsistent') is not True or complete.get('nf_instances') is not True
            or not isinstance(state.get('nfInstances'), list)):
        return None, None
    instances = [row for row in state['nfInstances'] if row['nfType'] == 'UPF'
                 and row['state']['deployment'] != 'not-deployed']
    sessions = state.get('sessions') if complete.get('sessions') is True else None
    return instances, sessions


def _reuse_blocker(instance):
    state = instance['state']
    if state.get('deployment') != 'running' or state.get('readiness') != 'ready':
        return 'upf-not-ready'
    if (state.get('admission') in ('draining', 'closed') or state.get('health') == 'unhealthy'
            or state.get('capacity') == 'exhausted'):
        return 'upf-not-accepting-sessions'
    return None


def upf_placement_inventory(definition, configured_targets, round_targets, *, context=None):
    """Join the city catalog to exact native grants without performing preflight."""
    sites = definition.get('facilities')
    if not isinstance(sites, (list, tuple)):
        return {'status': 'unknown'}
    from backend.onprem.core.struct_digest import digest
    grants = list(configured_targets)
    configured = {(p.action, p.target_id) for p in grants}
    add_sites = {p.target_id: p.fixed_parameters['facility_id'] for p in grants
                 if p.action == 'add_upf' and p.fixed_parameters.get('facility_id')}
    assignment_modes = {p.target_id: p.fixed_parameters.get('mode', 'new_sessions')
                        for p in grants if p.action == 'assign_sessions'}
    target_names = {p.target_id for p in grants if p.action in ('add_upf', 'assign_sessions')}
    instances, sessions = _observed_upfs(context or {})
    observed_by_digest = {}
    for nf in instances or ():
        observed_by_digest.setdefault(nf.get('nativeTargetRefDigest'), []).append(nf)
    by_target = {target: observed_by_digest.get(digest(target), []) for target in target_names}
    offered = configured.intersection((row['action'], row['target_id']) for row in round_targets)
    rows = []
    counts = {}
    for site in sites:
        tier = site['kind']
        if tier not in UPF_TIERS:
            continue
        counts[tier] = counts.get(tier, 0) + 1
        facility = site['id']
        limits = site.get('allowedNfLimits')
        capacity = None
        if limits is not None:
            capacity = next((limit['maxInstances'] for limit in limits if limit['nfType'] == 'UPF'), 0)
        present = [nf for nf in instances or () if nf['siteRef'] == facility]
        full = capacity is not None and (capacity == 0 or instances is not None and len(present) >= capacity)
        targets = []
        for target in sorted(target_names):
            matches = by_target[target]
            if add_sites.get(target) != facility and not any(nf['siteRef'] == facility for nf in matches):
                continue
            blockers = {}
            reuse = len(matches) == 1 and matches[0]['siteRef'] == facility
            if matches and (not reuse or add_sites.get(target, facility) != facility):
                blockers = dict(add_upf='target-site-or-identity-conflict', assign_sessions='target-site-or-identity-conflict')
            else:
                if matches or full:
                    blockers['add_upf'] = 'target-already-deployed' if matches else 'site-upf-instance-limit'
                if reuse and (reason := _reuse_blocker(matches[0])):
                    blockers['assign_sessions'] = reason
                if (not matches and instances is not None and
                        (full or ('add_upf', target) not in offered)):
                    blockers['assign_sessions'] = 'target-not-observed-and-no-deployment-offered'
            if assignment_modes.get(target) == 'new_sessions':
                blockers['assign_sessions'] = 'new-sessions-only'
            actions = [action for action in ('add_upf', 'assign_sessions') if (action, target) in offered
                       and action not in blockers]
            entry = {'targetId': target, 'offeredThisRound': actions, 'requiresPreflight': bool(actions)}
            if blockers:
                entry['actionBlockers'] = blockers
            if target in assignment_modes:
                entry['assignmentMode'] = assignment_modes[target]
            if reuse and 'assign_sessions' in actions:
                entry['reuseInstanceId'] = matches[0]['instanceId']
            targets.append(entry)
        reasons = []
        if facility not in add_sites.values():
            reasons.append('no-configured-facility-add_upf-target')
        elif not any(('add_upf', target) in offered for target in add_sites if add_sites[target] == facility):
            reasons.append('add_upf-outside-round-scope')
        if capacity == 0:
            reasons.append('city-profile-disallows-upf')
        elif full:
            reasons.append('site-upf-instance-limit')
        observed = []
        for nf in present:
            ref, epoch = nf['instanceId'], nf['incarnation']
            active = None
            if sessions is not None:
                states = [s['state'] for s in sessions if any(hop['instanceId'] == ref
                          and hop['incarnation'] == epoch for hop in s['upfPath'])]
                if 'unknown' not in states:
                    active = states.count('active')
            observed.append({'instanceId': ref, 'incarnation': epoch, 'state': nf['state'], 'activeSessionCount': active})
        rows.append({'facilityId': facility, 'tier': tier, 'configuredMaxUpfInstances': capacity,
                     'observedInstances': observed if instances is not None else None,
                     'remainingInstanceSlots': max(0, capacity-len(present)) if capacity is not None and instances is not None else None,
                     'configuredTargets': targets,
                     'blockers': reasons})
    located = {entry['targetId'] for row in rows for entry in row['configuredTargets']}
    return {'status': 'known', 'countsByTier': counts, 'facilities': rows,
            'unlocatedTargets': sorted(target_names - located)}


def ue_distances(ue_roster, participant_ids, facilities, gnb_status, serving):
    """Distance (m) from each scenario participant to every gNB, deployed or not.

    Positions are the scenario definition's (positionSource), never a bootstrap
    position. serving: ueId -> servingGnbId, or absent when not observed.
    Distances use domain.city.geometry.distance_m, the function the latency
    actuator uses; 'scenario-definition' is the same source the actuator records
    (city ues.positionSource "scenario" -> live scenario definition participants).
    """
    from backend.onprem.domain.city.definitions import distance_m
    gnbs = [f for f in facilities if f['kind'] == 'gnb'][:MAX_FACILITIES]
    chosen = [row for row in ue_roster if row['ueId'] in participant_ids]
    rows = []
    for ue in chosen[:MAX_UE_ROWS]:
        position = _point(ue.get('scenarioPosition')) if ue.get('positionSource') == 'scenario-definition' else None
        distances = []
        for gnb in gnbs:
            target = _point(gnb.get('position'))
            known = position is not None and target is not None
            distances.append({'gnbId': gnb['id'], 'deploymentStatus': gnb_status.get(gnb['id'], 'unknown'),
                'distanceM': round(distance_m((position['x'], position['y']), (target['x'], target['y'])), 1)
                if known else 'unknown'})
        distances.sort(key=lambda row: (row['distanceM'] == 'unknown',
            row['distanceM'] if row['distanceM'] != 'unknown' else 0, row['gnbId']))
        rows.append({'ueId': ue['ueId'], 'position': position if position else 'unknown',
            'positionSource': ue.get('positionSource') if position else 'unknown',
            'servingGnbId': serving.get(ue['ueId'], 'unknown'),
            'distancesToGnb': distances[:MAX_GNBS_PER_UE], 'truncated': len(distances) > MAX_GNBS_PER_UE})
    return {'unit': 'm', 'rows': rows, 'ueCount': len(chosen), 'truncated': len(chosen) > MAX_UE_ROWS,
        'note': 'distances use the scenario position; they affect RTT together with the serving tier'}
