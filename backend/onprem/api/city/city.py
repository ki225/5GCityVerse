"""Serve city infrastructure and resident state through the city HTTP controllers."""
from __future__ import annotations
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import COMMISSION_WINDOW
from backend.onprem.domain.evidence.measurements import receiving_at
from backend.onprem.domain.scenarios.decision_results import echo_matches
from datetime import datetime
from datetime import timezone
import math
import time


def iso(stamp):
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat()


def inventory_items(value, namespace=None):
    if (not isinstance(value, dict) or not isinstance(value.get('items'), list)
            or len(value['items']) > 4096 or value.get('metadata', {}).get('continue')):
        raise ValueError('Incomplete inventory')
    if namespace and any(p.get('metadata', {}).get('namespace') != namespace for p in value['items']):
        raise ValueError('Foreign namespace')
    return value['items']


def project_health(inventory, nodes, config, namespace, observed):
    items = inventory_items(inventory, namespace)
    site_ids = {s['id'] for s in config['sites']}
    node_sites = {n['metadata']['name']: n['metadata'].get('labels', {}).get('cityverse.io/site')
                  for n in inventory_items(nodes)} if nodes is not None else {}
    pods = [p for p in items if p.get('kind') == 'Pod']
    controllers = [p for p in items if p.get('kind') in ('Deployment', 'StatefulSet')]
    workloads, expected = [], set()
    for obj in controllers:
        meta, spec, status = (obj.get(k, {}) for k in ('metadata', 'spec', 'status'))
        template = spec.get('template', {})
        labels = template.get('metadata', {}).get('labels', {})
        app, nf = labels.get('app.kubernetes.io/name', ''), labels.get('nf', '')
        matched = next((w for w in config['workloads'] if w['workload'] in (app, meta.get('name'))
                        or w['workload'] == 'free5gc-' + nf), None)
        site = (template.get('metadata', {}).get('annotations', {}).get('cityverse.io/site')
                or labels.get('cityverse.io/compute-site-id') or labels.get('cityverse.io/site')
                or template.get('spec', {}).get('nodeSelector', {}).get('cityverse.io/site')
                or (matched or {}).get('siteId'))
        if matched and matched['category'] == 'ran':
            site = matched['siteId']
        if site not in site_ids:
            continue
        if matched:
            expected.add(matched['workload'])
        selector = spec.get('selector', {})
        match = selector.get('matchLabels', {})
        # Unknown selector expressions must never accidentally select every Pod.
        supported = bool(match) and not selector.get('matchExpressions')
        selected = [p for p in pods if supported and all(p['metadata'].get('labels', {}).get(k) == v
                    for k, v in match.items()) and not p['metadata'].get('deletionTimestamp')]
        desired = spec.get('replicas', 1)
        if type(desired) is not int or not 0 <= desired <= 10000:
            raise ValueError('Invalid replica count')
        ready = sum(any(c.get('type') == 'Ready' and c.get('status') == 'True'
                        for c in p.get('status', {}).get('conditions', [])) for p in selected)
        current = status.get('observedGeneration', -1) >= meta.get('generation', 0)
        failed = any(p.get('status', {}).get('phase') == 'Failed' for p in selected)
        if not supported:
            health, reason = 'unknown', 'unsupported_selector'
        elif desired == 0:
            health, reason = 'inactive', 'scaled_to_zero'
        elif not current:
            health, reason = 'degraded', 'rollout_pending'
        elif ready == 0:
            health, reason = 'error', 'required_replicas_unavailable'
        elif ready < desired or failed or status.get('updatedReplicas', desired) < desired:
            health, reason = 'degraded', 'replicas_not_ready'
        elif any(_recent_restart(c, observed) for p in selected
                 for c in p.get('status', {}).get('containerStatuses', [])):
            health, reason = 'degraded', 'container_restarted'
        else:
            health, reason = 'healthy', 'required_replicas_ready'
        workloads.append(dict(id=meta['name'], siteId=site,
            function=(matched or {}).get('function', nf.upper() or app or meta['name']),
            required=(matched or {}).get('function') != 'WebUI', health=health, reason=reason,
            desiredReplicas=desired, readyReplicas=ready,
            placementSource='workload-spec', observedAt=iso(observed), validUntil=iso(COMMISSION_WINDOW.valid_until(observed))))
    for row in config['workloads']:
        if row['workload'] not in expected and row['function'] != 'WebUI':
            workloads.append(dict(id=row['workload'], function=row['function'], siteId=row['siteId'],
                required=True, health='error', reason='configured_workload_missing',
                desiredReplicas=None, readyReplicas=0, placementSource='operator-configuration',
                observedAt=iso(observed), validUntil=iso(COMMISSION_WINDOW.valid_until(observed))))
    infra = []
    for site in config['sites']:
        rows = [r for r in workloads if r['siteId'] == site['id']]
        required = [r for r in rows if r['required']]
        health = next((s for s in ('error', 'unknown', 'degraded', 'healthy', 'inactive')
                       if any(r['health'] == s for r in required)), 'reserved')
        if site.get('managementMode') in {'dynamic', 'declared'} and not rows:
            # Catalog presence does not prove native absence or runtime readiness.
            health = 'unknown'
        infra.append(dict(id=site['id'], kind=site['tier'], health=health,
            reason=next((r['reason'] for r in required if r['health'] == health),
                        'native_status_not_verified' if health == 'unknown' else 'not_deployed'),
            desiredReplicas=(sum(r['desiredReplicas'] for r in required)
                if all(r['desiredReplicas'] is not None for r in required) else None),
            readyReplicas=sum(r['readyReplicas'] for r in required), workloads=rows,
            source='kubernetes-workload-readiness', observedAt=iso(observed), validUntil=iso(COMMISSION_WINDOW.valid_until(observed))))
    # Private join material; only the sanitized infra projection leaves the API.
    return infra, pods, node_sites


def _recent_restart(container, observed):
    value = container.get('lastState', {}).get('terminated', {}).get('finishedAt')
    try:
        return 0 <= observed - iso_datetime(value).timestamp() <= 300
    except (ValueError, TypeError, AttributeError):
        return False


def unknown_health(config):
    return [dict(id=s['id'], kind=s['tier'], health='unknown', reason='observation_unavailable',
                 desiredReplicas=None, readyReplicas=None, workloads=[], source='kubernetes-workload-readiness',
                 observedAt=None, validUntil=None) for s in config['sites']]


def stamp(value):
    from backend.onprem.core.time_codec import seconds
    try:
        result = value if type(value) in (int, float) else seconds(value)
        return result if math.isfinite(result) else None
    except (ValueError, TypeError, AttributeError):
        return None


def measured(value):
    return value if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None


def path_traffic(row, now):
    """Latest end-to-end receiver reading of the row's current job; never per-hop evidence."""
    if (row.get('state') != 'traffic-active' or not row.get('jobId')
            or not row.get('pduEstablished') or row.get('direction') not in ('ul', 'dl', 'bidirectional')):
        return None
    closed = receiving_at(row, now)
    if closed is None:
        return None
    sample = row['receiverMeasurement']
    direction = sample.get('direction')
    legs = dict(ul=sample if direction in ('ul', 'bidirectional') else None,
                dl=sample if direction == 'dl' else sample.get('downlink') if direction == 'bidirectional' else None)
    rates, starts, ends = {}, [], []
    for name, leg in legs.items():
        window = (leg or {}).get('receiverWindow') or (leg or {}).get('receiverInterval') or {}
        bps = measured(window.get('bits_per_second'))
        rates[name + 'Mbps'] = None if bps is None else bps / 1e6
        packets, lost = measured(window.get('packets')), measured(window.get('lost_packets'))
        if packets and lost is not None and lost <= packets:
            rates[name + 'LossPercent'] = 100 * lost / packets
        length = measured(window.get('seconds'))
        if length is None and measured(window.get('start')) is not None and measured(window.get('end')) is not None:
            length = measured(window['end'] - window['start'])
        if leg is not None:
            end = measured(window.get('closedAt'))
            if (bps is None or not length or end is None or not COMMISSION_WINDOW.contains_age(now - end)
                    or length > end or leg.get('pduSessionId', row.get('pduSessionId')) != row.get('pduSessionId')):
                return None
            starts.append(end - length)
            ends.append(end)
    if not starts:
        return None
    result = dict(rates, source='native-iperf3-receiver', observedAt=iso(closed),
                  validUntil=iso(COMMISSION_WINDOW.valid_until(closed)),
                  windowStart=iso(min(starts)), windowEnd=iso(max(ends)))
    probe = sample.get('applicationProbe') or {}
    opened, ended = measured(probe.get('windowStart')), measured(probe.get('windowEnd'))
    if (not probe.get('error') and opened is not None and ended is not None
            and measured(probe.get('sent')) and opened >= (row.get('jobStartedAt') or 0)
            and COMMISSION_WINDOW.contains_age(now - ended) and echo_matches(sample, probe)):
        rtt = measured((probe.get('rttMs') or {}).get('p95'))
        loss = measured(probe.get('lossRatio'))
        if rtt is not None:
            result['rttP95Ms'] = rtt
        if loss is not None and loss <= 1:
            result['lossPercent'] = loss * 100  # UDP echo loss, not packet loss
    return result


def project_paths(raw, config, *, topology_revision):
    if not raw or raw.get('stage') not in ('starting', 'running'):
        return [], None, 'no_active_round'
    scope = {key: raw.get(key) for key in ('roundId', 'generation', 'sequence')}
    scope.update(populationRevision=raw.get('populationRevision', 0), topologyRevision=topology_revision)
    sites = {w['workload']: w['siteId'] for w in config['workloads']}
    paths = []
    now = time.time()
    for row in raw.get('startupReceipt', {}).get('demands', []):
        point = row.get('position')
        if not point:
            continue
        cell = row.get('actualGnbId') or row.get('expectedGnbId')
        site = sites.get(row.get('upfId'))
        location = dict(position=point)
        if row.get('buildingId'):
            location['buildingId'] = row['buildingId']
        observed = stamp(row.get('observedAt')) if row.get('pduEstablished') and row['state'] == 'traffic-active' else None
        window = dict(observedAt=iso(observed) if observed is not None else None,
                      validUntil=iso(COMMISSION_WINDOW.valid_until(observed)) if observed is not None else None)
        source = 'resident/' + row['ueId'] if row.get('ueId') else location.get('buildingId')
        # TS 23.501 §4.2.7 defines N3 and N6. Site IDs represent endpoints on the map.
        segments = [dict(fromId=source, toId=cell, interface='access',
                         state='configured' if cell else 'unknown', **window),
                    dict(fromId=cell, toId=site, interface='N3',
                         state='configured' if site and cell else 'unknown', **window)]
        application = None
        app_site = row.get('applicationSite')
        if app_site and row.get('applicationReady') and row.get('applicationInstanceId'):
            application = dict(id=row['applicationInstanceId'], siteId=app_site)
            segments.append(dict(fromId=site, toId=app_site, interface='N6',
                                 state='configured' if site else 'unknown', **window))
        paths.append(dict(id=row['demandId'], demandGroupId=row['demandId'], profileId=row['serviceId'],
                          slice=row['serviceId'], state=row['state'], reason=row.get('reason') or row['state'],
                          sourceLocation=location, deviceCount=int(row.get('registered', False)),
                          sessionCount=int(row.get('pduEstablished', False)), requestedUes=1,
                          segments=segments, application=application, traffic=path_traffic(row, now),
                          ueId=row.get('ueId'), upfId=row.get('upfId'),
                          actualGnbId=row.get('actualGnbId'), expectedGnbId=row.get('expectedGnbId')))
    return paths[:200], scope, 'available' if paths else 'native_path_unavailable'


def project_pods(inventory, config, namespace):
    if not isinstance(inventory, dict) or not isinstance(inventory.get('items'), list) or len(inventory['items']) > 4096 or inventory.get('metadata', {}).get('continue'):
        raise ValueError('Incomplete Pod inventory')
    sites = {s['id'] for s in config['sites']}
    rows = []
    for pod in inventory['items']:
        meta, spec, status = (pod.get(k, {}) for k in ('metadata', 'spec', 'status'))
        if meta.get('namespace') != namespace:
            raise ValueError('Unexpected Pod namespace')
        labels = meta.get('labels', {})
        name, app, nf = meta.get('name', ''), labels.get('app.kubernetes.io/name', ''), labels.get('nf', '')
        matched = next((w for w in config['workloads'] if app == w['workload']
                        or (w['workload'].startswith('free5gc-') and nf == w['workload'][8:])
                        or name.startswith(w['workload']+'-')), None)
        if not matched:
            continue
        site = labels.get('cityverse.io/site') or meta.get('annotations', {}).get('cityverse.io/site')
        binding = 'pod-metadata' if site in sites else 'configured-workload'
        site = site if site in sites else matched['siteId']
        states = {c['name']: c for c in status.get('containerStatuses', [])}
        containers = []
        for c in spec.get('containers', []):
            state = states.get(c['name'], {})
            containers.append(dict(name=c['name'], image=c.get('image'),
                requests={k: c.get('resources', {}).get('requests', {}).get(k) for k in ('cpu', 'memory')},
                limits={k: c.get('resources', {}).get('limits', {}).get(k) for k in ('cpu', 'memory')},
                ready=state.get('ready', False), restarts=state.get('restartCount', 0)))
        rows.append(dict(name=name, uid=meta.get('uid'), namespace=namespace, siteId=site,
            siteBinding=binding, workload=matched['workload'], function=matched['function'],
            category=matched['category'], phase='Terminating' if meta.get('deletionTimestamp') else status.get('phase', 'Unknown'),
            ready=any(c.get('type') == 'Ready' and c.get('status') == 'True' for c in status.get('conditions', [])),
            node=spec.get('nodeName'), podIp=status.get('podIP'), containers=containers))
    return sorted(rows, key=lambda row: (row['siteId'], row['function'], row['name']))


class CityProjection:
    """Presentation port injected once by the API composition entry point."""

    @staticmethod
    def catalog(city):
        return project_city_catalog(city)

    health = staticmethod(project_health)
    unknown_health = staticmethod(unknown_health)
    paths = staticmethod(project_paths)

    @staticmethod
    def infrastructure(inventory, config, namespace, observed):
        pods = project_pods(inventory, config, namespace)
        return dict(schemaVersion='cityverse.city-infra/v1', source='kubernetes-pod-spec',
                    observedAt=observed, namespace=namespace, pods=pods, usageAvailable=False)

    @staticmethod
    def observability(revision, topology_digest, scope, infra, paths, reason, *, city_id, config_digest):
        from backend.onprem.api.projections.scenarios import (
            public_spatial_record, public_topology_revision)
        return dict(schemaVersion='cityverse.city-observability/v1', cityId=city_id, configDigest=config_digest,
                    topologyRevision=public_topology_revision(revision), topologyDigest=topology_digest,
                    scope=public_spatial_record(scope), infra=infra, paths=paths, pathStatus=reason, usageAvailable=False)


def project_city_catalog(city):
    from backend.onprem.domain.city.projections import catalog
    if city is None:
        raise ValueError('Validated metre city catalog required')
    return catalog(city)

import asyncio
from starlette.responses import JSONResponse


class CityInfraController:
    def __init__(self, context, *, reader):
        self.context, self.reader = context, reader

    async def status(self, request):
        if request.query_params:
            return JSONResponse({'error': 'INVALID_INFRA_QUERY'}, status_code=400)
        try:
            if self.reader is None:
                raise ValueError('Not configured')
            data = await asyncio.to_thread(self.reader)
            return JSONResponse(data, headers={'Cache-Control': 'no-store'})
        except Exception:
            # Do not leak kubectl stderr, raw Pod manifests or credential paths.
            return JSONResponse({'error': 'INFRA_OBSERVATION_UNAVAILABLE'}, status_code=503,
                                headers={'Cache-Control': 'no-store'})

class CityObservabilityController:
    def __init__(self, context, *, reader):
        self.context, self.reader = context, reader

    async def status(self, request):
        headers = {'Cache-Control': 'no-store'}
        if request.query_params:
            return JSONResponse({'error': 'INVALID_CITY_OBSERVABILITY_QUERY'}, status_code=400, headers=headers)
        try:
            if self.reader is None:
                raise ValueError('Not configured')
            return JSONResponse(await asyncio.to_thread(self.reader), headers=headers)
        except Exception:
            return JSONResponse({'error': 'CITY_OBSERVABILITY_UNAVAILABLE'}, status_code=503, headers=headers)

class ResidentPopulationController:
    def __init__(self, context, *, service):
        self.context = context
        self.service = service

    async def status(self, request):
        snapshot = await asyncio.to_thread(self.service.snapshot)
        return JSONResponse(snapshot, headers={'Cache-Control': 'no-store'})

from backend.onprem.api.common.http_boundary import json_error


class UeController:
    def __init__(self, context):
        self.context = context

    async def bootstrap_status(self, request):
        return JSONResponse(await self.context.city_bootstrap.status(), headers={'Cache-Control': 'no-store'})

    async def bootstrap_start(self, request):
        from backend.onprem.api.common.http_boundary import bounded_request_body
        from backend.onprem.domain.intents.city_resolution import decode_city_demand_json
        try:
            raw = await bounded_request_body(request) if request is not None else b''
            if raw:
                value = decode_city_demand_json(raw)
                if type(value) is not dict or set(value) != {'ueIds'}:
                    raise ValueError('Expected a ueIds object')
                ue_ids = value['ueIds']
                if (type(ue_ids) is not list or not ue_ids
                        or any(type(ue_id) is not str or not ue_id or ue_id != ue_id.strip()
                               or not ue_id.isprintable() for ue_id in ue_ids)
                        or len(set(ue_ids)) != len(ue_ids)):
                    raise ValueError('Expected a nonempty list of distinct UE IDs')
        except (ValueError, UnicodeError):
            return json_error(400, 'INVALID_BOOTSTRAP_UE_IDS', 'A nonempty list of distinct UE IDs is required')
        result, status = await self.context.city_bootstrap.start(ue_ids if raw else None)
        return JSONResponse(result, status_code=status, headers={'Cache-Control': 'no-store'})
