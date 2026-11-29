"""Serve city infrastructure and resident state through the city HTTP controllers."""
from __future__ import annotations
"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import COMMISSION_WINDOW, EVIDENCE_WINDOW, is_fresh
from datetime import datetime
from datetime import timezone
import hashlib
import json
import math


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


def fresh(value, now):
    value = stamp(value)
    return value is not None and is_fresh(value, now, EVIDENCE_WINDOW)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()[:24]


def actual_site(pod, node_sites, config):
    site = node_sites.get(pod.get('spec', {}).get('nodeName'))
    return site if site in {s['id'] for s in config['sites']} else None


def predates_proof(pod, observed):
    """A replaced/restarted target cannot inherit its predecessor's session proof."""
    states = pod.get('status', {}).get('containerStatuses', [])
    return bool(states) and all(stamp(c.get('state', {}).get('running', {}).get('startedAt')) is not None
        and stamp(c['state']['running']['startedAt']) <= observed for c in states)


def project_paths(raw, config, pods, node_sites, now, *, topology_revision=None):
    from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS
    from backend.onprem.domain.scenarios.demand import PROFILE_SLICES
    from backend.onprem.api.projections.scenarios import project_native_session_bindings
    if not raw or not raw.get('roundId') or raw.get('stage') in ('completed', 'cleaning'):
        return [], None, 'no_active_round'
    spatial = raw.get('spatialDemand') or {}
    revision = spatial.get('topologyRevision')
    scope = {k: raw.get(k) for k in ('roundId', 'generation', 'populationRevision', 'sequence')}
    scope['populationRevision'] = raw.get('populationRevision', 0)
    scope['sequence'] = raw.get('sequence', 0)
    scope['topologyRevision'] = revision
    if revision is None or (topology_revision is not None and revision != topology_revision):
        return [], scope, 'topology_revision_unavailable_or_changed'
    # Old registry/ordinal history is not today's city authority. Only an
    # explicit frozen formal city reference can qualify geography projection.
    if (raw.get('cityDefinitionRef') != {'cityId':config.get('cityId'),
            'revision':config.get('configRevision')}
            or config.get('coordinates', {}).get('unit') != 'm'):
        return [], scope, 'formal_city_reference_unavailable_or_changed'
    groups = spatial.get('requestedGroups', raw.get('allocation', {}).get('demandGroups', []))
    if not isinstance(groups, list) or len(groups) > 100:
        return [], scope, 'invalid_demand_groups'
    resolved = {r['groupId']: r for r in (spatial.get('resolution') or {}).get('resolvedGroups', [])}
    by_uid = {p['metadata'].get('uid'): p for p in pods if not p['metadata'].get('deletionTimestamp')}
    fence = project_native_session_bindings(raw, now=now)
    bindings = fence.get('bindings', []) if fence.get('available') else []
    # Use producer-owned exact-session windows; never use wrapper totals as traffic.
    reports = [r for a in raw.get('actions', []) if a.get('kind') == 'traffic_window'
               for r in a.get('reports', [])]
    reports += [w for m in raw.get('measurements', []) for w in m.get('windows', [])]
    paths = []
    for group in groups:
        profile, gid = group.get('profileId'), group.get('groupId')
        if profile not in PROFILE_SLICES or not isinstance(gid, str):
            continue
        location = group.get('sourceLocation') or {}
        point = location.get('position') or {}
        from backend.onprem.domain.city.definitions import position
        try:
            position(point, config['coordinates'])
        except (ValueError, KeyError):
            continue
        members = [b for b in bindings if b.get('demandGroupId') == gid and b.get('scenario') == profile
                   and b.get('sourceLocation') == location]
        if not members:
            access = resolved.get(gid, {})
            segments = [dict(fromId=location.get('buildingId'), toId=access.get('gnbId'), interface='access', state='configured', observedAt=None, validUntil=None),
                        dict(fromId=access.get('gnbId'), toId=None, interface='N3', state='unknown', observedAt=None, validUntil=None)]
            paths.append(dict(id=digest([scope, gid, 'configured']), demandGroupId=gid, profileId=profile,
                slice=PROFILE_SLICES[profile], sourceLocation=location, deviceCount=None, sessionCount=None,
                requestedUes=group.get('ueCount'), segments=segments, application=None, traffic=None,
                state='configured', reason='native_session_evidence_unavailable'))
            continue
        # Exact routes remain separate when a building is split across gNBs/UPFs/apps.
        aggregates = {}
        for binding in members:
            proof = binding['proof']
            radio = proof['spatialRan']
            gnb = radio.get('gnbId')
            gnb_workload = next((w for w in config['workloads'] if w['siteId'] == gnb and w['category'] == 'ran'), None)
            gnb_pod = by_uid.get(radio.get('gnbPodUid'))
            if not gnb_workload or not gnb_pod:
                continue
            labels = gnb_pod['metadata'].get('labels', {})
            if labels.get('app.kubernetes.io/name') != gnb_workload['workload']:
                continue
            upf_pods = [p for p in by_uid.values() if p['metadata'].get('labels', {}).get('app.kubernetes.io/name') == binding['upf']]
            observed = min(stamp(proof['observedAt']), stamp(radio['observedAt']), stamp(fence['observedAt']))
            upf_site = actual_site(upf_pods[0], node_sites, config) if len(upf_pods) == 1 and predates_proof(upf_pods[0], observed) else None
            segments = [dict(fromId=location.get('buildingId'), toId=gnb, interface='access', state='verified', observedAt=iso(observed), validUntil=iso(EVIDENCE_WINDOW.valid_until(observed))),
                        dict(fromId=gnb, toId=upf_site, interface='N3', state='verified' if upf_site else 'unknown', observedAt=iso(observed), validUntil=iso(EVIDENCE_WINDOW.valid_until(observed)))]
            latest = {}
            for report in reports:
                owner = report.get('binding') or {}
                if (report.get('source') != 'native-iperf3-receiver' or report.get('direction') not in ('ul', 'dl')
                        or any(owner.get(k) != binding.get(k) for k in (*IDENTITY_FIELDS, 'pfcpSeid'))
                        or not fresh(report.get('finishedAt'), now) or not fresh(report.get('receiverFinishedAt'), now)
                        or type(report.get('receivedMbps')) not in (int, float) or not math.isfinite(report['receivedMbps']) or report['receivedMbps'] < 0):
                    continue
                start, end = stamp(report.get('startedAt')), stamp(report.get('finishedAt'))
                if start is None or not start < end:
                    continue
                direction = report['direction']
                if direction not in latest or end > stamp(latest[direction]['finishedAt']):
                    latest[direction] = report
            app = None
            for report in latest.values():
                try:
                    from backend.onprem.domain.intents.effect_evidence import PathEvidence
                    evidence = PathEvidence.from_dict(report.get('pathEvidence'))
                    app_pod = by_uid.get(evidence.application_pod_uid)
                    app_site = actual_site(app_pod, node_sites, config) if app_pod and predates_proof(app_pod, evidence.window_started_at) else None
                    if (not app_site or evidence.session_key != binding['sessionKey'] or evidence.upf_epoch != binding['upfEpoch']
                            or evidence.pfcp_seid != binding['pfcpSeid'] or evidence.round_id != raw['roundId']
                            or evidence.generation != raw['generation'] or evidence.receiver_id != report.get('receiverPodUid')
                            or evidence.application_pod_uid != report.get('receiverPodUid') or evidence.flow_id != report.get('flow_id')
                            or abs(evidence.observed_at - stamp(report['finishedAt'])) > .001):
                        continue
                    app = dict(id=evidence.application_instance_id, siteId=app_site)
                    segments.append(dict(fromId=upf_site, toId=app_site, interface='N6', state='verified' if upf_site else 'unknown',
                        observedAt=iso(evidence.observed_at), validUntil=iso(EVIDENCE_WINDOW.valid_until(evidence.observed_at))))
                    break
                except (ValueError, TypeError, KeyError, AttributeError):
                    pass
            # Exact measurement intervals are part of grouping: never average unrelated windows.
            window_key = [(d, r.get('startedAt'), r.get('finishedAt')) for d, r in sorted(latest.items())]
            key = digest([gnb, binding['upf'], binding['upfEpoch'], app, window_key])
            if key not in aggregates:
                aggregates[key] = dict(id=digest([scope, gid, key]), demandGroupId=gid, profileId=profile,
                    slice=PROFILE_SLICES[profile], sourceLocation=location, requestedUes=group.get('ueCount'),
                    deviceCount=0, sessionCount=0, segments=segments, application=app,
                    state='verified' if app and upf_site else 'partial', reason='native_session_path', traffic=None, _devices=set())
            path = aggregates[key]
            for previous, incoming in zip(path['segments'], segments):
                if previous['observedAt'] and incoming['observedAt']:
                    earliest = min(stamp(previous['observedAt']), stamp(incoming['observedAt']))
                    previous.update(observedAt=iso(earliest), validUntil=iso(EVIDENCE_WINDOW.valid_until(earliest)))
            path['_devices'].add(binding['deviceId'])
            path['sessionCount'] += 1
            if latest:
                if path['traffic'] is None:
                    path['traffic'] = dict(ulMbps=None, dlMbps=None, source='native-iperf3-receiver',
                        observedAt=iso(min(stamp(r['finishedAt']) for r in latest.values())),
                        validUntil=iso(EVIDENCE_WINDOW.valid_until(min(stamp(r['finishedAt']) for r in latest.values()))),
                        windowStart=iso(min(stamp(r['startedAt']) for r in latest.values())),
                        windowEnd=iso(max(stamp(r['finishedAt']) for r in latest.values())))
                for direction, r in latest.items():
                    metric = direction + 'Mbps'
                    path['traffic'][metric] = (path['traffic'][metric] or 0) + r['receivedMbps']
        for path in aggregates.values():
            path['deviceCount'] = len(path.pop('_devices'))
            paths.append(path)
    return paths, scope, 'available' if paths else 'native_path_unavailable'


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

from backend.onprem.core.errors import EvidenceError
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
            data = await asyncio.to_thread(self.reader.snapshot)
            return JSONResponse(data, headers={'Cache-Control': 'no-store'})
        except EvidenceError:
            raise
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
            return JSONResponse(await asyncio.to_thread(self.reader.snapshot), headers=headers)
        except EvidenceError:
            raise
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
        operation_ids = request.query_params.getlist('operationId') if request is not None else []
        if operation_ids:
            if len(operation_ids) != 1 or not self._bootstrap_request_token(operation_ids[0]):
                return json_error(400, 'INVALID_BOOTSTRAP_OPERATION_ID', 'A single bounded operationId is required')
            result, status = await self.context.city_bootstrap.registration_batch_status(operation_ids[0])
            return self._bootstrap_response(result, status)
        from backend.onprem.orchestration.commission.admission import scenario_admission
        status = await self.context.city_bootstrap.status()
        # Prequeue configuration only: registration readiness remains in status;
        # actual typed admission still requires its own fresh scenario capture.
        status['scenarioAdmission'] = await scenario_admission(self.context)
        return JSONResponse(status, headers={'Cache-Control': 'no-store'})

    @staticmethod
    def _bootstrap_request_token(value):
        return 0 < len(value) <= 128 and all('!' <= char <= '~' for char in value)

    @staticmethod
    def _bootstrap_response(result, status):
        from backend.onprem.core.errors import EVIDENCE_RETRY_AFTER_SECONDS
        headers = {'Cache-Control': 'no-store'}
        if result.get('error') == 'EVIDENCE_UNAVAILABLE':
            headers['Retry-After'] = str(EVIDENCE_RETRY_AFTER_SECONDS)
        return JSONResponse(result, status_code=status, headers=headers)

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
        keys = request.headers.getlist('idempotency-key') if request is not None else []
        if raw:
            if len(keys) != 1 or not self._bootstrap_request_token(keys[0]):
                return json_error(400, 'INVALID_BOOTSTRAP_IDEMPOTENCY_KEY', 'A single bounded Idempotency-Key is required')
            result, status = await self.context.city_bootstrap.start_registration_batch(ue_ids, idempotency_key=keys[0])
            return self._bootstrap_response(result, status)
        if keys:
            return json_error(400, 'INVALID_BOOTSTRAP_UE_IDS', 'Idempotency-Key requires an explicit UE list')
        if self.context.city_bootstrap.start_in_progress:
            result = await self.context.city_bootstrap.status()
            return JSONResponse(result, status_code=202, headers={'Cache-Control': 'no-store'})
        handoff = request is not None and request.headers.get('X-CityVerse-Registration-Mode') == 'batch'
        async with self.context.application_admission_lock:
            result, status = await self.context.city_bootstrap.start(**({'batch_handoff': True} if handoff else {}))
        return self._bootstrap_response(result, status)
