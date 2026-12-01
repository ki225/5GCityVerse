"""Project individual UE milestones from the resident and demand records."""
from collections import defaultdict
import json

from backend.onprem.domain.scenarios.lifecycle import operation_progress, round_released

# The UE progress page is polled every 10 s; an answer older than this is stale and must not be shown as current.
STALE_AFTER_SECONDS = 20


def project_connections(value, residents, cache, after, limit, *, cells=()):
    cell_ids = {c['workload']: c['id'] for c in cells}
    groups = defaultdict(list)
    for demand in (value.get('startupReceipt') or {}).get('demands', []):
        groups[demand['ueId']].append(demand)
    rows = []
    errors = []
    ended = value['stage'] == 'completed'
    for ue, demands in groups.items():
        resident = residents.get(ue, {})
        binding = demands[0] if round_released(value) or not resident.get('podUid') else resident
        name = binding.get('podName') or resident.get('podName')
        uid = binding.get('podUid') or resident.get('podUid')
        pod = cache.get('Pod', name, uid=uid) if cache and name and uid else None
        live = bool(pod and not pod['metadata'].get('deletionTimestamp') and pod.get('status', {}).get('phase') == 'Running')
        registered = live and resident.get('state') == 'registered' and uid == resident.get('podUid')
        bound = [r for r in demands if r.get('podUid') == uid]
        pdu = registered and (resident.get('sessionState') == 'active' or any(r.get('pduEstablished') for r in bound))
        started = live and not ended and any(r.get('trafficStarted') and not r.get('trafficStopped') for r in bound)
        def receiving(row):
            if row.get('podUid') != uid or not row.get('receiverVerified') or row.get('measurementError'):
                return False
            app = cache.get('Pod', row['applicationInstanceId'], uid=row.get('applicationPodUid'))
            return bool(app and not app['metadata'].get('deletionTimestamp') and app.get('status', {}).get('phase') == 'Running')
        receiver = started and all(receiving(r) for r in demands)
        failure = next((r['reason'] for r in demands if r.get('state') == 'failed'), None)
        if failure:
            errors.append(dict(code='scenario.demand_failed', detail=failure[:2000]))
        expected = next((r['expectedGnbId'] for r in demands if r.get('expectedGnbId')), None)
        actual = None
        if registered:
            try:
                endpoint = json.loads(pod['metadata']['annotations']['cityverse.io/spatial-access'])['endpoint']
                actual = cell_ids.get(endpoint)
            except (KeyError, TypeError, ValueError):
                pass
            if not cells:
                actual = next((r['actualGnbId'] for r in demands if r.get('actualGnbId')), None)
        status = ('failed' if failure else 'ready' if receiver else 'traffic_started' if started else
                  'pdu_established' if pdu else 'registered' if registered else 'waiting')
        rows.append(dict(deviceId=ue, groupId=demands[0]['demandId'], profileId=demands[0]['serviceId'], podName=name if live else None,
                         podUid=uid if live else None, expectedGnbId=expected, actualGnbId=actual,
                         registered=registered, pduEstablished=pdu, trafficStarted=started, receiverVerified=receiver,
                         observedAt=max((r.get('observedAt') or value['observedAt']) for r in demands),
                         status=status, logs=[]))
    counts = {k: sum(bool(r[k]) for r in rows) for k in ('registered','pduEstablished','trafficStarted','receiverVerified')}
    counts.update(allocated=sum(bool(r['podUid']) for r in rows),
                  approvedGnb=sum(bool(r['actualGnbId']) and r['expectedGnbId'] == r['actualGnbId'] for r in rows))
    total = len(rows)
    ready = bool(total and counts['receiverVerified'] == total)
    # A running round with some failed demands is 'ready'; the failed rows carry status 'failed'.
    status = ('stopped' if ended else 'ready' if ready or value['stage'] == 'running'
              else 'failed' if value['stage'] == 'failed' else 'preparing')
    binding = dict(roundId=value['roundId'], generation=value['generation'], requestId=value['requestId'], scenarioId=value['roundId'])
    checks = dict(nativeFresh=bool(total and counts['allocated'] == total), registered=counts['registered'] == total,
                  pduEstablished=counts['pduEstablished'] == total, approvedGnb=counts['approvedGnb'] == total,
                  trafficJobsStarted=counts['trafficStarted'] == total, receiverWindowFresh=ready)
    state = operation_progress('succeeded' if ready or ended else 'failed' if status == 'failed' else 'running',
                               value['stage'])
    readiness = dict(schemaVersion='cityverse.scenario-readiness/v1', **binding, binding=binding, populationRevision=None,
                     requestedUes=total, observedUes=counts['registered'], ready=ready,
                     status='ready' if ready else 'not_ready', checks=checks, blockers=errors[:32],
                     snapshotRevision=None, evidenceState='complete' if ready else 'partial', operationProgress=state)
    logs = value.get('progressEvents', [])
    page = [e for e in logs if e['sequence'] > after][:limit]
    cursor = page[-1]['sequence'] if page else after
    return dict(schemaVersion='cityverse.ue-connection-progress/v1', roundId=value['roundId'],
                generation=value['generation'], sequence=value['sequence'], stage=value['stage'], status=status,
                requestedUes=total, updatedAt=value['observedAt'], observedAt=value['observedAt'], refreshAfterSeconds=2,
                staleAfterSeconds=STALE_AFTER_SECONDS,
                counts=counts, error=next(iter(errors), None), readiness=readiness, ues=rows, historical=ended,
                operationProgress=state, logRetention='round', logSourceError=None, logs=dict(items=page, after=after,
                nextAfter=cursor, hasMore=bool(logs and logs[-1]['sequence'] > cursor), total=len(logs)))
