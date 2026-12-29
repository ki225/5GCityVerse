"""Project individual UE milestones from the resident and demand records."""
from collections import defaultdict
import json
import time
from backend.onprem.domain.evidence.measurements import receiving_at
from backend.onprem.domain.evidence.registration import ue_control_unready, ue_exited

from backend.onprem.domain.scenarios.lifecycle import operation_progress, round_released

# The UE progress page is polled every 10 s; an answer older than this is stale and must not be shown as current.
STALE_AFTER_SECONDS = 20


def project_connections(value, residents, cache, after, limit, *, cells=(), live_demands=None):
    """`live_demands` is the demand IDs the SMF still holds a session for; None means the SMF inventory is unavailable."""
    cell_ids = {c['workload']: c['id'] for c in cells}
    groups = defaultdict(list)
    for demand in (value.get('startupReceipt') or {}).get('demands', []):
        groups[demand['ueId']].append(demand)
    rows = []
    errors = []
    cleaning = value['stage'] == 'cleaning'
    ended = value['stage'] == 'completed'
    now = time.time()
    for ue, demands in groups.items():
        resident = residents.get(ue, {})
        binding = demands[0] if round_released(value) or not resident.get('podUid') else resident
        name = binding.get('podName') or resident.get('podName')
        uid = binding.get('podUid') or resident.get('podUid')
        pod = cache.get('Pod', name, uid=uid) if cache and name and uid else None
        live = bool(pod and not pod['metadata'].get('deletionTimestamp')
                    and pod.get('status', {}).get('phase') == 'Running' and not ue_exited(pod)
                    and not ue_control_unready(pod))
        registered = live and resident.get('state') == 'registered' and uid == resident.get('podUid')
        bound = [r for r in demands if r.get('podUid') == uid]
        # Registration and session management are separate (TS 23.502 §4.2.2.2.2, §4.3.2.2.1).
        pdu = registered and (None if live_demands is None else any(r['demandId'] in live_demands for r in bound))
        started = live and not ended and any(r.get('trafficStarted') and not r.get('trafficStopped') for r in bound)
        def receiving(row):
            if row.get('podUid') != uid or receiving_at(row, now) is None:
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
        status = ('failed' if failure else 'ready' if receiver and pdu else 'traffic_started' if started else
                  'pdu_established' if pdu else 'registered' if registered else 'waiting')
        rows.append(dict(deviceId=ue, groupId=demands[0]['demandId'], profileId=demands[0]['serviceId'], podName=name if live else None,
                         podUid=uid if live else None, expectedGnbId=expected, actualGnbId=actual,
                         registered=registered, pduEstablished=pdu, trafficStarted=started, receiverVerified=receiver,
                         observedAt=max((r.get('observedAt') or value['observedAt']) for r in demands),
                         status=status, logs=[]))
    counts = {k: sum(bool(r[k]) for r in rows) for k in ('registered','pduEstablished','trafficStarted','receiverVerified')}
    if any(r['pduEstablished'] is None for r in rows):
        counts['pduEstablished'] = None
    counts.update(allocated=sum(bool(r['podUid']) for r in rows),
                  approvedGnb=sum(bool(r['actualGnbId']) and r['expectedGnbId'] == r['actualGnbId'] for r in rows))
    total = len(rows)
    # Cleanup can begin while the last receiver window is still fresh.
    ready = bool(not cleaning and total and counts['receiverVerified'] == counts['registered'] == counts['pduEstablished'] == total)
    status = ('stopped' if ended else 'failed' if value['stage'] == 'failed'
              else 'blocked' if cleaning and value.get('cleanupStatus') == 'blocked'
              else 'stopping' if cleaning else 'ready' if ready else 'blocked' if errors else 'preparing')
    binding = dict(roundId=value['roundId'], generation=value['generation'], requestId=value['requestId'], scenarioId=value['roundId'])
    checks = dict(nativeFresh=bool(total and counts['allocated'] == total), registered=counts['registered'] == total,
                  pduEstablished=counts['pduEstablished'] == total, approvedGnb=counts['approvedGnb'] == total,
                  trafficJobsStarted=counts['trafficStarted'] == total, receiverWindowFresh=ready)
    # A round that ran to completion after an execution failure did not succeed.
    failed = status == 'failed' or (ended and value.get('executionOutcome') == 'failed')
    state = operation_progress('failed' if failed else 'succeeded' if ready or ended else 'running', value['stage'])
    readiness = dict(schemaVersion='cityverse.scenario-readiness/v1', **binding, binding=binding, populationRevision=None,
                     requestedUes=total, observedUes=counts['registered'], ready=ready,
                     status='ready' if ready else 'not_ready', checks=checks, blockers=errors[:32],
                     snapshotRevision=None, evidenceState='complete' if ready else 'partial', operationProgress=state)
    logs = value.get('progressEvents', [])
    page = [e for e in logs if e['sequence'] > after][:limit]
    cursor = page[-1]['sequence'] if page else after
    return dict(schemaVersion='cityverse.ue-connection-progress/v1', roundId=value['roundId'],
                generation=value['generation'], sequence=value['sequence'], stage=value['stage'], status=status,
                cleanupStatus=value.get('cleanupStatus'), requestedUes=total,
                updatedAt=value['observedAt'], observedAt=value['observedAt'], refreshAfterSeconds=2,
                counts=counts, error=next(iter(errors), None), readiness=readiness, ues=rows, historical=ended,
                operationProgress=state, logRetention='round', logSourceError=None, logs=dict(items=page, after=after,
                nextAfter=cursor, hasMore=bool(logs and logs[-1]['sequence'] > cursor), total=len(logs)))
