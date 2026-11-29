import time
import json
from backend.onprem.core.errors import RoundRuntimeBlocked
from backend.onprem.domain.evidence.measurements import fresh


def _retired_lists_match(first, last, same_list):
    """Fence the two original empty lists while keeping all lifecycle claims exact."""
    if set(first['targets']) != set(last['targets']):
        return False
    for target, earlier in first['targets'].items():
        later = last['targets'][target]
        left_lists = earlier['nativeAbsence']
        right_lists = later['nativeAbsence']
        if (len(left_lists) != 2 or len(right_lists) != 2 or target != earlier['scenario']['instanceId']
                or {k:v for k,v in earlier.items() if k != 'nativeAbsence'}
                != {k:v for k,v in later.items() if k != 'nativeAbsence'}):
            return False
        for resource,kind,left,right in zip(('pods','services'),('PodList','ServiceList'),left_lists,right_lists,strict=True):
            if not all(v.get('kind') == kind and v.get('apiVersion') == 'v1' and v.get('items') == []
                    and isinstance(v['metadata'].get('resourceVersion'),str) and v['metadata']['resourceVersion']
                    and not v['metadata'].get('continue') and v['metadata'].get('remainingItemCount',0) == 0
                    for v in (left,right)):
                return False
            if not same_list(resource,left,right,name=target):
                return False
    return {k:v for k,v in first.items() if k != 'targets'} == {k:v for k,v in last.items() if k != 'targets'}


def unresolved_application_row(application_rows, target, scenario, host_ref):
    """Census row for an app whose deployment is unresolved, else None.

    Unresolved means a busy command claim on the durable record, or a scenario
    row left in state 'unknown'. Such an app is reported (never served); one of
    them must not fail the census of everything else.
    """
    durable = [json.loads(r[1]) for r in application_rows if r[0] == target]
    busy = len(durable) == 1 and durable[0].get('busy') is not None
    if not busy and scenario['state'] != 'unknown':
        return None
    pins = [r.get('uid') for r in (durable[0].get('resources', ()) if len(durable) == 1 else ())
            if r.get('kind') == 'Pod']
    return dict(target=target, scenario=scenario, unresolved=True, podUid=pins[0] if len(pins) == 1 else None,
                reason='application-deployment-unresolved', busy=busy,
                state=scenario['state'], hostRef=host_ref)


def require_run_absence(proof, snapshot, pods, namespace):
    def need(value):
        if not value:
            raise RoundRuntimeBlocked('Run-owned traffic absence is unknown or incomplete')

    need(isinstance(proof, dict) and proof.get('schemaVersion') == 'cityverse.run-traffic-absence/v1'
         and proof.get('source') == 'commissioned-run-job-consumer-census'
         and proof.get('complete') is True and proof.get('namespace') == namespace
         and bool(snapshot.get('roundId')) and proof.get('roundId') == snapshot['roundId']
         and type(snapshot.get('generation')) is int and type(proof.get('generation')) is int
         and proof['generation'] == snapshot['generation']
         and fresh(proof.get('observedAt'), now=time.time())
         and isinstance(proof.get('evidenceRef'), str) and bool(proof['evidenceRef']))
    for key in ('activeJobs', 'inflightJobs', 'activeConsumers'):
        need(type(proof.get(key)) is int and proof[key] == 0)
    members = proof.get('members')
    need(isinstance(members, list) and bool(members))
    # The census cannot choose its own denominator. Composition must supply
    # the durable run-owned membership; no endpoint/Pod discovery fallback.
    expected = snapshot.get('ownedTrafficMembers')
    fields = ('podUid', 'containerId', 'container', 'restartCount', 'startedAt')
    need(isinstance(expected, list) and bool(expected)
         and all(isinstance(row, dict) for row in [*expected, *members]))
    membership = lambda rows: sorted((tuple(str(row.get(k)) for k in fields) for row in rows))
    need(membership(members) == membership(expected))
    seen = set()
    for member in members:
        need(isinstance(member, dict))
        key = (member.get('podUid'), member.get('containerId'))
        need(all(isinstance(v, str) and bool(v) for v in key) and key not in seen)
        seen.add(key)
        matches = [p for p in pods if p.get('metadata', {}).get('uid') == key[0]
                   and p['metadata'].get('namespace') == namespace]
        need(len(matches) == 1 and not matches[0]['metadata'].get('deletionTimestamp'))
        states = matches[0].get('status', {}).get('containerStatuses', [])
        containers = [c for c in states if c.get('name') == member.get('container')
                      and c.get('containerID') == key[1]]
        need(len(containers) == 1 and member.get('processesAbsent') is True
             and type(member.get('restartCount')) is int
             and member['restartCount'] == containers[0].get('restartCount')
             and bool(member.get('startedAt'))
             and member['startedAt'] == containers[0].get('state', {}).get('running', {}).get('startedAt'))
    return True
