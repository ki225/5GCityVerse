"""Internal immutable batch raw storage; public snapshots remain fully hydrated."""
from copy import deepcopy
import hashlib
import json
import math
import re

TABLE = '''CREATE TABLE IF NOT EXISTS batch_raw_receipts (
round_id TEXT NOT NULL, action_id TEXT NOT NULL, binding_sha TEXT NOT NULL,
raw_sha TEXT NOT NULL, raw_json TEXT NOT NULL, PRIMARY KEY(round_id,action_id))'''
DETACHED_RESERVATION_JSON_MAX = 49152  # Encodes within the worker's 64 KiB base64 argv cap.


class BatchCheckpoint:
    """One diagnostic schema shared by the producer and durable ledger."""

    PHASES = frozenset(('native_preflight', 'receiver_prepare', 'client_measurement',
                       'native_postflight', 'evidence_reduce', 'cleanup', 'final_freshness'))
    REQUIRED = frozenset({'observerNow'} | {name + suffix for name in
        ('startedAt', 'finishedAt', 'receiverStartedAt', 'receiverFinishedAt') for suffix in ('Min', 'Max')})
    OPTIONAL = frozenset(('observerBoottime', 'phaseSpans'))

    @classmethod
    def valid(cls, phase, diagnostics):
        if (phase not in cls.PHASES or not isinstance(diagnostics, dict)
                or not cls.REQUIRED <= diagnostics.keys()
                or diagnostics.keys() - cls.REQUIRED - cls.OPTIONAL):
            return False
        if any(value is not None and (type(value) not in (int, float) or not math.isfinite(value))
               for key, value in diagnostics.items() if key != 'phaseSpans'):
            return False
        if 'observerBoottime' in diagnostics:
            value = diagnostics['observerBoottime']
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                return False
        if 'phaseSpans' in diagnostics:
            from backend.onprem.traffic.protocol import validate_batch_spans
            if not validate_batch_spans(diagnostics['phaseSpans']):
                return False
        return True

def encoded(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)

def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()

def same_json(left, right):
    """Type-strict comparison without repeatedly serializing immutable reports."""
    if type(left) is not type(right): return False
    if isinstance(left,dict):
        return left.keys()==right.keys() and all(same_json(left[k],right[k]) for k in left)
    if isinstance(left,list):
        return len(left)==len(right) and all(same_json(a,b) for a,b in zip(left,right))
    return left==right

def binding(snapshot, action):
    return digest(encoded({'roundId':snapshot['roundId'],'generation':snapshot['generation'],
                           'actionId':action['id'],'token':action['token'],'jobs':action['jobs'],
                           **({key: action[key] for key in ('shardIndex', 'shardCount') if key in action})}))

def receipt(db, snapshot, action):
    row=db.execute('SELECT binding_sha,raw_sha,raw_json FROM batch_raw_receipts WHERE round_id=? AND action_id=?',
                   (snapshot['roundId'],action['id'])).fetchone()
    if not row or row[0]!=binding(snapshot,action) or digest(row[2])!=row[1]:
        raise ValueError('Missing/corrupt or mismatched immutable batch receipt')
    return row

def require_actions(db, snapshot):
    owned = {row[0] for row in db.execute('SELECT action_id FROM batch_raw_receipts WHERE round_id=?',
                                        (snapshot['roundId'],))}
    actions = [a for a in snapshot.get('actions',[]) if a.get('id') in owned]
    if len(actions)!=len(owned) or {a['id'] for a in actions}!=owned:
        raise ValueError('Immutable batch receipt action missing or duplicated')
    if any(not isinstance(a.get('workerDiagnostics'),dict) for a in actions):
        raise ValueError('Immutable batch diagnostics missing')


def control_projection(db, snapshot):
    """Ownership/workload control only; NOT hydrated evidence or policy input.

    Validate references and binding metadata without reading raw_json. Actual
    raw bytes are still hash-verified by every public hydration/acceptance path.
    """
    require_actions(db, snapshot)
    rows = {a: (b, h) for a, b, h in db.execute(
        'SELECT action_id,binding_sha,raw_sha FROM batch_raw_receipts WHERE round_id=?',
        (snapshot['roundId'],))}
    for action in snapshot.get('actions', []):
        diagnostics = action.get('workerDiagnostics')
        reference = diagnostics.get('rawRecordsRef') if isinstance(diagnostics, dict) else None
        row = rows.get(action.get('id'))
        if row is None and not (isinstance(diagnostics, dict) and 'rawRecordsRef' in diagnostics):
            continue  # Original legacy inline evidence is not upgraded/accepted.
        if (row is None or not isinstance(diagnostics, dict)
                or 'rawRecords' in diagnostics
                or not isinstance(row[1], str) or re.fullmatch(r'[0-9a-f]{64}', row[1]) is None
                or row[0] != binding(snapshot, action)
                or reference != {'schema': 'cityverse.batch-raw/v1', 'sha256': row[1]}):
            raise ValueError('Invalid immutable batch control reference/binding')
        mode, reservation = action.get('executionMode'), action.get('detachedReservation')
        if mode is not None or reservation is not None:
            if (mode != 'detached-shard-v1' or not isinstance(reservation, dict)
                    or len(encoded(reservation).encode()) > DETACHED_RESERVATION_JSON_MAX):
                raise ValueError('Invalid detached batch control reservation')
    fields = ('roundId', 'generation', 'stage', 'executionOutcome', 'fleetLease')
    action_fields = ('id', 'kind', 'mode', 'token', 'jobs', 'stage', 'cleanupVerified',
                     'shardIndex', 'shardCount',
                     'workload', 'offeredBySupi', 'aggregateKbps', 'bindings',
                     'executionMode', 'detachedReservation')
    return {'controlOnly': True, **{k: snapshot[k] for k in fields if k in snapshot},
            'perUe': [{k: r[k] for k in ('supi', 'scenario', 'slice', 'podUid') if k in r}
                      for r in snapshot.get('perUe', [])],
            'actions': [{k: a[k] for k in action_fields if k in a}
                        for a in snapshot.get('actions', [])]}

def hydrate(db, snapshot):
    require_actions(db,snapshot)
    result=deepcopy(snapshot)
    for action in result.get('actions',[]):
        diagnostics=action.get('workerDiagnostics')
        if not isinstance(diagnostics,dict) or 'rawRecordsRef' not in diagnostics:
            if isinstance(diagnostics,dict) and db.execute('SELECT 1 FROM batch_raw_receipts WHERE round_id=? AND action_id=?',
                                                          (result['roundId'],action['id'])).fetchone():
                raise ValueError('Immutable batch reference missing')
            continue
        if 'rawRecords' in diagnostics:
            raise ValueError('Ambiguous inline/referenced batch receipt')
        row=receipt(db,result,action)
        if diagnostics.pop('rawRecordsRef') != {'schema':'cityverse.batch-raw/v1','sha256':row[1]}:
            raise ValueError('Invalid immutable batch receipt reference')
        diagnostics['rawRecords']=json.loads(row[2])
    return result

def compact(db, snapshot):
    require_actions(db,snapshot)
    result=deepcopy(snapshot)
    for action in result.get('actions',[]):
        diagnostics=action.get('workerDiagnostics')
        if not isinstance(diagnostics,dict): continue
        if 'rawRecordsRef' in diagnostics:
            # Internal references are validated even on metadata-only updates.
            row=receipt(db,result,action)
            if diagnostics['rawRecordsRef']!={'schema':'cityverse.batch-raw/v1','sha256':row[1]} or 'rawRecords' in diagnostics:
                raise ValueError('Invalid immutable batch reference')
            continue
        existing=db.execute('SELECT 1 FROM batch_raw_receipts WHERE round_id=? AND action_id=?',
                            (result['roundId'],action['id'])).fetchone()
        if existing:
            row=receipt(db,result,action)
            if digest(encoded(diagnostics.get('rawRecords')))!=row[1]:
                raise ValueError('Immutable batch raw evidence changed')
            diagnostics.pop('rawRecords')
            diagnostics['rawRecordsRef']={'schema':'cityverse.batch-raw/v1','sha256':row[1]}
    return result
