"""Trusted, current-only population transactions over the existing UE writer, with the fixed SQL they use.

Native admission and policy ports are mandatory. Reserving a delta never grants
permission to sample new sessions; only a native proof and inherited policies do.
An interrupted external phase is read back by its owner, never blindly replayed.
Operation records, intent traffic lease and drain tables are read and written here.
"""
from __future__ import annotations

import hashlib
import json
import time
from copy import deepcopy

from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS, session_rows, V2
from backend.onprem.domain.city.population import (
    canonical as _encoded,
    validate_population_delta as validate_request,
)
from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.readiness import (
    lease_identity,
    lease_renewal_follows,
    ServiceIntentTrafficLease,
)
from backend.onprem.storage.rounds import receipts as batch_receipts
from backend.onprem.storage.rounds import state as live_state
from backend.onprem.storage.rounds.store import ReceiptSQL, RoundSQL


def ensure_operations_table(db):
    return db.execute(('CREATE TABLE IF NOT EXISTS scenario_population_operations '
    '(operation_id TEXT PRIMARY KEY, round_id TEXT NOT NULL, owner_id TEXT NOT NULL, '
    'fingerprint TEXT NOT NULL, record TEXT NOT NULL)'))


def ensure_round_index(db):
    return db.execute(('CREATE INDEX IF NOT EXISTS scenario_population_round ON scenario_population_operations(round_id)'))


def operation_receipt(db, parameters):
    return db.execute(('SELECT fingerprint,record FROM scenario_population_operations WHERE operation_id=?'), parameters)


def replace_operation(db, parameters):
    return db.execute(('UPDATE scenario_population_operations SET record=? WHERE operation_id=?'), parameters)


def insert_operation(db, parameters):
    return db.execute(('INSERT INTO scenario_population_operations VALUES(?,?,?,?,?)'), parameters)


def operations_table_exists(db):
    return db.execute(("SELECT 1 FROM sqlite_master WHERE name='scenario_population_operations'"))


def owned_operation(db, parameters):
    return db.execute(('SELECT record FROM scenario_population_operations WHERE operation_id=? AND owner_id=?'), parameters)


def operation_owner(db, parameters):
    return db.execute(('SELECT round_id,owner_id,fingerprint,record FROM scenario_population_operations WHERE operation_id=?'), parameters)


def round_operation(db, parameters):
    return db.execute(('SELECT record FROM scenario_population_operations WHERE operation_id=? AND round_id=?'), parameters)


def held_allocation(db, parameters):
    return db.execute(('SELECT handle FROM intent_traffic_held WHERE round_id=?'), parameters)


def held_table_exists(db):
    return db.execute(("SELECT 1 FROM sqlite_master WHERE type='table' AND name='intent_traffic_held'"))


def drain_permit(db, parameters):
    return db.execute(('SELECT permit FROM intent_traffic_drain WHERE round_id=?'), parameters)


def read_lease(db,round_id):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='intent_traffic_leases'").fetchone():
        return None
    row=db.execute('SELECT lease,state,restoration FROM intent_traffic_leases WHERE round_id=?',(round_id,)).fetchone()
    return None if row is None else dict(lease=json.loads(row[0]),state=row[1],
                                        restoration=json.loads(row[2]) if row[2] else None)


def _install(db):
    ensure_operations_table(db)
    ensure_round_index(db)


def population_authority(db, snapshot, lease, record=None):
    if snapshot.get('fixedPopulation') is not None:
        raise RoundConflict('Fixed residents cannot use dynamic population mutations')
    entry = read_lease(db, snapshot.get('roundId'))
    current = ServiceIntentTrafficLease.from_dict(entry['lease']) if entry else None
    previous = ServiceIntentTrafficLease.from_dict(record.get('authority_lease', record['lease'])) if record else lease
    if (type(lease) is not ServiceIntentTrafficLease or current is None
            or not lease_renewal_follows(lease, current) or not lease_renewal_follows(previous, current)
            or entry['state'] != 'active' or not current.active(time.time())
            or snapshot.get('requestId') != lease.request_id or snapshot.get('schemaVersion') != V2
            or snapshot.get('stage') in {'cleaning', 'completed'}):
        raise RoundConflict('Population does not own an active formal v2 fleet')
    return current


def population_snapshot(db, lease):
    snapshot = live_state.read_current_state(db)
    population_authority(db, snapshot, lease)
    session_rows(snapshot)
    return snapshot


def reserve(ledger, lease, operation_id, request, idempotency_key):
    request = validate_request(request)
    if any(not isinstance(v, str) or not 0 < len(v) <= 256 for v in (operation_id, idempotency_key)):
        raise ValueError('Exact population operation and idempotency key required')
    fingerprint = hashlib.sha256(_encoded([lease_identity(lease), request, idempotency_key]).encode()).hexdigest()
    with ledger.database.connection() as db:
        _install(db)
        snapshot = population_snapshot(db, lease)
        old = operation_receipt(db, (operation_id,)).fetchone()
        if old:
            if old[0] != fingerprint:
                raise RoundConflict('Population operation input changed')
            record = json.loads(old[1])
            record['authority_lease'] = population_authority(db, snapshot, lease, record).to_dict()
            replace_operation(db, (_encoded(record), operation_id))
            return record
        pending = snapshot.get('populationPending')
        if pending or snapshot.get('populationRevision', 0) != request['expected_population_revision']:
            raise RoundConflict('Population revision is superseded or busy')
        device_ids = {r['deviceId'] for r in snapshot['devices']}
        if not set(request['remove_device_ids']) <= device_ids:
            raise RoundConflict('Removal is outside this owned fleet')
        record = dict(operation_id=operation_id, round_id=snapshot['roundId'], owner_id=lease.owner_id,
            generation=snapshot['generation'], lease=lease.to_dict(), request=request,
            idempotency_key=idempotency_key, phase='reserved', receipts={}, delta=None, pending=True,
            reservation_dispatch_started=False)
        insert_operation(db, (operation_id, snapshot['roundId'], lease.owner_id, fingerprint, _encoded(record)))
        snapshot['populationPending'] = dict(operationId=operation_id, baseRevision=request['expected_population_revision'])
        snapshot.setdefault('populationRevision', 0)
        snapshot['sequence'] += 1
        RoundSQL.replace_snapshot(db, (_encoded(snapshot), snapshot['roundId']))
        return record


def read(ledger, operation_id, owner):
    with ledger.database.read_connection() as db:
        if not operations_table_exists(db).fetchone():
            return None
        row = owned_operation(db, (operation_id, owner)).fetchone()
        return json.loads(row[0]) if row else None


def completed_publication(ledger,lease,operation_id,request,idempotency_key):
    """Exact completed acknowledgement is readback, never new launch authority.

    The original immutable lease/round/cohort must still be current. Its timer
    or restoring state cannot make an already committed publication unknowable.
    """
    request=validate_request(request)
    if any(not isinstance(v,str) or not 0<len(v)<=256 for v in (operation_id,idempotency_key)):
        raise ValueError('Exact population operation and idempotency key required')
    fingerprint=hashlib.sha256(_encoded([lease_identity(lease),request,idempotency_key]).encode()).hexdigest()
    with ledger.database.read_connection() as db:
        if not operations_table_exists(db).fetchone():return None
        row=operation_owner(db, (operation_id,)).fetchone()
        if row is None:return None
        if row[1]!=lease.owner_id or row[2]!=fingerprint:
            raise RoundConflict('Population operation input changed')
        record=json.loads(row[3])
        if record.get('phase')!='completed' or record.get('pending') is not False:return None
        snapshot=live_state.read_current_state(db)
        entry=read_lease(db,snapshot.get('roundId'))
        current=ServiceIntentTrafficLease.from_dict(entry['lease']) if entry else None
        original=ServiceIntentTrafficLease.from_dict(record['lease'])
        watermark=ServiceIntentTrafficLease.from_dict(record.get('authority_lease',record['lease']))
        delta=record.get('delta',{})
        if (current is None or not lease_renewal_follows(original,current) or not lease_renewal_follows(lease,current)
                or not lease_renewal_follows(watermark,current)
                or snapshot.get('roundId')!=row[0] or snapshot.get('requestId')!=lease.request_id
                or snapshot.get('schemaVersion')!=V2 or snapshot.get('generation')!=record.get('generation')
                or record.get('owner_id')!=lease.owner_id or record.get('operation_id')!=operation_id
                or snapshot.get('populationRevision')!=delta.get('next_revision')
                or snapshot.get('populationPending')):
            raise RoundConflict('Completed population publication lineage changed')
        return record


def checkpoint(ledger, lease, operation_id, expected_phase, phase, *, delta=None, receipt=None, exclude=None):
    with ledger.database.connection() as db:
        snapshot = population_snapshot(db, lease)
        row = owned_operation(db, (operation_id, lease.owner_id)).fetchone()
        if row is None:
            raise RoundConflict('Population operation unavailable')
        record = json.loads(row[0])
        record['authority_lease'] = population_authority(db, snapshot, lease, record).to_dict()
        if (record['phase'] != expected_phase or snapshot.get('populationPending', {}).get('operationId') != operation_id
                or record['generation'] != snapshot['generation']):
            raise RoundConflict('Population checkpoint superseded')
        record['phase'] = phase
        if delta is not None:
            record['delta'] = deepcopy(delta)
        if receipt is not None:
            record['receipts'][phase] = deepcopy(receipt)
        if exclude is not None:
            snapshot['populationSamplingExcluded'] = sorted(exclude)
            snapshot['sequence'] += 1
            RoundSQL.replace_snapshot(db, (_encoded(snapshot), snapshot['roundId']))
        replace_operation(db, (_encoded(record), operation_id))
        return record


def reservation_dispatch(ledger,lease,operation_id):
    with ledger.database.connection() as db:
        snapshot=population_snapshot(db,lease)
        row=owned_operation(db, (operation_id,lease.owner_id)).fetchone()
        record=json.loads(row[0]) if row else None
        if (not record or record['phase']!='reserved' or record['delta'] is not None
                or snapshot.get('populationPending',{}).get('operationId')!=operation_id):
            raise RoundConflict('Population reservation dispatch superseded')
        record['reservation_dispatch_started']=True
        replace_operation(db, (_encoded(record),operation_id))


def commit(ledger, lease, operation_id, native):
    from backend.onprem.domain.intents.device_contracts import PopulationReadback, HeldPopulationDelta
    if type(native) is not PopulationReadback or native.ready is not True or native.removed_native_absent is not True:
        raise RoundConflict('Complete native population barrier required')
    target = native.current_snapshot
    target_rows = session_rows(target)
    from backend.onprem.domain.evidence.measurements import fresh
    if target.get('schemaVersion') != V2 or not fresh(target.get('observedAt')):
        raise RoundConflict('Fresh native v2 cohort required')
    with ledger.database.connection() as db:
        snapshot = population_snapshot(db, lease)
        record = json.loads(owned_operation(db, (operation_id, lease.owner_id)).fetchone()[0])
        record['authority_lease'] = population_authority(db, snapshot, lease, record).to_dict()
        delta = HeldPopulationDelta.from_dict(record['delta'])
        if (record['phase'] != 'native_ready' or snapshot.get('populationPending', {}).get('operationId') != operation_id
                or native.generation != snapshot['generation'] or target.get('generation') != native.generation
                or native.population_revision != delta.next_revision
                or snapshot.get('populationRevision', 0) != delta.base_revision):
            raise RoundConflict('Population commit fence changed')
        before = {r['sessionKey']: r for r in session_rows(snapshot)}
        after = {r['sessionKey']: r for r in target_rows}
        removed = {k for k, r in before.items() if r['deviceId'] in delta.removed_device_ids}
        retained = set(before) - removed
        expected_added = {d.device_id for d in delta.added_devices}
        if (not retained <= set(after) or removed.intersection(after)
                or {r['deviceId'] for k, r in after.items() if k not in retained} != expected_added
                or any(any(before[k].get(f) != after[k].get(f) for f in IDENTITY_FIELDS) for k in retained)):
            raise RoundConflict('Population commit changed surviving native identity')
        if expected_added and record['receipts'].get('inherited', {}).get('session_keys') != sorted(set(after) - retained):
            raise RoundConflict('New native sessions lack exact policy inheritance')
        if any(a.get('kind') == 'traffic_window' and a.get('cleanupVerified') is not True
               for a in snapshot.get('actions', ())):
            raise RoundConflict('Population publication requires drained owned windows')
        # Only native current data crosses the publication boundary. No old
        # receiver window is evidence for the new population revision.
        for field in ('devices', 'perSession', 'perUe', 'counts', 'observedAt','spatialRan'):
            if field in target:
                snapshot[field] = deepcopy(target[field])
        if snapshot.get('spatialDemand'):
            spatial_proof=deepcopy(target.get('spatialRan',{}))
            if target_rows and (spatial_proof.get('source') not in {'native-ueransim-single-commissioned-gnb/v1','native-free-ran-ue-single-session/v2'}
                    or spatial_proof.get('generation')!=native.generation
                    or {r.get('supi') for r in spatial_proof.get('bindings',())}!={r['supi'] for r in target_rows}
                    or any(r.get('pdr_far_gnb_verified') is not True for r in spatial_proof.get('bindings',()))):
                raise RoundConflict('Fresh same-vendor geographic native attachment required for population publication')
            if not target_rows:
                spatial_proof=dict(source=(snapshot.get('spatialRan') or {}).get('source','native-free-ran-ue-single-session/v2'),generation=native.generation,
                    observedAt=target.get('observedAt'),bindings=[])
            spatial_proof['roundId']=snapshot['roundId']
            snapshot['spatialRan']=spatial_proof
            snapshot.setdefault('connectivityEvidence',{})['spatialRan']=deepcopy(spatial_proof)
            snapshot['spatialDemand']['actualBindings']=deepcopy(spatial_proof['bindings'])
        snapshot.update(populationRevision=delta.next_revision, measurements=[], observedAt=None)
        snapshot.pop('nativeEmptyPopulation', None)
        marker = target.get('nativeEmptyPopulation')
        if not target_rows and marker is not None:
            if (marker.get('source') != 'native-owned-empty-population/v1'
                    or marker.get('generation') != native.generation
                    or marker.get('populationRevision') != delta.next_revision
                    or not fresh(marker.get('observedAt'))):
                raise RoundConflict('Native empty population proof changed')
            snapshot['nativeEmptyPopulation'] = dict(deepcopy(marker), operationId=operation_id,
                deltaId=delta.delta_id, deltaVersion=delta.version)
        snapshot.pop('populationPending', None)
        snapshot.pop('populationSamplingExcluded', None)
        ReceiptSQL.ensure_window_archive_schema(db)
        for owned in snapshot.get('actions', ()):
            if owned.get('kind') in {'traffic_window', 'traffic_aggregate', 'traffic_failure'}:
                ReceiptSQL.insert_archived_window(db, (snapshot['roundId'], owned['id'], _encoded(owned)))
                batch_receipts.transfer(db, snapshot, owned)
        snapshot['actions'] = [a for a in snapshot.get('actions', ()) if a.get('kind') not in {'traffic_window', 'traffic_aggregate', 'traffic_failure'}]
        snapshot['sequence'] += 1
        record.update(phase='completed', pending=False, population_revision=delta.next_revision)
        RoundSQL.replace_snapshot(db, (_encoded(snapshot), snapshot['roundId']))
        replace_operation(db, (_encoded(record), operation_id))
        return record
