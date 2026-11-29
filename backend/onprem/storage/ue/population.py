"""Persist UE population transitions and verified identity checkpoints."""
from __future__ import annotations
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, is_fresh
from backend.onprem.storage.core import sql_runtime as runtime_sql
from backend.onprem.storage.ue import records as state_records
from dataclasses import asdict
from uuid import uuid4
import json
import time
from backend.onprem.storage.core.codec import dumps


class PopulationTransitionJournal:
    """One bounded pending command and birth/retirement records for current fleet."""
    def __init__(self, store, clock=None):
        self.store, self.clock = store, time.time if clock is None else clock

    @staticmethod
    def initialize(db):
        state_records.execute(db, runtime_sql.Query.CREATE_UE_POPULATION_CURRENT_INITIALIZE)

    @staticmethod
    def _read(db):
        row = state_records.execute(db, runtime_sql.Query.SELECT_UE_POPULATION_CURRENT_READ).fetchone()
        if row is None:
            return None
        return json.loads(row[0])

    @staticmethod
    def _compact(record):
        """Keep current identities and a fixed subscriber quarantine, not history."""
        from backend.onprem.core.errors import ContractError
        from backend.onprem.core.settings import BASE_IMSI
        schema=record.get('journal_schema')
        if schema not in (None,'current-population/v2'):
            raise ContractError('unsupported_population_journal_schema')
        slots=record.get('quarantined_subscriber_slots',[])
        if (not isinstance(slots,list) or len(slots)>1000
                or any(type(i) is not int or not 0<=i<1000 for i in slots)
                or len(set(slots))!=len(slots)):
            raise ContractError('invalid_population_subscriber_quarantine')
        used=set(slots)
        rows=record['births']+record['tombstones']+list((record.get('delta') or {}).get('added_records',()))
        if not record.get('network_scope'):
            scopes={r['device']['network_scope'] for r in rows}
            if len(scopes)!=1:
                raise ContractError('population_network_scope_or_subscriber_changed')
            record['network_scope']=scopes.pop()
        for row in rows:
            supi=row['supi']
            try:
                slot=int(supi.removeprefix('imsi-'))-BASE_IMSI
            except (AttributeError,ValueError):
                raise ContractError('invalid_population_subscriber_quarantine') from None
            if (not 0<=slot<1000 or supi!=f'imsi-{BASE_IMSI+slot}'
                    or row['device']['network_scope']!=record['network_scope']):
                raise ContractError('population_network_scope_or_subscriber_changed')
            used.add(slot)
        record['quarantined_subscriber_slots']=sorted(used)
        # The latest completed departure is enough: each prior departure already
        # crossed native absence before the next delta was admitted. Its SUPI
        # remains quarantined for the entire fleet, including expired reserves.
        record['tombstones']=record['tombstones'][-100:]
        record['journal_schema']='current-population/v2'

    @staticmethod
    def _save(db, record):
        from backend.onprem.domain.intents.device_contracts import digest
        PopulationTransitionJournal._compact(record)
        if record.get('delta'):
            value = dict(record['delta'])
            value.pop('version', None)
            record['delta']['version'] = digest(value)
        state_records.execute(db, runtime_sql.Query.INSERT_UE_POPULATION_CURRENT_SAVE, (dumps(record, sort=False, compact=False),))

    def current(self):
        with self.store.connect() as db:
            self.initialize(db)
            return self._read(db)

    @staticmethod
    def assert_no_pending(db,allow_stop=False):
        from backend.onprem.core.errors import ContractError
        PopulationTransitionJournal.initialize(db)
        value = PopulationTransitionJournal._read(db)
        if value and value.get('delta') and value['delta']['state'] not in {'committed', 'expired'} and not (allow_stop and value['delta']['state']=='quiesced'):
            raise ContractError('pending_population_owns_generation')

    def _transaction(self, db):
        state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
        self.initialize(db)
        self.store._assert_recovery_clear(db, require_fresh=True)

    def quiesce(self,lease):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.scenarios.readiness import owns_lease
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease
        if type(lease) is not ServiceIntentTrafficLease:
            raise ContractError('typed_population_lease_required')
        with self.store.connect() as db:
            self._transaction(db)
            record=self._read(db)
            if not record or not record.get('delta'):
                return
            if not owns_lease(record.get('cleanup_lease',record['lease']),lease):
                raise ContractError('foreign_population_lease')
            record['cleanup_lease']=lease.to_dict()
            if record['delta']['state'] not in {'committed','expired'}:
                record['delta']['state']='quiesced'
                self._save(db,record)

    def confirm_stopped(self,lease,proof):
        """Close a quiesced journal only after actual whole-fleet native absence."""
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.scenarios.readiness import owns_lease
        from backend.onprem.core.time_codec import seconds
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease
        if type(lease) is not ServiceIntentTrafficLease:
            raise ContractError('typed_population_lease_required')
        if (not isinstance(proof,dict) or proof.get('source')!='native-round-release/v1'
                or proof.get('scope')!='known-round-and-managed-runtime'
                or proof.get('globalSmfInventoryComplete') is not True
                or any(proof.get(k) is not True for k in ('trafficStopped','policiesAbsent','rulesRestored','uesReleased','podsAbsent'))
                or not is_fresh(seconds(proof.get('observedAt')), self.clock(), EVIDENCE_WINDOW)):
            raise ContractError('population_requires_complete_native_stop_proof')
        with self.store.connect() as db:
            self._transaction(db)
            record=self._read(db)
            if not record or not record.get('delta'):
                return
            if not owns_lease(record.get('cleanup_lease',record['lease']),lease):
                raise ContractError('foreign_population_lease')
            current=self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            already_empty=current and current['generation']==record['generation'] and not record['births'] and record['revision']>0
            if (not current or type(proof.get('generation')) is not int or proof['generation']!=current['generation']
                    or (current['generation']<=record['generation'] and not already_empty)
                    or current['allocation'] or any(current['desired'].values())):
                raise ContractError('population_stop_generation_changed')
            if record['delta']['state'] not in {'quiesced','expired','committed'}:
                raise ContractError('population_must_quiesce_before_stop_confirmation')
            record['delta']['state']='expired'
            record['stop_proof']=proof
            self._save(db,record)

    def reserve(self, add_counts, remove_device_ids, *, lease, expected_population_revision,
                operation_id, profile, idempotency_key, valid_until,baseline_snapshot=None,replacement_constraint=None):
        from backend.onprem.storage.ue.generations import HeldUERepository
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.device_contracts import DeviceAllocation
        from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
        from backend.onprem.domain.intents.device_contracts import ReservedUE
        from backend.onprem.domain.intents.device_contracts import UEAdmissionLaunchProfile
        from backend.onprem.domain.evidence.ue import birth_proof
        from backend.onprem.domain.intents.device_contracts import digest
        from backend.onprem.domain.scenarios.readiness import owns_lease
        from backend.onprem.domain.intents.contracts import required
        from backend.onprem.domain.city.population import validate_counts
        from backend.onprem.core.settings import BASE_IMSI
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease
        if type(lease) is not ServiceIntentTrafficLease or not lease.active(self.clock()):
            raise ContractError('active_typed_population_lease_required')
        from backend.onprem.domain.intents.device_contracts import CurrentDeviceLaunchContract
        current_contract=type(profile) is CurrentDeviceLaunchContract
        if (not current_contract and (type(profile) is not UEAdmissionLaunchProfile or profile.valid_until <= self.clock())
                or not profile.device_sessions):
            raise ContractError('commissioned_device_population_profile_required')
        counts = validate_counts(add_counts)
        if replacement_constraint is not None:
            from backend.onprem.domain.intents.device_contracts import ExactSessionReplacement
            if type(replacement_constraint) is not ExactSessionReplacement:
                raise ContractError('typed_exact_replacement_required')
            replacement_constraint.validate_profile(profile)
            original=replacement_constraint.original_record['device']
            if (sum(counts.values())!=1 or counts.get(original['access_slice'])!=1 or remove_device_ids
                    or replacement_constraint.parent['intent_id']!=lease.intent_id):
                raise ContractError('replacement_population_scope_changed')
        removes = tuple(remove_device_ids)
        if any(not isinstance(d, str) or not d for d in removes) or len(set(removes)) != len(removes):
            raise ContractError('exact_device_removals_required')
        if not any(counts.values()) and not removes:
            raise ContractError('empty_population_delta')
        if type(expected_population_revision) is not int or expected_population_revision < 0:
            raise ContractError('invalid_population_revision')
        required(operation_id, 'operation_id'); required(idempotency_key, 'idempotency_key')
        expiry = min(float(valid_until), lease.valid_until,
            *(() if current_contract else (profile.valid_until,)))
        if not self.clock() < expiry:
            raise ContractError('expired_population_reservation')
        from backend.onprem.domain.scenarios.readiness import lease_identity
        fingerprint = digest({'lease': lease_identity(lease), 'counts': counts, 'remove': sorted(removes),
                              'base': expected_population_revision, 'profile': profile.to_dict(),
                              **({'replacement':replacement_constraint.to_dict()} if replacement_constraint else {})})
        with self.store.connect() as db:
            self._transaction(db)
            current = self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if replacement_constraint is not None and (not current or replacement_constraint.parent['generation']!=current['generation']):
                raise ContractError('replacement_generation_changed')
            held = HeldUERepository._read(db)
            record = self._read(db)
            owned_empty=(current and record and record['generation']==current['generation']
                and (record.get('delta') or {}).get('state')=='committed' and not record['births']
                and bool(record['tombstones']) and record['revision']>0)
            if record and record.get('residentSuperseded'):
                raise ContractError('fixed_residents_own_native_population_authority')
            if (not current or (not current['allocation'] and not owned_empty) or any('device' not in row for row in current['allocation'])
                    or not held or held.state != 'consumed' or held.consumed_generation != current['generation']
                    or not held.devices
                    or (held.owner_id, held.operation_id, held.request_id) != (lease.owner_id, lease.operation_id, lease.request_id)):
                raise ContractError('population_requires_original_owned_device_fleet')
            if record and record['generation'] != current['generation']:
                # An unresolved old command cannot be hidden by a new fleet.
                if record.get('delta') and record['delta']['state'] not in {'committed', 'expired'}:
                    raise ContractError('population_generation_changed')
                record = None
            if record is None:
                births = []
                for index, row in enumerate(current['allocation']):
                    births.append(dict(row, podIndex=index, deviceBirthId=digest([current['generation'], index, row['device']]),
                                       deviceBornAt=current['created'],nativeBirth=birth_proof(baseline_snapshot or {},row['device']['device_id'])))
                record = {'generation': current['generation'], 'revision': 0, 'lease': lease.to_dict(),
                          'network_scope':held.network_scope,'births': births, 'next_index': len(births), 'tombstones': [], 'delta': None, 'writes': {}}
            if not owns_lease(record['lease'],lease):
                raise ContractError('foreign_population_lease')
            previous = record.get('delta')
            if previous and record.get('idempotency_key') == idempotency_key:
                recorded_fingerprint=record.get('request_fingerprint',previous['fingerprint'])
                if recorded_fingerprint != fingerprint or previous['operation_id'] != operation_id:
                    raise ContractError('population_idempotency_conflict')
                if previous['valid_until']<=self.clock() and previous['state']!='committed':
                    raise ContractError('expired_population_delta_cannot_reactivate')
                record['lease']=lease.to_dict()
                record['request_fingerprint']=fingerprint
                self._save(db,record)
                return HeldPopulationDelta.from_dict(previous)
            if previous and previous['state'] not in {'committed', 'expired'}:
                if previous['state'] == 'reserved' and previous['valid_until'] <= self.clock():
                    previous['state'] = 'expired'
                else:
                    raise ContractError('pending_population_owns_generation')
            if record['revision'] != expected_population_revision:
                raise ContractError('stale_population_revision')
            record['lease']=lease.to_dict()
            for row in record['births']:
                if row.get('nativeBirth')!=birth_proof(baseline_snapshot or {},row['device']['device_id']):
                    raise ContractError('population_birth_incarnation_changed')
            by_id = {row['device']['device_id']: row for row in record['births']}
            if replacement_constraint is not None:
                replacement_constraint.validate_retired(record['tombstones'])
            if any(d not in by_id for d in removes):
                raise ContractError('foreign_or_partial_device_removal')
            # No arbitrary SUPI supplied by caller. Credential slots remain
            # quarantined for this fleet, even after absence, until fleet ends.
            self._compact(record)
            used=set(record['quarantined_subscriber_slots'])
            candidates = [BASE_IMSI + index for index in range(1000) if index not in used]
            if len(candidates) < sum(counts.values()) or len(by_id) + sum(counts.values()) > 100:
                raise ContractError('population_subscriber_pool_exhausted')
            catalog = dict(profile.device_sessions)
            pdu_ids = {(group, logical): pdu for group, logical, pdu in profile.device_session_ids}
            devices, sessions, additions = [], [], []
            scope=record.get('network_scope',held.network_scope)
            if scope!=held.network_scope or any(row['device']['network_scope']!=scope for row in record['births']+record['tombstones']):
                raise ContractError('population_network_scope_changed')
            record['network_scope']=scope
            for group, count in counts.items():
                if count and group not in catalog:
                    raise ContractError('population_profile_group_missing')
                for _ in range(count):
                    number = candidates.pop(0)
                    supi = f'imsi-{number}'
                    device = DeviceAllocation('device-' + supi, supi, (number - BASE_IMSI) // 250, group, scope, catalog[group])
                    reserved = tuple(ReservedUE(supi, pdu_ids[(group, s.session_id)], group, device.credential_group,
                                               uuid4().hex, s.session_id) for s in device.sessions)
                    index = record['next_index']; record['next_index'] += 1
                    additions.append({'supi': supi, 'slice': group, 'credentialGroup': device.credential_group,
                        'device': device.to_dict(), 'reservedSessions': [asdict(s) for s in reserved],
                        'podIndex': index, 'deviceBirthId': str(uuid4()), 'deviceBornAt': self.clock()})
                    if replacement_constraint is not None:
                        additions[-1].update(replacement_constraint.added_metadata())
                    devices.append(device); sessions.extend(reserved)
            delta = HeldPopulationDelta(str(uuid4()), 'new', lease.lease_id, lease.owner_id, lease.operation_id,
                lease.request_id, operation_id, current['generation'], record['revision'], record['revision'] + 1,
                'reserved', self.clock(), expiry, tuple(devices), tuple(sessions), removes, tuple(additions),
                tuple(by_id[d] for d in removes), fingerprint)
            if replacement_constraint is not None:replacement_constraint.validate_delta(delta)
            record.update(delta=delta.to_dict(), idempotency_key=idempotency_key,request_fingerprint=fingerprint,writes={})
            if not baseline_snapshot:
                raise ContractError('population_requires_fresh_native_baseline')
            record['baseline_snapshot']=baseline_snapshot
            # Seal stable pod indices onto original records exactly once. No
            # Pod spec changes: these metadata fields are controller-private.
            state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_RESERVE, (dumps(record['births'], sort=False, compact=False, strict=False), current['generation']))
            self._save(db, record)
            return HeldPopulationDelta.from_dict(record['delta'])

    def _owned(self, db, handle, *, exact_version=False):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
        if type(handle) is not HeldPopulationDelta:
            raise ContractError('typed_population_delta_required')
        record = self._read(db)
        if (not record or not record.get('delta') or any(record['delta'][field] != getattr(handle, field)
                for field in ('delta_id', 'lease_id', 'owner_id', 'start_operation_id', 'request_id', 'operation_id', 'generation', 'fingerprint'))):
            raise ContractError('foreign_population_delta')
        for field in ('added_devices','reserved_sessions','removed_device_ids','added_records','removed_records'):
            if HeldPopulationDelta.from_dict(record['delta']).__dict__[field]!=getattr(handle,field):
                raise ContractError('population_handle_content_changed')
        if exact_version and record['delta']['version'] != handle.version:
            raise ContractError('stale_population_delta')
        last = state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_OWNED).fetchone()[0]
        if last != handle.generation:
            raise ContractError('population_generation_changed')
        return record

    def read_owned(self, handle):
        """Read a typed delta and its generation fence in one database snapshot."""
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_READ_OWNED)
            return self._owned(db, handle)

    def authorize(self, handle, phase):
        from backend.onprem.core.errors import ContractError
        with self.store.connect() as db:
            self._transaction(db)
            record = self._owned(db, handle)
            state = record['delta']['state']
            if phase == 'adding' and state in {'adding', 'added_ready', 'retiring', 'committed'}:
                return record
            if phase == 'retiring' and state in {'retiring', 'committed'}:
                return record
            if state=='reserved':
                self._owned(db, handle, exact_version=True)
            if self.clock() >= record['delta']['valid_until']:
                raise ContractError('expired_population_delta')
            if phase == 'adding':
                if state != 'reserved':
                    raise ContractError('population_not_reserved')
                allocation = record['births'] + record['delta']['added_records']
                self._allocation(db, handle.generation, allocation)
            elif phase == 'retiring':
                if state not in {'reserved', 'added_ready'} or (record['delta']['added_devices'] and state != 'added_ready'):
                    raise ContractError('population_additions_not_proved')
            else:
                raise ContractError('invalid_population_authorization')
            record['delta']['state'] = phase
            self._save(db, record)
            return record


    @staticmethod
    def _allocation(db, generation, rows):
        from backend.onprem.core.settings import SLICES
        counts = {name: sum(row['slice'] == name for row in rows) for name in SLICES}
        state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_ALLOCATION, (dumps(rows, sort=False, compact=False, strict=False), dumps(counts, sort=False, compact=False, strict=False), generation))

    def mark_write(self, handle, key, phase, **evidence):
        """Journal intent BEFORE dispatch. Repeated dispatch requests are refused."""
        from backend.onprem.core.errors import ContractError
        with self.store.connect() as db:
            self._transaction(db)
            record = self._owned(db, handle)
            if self.clock()>=record['delta']['valid_until'] or record['delta']['state'] not in {'adding','retiring'}:
                raise ContractError('population_native_dispatch_not_authorized')
            entry = record['writes'].setdefault(key, {})
            if phase in entry:
                return False
            entry[phase] = {'at': self.clock(), **evidence}
            self._save(db, record)
            return True

    def update(self, handle, *, state=None, committed=False,observed_snapshot=None):
        from backend.onprem.domain.evidence.ue import birth_proof
        with self.store.connect() as db:
            self._transaction(db)
            record = self._owned(db, handle)
            if state:
                record['delta']['state'] = state
            if committed:
                removed = set(record['delta']['removed_device_ids'])
                rows = json.loads(dumps(record['births'] + record['delta']['added_records'], sort=False, compact=False, strict=False))
                record['births'] = [r for r in rows if r['device']['device_id'] not in removed]
                for row in record['births']:
                    row['nativeBirth']=birth_proof(observed_snapshot or {},row['device']['device_id'])
                if record['delta']['removed_records']:
                    record['tombstones']=list(record['delta']['removed_records'])
                record['revision'] = record['delta']['next_revision']
                record['delta']['state'] = 'committed'
                self._allocation(db, handle.generation, record['births'])
            self._save(db, record)
            return record

from backend.onprem.core.errors import EvidenceError
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, NO_SKEW_WINDOW
from copy import deepcopy
from hashlib import sha256

SCHEMA = 'cityverse.ue-verified-identity/v1'
TABLE = 'ue_verified_identity_checkpoint'


class MissingVerifiedIdentityCheckpoint(ValueError):
    """Known schema/current roster, but no successful observation was saved yet."""


def allocation_identity_digest(allocation):
    return 'sha256:' + sha256(dumps(allocation).encode()).hexdigest()


def initialize_verified_identity(db):
    db.execute('CREATE TABLE IF NOT EXISTS ue_verified_identity_checkpoint ('
        'generation_id INTEGER PRIMARY KEY, allocation_digest TEXT NOT NULL, '
        'schema_version TEXT NOT NULL, observed_at TEXT NOT NULL, '
        'identity_json TEXT NOT NULL, digest TEXT NOT NULL)')


def save_verified_identity(db, result, *, now=None):
    """Called inside GenerationStore.save's transaction, after its current CAS.

    Invalid/unavailable observations still update public status, but cannot erase
    or create a trusted identity. No historical status is promoted.
    """
    from backend.onprem.domain.evidence.ue import verified_device_state
    from backend.onprem.core.time_codec import seconds
    from backend.onprem.core.errors import ContractError
    now = time.time() if now is None else now
    if (not isinstance(result, dict) or result.get('status') != 'established'
            or result.get('schemaVersion') != 'cityverse.current-state/v2'
            or type(result.get('generation')) is not int
            or not isinstance(result.get('observedAt'), str)):
        return False
    row = db.execute('SELECT id,desired,allocation,created FROM generations ORDER BY id DESC LIMIT 1').fetchone()
    if row is None or row[0] != result['generation']:
        return False
    allocation = json.loads(row[2])
    generation = dict(generation=row[0], desired=json.loads(row[1]), allocation=allocation,
                      created=row[3], populationRevision=0)
    population = db.execute('SELECT value FROM ue_population_current WHERE slot=1').fetchone()
    if population:
        current = json.loads(population[0])
        if current.get('generation') == row[0]:
            generation['populationRevision'] = current['revision']
    try:
        observed = seconds(result.get('observedAt'))
        count = sum(generation['desired'].values())
        if (not allocation or count <= 0 or count != len(allocation)
                or len({record['device']['device_id'] for record in allocation}) != count
                or not is_fresh(observed, now, NO_SKEW_WINDOW)
                or any(type(result.get(key)) is not int or result[key] != count for key in
                       ('requested', 'allocated', 'registered', 'pduEstablished', 'trafficVerified'))
                or type(result.get('failed')) is not int or result['failed'] != 0
                or result.get('errors') != []):
            return False
        verified, _ = verified_device_state(generation, result, now=now, maximum_age=EVIDENCE_MAX_AGE_SECONDS)
        if (not verified['perSession'] or verified['registered'] != count
                or any(not session.get('pfcpSeid') for session in verified['perSession'])):
            return False
    except (EvidenceError, ContractError, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        return False
    identity = {key: deepcopy(verified[key]) for key in
                ('schemaVersion', 'source', 'generation', 'populationRevision', 'devices', 'perSession')}
    payload = dict(schema_version=SCHEMA, generation=row[0],
        allocation_digest=allocation_identity_digest(allocation),
        observed_at=result['observedAt'], identity=identity)
    previous = db.execute('SELECT observed_at,digest FROM ue_verified_identity_checkpoint WHERE generation_id=?',
                          (row[0],)).fetchone()
    if previous and seconds(previous[0]) > observed:
        return False
    if previous and seconds(previous[0]) == observed and previous[1] != allocation_identity_digest(payload):
        return False
    db.execute('INSERT INTO ue_verified_identity_checkpoint VALUES (?,?,?,?,?,?) '
        'ON CONFLICT(generation_id) DO UPDATE SET allocation_digest=excluded.allocation_digest,'
        'schema_version=excluded.schema_version,observed_at=excluded.observed_at,'
        'identity_json=excluded.identity_json,digest=excluded.digest',
        (row[0], payload['allocation_digest'], SCHEMA, payload['observed_at'],
         dumps(identity), allocation_identity_digest(payload)))
    return True
