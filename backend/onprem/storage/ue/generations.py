"""Read generations and transact held UE allocations in the generation store."""
from backend.onprem.storage.core import sql_runtime as runtime_sql
from backend.onprem.storage.ue import records as state_records
from backend.onprem.storage.ue.population import PopulationTransitionJournal
from pathlib import Path
import json

from backend.onprem.storage.core.connection import Journal, open_db

def decode_generation(row):
    if row is None:
        return None
    return {"generation": row[0], "desired": json.loads(row[1]), "allocation": json.loads(row[2]),
            "created": row[3], "result": json.loads(row[4]),
            "lastEstablishedAt": row[5] if len(row) > 5 else None}


class ReadOnlyGenerationStore:
    """Inspect an existing UE ledger without creating or migrating it."""

    def __init__(self, path: Path):
        self.path = Path(path).resolve(strict=True)

    def _read(self, sql):
        with open_db(self.path, mode='ro', timeout=5) as db:
            return db.execute(sql).fetchone()

    def current(self):
        row = self._read("SELECT g.*, w.last_established FROM generations g "
                         "LEFT JOIN ue_reconciliation_watchdogs w ON w.generation_id=g.id "
                         "ORDER BY g.id DESC LIMIT 1")
        return decode_generation(row)


class GenerationRepository(Journal):
    """Generation reads under existing SQLite scopes; construction performs no I/O."""
    def capacity_census(self, *, deadline_at):
        from backend.onprem.storage.city.allocation_base import capacity_journal_census
        return capacity_journal_census(self.path, source='runtime-generations',
            required_tables={'generations': ('id', 'desired', 'allocation', 'created', 'status')}, deadline_at=deadline_at)

    decode = staticmethod(decode_generation)

    def __init__(self, path):
        super().__init__(path, timeout=30, create=True, fenced=True)

    def connect(self):
        return self.write(begin=None)
    def current(self):
        from backend.onprem.core.errors import EvidenceUnavailable
        from backend.onprem.domain.evidence.ue import population_revision
        with self.connect() as db:
            value=self.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_CURRENT).fetchone())
            population=PopulationTransitionJournal._read(db)
            if value:
                if population and population['generation']==value['generation']:
                    value['populationRevision']=population_revision({'populationRevision':population['revision']})
                else:
                    if population_revision(value['result'])!=0:
                        raise EvidenceUnavailable('Current positive population journal is unavailable')
                    value['populationRevision']=0
            return value
    def read_generation(self, generation):
        """Read immutable allocation ownership for a historical generation."""
        if type(generation) is not int or generation <= 0:
            raise ValueError("A positive generation identity is required")
        with self.connect() as db:
            return self.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_READ_GENERATION, (generation,)).fetchone())
    def exceptional_record(self, generation):
        with self.connect() as db:
            row = state_records.execute(db, runtime_sql.Query.SELECT_UE_EXCEPTIONAL_RECOVERIES_EXCEPTIONAL_RECORD, (generation,)).fetchone()
            return None if row is None else {"planSha256": row[0], "baselineSha256": row[1],
                "phase": row[2], "record": json.loads(row[3])}
    def history_allocations(self) -> set[str]:
        with self.connect() as db:
            return {item["supi"] for row in state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_HISTORY_ALLOCATIONS) for item in json.loads(row[0])}

from dataclasses import asdict
from uuid import uuid4
import time
from backend.onprem.storage.core.codec import dumps

class HeldUERepository:
    """Uses the generation DB and its recovery fence, never a second lock domain."""
    def __init__(self,generation_store,clock=time.time):
        self.store,self.clock=generation_store,clock

    @staticmethod
    def initialize(db):
        state_records.execute(db, runtime_sql.Query.CREATE_UE_HELD_RESERVATION_INITIALIZE)

    @staticmethod
    def _read(db):
        from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
        row=state_records.execute(db, runtime_sql.Query.SELECT_UE_HELD_RESERVATION_READ).fetchone()
        return HeldUEAllocation.from_dict(json.loads(row[0])) if row else None

    @staticmethod
    def _save(db,value):
        from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
        from backend.onprem.domain.intents.device_contracts import reservation_version
        data=value.to_dict() if isinstance(value,HeldUEAllocation) else dict(value)
        data['version']=reservation_version(data)
        state_records.execute(db, runtime_sql.Query.INSERT_UE_HELD_RESERVATION_SAVE, (dumps(data, sort=False, compact=False),))
        return HeldUEAllocation.from_dict(data)

    def current(self):
        with self.store.connect() as db:
            self.initialize(db)
            return self._read(db)

    @staticmethod
    def assert_no_held(db,now=None):
        from backend.onprem.core.errors import ContractError
        HeldUERepository.initialize(db)
        current=HeldUERepository._read(db)
        if current and current.active(time.time() if now is None else now):
            raise ContractError('held_ue_reservation_owns_allocation')

    def reserve(self,counts,*,owner_id,operation_id,request_id,network_scope,valid_until,profile=None,launch_contract=None,runtime_policy_digest=''):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.device_contracts import DeviceAllocation
        from backend.onprem.domain.intents.device_contracts import ReservedUE
        from backend.onprem.domain.intents.device_contracts import UEAdmissionLaunchProfile
        from backend.onprem.domain.city.population import allocate
        from backend.onprem.domain.intents.contracts import timestamp
        from backend.onprem.domain.city.population import validate_counts
        counts=validate_counts(counts)
        now=self.clock()
        from backend.onprem.domain.intents.device_contracts import CurrentDeviceLaunchContract
        if launch_contract is not None:
            if type(launch_contract) is not CurrentDeviceLaunchContract or profile is not None:
                raise ContractError('typed_current_launch_contract_required')
            launch, launch_id = launch_contract, launch_contract.contract_id
            expiry=timestamp(valid_until)  # The operation/hold TTL, never a fabricated profile TTL.
        else:
            if type(profile) is not UEAdmissionLaunchProfile or not now<profile.valid_until:
                raise ContractError('needs_measurement:commissioned_ue_launch_profile_missing')
            launch, launch_id = profile, profile.profile_id
            expiry=min(timestamp(valid_until),profile.valid_until)
        ids=dict(launch.session_ids)
        if any(n and name not in ids for name,n in counts.items()):
            raise ContractError('needs_measurement:ue_profile_session_id_missing')
        if expiry<=now or not any(counts.values()):
            raise ContractError('invalid_reservation_demand_or_validity')
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self.initialize(db)
            self.store._assert_recovery_clear(db,require_fresh=True)
            PopulationTransitionJournal.assert_no_pending(db)
            previous=self._read(db)
            same=previous and (previous.owner_id,previous.operation_id,previous.request_id)==(owner_id,operation_id,request_id)
            if same and previous.state in {'held','consumed'}:
                if (dict(previous.counts)!=counts or previous.network_scope!=network_scope
                        or previous.launch_profile_id!=launch_id or previous.runtime_policy_digest != runtime_policy_digest):
                    raise ContractError('reservation_idempotency_conflict')
                if previous.state=='consumed' or previous.active(now):
                    return previous
            if previous and previous.active(now):
                raise ContractError('foreign_held_ue_reservation')
            current=self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if current and (current['allocation'] or any(current['desired'].values()) or current['result'].get('status')!='stopped'):
                raise ContractError('empty_native_generation_required_for_pretraffic_reservation')
            devices=()
            if launch.device_sessions:
                from backend.onprem.domain.intents.device_contracts import DeviceAllocation
                catalog=dict(launch.device_sessions)
                pdu_ids={(group,name):pdu for group,name,pdu in launch.device_session_ids}
                if any(n and group not in catalog for group,n in counts.items()):
                    raise ContractError('commissioned_device_catalog_group_missing')
                devices=tuple(DeviceAllocation('device-'+r['supi'],r['supi'],r['credentialGroup'],r['slice'],network_scope,catalog[r['slice']]) for r in allocate(counts))
                rows=tuple(ReservedUE(d.supi,pdu_ids[(d.access_slice,s.session_id)],d.access_slice,d.credential_group,uuid4().hex,s.session_id) for d in devices for s in d.sessions)
            else:
                rows=tuple(ReservedUE(r['supi'],ids[r['slice']],r['slice'],r['credentialGroup'],uuid4().hex)
                           for r in allocate(counts))
            data=dict(reservation_id=str(uuid4()),version='new',owner_id=owner_id,operation_id=operation_id,
                request_id=request_id,network_scope=network_scope,counts=tuple(counts.items()),allocation=[asdict(r) for r in rows],
                baseline_generation=current['generation'] if current else 0,valid_until=expiry,state='held',
                created_at=now,consumed_generation=None,launch_profile_id=launch_id,devices=[d.to_dict() for d in devices],
                runtime_policy_digest=runtime_policy_digest)
            return self._save(db,data)

    def consume(self,handle,counts,*,allocation_builder=None):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
        from backend.onprem.domain.evidence.ue import blank_status
        from backend.onprem.domain.city.population import validate_counts
        if type(handle) is not HeldUEAllocation:
            raise ContractError('typed_held_ue_reservation_required')
        counts=validate_counts(counts)
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self.initialize(db)
            self.store._assert_recovery_clear(db,require_fresh=True)
            PopulationTransitionJournal.assert_no_pending(db)
            current=self._read(db)
            if current is None or (current.reservation_id,current.owner_id,current.operation_id,current.request_id)!=(handle.reservation_id,handle.owner_id,handle.operation_id,handle.request_id):
                raise ContractError('foreign_or_missing_held_reservation')
            if (dict(current.counts)!=counts or current.allocation!=handle.allocation or current.devices!=handle.devices
                    or current.runtime_policy_digest != handle.runtime_policy_digest):
                raise ContractError('reserved_allocation_changed')
            if current.state=='consumed':
                # A replay observes the same native launch generation, never a new one.
                row=state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_READ_GENERATION, (current.consumed_generation,)).fetchone()
                if row is None or state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_OWNED).fetchone()[0]!=current.consumed_generation:
                    raise ContractError('consumed_reservation_generation_changed')
                decoded = self.store.decode(row)
                if allocation_builder is not None and allocation_builder(decoded['allocation']) != decoded['allocation']:
                    raise ContractError('consumed_spatial_allocation_changed')
                return decoded,False
            if current.version!=handle.version or not current.active(self.clock()):
                raise ContractError('stale_or_expired_held_reservation')
            last=state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_OWNED).fetchone()[0] or 0
            if last!=current.baseline_generation:
                raise ContractError('reservation_baseline_generation_changed')
            if current.devices:
                allocation=[{'supi':d.supi,'slice':d.access_slice,'credentialGroup':d.credential_group,
                             'device':d.to_dict(),'reservedSessions':[asdict(r) for r in current.allocation if r.supi==d.supi]} for d in current.devices]
                if current.runtime_policy_digest:
                    for row in allocation:row['runtimePolicyDigest'] = current.runtime_policy_digest
            else:
                allocation=[{'supi':r.supi,'slice':r.slice,'credentialGroup':r.credential_group,
                             'pduSessionId':r.pdu_session_id,'reservationNonce':r.nonce} for r in current.allocation]
            if allocation_builder is not None:
                allocation = allocation_builder(allocation)
            cursor=state_records.execute(db, runtime_sql.Query.INSERT_GENERATIONS_STOP, (dumps(counts, sort=False, compact=False, strict=False),dumps(allocation, sort=False, compact=False, strict=False),self.clock(),'{}'))
            result=blank_status(cursor.lastrowid,counts)
            state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_STOP, (dumps(result, sort=False, compact=False, strict=False),cursor.lastrowid))
            data=current.to_dict()|{'state':'consumed','consumed_generation':cursor.lastrowid}
            self._save(db,data)
            return self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_READ_GENERATION, (cursor.lastrowid,)).fetchone()),True

    def release(self,handle):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
        if type(handle) is not HeldUEAllocation:
            raise ContractError('typed_held_ue_reservation_required')
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self.initialize(db)
            current=self._read(db)
            if current is None or (current.reservation_id,current.owner_id,current.operation_id,current.request_id)!=(handle.reservation_id,handle.owner_id,handle.operation_id,handle.request_id):
                raise ContractError('foreign_or_missing_held_reservation')
            if current.state in {'released','expired'}:
                return current
            if current.state=='consumed':
                raise ContractError('consumed_reservation_requires_native_traffic_cleanup')
            if current.version!=handle.version:
                raise ContractError('stale_held_reservation_release')
            return self._save(db,current.to_dict()|{'state':'released'})
