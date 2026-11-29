"""Guarded allocation state transitions; persistence is delegated to storage."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, EVIDENCE_WINDOW, is_fresh
from backend.onprem.storage.ue.generations import HeldUERepository
from backend.onprem.storage.ue.generations import GenerationRepository
from backend.onprem.storage.ue.population import PopulationTransitionJournal
from backend.onprem.runtime.teardown.recovery import RecoveryKind
from backend.onprem.storage.core import sql_runtime as runtime_sql
from backend.onprem.storage.ue import records as state_records
from backend.onprem.storage.ue.generations import decode_generation
from pathlib import Path
import json
import time


class OwnedDrainRepository:
    """One bounded current command, committed atomically with its zero generation."""
    def __init__(self,store):
        self.store=store

    @staticmethod
    def initialize(db):
        state_records.execute(db, runtime_sql.Query.CREATE_UE_OWNED_DRAIN_CURRENT_INITIALIZE)

    @staticmethod
    def _read(db):
        row=state_records.execute(db, runtime_sql.Query.SELECT_UE_OWNED_DRAIN_CURRENT_READ).fetchone()
        return json.loads(row[0]) if row else None

    def replay(self,lease,generation,allocation_sha):
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease, lease_renewal_follows
        with self.store.connect() as db:
            self.initialize(db)
            row=self._read(db)
            if not row or row['original_generation']!=generation:
                return None
            if (not lease_renewal_follows(ServiceIntentTrafficLease.from_dict(row['lease']),lease)
                    or row['allocation_sha256']!=allocation_sha):
                raise EvidenceConflict('Foreign or stale owned drain journal')
            current=self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if not current or current['generation']!=row['zero_generation'] or current['allocation'] or any(current['desired'].values()):
                raise EvidenceConflict('Owned drain zero generation has changed')
            return current['result']

    def stop(self,lease,permit,generation,allocation_sha,proof_clock,pods,*,recovery_kind='native_zero_terminal_allocation'):
        from backend.onprem.core.errors import EvidenceUnavailable
        from backend.onprem.domain.evidence.ue import blank_status
        from backend.onprem.domain.evidence.teardown import sha
        from backend.onprem.core.settings import SLICES
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self.initialize(db)
            self.store._assert_recovery_clear(db,require_fresh=True)
            PopulationTransitionJournal.assert_no_pending(db,allow_stop=True)
            current=self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if not current or current['generation']!=generation or sha(current['allocation'])!=allocation_sha:
                raise EvidenceConflict('Owned drain generation/allocation CAS changed')
            if any(key in current['result'] for key in ('recoveryMode','exceptionalRecovery','hostStateLoss')):
                raise EvidenceConflict('Exceptional recovery cannot use owned quarantine drain')
            if not is_fresh(proof_clock, time.time(), EVIDENCE_WINDOW):
                raise EvidenceUnavailable('Owned drain native evidence expired before commit')
            counts=dict.fromkeys(SLICES,0)
            cursor=state_records.execute(db, runtime_sql.Query.INSERT_GENERATIONS_STOP, (json.dumps(counts),'[]',time.time(),'{}'))
            result=blank_status(cursor.lastrowid,counts)
            state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_STOP, (json.dumps(result),cursor.lastrowid))
            record={'lease':lease.to_dict(),'release_operation_id':permit.release_operation_id,
                'recovery_kind':recovery_kind,
                'original_generation':generation,'allocation_sha256':allocation_sha,'zero_generation':cursor.lastrowid,
                'native_zero_observed_at':proof_clock,'owned_terminal_pods':pods,'native_release_verified':False}
            state_records.execute(db, runtime_sql.Query.INSERT_UE_OWNED_DRAIN_CURRENT_STOP, (json.dumps(record),))
            return result


class OwnedNormalStopRepository:
    """One current healthy owned stop; receipt and generation share one commit."""
    def __init__(self,store):self.store=store

    @staticmethod
    def initialize(db):
        state_records.execute(db, runtime_sql.Query.CREATE_UE_OWNED_NORMAL_STOP_INITIALIZE)
        if 'completed' not in {r[1] for r in state_records.execute(db, runtime_sql.Query.PRAGMA_TRANSACTION_INITIALIZE)}:
            state_records.execute(db, runtime_sql.Query.ALTER_UE_OWNED_NORMAL_STOP_INITIALIZE)

    def read(self):
        from backend.onprem.domain.evidence.teardown import OwnedZeroGenerationStopReceipt
        with self.store.connect() as db:
            self.initialize(db)
            row=state_records.execute(db, runtime_sql.Query.SELECT_UE_OWNED_NORMAL_STOP_READ).fetchone()
        return OwnedZeroGenerationStopReceipt.from_dict(json.loads(row[0])) if row else None

    def replay(self,baseline):
        receipt=self.read()
        if receipt is None:return None
        if receipt.baseline.permit['release_operation_id']!=baseline.permit['release_operation_id']:
            return None
        if receipt.baseline!=baseline:
            raise EvidenceConflict('Owned normal stop baseline changed')
        self.validate(receipt)
        return receipt

    def active(self):
        with self.store.connect() as db:
            self.initialize(db)
            row=state_records.execute(db, runtime_sql.Query.SELECT_UE_OWNED_NORMAL_STOP_ACTIVE).fetchone()
        return bool(row and row[0]==0)

    def complete(self,receipt):
        self.validate(receipt)
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            current=self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            row=state_records.execute(db, runtime_sql.Query.SELECT_UE_OWNED_NORMAL_STOP_READ).fetchone()
            if (not current or current['generation']!=receipt.zero_generation or current['allocation']
                    or any(current['desired'].values()) or not row or json.loads(row[0])!=receipt.to_dict()):
                raise EvidenceConflict('Owned stop completion CAS changed')
            state_records.execute(db, runtime_sql.Query.UPDATE_UE_OWNED_NORMAL_STOP_COMPLETE)

    def validate(self,receipt):
        from backend.onprem.domain.evidence.teardown import sha
        recorded=self.read()
        current=self.store.current()
        original=self.store.read_generation(receipt.baseline.original_generation)
        if (recorded!=receipt or not current or current['generation']!=receipt.zero_generation
                or current['allocation'] or any(current['desired'].values()) or not original
                or sha(original['allocation'])!=receipt.baseline.allocation_sha256):
            raise EvidenceConflict('Exact owned normal stop receipt no longer owns current zero generation')
        return current

    def stop(self,baseline):
        from backend.onprem.domain.evidence.ue import blank_status
        from backend.onprem.domain.evidence.teardown import sha
        from backend.onprem.core.settings import SLICES
        from backend.onprem.domain.evidence.teardown import OwnedDrainBaseline, OwnedZeroGenerationStopReceipt
        if type(baseline) is not OwnedDrainBaseline:
            raise EvidenceConflict('Typed pre-stop baseline required')
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self.initialize(db)
            self.store._assert_recovery_clear(db,require_fresh=True)
            HeldUERepository.assert_no_held(db)
            PopulationTransitionJournal.assert_no_pending(db,allow_stop=True)
            current=self.store.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if (not current or current['generation']!=baseline.original_generation
                    or sha(current['allocation'])!=baseline.allocation_sha256
                    or not current['allocation'] or not any(current['desired'].values())):
                raise EvidenceConflict('Healthy owned stop original allocation CAS changed')
            if state_records.execute(db, runtime_sql.Query.SELECT_UE_EXCEPTIONAL_RECOVERIES_STOP, (current['generation'],)).fetchone():
                raise EvidenceConflict('Exceptional recovery cannot use healthy owned stop')
            counts=dict.fromkeys(SLICES,0)
            cursor=state_records.execute(db, runtime_sql.Query.INSERT_GENERATIONS_STOP, (json.dumps(counts),'[]',time.time(),'{}'))
            result=blank_status(cursor.lastrowid,counts)
            state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_STOP, (json.dumps(result),cursor.lastrowid))
            receipt=OwnedZeroGenerationStopReceipt(baseline,cursor.lastrowid)
            state_records.execute(db, runtime_sql.Query.INSERT_UE_OWNED_NORMAL_STOP_STOP, (json.dumps(receipt.to_dict()),))
            return result,receipt


class GenerationStore:
    """SQLite transactions serialize intent writers across server processes."""


    decode = staticmethod(decode_generation)

    def _assert_recovery_clear(self, db, *, require_fresh=False, require_release=False):
        from backend.onprem.runtime.teardown.recovery import assert_recovery_clear
        assert_recovery_clear(self, db, require_fresh=require_fresh, require_release=require_release)

    def __init__(self, path: Path, *, initialize: bool = True):
        self.records = GenerationRepository(path)
        self.connect = self.records.connect
        self.current = self.records.current
        self.read_generation = self.records.read_generation
        self.exceptional_record = self.records.exceptional_record
        self.history_allocations = self.records.history_allocations
        self.path = path
        state_records.prepare_path(path)
        self._initialized = False
        if initialize:
            self.initialize()

    def initialize(self):
        """Open and migrate the ledger after the controller owns its writer lock."""
        if self._initialized:
            return
        with self.connect() as db:
            generations_present = state_records.execute(db, runtime_sql.Query.SELECT_SQLITE_MASTER_INIT).fetchone()
            if generations_present:
                self._assert_recovery_clear(db)
            elif (self.path.with_name(self.path.name + ".host-loss-intent.json").exists()
                  or self.path.with_name(self.path.name + ".host-loss-intent.json").is_symlink()
                  or state_records.execute(db, runtime_sql.Query.SELECT_SQLITE_MASTER_INIT_2).fetchone()):
                raise EvidenceIntegrityFault("Host-state-loss external intent forbids empty ledger bootstrap")
            elif (self.path.with_name(self.path.name + ".unrecorded-reboot-quarantine.json").exists()
                  or self.path.with_name(self.path.name + ".unrecorded-reboot-quarantine.json").is_symlink()
                  or state_records.execute(db, runtime_sql.Query.SELECT_SQLITE_MASTER_INIT_3).fetchone()):
                raise EvidenceIntegrityFault("Unrecorded host reboot quarantine forbids empty ledger bootstrap")
            state_records.execute(db, runtime_sql.Query.CREATE_GENERATIONS_INIT)
            HeldUERepository.initialize(db)
            PopulationTransitionJournal.initialize(db)
            OwnedDrainRepository.initialize(db)
            state_records.execute(db, runtime_sql.Query.CREATE_UE_RECONCILIATION_WATCHDOGS_INIT)
            state_records.execute(db, runtime_sql.Query.CREATE_UE_EXCEPTIONAL_RECOVERIES_INIT)
            from backend.onprem.storage.ue.population import initialize_verified_identity
            initialize_verified_identity(db)
            legacy = state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_INIT).fetchone()
            if legacy:
                result = json.loads(legacy[3])
                if result.get("generation") == legacy[0]:
                    # Migration retains an original historical observation, not
                    # restart time. It does not make public evidence fresh.
                    self._checkpoint(db, result, legacy[1], legacy[2], historical=True)
        self._initialized = True







    def assert_no_active_exceptional(self, *, allow_unstarted_recovery=False):
        """Normal controller operations cannot replace unresolved recovery ownership."""
        with self.connect() as db:
            self._assert_recovery_clear(db)
            from backend.onprem.runtime.teardown.recovery import assert_journal_clear as assert_clear
            if not allow_unstarted_recovery:
                assert_clear(db, kind=RecoveryKind.UNSTARTED)
                from backend.onprem.runtime.teardown.recovery import assert_journal_clear as assert_compensation_clear
                assert_compensation_clear(db, kind=RecoveryKind.UNESTABLISHED)
            row = state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_ASSERT_NO_ACTIVE_EXCEPTIONAL).fetchone()
            if row and state_records.execute(db, runtime_sql.Query.SELECT_UE_EXCEPTIONAL_RECOVERIES_STOP, (row[0],)).fetchone():
                raise EvidenceConflict("Exceptional recovery owns the current generation")



    def request(self, counts: dict[str, int], *, allocation_builder=None, initialize_empty=False):
        from backend.onprem.domain.city.population import allocate
        from backend.onprem.domain.evidence.ue import blank_status
        from backend.onprem.domain.city.population import validate_counts
        counts = validate_counts(counts)
        with self.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self._assert_recovery_clear(db, require_fresh=True)
            from backend.onprem.runtime.teardown.recovery import assert_journal_clear as assert_clear
            assert_clear(db, kind=RecoveryKind.UNSTARTED)
            from backend.onprem.runtime.teardown.recovery import assert_journal_clear as assert_compensation_clear
            assert_compensation_clear(db, kind=RecoveryKind.UNESTABLISHED)
            HeldUERepository.assert_no_held(db)
            PopulationTransitionJournal.assert_no_pending(db,allow_stop=not any(counts.values()) and not initialize_empty)
            current = self.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_REPLAY).fetchone())
            if initialize_empty and (any(counts.values()) or (current and (any(current['desired'].values()) or current['allocation']))):
                raise EvidenceConflict('Empty initialization cannot replace an existing nonempty generation')
            if current and state_records.execute(db, runtime_sql.Query.SELECT_UE_EXCEPTIONAL_RECOVERIES_STOP, (current["generation"],)).fetchone():
                raise EvidenceConflict("Exceptional recovery owns the current generation")
            allocation = allocate(counts)
            if allocation_builder is not None:
                allocation = allocation_builder(allocation)
            if current and current["desired"] == counts and current["allocation"] == allocation:
                return current, False
            cursor = state_records.execute(db, runtime_sql.Query.INSERT_GENERATIONS_REQUEST, (json.dumps(counts), json.dumps(allocation), time.time(), "{}"))
            result = blank_status(cursor.lastrowid, counts)
            state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_STOP, (json.dumps(result), cursor.lastrowid))
            return self.decode(state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_READ_GENERATION, (cursor.lastrowid,)).fetchone()), True


    def save(self, result):
        with self.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
            self._assert_recovery_clear(db)
            row = state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_SAVE).fetchone()
            if row and state_records.execute(db, runtime_sql.Query.SELECT_UE_EXCEPTIONAL_RECOVERIES_STOP, (row[0],)).fetchone():
                raise EvidenceConflict("Exceptional recovery owns the current generation")
            if row and row[0] == result.get("generation"):
                durable = json.loads(row[1])
                if (durable.get("exceptionalRecovery", {}).get("state") == "verified"
                        or durable.get("hostStateLoss", {}).get("state") == "verified"):
                    return  # Ordinary reconciliation cannot erase a terminal receipt.
            self._assert_recovery_clear(db, require_release=True)
            # An old reconciliation must never overwrite the active generation.
            updated = state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_SAVE, (json.dumps(result), result["generation"]))
            if not updated.rowcount:
                return
            desired, created = state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_SAVE_2, (result["generation"],)).fetchone()
            self._checkpoint(db, result, desired, created)
            from backend.onprem.storage.ue.population import save_verified_identity
            save_verified_identity(db, result)

    @staticmethod
    def _checkpoint(db, result, desired, created, *, historical=False):
        from backend.onprem.core.time_codec import seconds
        requested = sum(json.loads(desired).values())
        try:
            observed = seconds(result.get("observedAt"))
        except (ValueError, TypeError, OverflowError):
            return
        # This is private watchdog state, never fresh public network evidence.
        age = time.time() - observed
        if (result.get("status") == "established" and requested > 0
                and created <= observed and age >= 0 and (historical or age <= EVIDENCE_MAX_AGE_SECONDS)
                and all(type(result.get(key)) is int and result[key] == requested
                        for key in ("requested", "allocated", "registered", "pduEstablished", "trafficVerified"))
                and type(result.get("failed")) is int and result["failed"] == 0):
            state_records.execute(db, runtime_sql.Query.INSERT_UE_RECONCILIATION_WATCHDOGS_CHECKPOINT, (result["generation"], observed))




