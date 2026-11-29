"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceError, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, clamp_max_age
from backend.onprem.runtime.teardown.recovery import RecoveryKind
from backend.onprem.runtime.scenarios.engine import MutationAuthority
from backend.onprem.storage.core import sql_runtime as runtime_sql
from backend.onprem.storage.ue import records as state_records

from backend.onprem.domain.evidence.ue import EvidenceVerifier
from backend.onprem.domain.evidence.ue import SOURCES
from backend.onprem.domain.evidence.ue import blank_status
from backend.onprem.domain.evidence.ue import population_revision
from backend.onprem.domain.evidence.ue import ran_connected
from backend.onprem.runtime.sources.oam import HttpEvidenceAdapter
from backend.onprem.runtime.ue.allocations import GenerationStore
from backend.onprem.runtime.scenarios.engine import drain_task
from backend.onprem.runtime.scenarios.engine import run_blocking
from backend.onprem.domain.evidence.ue import RequestGuardDiagnostic
from backend.onprem.core.settings import SLICES
from backend.onprem.core.time_codec import seconds
import asyncio
import hashlib
import json
import logging
import math
import os
from backend.onprem.storage.core.connection import OperationalError, SQLITE_BUSY, SQLITE_LOCKED
import time
from contextlib import contextmanager
from pathlib import Path
from backend.onprem.runtime.ue.population_operations import _UeOwnedStopMixin
from backend.onprem.runtime.ue.population_operations import _UePopulationMixin


logger = logging.getLogger(__name__)


def _postcapture_timing(evidence, reconcile_elapsed_ms, phase):
    """Numeric diagnostics only; logging must never change reconciliation."""
    try:
        if phase not in {"before_evaluate", "reconcile_failed"}:
            return
        now = time.time()
        source_ages = {}
        for name in SOURCES:
            try:
                value = (now - seconds(evidence.get("sources", {}).get(name, {}).get("observedAt"))) * 1000
                source_ages[name] = round(value) if math.isfinite(value) else None
            except (ValueError, TypeError, AttributeError, OverflowError):
                source_ages[name] = None
        try:
            capture_age = (now - seconds(evidence.get("observedAt"))) * 1000
            capture_age = round(capture_age) if math.isfinite(capture_age) else None
        except (ValueError, TypeError, AttributeError, OverflowError):
            capture_age = None
        known_ages = [value for value in source_ages.values() if value is not None]
        elapsed = reconcile_elapsed_ms if type(reconcile_elapsed_ms) in (int, float) else None
        elapsed = round(elapsed) if elapsed is not None and math.isfinite(elapsed) and elapsed >= 0 else None
        row = {"phase": phase, "driverReconcileElapsedMs": elapsed, "captureEndAgeMs": capture_age,
               "sourceAgeMs": source_ages, "maximumSourceAgeMs": max(known_ages) if known_ages else None}
        logger.warning("ue_postcapture_timing %s", json.dumps(row, sort_keys=True, allow_nan=False))
    except Exception:
        pass  # Diagnostic sink failures cannot alter native or status behavior.


class UEController(
    _UeOwnedStopMixin,
    _UePopulationMixin,
):
    def __init__(self, store: GenerationStore, adapter=None, driver=None, poll_seconds: float = 2, *, native_observer_type=None):
        self.store = store
        self.adapter = adapter if adapter is not None else HttpEvidenceAdapter(
            os.environ.get("CITYVERSE_ONPREM_EVIDENCE_URL", ""))
        self.driver = driver
        self.verifier = EvidenceVerifier()
        self.poll_seconds = poll_seconds
        self._lock = asyncio.Lock()
        import threading
        self._process_lease_sync = threading.RLock()
        self.mutation_authority = MutationAuthority(self._lock)
        self.native_observer_type = native_observer_type
        self._owned_native_adapter=None
        self._owned_native_factory=None
        self._process_lock = None
        self.timeout = float(os.environ.get("CITYVERSE_ONPREM_UE_TIMEOUT", "900"))
        # Never write recovery state until this process owns the OS fence.
        self._needs_recovery = True
        self._bootstrap = {"generation": 0, "desired": {name: 0 for name in SLICES}, "allocation": [], "created": time.time()}
        self._bootstrap_result = blank_status()

    def status(self):
        current = self.store.current()
        if not current:
            if self._bootstrap_result.get("status") == "stopped" and time.time() - seconds(self._bootstrap_result.get("observedAt")) > self.verifier.max_age:
                self._bootstrap_result = blank_status()
                self._bootstrap_result.update(status="verification_unavailable", errors=["Native bootstrap observation expired"])
            return dict(self._bootstrap_result,populationRevision=0)
        revision=population_revision(current)
        if self._needs_recovery:
            result = blank_status(current["generation"], current["desired"])
            result.update(status="verification_unavailable", errors=["Runtime reconciliation pending after backend restart"])
            for item in result["slices"].values():
                item["status"] = result["status"]
            return dict(result,populationRevision=revision)
        result = dict(current["result"])
        if population_revision(result)!=revision:
            # Current membership is metadata; old native proof cannot certify it.
            result=blank_status(current['generation'],current['desired'])
            result.update(status='verification_unavailable',errors=['Current population revision lacks matching native evidence'])
            for item in result['slices'].values():item['status']=result['status']
        if result.get("status") in {"established", "stopped"} and (not result.get("observedAt") or time.time() - seconds(result["observedAt"]) > self.verifier.max_age):
            self.verifier.reset()
            result = blank_status(current["generation"], current["desired"])
            result.update(status="verification_unavailable", errors=["Last observation expired"])
            for item in result["slices"].values():
                item["status"] = result["status"]
        return dict(result,populationRevision=revision)

    async def read_current_native(self, generation, *, before_native=None, before_closing=None):
        """One commissioned V2 read, never reconcile, publish or advance stability."""
        from copy import deepcopy
        from backend.onprem.runtime.scenarios.engine import remaining_timeout, deadline_scope, NativeDeadline
        from backend.onprem.domain.evidence.ue import verified_device_state
        # Waiting for an existing reconciler and capturing native sources are
        # distinct bounded phases. Both remain inside one original parent.
        budget=remaining_timeout(30)
        deadline=NativeDeadline.at(time.time()+budget,clock=time.time)
        import threading
        cancelled=getattr(before_closing,'cancel_event',threading.Event())
        def closing():
            remaining_timeout(15)
            if cancelled.is_set():
                raise EvidenceUnavailable('Closing native read cancelled')
            before_closing()
            remaining_timeout(15)
            if cancelled.is_set():
                raise EvidenceUnavailable('Closing native read cancelled')
        closing.cancel_event=cancelled
        async def capture():
            await asyncio.wait_for(self._lock.acquire(), timeout=remaining_timeout(15))
            try:
                with deadline_scope(NativeDeadline.at(time.time()+remaining_timeout(15),clock=time.time)):
                    return await capture_locked()
            finally:
                self._lock.release()
        async def capture_locked():
            remaining_timeout(15)
            if (self._needs_recovery or (self.native_observer_type is None or not isinstance(self.adapter, self.native_observer_type))
                    or not callable(getattr(getattr(self.adapter, 'device_observer', None), 'observe', None))):
                raise EvidenceUnavailable('Closing native V2 reader unavailable')
            before = await asyncio.to_thread(self.store.current)
            if (not before or before['generation'] != generation or not before['allocation']
                    or not all('device' in row for row in before['allocation'])):
                raise EvidenceUnavailable('Closing native generation changed')
            await asyncio.to_thread(self.store.assert_no_active_exceptional)
            authority = deepcopy({k:v for k,v in before.items() if k not in {'result','lastEstablishedAt'}})
            if before_native is not None:
                await asyncio.to_thread(before_native)
            remaining_timeout(15)
            evidence = await run_blocking(self.adapter.observe, generation,
                on_cancel=cancelled.set,
                **({'before_closing': closing} if before_closing is not None else {}))
            after = await asyncio.to_thread(self.store.current)
            remaining_timeout(15)
            await asyncio.to_thread(self.store.assert_no_active_exceptional)
            if (not after or authority != {k:v for k,v in after.items() if k not in {'result','lastEstablishedAt'}}):
                raise EvidenceUnavailable('Closing native allocation changed')
            value, _ = verified_device_state(after, evidence, now=time.time(), maximum_age=clamp_max_age(self.verifier.max_age))
            return value
        with deadline_scope(deadline):
            timeout=remaining_timeout(budget)
            return await asyncio.wait_for(capture(), timeout=timeout)

    def acquire(self):
        with self._process_lease_sync:
            self._acquire_process_lock()

    def _acquire_process_lock(self):
        """One controller process owns a state DB; OS releases lock on crash."""
        handle = open(str(self.store.path) + ".lock", "a+b")
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                if not handle.read(1):
                    handle.write(b"0")
                    handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise RuntimeError("Another on-prem UE controller already owns this state database") from None
        self._process_lock = handle
        self._process_lock_pid = os.getpid()
        try:
            self.store.initialize()
            # Restart may serve the exact cancellation recovery route, but the
            # reconciliation loop must never relaunch its positive generation.
            self.store.assert_no_active_exceptional(allow_unstarted_recovery=True)
            # A durable offline retirement intent must prevent even the
            # acquire-time status rewrite. The controller's OS lock is already
            # held, but reconciliation and save remain quarantined until a
            # trusted startup gate decides whether this process may run.
            guard = getattr(self, "startup_quarantine_check", None)
            self._startup_quarantined = bool(guard()) if guard is not None else False
            if not self._startup_quarantined:
                current = self.store.current()
                if current:
                    self.store.save(self.status())
                self._needs_recovery = False
        except Exception:
            self.release()
            raise

    def release(self):
        with self._process_lease_sync:
            if self._process_lock:
                self._process_lock.close()
                self._process_lock = None
            self._process_lock_pid = None

    @contextmanager
    def process_lock_scope(self, path):
        """Keep the lifecycle lease alive through a complete maintenance CAS.

        Linux fdinfo proves the existing open-file description still owns its
        FLOCK. Reacquiring flock would incorrectly accept an unlocked handle.
        No lease is acquired, released, or repaired by this read-only check.
        """
        with self._process_lease_sync:
            held = self._process_lock
            if held is None:
                yield None
                return
            expected = Path(str(path)+'.lock').resolve()
            def verify():
                if (self._process_lock is not held or held.closed
                        or getattr(self, '_process_lock_pid', None) != os.getpid()
                        or Path(held.name).resolve() != expected):
                    raise EvidenceConflict('Controller lifecycle lease ownership changed')
                opened, named = os.fstat(held.fileno()), os.stat(expected)
                if (opened.st_dev, opened.st_ino) != (named.st_dev, named.st_ino):
                    raise EvidenceConflict('Controller lifecycle lease inode changed')
                with Path('/proc/self/fdinfo/'+str(held.fileno())).open(encoding='ascii') as source:
                    raw = source.read(65537)
                if len(raw) > 65536:
                    raise EvidenceIntegrityFault('Controller lifecycle lease evidence exceeds bound')
                for line in raw.splitlines():
                    fields = line.split()
                    if len(fields) != 9 or fields[:1] != ['lock:'] or fields[2:5] != ['FLOCK','ADVISORY','WRITE']:
                        continue
                    major, minor, inode = fields[6].split(':')
                    if (int(fields[5]) == os.getpid() and int(major,16) == os.major(opened.st_dev)
                            and int(minor,16) == os.minor(opened.st_dev) and int(inode) == opened.st_ino
                            and fields[7:] == ['0','EOF']):
                        return
                raise EvidenceConflict('Controller lifecycle descriptor no longer owns its OS lease')
            verify()
            try:
                yield verify
            finally:
                verify()

    def _assert_startup_not_quarantined(self):
        guard = getattr(self, "startup_quarantine_check", None)
        if getattr(self, "_startup_quarantined", False) or (guard is not None and guard()):
            raise EvidenceIntegrityFault("Durable UE retirement quarantine blocks controller mutation")

    async def reserve(self,counts,*,owner_id,operation_id,request_id,network_scope,valid_until,profile=None,launch_contract=None):
        """Observe an empty fleet, then hold identities without a runnable generation."""
        from backend.onprem.storage.ue.generations import HeldUERepository
        from backend.onprem.domain.intents.device_contracts import UEAdmissionLaunchProfile
        async with self._lock:
            self._assert_startup_not_quarantined()
            if launch_contract is not None and getattr(self.driver,'backend',None)!='free-ran-ue':
                raise EvidenceIntegrityFault('current_ue_launch_contract_requires_free_ran')
            if getattr(self.driver,'backend',None)=='free-ran-ue':
                from backend.onprem.runtime.ue.devices import current_device_launch_contract
                current_contract=current_device_launch_contract(self.driver)
                if launch_contract is not None and launch_contract!=current_contract:
                    raise EvidenceConflict('current_ue_launch_contract_changed')
                # Archived profiles are diagnostic inputs only on this path.
                launch_contract,profile=current_contract,None
            if self.driver is None or (launch_contract is None and type(profile) is not UEAdmissionLaunchProfile):
                raise EvidenceIntegrityFault('needs_measurement:commissioned_ue_launch_profile_missing')
            launch=launch_contract or profile
            import importlib
            source=getattr(importlib.import_module(type(self.driver).__module__),'CONFIG_INIT',None)
            actual_digest=getattr(self.driver,'reservation_configuration_digest',None)
            actual_digest=actual_digest or (hashlib.sha256(source.encode()).hexdigest() if isinstance(source,str) else None)
            image=getattr(self.driver,'image','').split('@')[-1]
            if actual_digest!=launch.configuration_digest or image!=launch.image_digest:
                raise EvidenceIntegrityFault('needs_measurement:ue_launch_profile_differs_from_driver')
            if launch.device_sessions:
                device_profile=getattr(self.driver,'device_profile',None)
                if device_profile is None or device_profile.driver!=getattr(self.driver,'backend','ueransim') or device_profile.image_digest!=image or any(len(rows)>device_profile.maximum_sessions for _,rows in launch.device_sessions):
                    raise EvidenceIntegrityFault('needs_measurement:multi_session_driver_profile_missing')
            current=self.store.current()
            if current and (current['allocation'] or any(current['desired'].values())):
                raise EvidenceConflict('Empty native fleet is required before reserving new sessions')
            evidence=await asyncio.to_thread(self.adapter.observe,current['generation'] if current else 0)
            observed=self.verifier.evaluate(current or self._bootstrap,evidence)
            if observed.get('status')!='stopped' or observed.get('errors') or observed.get('perUe'):
                raise EvidenceUnavailable('needs_measurement:fresh_empty_native_fleet_required')
            if launch_contract is not None and not ran_connected(observed):
                raise EvidenceUnavailable('needs_measurement:fresh_core_ran_evidence_required')
            if current:
                self.store.save(observed)
            else:
                self._bootstrap_result=observed
            return HeldUERepository(self.store).reserve(counts,owner_id=owner_id,operation_id=operation_id,
                request_id=request_id,network_scope=network_scope,valid_until=valid_until,profile=profile,launch_contract=launch_contract,
                runtime_policy_digest=getattr(self.driver, 'runtime_policy_digest', ''))

    async def request(self, counts, *, expected_generation=None, admission_guard=None,reservation=None,spatial_request=None,initialize_empty=False):
        if spatial_request is not None:
            raise EvidenceIntegrityFault('startup_executor_not_configured')
        async with self._lock:
            self._assert_startup_not_quarantined()
            if initialize_empty:
                from backend.onprem.domain.evidence.ue import empty_native_snapshot
                current = self.store.current()
                if any(counts.values()) or (current and (any(current['desired'].values()) or current['allocation'])):
                    raise EvidenceConflict('Empty initialization cannot replace a nonempty generation')
                projection = current or self._bootstrap
                native = await asyncio.to_thread(self.adapter.observe, projection['generation'])
                clock = time.time()
                if not empty_native_snapshot(native, projection['generation'], clock):
                    raise EvidenceUnavailable('Fresh complete native zero inventory required for initialization')
                verifier = EvidenceVerifier(max_age=EVIDENCE_MAX_AGE_SECONDS,stable_seconds=0,endpoints=self.verifier.endpoints)
                verified = verifier.evaluate(projection,native,now=clock)
                if verified.get('status')!='stopped' or verified.get('errors') or not ran_connected(verified,clock):
                    raise EvidenceUnavailable('Fresh core/RAN zero proof required for initialization')
            if expected_generation is not None:
                current = self.store.current()
                if current is None or current.get('generation') != expected_generation:
                    failure = EvidenceUnavailable('UE allocation generation changed during native refresh')
                    failure.nativeRequestDiagnostic = {'sourceStatusCode': 'generation_changed',
                        'generation': current.get('generation') if current else 0}
                    raise failure
            diagnostic = {}
            blocker = self.mutation_blocker(counts, diagnostic=diagnostic)
            if blocker:
                # All callers, including internal round/runtime adapters, must
                # obey the same residual-generation quarantine as the HTTP
                # route.  Do not let a new durable generation hide the failed
                # one before a separately authorized operator reconciliation.
                failure = EvidenceUnavailable(blocker)
                failure.nativeRequestDiagnostic = diagnostic
                raise failure
            if admission_guard is not None:
                admission_guard()
            if (reservation is not None and getattr(reservation, 'devices', ())
                    and getattr(getattr(self.driver, 'device_profile', None), 'driver', None) == 'free-ran-ue'
                    and spatial_request is None):
                # Formal V2 FreeRAN readback pins a commissioned city gNB UID.
                # Reject before consuming held subscriptions, never after launch.
                raise EvidenceConflict('commissioned_free_ran_spatial_request_required')
            allocation_builder = None
            if reservation is not None:
                from backend.onprem.storage.ue.generations import HeldUERepository
                if (getattr(reservation, 'devices', ()) and getattr(reservation, 'runtime_policy_digest', '')
                        != getattr(self.driver, 'runtime_policy_digest', '')):
                    raise EvidenceConflict('held_device_runtime_policy_changed')
                current,changed=HeldUERepository(self.store).consume(reservation,counts,allocation_builder=allocation_builder)
            else:
                current, changed = self.store.request(counts, allocation_builder=allocation_builder, **({'initialize_empty':True} if initialize_empty else {}))
            if changed:
                self.verifier.reset()
            return current["result"]

    @staticmethod
    def request_guard_diagnostic(current, status):
        code = ('observation_expired' if status.get('errors') == ['Last observation expired'] else
            'reconciliation_pending' if status.get('errors') == ['Runtime reconciliation pending after backend restart'] else
            'ready' if status.get('status') in {'stopped', 'established'} and not status.get('errors') else
            'native_status_unavailable')
        result = {'sourceStatusCode': code, 'generation': current.get('generation') if current else 0}
        try:
            observed = status.get('observedAt') or (current or {}).get('result', {}).get('observedAt')
            result['observationAgeSeconds'] = time.time() - seconds(observed)
        except (ValueError, TypeError, AttributeError):
            pass
        return RequestGuardDiagnostic.normalize(result) or {}

    def expired_stopped_generation(self, counts):
        """Only an ordinary empty fleet with a previously valid expired stop."""
        current = self.store.current()
        if (not any(counts.values()) or current is None or current.get('desired') != dict.fromkeys(SLICES, 0)
                or current.get('allocation') != [] or current['result'].get('status') != 'stopped'
                or current['result'].get('errors') != [] or any(key in current['result'] for key in
                    ('recoveryMode', 'hostStateLoss', 'exceptionalRecovery'))):
            return None
        status = self.status()
        if (status.get('generation') == current['generation'] and status.get('status') == 'verification_unavailable'
                and status.get('errors') == ['Last observation expired']):
            return current
        return None

    def mutation_blocker(self, counts, *, diagnostic=None):
        """Return a fixed fail-closed reason for unsafe generation changes."""
        current = self.store.current()
        if current is None or current.get("desired") == counts:
            return None
        status = self.status()
        if diagnostic is not None:
            diagnostic.update(self.request_guard_diagnostic(current, status))
        recovery = current["result"].get("exceptionalRecovery", {})
        record = self.store.exceptional_record(current["generation"]) if recovery else None
        if (current["result"].get("status") == "failed"
                and current["result"].get("recoveryMode") == "exceptional-state-loss"
                and isinstance(recovery, dict) and recovery.get("state") == "verified"
                and record is not None and record["phase"] == "completed"
                and record["planSha256"] == recovery.get("planSha256")):
            with self.store.connect() as db:
                self.store._assert_recovery_clear(db, require_fresh=True)
            return None
        if (current["result"].get("status") == "failed"
                and current["result"].get("recoveryMode") == "host-state-loss"
                and current["result"].get("hostStateLoss", {}).get("state") == "verified"):
            # The durable release receipt, including a fresh post-terminal
            # native preflight, is checked again under GenerationStore's
            # transaction when request() actually inserts a generation.
            with self.store.connect() as db:
                self.store._assert_recovery_clear(db, require_fresh=True)
            return None
        rows = status.get("perUe", [])
        if not any(counts.values()) and status.get("status") in {"registering", "establishing_pdu", "verifying_traffic"} and not recovery:
            # Stopping a registering or not-yet-stable fleet is an explicit stop intent,
            # not proof that its Pods or native sessions have disappeared.
            # The ordinary retirement driver still verifies their release.
            try:
                observed = iso_datetime(status["observedAt"]).timestamp()
            except (KeyError, TypeError, ValueError, AttributeError):
                observed = float("-inf")
            expected = {(row["supi"], row["slice"]) for row in current.get("allocation", [])}
            actual = {(row.get("supi"), row.get("slice")) for row in rows}
            if (status.get("generation") == current.get("generation") and not status.get("errors")
                    and 0 <= time.time() - observed < 5
                    and len(rows) == len(actual) == len(expected) == sum(current["desired"].values())
                    and actual == expected
                    and all(row.get("generation") == current["generation"] for row in rows)):
                return None
        if (status.get("generation") != current.get("generation")
                or status.get("status") not in {"established", "stopped"}
                or status.get("errors")
                or any(row.get("generation") != current.get("generation") for row in rows)):
            return "Current UE generation requires operator reconciliation before resize or retirement"
        return None

    async def reconcile(self):
        async with self._lock:
            await asyncio.to_thread(self._assert_startup_not_quarantined)
            from backend.onprem.runtime.teardown.recovery import read_journal as read_record
            with self.store.connect() as db:
                cancellation = read_record(db, kind=RecoveryKind.UNSTARTED)
                from backend.onprem.runtime.teardown.recovery import read_journal as read_compensation
                compensation = read_compensation(db, kind=RecoveryKind.UNESTABLISHED)
            if compensation and compensation.get('state') != 'completed':
                result = self.status()
                result.update(status='verification_unavailable', errors=[
                    'Owned unestablished compensation awaits exact native recovery'])
                return result
            if cancellation and cancellation.get('state') != 'completed':
                # A crash after conditional DELETE must never recreate the
                # still-positive generation. Exact formal release may resume.
                result = self.status()
                result.update(status='verification_unavailable', errors=[
                    'Owned unstarted cancellation awaits exact native recovery'])
                return result
            self.store.assert_no_active_exceptional()
            self._needs_recovery = False
            current = self.store.current()
            # Fixed residents reconnect in-place under this same writer fence.
            # A pending selected retirement must not run ordinary fleet launch
            # or global timeout cleanup, which could recreate the old config.
            resident_managed = False
            with self.store.connect() as db:
                resident_table = state_records.execute(db, runtime_sql.Query.SELECT_SQLITE_MASTER_RECONCILE).fetchone()
            if current and resident_table:
                from backend.onprem.runtime.ue.residents import NativeResidentReconciler
                resident_runtime = NativeResidentReconciler(self)
                resident_managed = resident_runtime.manages(current['generation'])
                if resident_managed:
                    try:
                        if await self._owned_native_async(resident_runtime.advance,current):
                            return self.status()
                    except (EvidenceError, ValueError, TypeError, KeyError):
                        self.verifier.reset()
                        result = blank_status(current['generation'],current['desired'])
                        result.update(status='verification_unavailable',errors=['Resident reconnect awaits exact native ownership and release evidence'])
                        self.store.save(result)
                        return result
            from backend.onprem.storage.ue.population import PopulationTransitionJournal
            from backend.onprem.runtime.ue.population import PopulationRuntime
            population=PopulationTransitionJournal(self.store).current()
            if (population and population['generation']==(current or {}).get('generation') and population.get('delta')
                    and population['delta']['state'] not in {'committed','expired'}):
                # Keep the preceding proved cohort's status while a newcomer
                # is pending. Never run global timeout cleanup for this delta.
                from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
                try:
                    await asyncio.to_thread(PopulationRuntime(self).reconcile)
                    state=await asyncio.to_thread(PopulationRuntime(self).readback,HeldPopulationDelta.from_dict(population['delta']))
                    snapshot=state.current_snapshot if state.ready else state.committed_snapshot
                    if snapshot is not None:
                        ids={row['deviceId'] for row in snapshot['devices']}
                        latest=self.store.current()
                        subset=[row for row in latest['allocation'] if row['device']['device_id'] in ids]
                        projection=dict(latest,allocation=subset,desired={name:sum(row['slice']==name for row in subset) for name in SLICES})
                        result=self.verifier.evaluate(projection,snapshot)
                        result.update(populationRevision=state.population_revision,populationPending=not state.ready)
                        self.store.save(result)
                        return result
                except (EvidenceUnavailable,ValueError):
                    pass  # Keep existing proof's original timestamp; never refresh by intent.
                return self.status()
            if current is None:
                if os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") == "native":
                    try:
                        evidence = await asyncio.to_thread(self.adapter.observe, 0)
                        self._bootstrap_result = self.verifier.evaluate(self._bootstrap, evidence)
                    except Exception as exc:
                        self.verifier.reset()
                        self._bootstrap_result = blank_status()
                        self._bootstrap_result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Native bootstrap evidence unavailable"])
                return self.status()
            if current["result"].get("recoveryMode") == "host-state-loss":
                # Terminal proof preserves the failed 500/498 status. It does
                # not authorize ordinary timeout cleanup or UE deployment.
                self.verifier.reset()
                result = blank_status(current["generation"], current["desired"])
                result.update(status="verification_unavailable",
                              errors=["Host-state-loss terminal requires fresh backend preflight"])
                return result
            try:
                # Zero is a persistent stop intent, not an expiring launch.
                # Its old-generation Pods must continue through ordinary guarded
                # retirement; cleanup(current_generation) cannot find those Pods.
                timeout_anchor = current["created"]
                last_established = current.get("lastEstablishedAt")
                if (type(last_established) in (int, float) and math.isfinite(last_established)
                        and timeout_anchor <= last_established <= time.time()):
                    timeout_anchor = last_established
                if not resident_managed and self.driver is not None and sum(current["desired"].values()) > 0 and time.time() - timeout_anchor > self.timeout and current["result"].get("status") not in {"established", "stopped"}:
                    try:
                        evidence = await asyncio.to_thread(getattr(self.adapter, 'observe_release', self.adapter.observe), current["generation"])
                    except Exception:
                        evidence = None
                    cleanup_error = None
                    try:
                        self.store.assert_no_active_exceptional()
                        await asyncio.to_thread(self.driver.cleanup, current["generation"], evidence)
                    except EvidenceError as exc:
                        cleanup_error = str(exc)
                    result = self.verifier.evaluate(current, evidence) if evidence else dict(current["result"])
                    result.update(status="degraded" if evidence is None or evidence.get("ues") else "failed",
                                  errors=["Reconciliation timed out; graceful UE shutdown requested; release remains independently verified"] + ([cleanup_error] if cleanup_error else []))
                    for item in result["slices"].values():
                        item["status"] = result["status"]
                    self.verifier.reset()
                    self.store.save(result)
                    return result
                self.store.assert_no_active_exceptional()
                if self.driver is not None:
                    await self._owned_native_async(self._advance_owned_stop_before_observe,current)
                retirement = self.driver is not None and hasattr(self.driver, 'retirement_required') and await asyncio.to_thread(self.driver.retirement_required, current)
                observer = getattr(self.adapter, 'observe_release', self.adapter.observe) if retirement else self.adapter.observe
                evidence = await asyncio.to_thread(observer, current["generation"])
                reconcile_started = time.monotonic()
                reconcile_phase = "reconcile_failed"
                try:
                    if self.driver is not None:
                        self.store.assert_no_active_exceptional()
                        await self._owned_native_async(self._reconcile_owned_native,current,evidence)
                    reconcile_phase = "before_evaluate"
                finally:
                    _postcapture_timing(evidence, (time.monotonic() - reconcile_started) * 1000, reconcile_phase)
                result = self.verifier.evaluate(current, evidence)
            except Exception as exc:
                self.verifier.reset()
                result = blank_status(current["generation"], current["desired"])
                result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Runtime or identity evidence adapter is unavailable; no completion inferred"])
                for item in result["slices"].values():
                    item["status"] = result["status"]
            self.store.save(result)
            return result

    async def run(self, broadcast, stop=None):
        stop = stop if stop is not None else asyncio.Event()
        while not stop.is_set():
            # Cancelling a to_thread await does not stop its native operation.
            # Keep reconciliation alive until it finishes before releasing the
            # process fence, even if the surrounding server is cancelled.
            active = asyncio.create_task(self.reconcile())
            result = None
            try:
                result = await drain_task(active)
            except OperationalError as exc:
                code = getattr(exc, 'sqlite_errorcode', None)
                if type(code) is not int or code & 255 not in {SQLITE_BUSY, SQLITE_LOCKED}:
                    raise
                # No new status/timestamp is saved or broadcast on this failure.
                # Exclusive maintenance still blocks every physical operation.
                logger.warning('UE observation deferred: durable ledger is busy')
            if result is not None:
                await broadcast({"type": "ue_status", "payload": result})
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.poll_seconds)
            except asyncio.TimeoutError:
                pass
