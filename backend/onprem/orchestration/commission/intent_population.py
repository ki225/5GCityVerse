"""Compose and run resident allocation and population changes through commissioned native ports."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault

from dataclasses import dataclass
from typing import Callable


@dataclass(frozen=True)
class ResidentPopulationPorts:
    resident_population: object
    ue_controller: object
    round_ledger: object
    application_admission_lock: object
    coordinator: Callable
    intent_repository: Callable
    shutting_down: Callable
    maintenance_blocked: Callable
    runtime_policy_clear: Callable
    broadcast: Callable
    resource_configuration: Callable
    network_scope: Callable
    bootstrap_commission: Callable = lambda: None



from copy import deepcopy
import asyncio
from backend.onprem.domain.scenarios.lifecycle import read_cleanup
from backend.onprem.domain.scenarios.demand import MAX_ROUND_UES
from backend.onprem.domain.city.population import validate_counts

from backend.onprem.core.errors import ApplicationError

from backend.onprem.domain.city.population import PopulationError
from backend.onprem.domain.city.population import group_requests

from backend.onprem.orchestration.commission.admission import operation_blockers



def verify_reservation(repository, snapshot):
    from backend.onprem.domain.city.population import validate_reservation
    lease = snapshot.get('fixedPopulation')
    if lease is None:
        return None
    return validate_reservation(lease, repository.reservation(lease['owner']))

class ResidentPopulationService:
    def __init__(self, ports: ResidentPopulationPorts):
        self.ports = ports

    @property
    def repository(self):
        return self.ports.resident_population

    def snapshot(self):
        snapshot = self.repository.snapshot()
        # The repository only publishes an allocated demand location after confirmation.
        for row in snapshot['residents']:
            row['positionSource'] = 'demand' if row['position'] is not None else 'bootstrap'
        commission = self.ports.bootstrap_commission()
        if commission is None or not snapshot['residents']:
            return snapshot
        from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
        city = commission.city
        roster = city.profile(city.definition.ues.identity_profile_ref, 'identity')
        bootstrap = {ue.ue_id: ue.bootstrap_position for ue in roster.identities}
        try:
            ledger = self.ports.round_ledger
            schedule = ScenarioScheduleRepository(ledger.database, initialize=False)
            participants = schedule.current_participants(
                ledger.queries.live_snapshot(), config_revision=city.config_revision)
        except Exception:
            # Keep the map available when live positions cannot be verified.
            active = None
        else:
            active = {p.ue_id: p.public_position() for p in participants}
        for row in snapshot['residents']:
            ue_id = row['citizenId']
            if active is not None and ue_id in active:
                row.update(active[ue_id])
            elif active is None or row['position'] is None:
                point = bootstrap.get(ue_id)
                row['position'] = {'x': point.x, 'y': point.y} if point else None
                row['positionSource'] = 'bootstrap'
        return snapshot

    def adoption_guard(self):
        """Durable idle fence; absence of an ownership reader is not clearance."""
        ports = self.ports
        if ports.shutting_down() or ports.maintenance_blocked() or not ports.application_admission_lock.locked():
            raise PopulationError('POPULATION_ADOPTION_BLOCKED')
        ledger = ports.round_ledger
        if ledger is None:
            raise PopulationError('POPULATION_ADOPTION_OWNERSHIP_UNAVAILABLE')
        current = ledger.queries.batch_control()
        if current.get('roundId') and current.get('stage') != 'completed':
            raise PopulationError('POPULATION_ADOPTION_HAS_ACTIVE_SCENARIO')
        repository = ports.intent_repository()
        if repository is None or not callable(getattr(repository, 'active', None)):
            raise PopulationError('POPULATION_ADOPTION_OWNERSHIP_UNAVAILABLE')
        if repository.active(limit=1) or not ports.runtime_policy_clear():
            raise PopulationError('POPULATION_ADOPTION_HAS_ACTIVE_INTENT')
        with repository.ownership_snapshot() as facts:
            if (operation_blockers(facts['operations'], terminal_states={'completed','failed','needs_definition','cancelled'})
                    or any(facts['resources'][table] for table in ('leases','policy_claims','qos_claims'))):
                raise PopulationError('POPULATION_ADOPTION_HAS_ACTIVE_INTENT')

    @staticmethod
    def validate_initialization(body):
        if (not isinstance(body, dict) or set(body) - {'count', 'expectedPopulationRevision'}
                or type(body.get('count')) is not int or body['count'] < 0
                or type(body.get('expectedPopulationRevision', 0)) is not int):
            raise PopulationError('POPULATION_INVALID_INITIALIZATION')

    def initialize(self, body):
        self.validate_initialization(body)
        from backend.onprem.domain.city.bootstrap import BootstrapCommission
        commission = self.ports.bootstrap_commission()
        if type(commission) is not BootstrapCommission or body['count'] != commission.count:
            raise PopulationError('POPULATION_COMPILED_ROSTER_REQUIRED')
        current = self.ports.ue_controller.store.current()
        if current and current.get('allocation'):
            raise PopulationError('POPULATION_EXISTING_FLEET_REQUIRES_EXACT_ADOPTION')
        self.repository.bind_bootstrap(commission.binding, expected_revision=body.get('expectedPopulationRevision', 0))
        return self.repository.snapshot()

    def preview(self, body, spatial_resolution=None):
        private = self.repository.preview(group_requests(body),
            expected_population_revision=body.get('populationRevision'),
            expected_allocation_revision=body.get('allocationRevision'))
        value = deepcopy(private)
        native = getattr(getattr(self.ports.coordinator(), 'resources', None), 'resident_native', None)
        modes = native.preview_modes(private, body, spatial_resolution) if native is not None and spatial_resolution else {}
        for row in value['allocations']:
            row['connectionMode'] = modes.get(row['deviceId'], 'needs_verification')
        return value

    def reserve(self, round_id, body):
        return self.repository.reserve(round_id, group_requests(body),
            expected_population_revision=body.get('populationRevision'),
            expected_allocation_revision=body.get('allocationRevision'))

    async def initialize_owned(self, body):
        self.validate_initialization(body)
        ports = self.ports
        async with ports.application_admission_lock:
            if ports.shutting_down() or ports.maintenance_blocked():
                raise PopulationError('POPULATION_ADMISSION_BLOCKED')
            current = ports.ue_controller.store.current()
            allocation = (current or {}).get('allocation', [])
            if allocation and (len(allocation) != body['count'] or any('device' not in row for row in allocation)):
                raise PopulationError('POPULATION_EXISTING_FLEET_REQUIRES_EXACT_ADOPTION')
            if allocation:
                await asyncio.to_thread(self.adoption_guard)
            return await asyncio.to_thread(self.initialize, body)

    async def delete_owned(self, body):
        if self.ports.bootstrap_commission() is not None:
            raise PopulationError('POPULATION_COMPILED_ROSTER_REQUIRES_EXPLICIT_MIGRATION')
        if (not isinstance(body, dict) or set(body) != {'expectedPopulationRevision'}
                or type(body['expectedPopulationRevision']) is not int):
            raise PopulationError('POPULATION_INVALID_DELETION')
        ports = self.ports
        async with ports.application_admission_lock:
            coordinator = ports.coordinator()
            if coordinator is None or ports.shutting_down() or ports.maintenance_blocked():
                raise PopulationError('POPULATION_NATIVE_CLEANUP_REQUIRED')
            try:
                proof = await coordinator.resources.release_proof()
            except Exception:
                raise PopulationError('POPULATION_NATIVE_CLEANUP_REQUIRED') from None
            from backend.onprem.domain.evidence.measurements import fresh
            if not fresh(proof.get('observedAt')) or any(proof.get(key) is not True for key in
                    ('trafficStopped', 'policiesAbsent', 'rulesRestored', 'uesReleased', 'podsAbsent')):
                raise PopulationError('POPULATION_NATIVE_CLEANUP_REQUIRED')
            await asyncio.to_thread(self.repository.delete, expected_revision=body['expectedPopulationRevision'])
            return await asyncio.to_thread(self.snapshot)

    async def set_ues(self, payload, *, initialize_empty=False):
        ports = self.ports
        if ports.bootstrap_commission() is not None:
            raise ApplicationError(409, 'COMPILED_RESIDENT_POPULATION',
                                   'Legacy count/zero requests cannot replace compiled residents')
        counts = validate_counts(payload)
        if initialize_empty and any(counts.values()):
            raise ValueError('Empty initialization only accepts zero counts')
        if sum(counts.values()) > MAX_ROUND_UES:
            raise ValueError(f"On-prem application total UE count must not exceed {MAX_ROUND_UES}")
        async with ports.application_admission_lock:
            population = getattr(ports, 'resident_population', None)
            if population is not None:
                roster = await asyncio.to_thread(population.snapshot)
                if roster['allocated'] or roster['unavailable']:
                    raise ApplicationError(409, 'POPULATION_HAS_ACTIVE_ALLOCATIONS', 'Resident ownership must be reconciled before native fleet changes')
                if roster['total'] and any(counts.values()):
                    raise ApplicationError(409, 'FIXED_POPULATION_REQUIRES_SCENARIO', 'Select existing residents through a city scenario')
            if ports.maintenance_blocked():
                raise ApplicationError(409, "MAINTENANCE_UNRESOLVED", "Native maintenance blocks all UE writes")
            if ports.shutting_down():
                raise ApplicationError(503, "RUNTIME_STOPPING", "Native runtime is draining owned work")
            if sum(counts.values()) and not await asyncio.to_thread(ports.runtime_policy_clear):
                raise ApplicationError(409, "POLICY_OUTCOME_UNKNOWN", "Native policy ownership is unresolved; only zero-UE cleanup is allowed")
            current = read_cleanup(ports.round_ledger)
            if current["roundId"] and current["stage"] != "completed":
                raise ApplicationError(409, "ROUND_OWNS_UE_RESOURCES", "Use scenario-round cancellation; compatibility UE requests cannot replace active round resources")
            blocker = ports.ue_controller.mutation_blocker(counts)
            if blocker:
                raise ApplicationError(409, "UE_GENERATION_RECONCILIATION_REQUIRED", blocker)
            from contextlib import nullcontext
            with empty_intent_fence(ports.intent_repository()) if initialize_empty else nullcontext():
                result = await ports.ue_controller.request(counts, **({'initialize_empty':True} if initialize_empty else {}))
        await ports.broadcast({"type": "ue_status", "payload": result})
        return result


def population_error(error):
    return ApplicationError(409, error.code, error.code)

from contextlib import contextmanager


@contextmanager
def empty_intent_fence(repository):
    if repository is None:
        raise EvidenceIntegrityFault('Formal ownership repository required for empty initialization')
    with repository.ownership_snapshot(write=True) as facts:
        if any(facts['resources'].values()):
            raise EvidenceConflict('Formal resource ownership forbids empty initialization')
        # A stale observation or compensated degraded result remains in history.
        # Only the same owner's completed release of that exact revision can
        # retire this historical blocker; live/uncertain operations still block.
        if operation_blockers(facts['operations'],
                terminal_states={'completed','failed','blocked','cancelled','needs_definition','traffic_admission_failed'},
                released_reconcile_states={'stale','degraded'}):
            raise EvidenceConflict('An operation forbids empty initialization')
        yield


import inspect
import json

from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease, lease_renewal_follows
from backend.onprem.domain.evidence.sessions import V2, IDENTITY_FIELDS, session_rows
from backend.onprem.storage.rounds import state as live_state



from backend.onprem.storage.scenario.population import (
    checkpoint,
    commit,
    completed_publication,
    owned_operation,
    population_authority,
    population_snapshot,
    read,
    read_lease,
    replace_operation,
    reservation_dispatch,
    reserve,
    round_operation,
)
from backend.onprem.domain.city.population import canonical as _encoded

async def _call(callback, *args, **kwargs):
    value = callback(*args, **kwargs)
    return await value if inspect.isawaitable(value) else value

def current_authority(ledger, lease, operation_id):
    """Persist the observed authority high-water mark before external work."""
    with ledger.database.connection() as db:
        snapshot = population_snapshot(db, lease)
        row = owned_operation(db, (operation_id, lease.owner_id)).fetchone()
        if row is None:
            raise RoundConflict('Population operation unavailable')
        record = json.loads(row[0])
        current = population_authority(db, snapshot, lease, record)
        record['authority_lease'] = current.to_dict()
        replace_operation(db, (_encoded(record), operation_id))
        return current

def _addition_barrier(old, native, delta):
    from backend.onprem.domain.evidence.measurements import fresh
    if (not isinstance(native, dict) or native.get('schemaVersion') != V2
            or native.get('generation') != delta.generation or not fresh(native.get('observedAt'))):
        raise RoundConflict('Fresh addition native proof required before policy inheritance')
    before = {r['sessionKey']: r for r in session_rows(old)}
    after = {r['sessionKey']: r for r in session_rows(native)}
    if (not set(before) <= set(after) or any(any(before[k].get(f) != after[k].get(f)
            for f in IDENTITY_FIELDS) for k in before)):
        raise RoundConflict('Surviving native path changed before inheritance')
    added = [r for k, r in after.items() if k not in before]
    expected = {(r.supi, r.pdu_session_id) for r in delta.reserved_sessions}
    if ({(r['supi'], r['pduSessionId']) for r in added} != expected
            or {r['deviceId'] for r in added} != {d.device_id for d in delta.added_devices}):
        raise RoundConflict('Added native sessions differ from exact reservation')
    return sorted(r['sessionKey'] for r in added)

class ScenarioPopulationAdapter:
    """Private resumable orchestration; no API payload can supply native ports."""
    def __init__(self, coordinator, *, profile_reader=None, capacity_admission=None,
                 install_pending_admissions=None, inherit_member_policies=None,
                 withdraw_member_policies=None, commissioned=False):
        self.coordinator, self.ledger = coordinator, coordinator.ledger
        self.controller = coordinator.resources.controller
        self.profile_reader, self.capacity_admission = profile_reader, capacity_admission
        self.install_pending_admissions = install_pending_admissions
        self.inherit_member_policies, self.withdraw_member_policies = inherit_member_policies, withdraw_member_policies
        self.configured = (all(callable(p) for p in (profile_reader, capacity_admission, install_pending_admissions,
            inherit_member_policies, withdraw_member_policies)) and all(callable(getattr(self.controller, name, None))
                for name in ('reserve_population', 'consume_population', 'retire_population', 'population_readback',
                             'quiesce_population', 'confirm_population_stopped')))
        self.commissioned = commissioned is True and self.configured
        self._lock = asyncio.Lock()
        self._delta = None
        self._native = None
        coordinator.population_refresh = self.refresh
        coordinator.resources.population_status_reader = self.status

    @property
    def capabilities(self):
        return dict(fleet_join=self.commissioned, fleet_leave=self.commissioned,
            configured=self.configured, reason='native_v2_population_not_commissioned' if not self.commissioned else None)

    def readback(self, operation_id, owner):
        return read(self.ledger, operation_id, owner)

    def status(self):
        return deepcopy(self._native)

    def current_empty_proof(self, raw):
        """Read only the exact current committed delta; never an old window.

        Cleanup may inspect its own expired/restoring lease. This grants no
        native mutation authority and cannot revive a population command.
        """
        from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
        from backend.onprem.domain.evidence.measurements import fresh
        def joined():
            with self.ledger.database.connection() as db:
                current=live_state.read_current_state(db)
                marker=current.get('nativeEmptyPopulation',{})
                if (current.get('schemaVersion')!=V2 or session_rows(current)
                        or any(current.get(k)!=raw.get(k) for k in ('roundId','generation','populationRevision'))
                        or not marker.get('operationId')):
                    raise RoundConflict('Current owned empty population unavailable')
                row=round_operation(db, (marker['operationId'],current['roundId'])).fetchone()
                record=json.loads(row[0]) if row else None
                entry=read_lease(db,current['roundId'])
                lease=ServiceIntentTrafficLease.from_dict(entry['lease']) if entry else None
                original=ServiceIntentTrafficLease.from_dict(record['lease']) if record else None
                floor=ServiceIntentTrafficLease.from_dict(record.get('authority_lease',record['lease'])) if record else None
                delta=HeldPopulationDelta.from_dict(record['delta']) if record and record.get('delta') else None
                if (not record or record.get('phase')!='completed' or record.get('pending') is not False
                        or lease is None or not lease_renewal_follows(original,lease) or not lease_renewal_follows(floor,lease)
                        or current.get('requestId')!=lease.request_id or delta is None
                        or delta.delta_id!=marker.get('deltaId') or delta.version!=marker.get('deltaVersion')
                        or delta.generation!=current['generation'] or delta.next_revision!=current.get('populationRevision')):
                    raise RoundConflict('Current empty population ownership changed')
                return current,delta,lease
        before,delta,lease=joined()
        reader=getattr(self.controller,'population_empty_readback',None)
        if not callable(reader): raise RoundConflict('Native empty population reader not configured')
        proof=reader(delta)
        snapshot=proof.current_snapshot
        marker=snapshot.get('nativeEmptyPopulation',{}) if isinstance(snapshot,dict) else {}
        after,after_delta,after_lease=joined()
        if (after_delta!=delta or not lease_renewal_follows(lease,after_lease)
                or proof.ready is not True or proof.removed_native_absent is not True
                or session_rows(snapshot) or snapshot.get('generation')!=delta.generation
                or snapshot.get('populationRevision')!=delta.next_revision
                or marker.get('source')!='native-owned-empty-population/v1'
                or marker.get('generation')!=delta.generation or marker.get('populationRevision')!=delta.next_revision
                or not fresh(marker.get('observedAt'))):
            raise RoundConflict('Fresh native empty population proof unavailable')
        return dict(marker,roundId=before['roundId'],operationId=before['nativeEmptyPopulation']['operationId'],
            deltaId=delta.delta_id,deltaVersion=delta.version)

    async def refresh(self):
        if self._delta is None:
            # Restart recovery reads exactly the current owner/operation; it
            # never discovers population authority by scanning old commands.
            from backend.onprem.domain.scenarios.lifecycle import current_reader
            current = await asyncio.to_thread(current_reader(self.ledger))
            pending = current.get('populationPending')
            if pending:
                entry = await asyncio.to_thread(self.coordinator._intent_lease)
                if entry is None:
                    raise RoundConflict('Pending population traffic lease missing')
                record = await asyncio.to_thread(read, self.ledger, pending['operationId'], entry['lease']['owner_id'])
                if record is None or record['delta'] is None:
                    return None
                from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
                self._delta = HeldPopulationDelta.from_dict(record['delta'])
        if self._delta is not None:
            proof = await self.controller.population_readback(self._delta)
            self._native = deepcopy(proof.committed_snapshot)
        return self.status()

    async def _phase(self, record, name, callback, flag, *, intent, lease, delta, **kwargs):
        phase = record['phase']
        pending = name + '_pending'
        recover = phase == pending
        if not recover:
            record = await asyncio.to_thread(checkpoint, self.ledger, lease, record['operation_id'], phase, pending)
        lease = await asyncio.to_thread(current_authority, self.ledger, lease, record['operation_id'])
        receipt = await _call(callback, intent=intent, lease=lease, delta=delta,
            operation_id=record['operation_id'], recover=recover, **kwargs)
        if (not isinstance(receipt, dict) or receipt.get(flag) is not True
                or receipt.get('delta_id') != delta.delta_id or receipt.get('delta_version') != delta.version
                or receipt.get('operation_id') != record['operation_id']):
            raise RoundConflict('Authoritative population phase proof unavailable: ' + name)
        if len(_encoded(receipt).encode()) > 256 * 1024:
            raise RoundConflict('Population phase receipt exceeds current-state bound')
        if 'session_keys' in kwargs and receipt.get('session_keys') != sorted(kwargs['session_keys']):
            raise RoundConflict('Population policy proof membership differs')
        return await asyncio.to_thread(checkpoint, self.ledger, lease, record['operation_id'], pending, name, receipt=receipt)

    async def change(self, intent, owner, operation_id, request, *, idempotency_key):
        if not self.configured:
            raise RoundConflict('Population native capacity/policy/admission ports not configured')
        async with self._lock:
            entry = await asyncio.to_thread(self.coordinator._intent_lease)
            lease = ServiceIntentTrafficLease.from_dict(entry['lease']) if entry else None
            if (lease is None or lease.owner_id != owner or lease.intent_id != intent.intent_id
                    or type(intent.revision) is not int or intent.revision > lease.intent_revision):
                raise RoundConflict('Population owner or intent revision changed')
            completed=await asyncio.to_thread(completed_publication,self.ledger,lease,operation_id,request,idempotency_key)
            if completed is not None:
                confirm=getattr(self,'confirm_population_publication',None)
                if callable(confirm):
                    from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
                    await _call(confirm,intent=intent,lease=lease,
                        delta=HeldPopulationDelta.from_dict(completed['delta']),operation_id=operation_id)
                self._delta = self._native = None
                return completed
            dispatch=getattr(self,'assert_population_dispatch',None)
            if callable(dispatch):await _call(dispatch,lease,operation_id)
            if intent.revision != lease.intent_revision:
                # A durable operation may resume its original intent snapshot
                # after trusted renewal. A stale snapshot cannot create a new
                # population command; current authority still owns every phase.
                prior = await asyncio.to_thread(read, self.ledger, operation_id, owner)
                original = ServiceIntentTrafficLease.from_dict(prior['lease']) if prior else None
                if (original is None or intent.revision < original.intent_revision
                        or not lease_renewal_follows(original, lease)):
                    raise RoundConflict('Population stale intent has no current operation authority')
            record = await asyncio.to_thread(reserve, self.ledger, lease, operation_id, request, idempotency_key)
            if not record['pending']:
                confirm=getattr(self,'confirm_population_publication',None)
                if callable(confirm):
                    from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
                    await _call(confirm,intent=intent,lease=lease,
                        delta=HeldPopulationDelta.from_dict(record['delta']),operation_id=operation_id)
                self._delta = self._native = None
                return record
            from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
            if record['delta'] is None:
                lease = await asyncio.to_thread(current_authority, self.ledger, lease, operation_id)
                profile = await _call(self.profile_reader, intent=intent, lease=lease)
                replacement_reader=getattr(self,'replacement_reader',None)
                replacement=await _call(replacement_reader,intent=intent,lease=lease,operation_id=operation_id) if callable(replacement_reader) else None
                replacement_profile_reader=getattr(self,'replacement_profile_reader',None)
                if replacement is not None and callable(replacement_profile_reader):
                    profile=await _call(replacement_profile_reader,intent=intent,lease=lease)
                lease = await asyncio.to_thread(current_authority, self.ledger, lease, operation_id)
                await asyncio.to_thread(reservation_dispatch,self.ledger,lease,operation_id)
                delta = await self.controller.reserve_population(record['request']['add_counts'], record['request']['remove_device_ids'],
                    lease=lease, expected_population_revision=record['request']['expected_population_revision'],
                    operation_id=operation_id, profile=profile, idempotency_key=idempotency_key, valid_until=lease.valid_until,
                    **({'replacement_constraint':replacement} if replacement is not None else {}))
                record = await asyncio.to_thread(checkpoint, self.ledger, lease, operation_id, 'reserved', 'held', delta=delta.to_dict())
            delta = HeldPopulationDelta.from_dict(record['delta'])
            self._delta = delta
            common = dict(intent=intent, lease=lease, delta=delta)
            if record['phase'] in {'held', 'capacity_pending'}:
                record = await self._phase(record, 'capacity', self.capacity_admission, 'admitted', **common)
            if record['phase'] in {'capacity', 'admissions_pending'}:
                record = await self._phase(record, 'admissions', self.install_pending_admissions, 'installed', **common)
            if record['phase'] == 'admissions':
                record = await asyncio.to_thread(checkpoint, self.ledger, lease, operation_id, 'admissions', 'consume_pending')
                lease = await asyncio.to_thread(current_authority, self.ledger, lease, operation_id)
                if delta.added_devices:
                    await self.controller.consume_population(delta)
                record = await asyncio.to_thread(checkpoint, self.ledger, lease, operation_id, 'consume_pending', 'adding')
            # consume_pending after crash is intentionally only inspected. The
            # existing writer's durable command decides if dispatch occurred.
            if record['phase'] in {'consume_pending', 'adding', 'inherited_pending'}:
                proof = await self.controller.population_readback(delta)
                if record['phase'] == 'consume_pending' and delta.added_devices and proof.state == 'reserved':
                    # Queue authorization is a CAS in the sole writer, not a
                    # Kubernetes create. A fresh reserved-state proof permits
                    # recovery of the dispatch-before-journal crash window.
                    await asyncio.to_thread(current_authority, self.ledger, lease, operation_id)
                    await self.controller.consume_population(delta)
                    proof = await self.controller.population_readback(delta)
                self._native = deepcopy(proof.committed_snapshot)
                addition_snapshot = getattr(proof, 'addition_snapshot', None) or proof.current_snapshot
                if delta.added_devices and (not (getattr(proof, 'additions_ready', False) or proof.ready) or addition_snapshot is None):
                    return record
                old = await asyncio.to_thread(self.ledger.queries.current_service_scope)
                added = _addition_barrier(old, addition_snapshot, delta) if delta.added_devices else []
                record = await self._phase(record, 'inherited', self.inherit_member_policies, 'inherited',
                    **common, readback=proof, session_keys=added)
            if record['phase'] in {'inherited', 'withdrawn_pending'}:
                # Draining this lock waits for all owned workers in the bounded
                # window. Subsequent windows contain only surviving devices.
                async with self.coordinator._population_window_lock:
                    current = await asyncio.to_thread(self.ledger.queries.current_service_scope)
                    removed_keys = sorted(r['sessionKey'] for r in session_rows(current) if r['deviceId'] in delta.removed_device_ids)
                    record = await self._phase(record, 'withdrawn', self.withdraw_member_policies, 'withdrawn',
                        **common, session_keys=removed_keys)
                    record = await asyncio.to_thread(checkpoint, self.ledger, lease, operation_id,
                        'withdrawn', 'retire_pending', exclude=delta.removed_device_ids)
                    await asyncio.to_thread(current_authority, self.ledger, lease, operation_id)
                    await self.controller.retire_population(delta)
                    record = await asyncio.to_thread(checkpoint, self.ledger, lease, operation_id, 'retire_pending', 'retiring')
            if record['phase'] in {'retire_pending', 'retiring', 'native_ready'}:
                proof = await self.controller.population_readback(delta)
                if record['phase'] == 'retire_pending' and proof.state in {'reserved', 'added_ready'}:
                    await asyncio.to_thread(current_authority, self.ledger, lease, operation_id)
                    await self.controller.retire_population(delta)
                    proof = await self.controller.population_readback(delta)
                self._native = deepcopy(proof.committed_snapshot)
                if proof.ready is not True or proof.removed_native_absent is not True:
                    return record
                async with self.coordinator._population_window_lock:
                    if record['phase'] != 'native_ready':
                        record = await asyncio.to_thread(checkpoint, self.ledger, lease, operation_id, record['phase'], 'native_ready')
                    finalize=getattr(self,'finalize_member_departure',None)
                    if delta.removed_device_ids and callable(finalize):
                        lease=await asyncio.to_thread(current_authority,self.ledger,lease,operation_id)
                        await _call(finalize,intent=intent,lease=lease,delta=delta,operation_id=operation_id,
                            readback=proof,session_keys=record['receipts']['withdrawn']['session_keys'])
                    before_publish=getattr(self,'before_population_publication',None)
                    if callable(before_publish):
                        await _call(before_publish,intent=intent,lease=lease,delta=delta,
                            operation_id=operation_id,readback=proof)
                    record = await asyncio.to_thread(commit, self.ledger, lease, operation_id, proof)
                    confirm=getattr(self,'confirm_population_publication',None)
                    if callable(confirm):
                        await _call(confirm,intent=intent,lease=lease,delta=delta,operation_id=operation_id)
                    self._delta = self._native = None
            return record

from backend.onprem.core.errors import ContractError
from backend.onprem.intents.application.execution import invoke
from backend.onprem.intents.application.population import NativePopulationCallbacks
from backend.onprem.intents.application.population_commissioning import NativePopulationCommissioning, require
from backend.onprem.intents.application.population_workflow import quiesce


class ExistingFourPopulationAdapter(ScenarioPopulationAdapter):
    """The public capability is evaluated, not a commissioned=True assignment."""
    @property
    def commissioned(self):return self.commissioning is not None and self.commissioning.available()
    @commissioned.setter
    def commissioned(self,value):self.commissioning=None
    @property
    def capabilities(self):
        valid=self.configured and self.commissioned
        return dict(configured=self.configured,fleet_join=valid,fleet_leave=valid,
            reason=None if valid else 'native_v2_population_not_commissioned')
    async def validate_population(self,intent,owner,request,operation_id=None):
        require(self.commissioning is not None,'not_configured')
        return await invoke(self.commissioning.check,intent,owner,request,operation_id)
    async def verify_population(self,service,operation,owner):
        require(self.commissioning is not None,'post_topology_not_configured')
        return await self.commissioning.advance(service,operation,owner)


def build_native_population_coordinator(context,config,service):
    """Compose existing trusted writers; enabling config is not commissioning."""
    policy=config.get('population')
    if not isinstance(policy,dict) or set(policy)-{'enabled','commission_receipt'} or type(policy.get('enabled')) is not bool:
        raise ContractError('invalid_pinned_population_configuration')
    if not policy['enabled']: return None
    preparer=getattr(service,'pre_traffic_admission',None)
    if (preparer is None or service.admission_coordinator is None
            or not callable(getattr(preparer,'classification_reader',None))
            or (not callable(getattr(preparer,'profile_reader',None))
                and getattr(getattr(context.ue_controller,'driver',None),'backend',None)!='free-ran-ue')
            or not hasattr(preparer.planner,'validator')
            or not callable(getattr(getattr(service.observer,'session_binding_reader',None),'current_bindings',None))):
        raise ContractError('population_native_capacity_policy_ports_not_configured')
    callbacks=NativePopulationCallbacks(context.round_coordinator,context.ue_controller,service,
        authority_reader=lambda lease, op: current_authority(context.round_coordinator.ledger, lease, op))
    adapter=ExistingFourPopulationAdapter(context.round_coordinator,profile_reader=callbacks.profile_reader,
        capacity_admission=callbacks.capacity_admission,install_pending_admissions=callbacks.install_pending_admissions,
        inherit_member_policies=callbacks.inherit_member_policies,withdraw_member_policies=callbacks.withdraw_member_policies,
        commissioned=False)
    receipt=policy.get('commission_receipt')
    if receipt is not None:
        if not isinstance(receipt,dict) or set(receipt)!={'file','sha256'}:
            raise ContractError('invalid_population_commission_receipt_configuration')
        # Real typed ports are mandatory; config enabled never supplies proof.
        from backend.onprem.operations.calibration.nf import NativePathCalibrationRunner
        commission=NativePopulationCommissioning(context.round_coordinator,context.ue_controller,service,receipt['file'],receipt['sha256'],source=getattr(context,'intent_population_native_source',None),publisher=getattr(context,'intent_path_capacity_reader',None),clock=service.clock,
            path_runner_factory=NativePathCalibrationRunner)
        adapter.commissioning=callbacks.commissioning=commission
    adapter.verify_parent_population_installation=callbacks.verify_parent_population_installation
    adapter.replacement_reader=callbacks.replacement_reader
    adapter.replacement_profile_reader=callbacks.replacement_profile_reader
    adapter.prepare_drain=callbacks.prepare_drain
    adapter.finalize_member_departure=callbacks.finalize_member_departure
    adapter.before_population_publication=callbacks.before_population_publication
    adapter.confirm_population_publication=callbacks.confirm_population_publication
    adapter.assert_population_dispatch=callbacks.assert_population_dispatch
    async def quiesce_for_release(intent,owner,operation):
        async with adapter._lock:
            return await quiesce(callbacks,intent,owner,operation)
    adapter.quiesce_for_release=quiesce_for_release
    adapter.native_callbacks=callbacks
    return adapter
