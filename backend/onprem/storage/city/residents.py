"""Bind commissioned bootstrap residents in the population repository."""
import json
import hashlib
import time
from backend.onprem.domain.city.population import PopulationError, canonical


class _ResidentBootstrapBindingMixin:
    def bootstrap_adoption_inventory(self):
        """Private exact source for native subscription verification; not API data."""
        with self._connection() as db:
            db.execute('BEGIN')
            values = {r['device_id']: r['value'] for r in db.execute('SELECT device_id,value FROM city_residents')}
            return {**self._revision(db), 'residents': tuple(json.loads(values[k]) for k in sorted(values)),
                'rosterDigest': hashlib.sha256(canonical(values).encode()).hexdigest()}

    def adopt_bootstrap_current(self, binding, *, evidence, context, namespace, clock=time.time):
        """Revision-fenced exact roster adoption under a live operation basis."""
        from backend.onprem.domain.city.population import BootstrapResidentSubscriptionEvidence
        if type(evidence) is not BootstrapResidentSubscriptionEvidence:
            raise PopulationError('POPULATION_NATIVE_SUBSCRIPTION_EVIDENCE_REQUIRED')
        return self._adopt_bootstrap(binding, evidence=evidence, context=context, namespace=namespace, clock=clock)

    def _adopt_bootstrap(self, binding, *, evidence, context, namespace, clock):
        evidence.validate(binding, now=clock())
        if (evidence.context, evidence.namespace) != (context, namespace):
            raise PopulationError('POPULATION_SUBSCRIPTION_SCOPE_CONFLICT')
        wanted = {r['device_id']: canonical(r) for r in binding['residents']}
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            evidence.validate(binding, now=clock())
            self._check_revision(db, evidence.population_revision, evidence.allocation_revision)
            rows = list(db.execute('SELECT * FROM city_residents'))
            existing = {r['device_id']: r['value'] for r in rows}
            if hashlib.sha256(canonical(existing).encode()).hexdigest() != evidence.roster_digest:
                raise PopulationError('POPULATION_ROSTER_DIGEST_CONFLICT')
            if set(existing) != set(wanted) or not existing:
                raise PopulationError('POPULATION_EXISTING_FLEET_REQUIRES_EXACT_ADOPTION')
            if (db.execute('SELECT 1 FROM city_population_allocations LIMIT 1').fetchone()
                    or db.execute("SELECT 1 FROM city_population_owners WHERE status!='released' LIMIT 1").fetchone()):
                raise PopulationError('POPULATION_HAS_ACTIVE_ALLOCATIONS')
            seed = db.execute('SELECT * FROM city_population_seed WHERE singleton=1').fetchone()
            if seed and seed['bootstrap_binding'] and seed['bootstrap_phase'] != 'infrastructure':
                if seed['bootstrap_binding'] != canonical(binding) or existing != wanted:
                    raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
                return self._revision(db)
            if seed and seed['bootstrap_binding'] and seed['bootstrap_binding'] != canonical(binding):
                raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
            for row in rows:
                old, target = json.loads(row['value']), json.loads(wanted[row['device_id']])
                if (row['citizen_id'] != old.get('citizen_id')
                        or row['subscription_key'] != canonical([old.get('network_scope'), old.get('supi')])):
                    raise PopulationError('POPULATION_EXISTING_FLEET_REQUIRES_EXACT_ADOPTION')
                adopted = dict(old)
                if not adopted.get('service_ids'):
                    adopted['service_ids'] = target['service_ids']
                if adopted.get('subscription_ref') == '':
                    adopted['subscription_ref'] = target['subscription_ref']
                if adopted != target:
                    raise PopulationError('POPULATION_IDENTITY_OR_ENTITLEMENT_CONFLICT')
            changed = existing != wanted
            for device_id, value in wanted.items():
                if existing[device_id] != value:
                    db.execute('UPDATE city_residents SET value=? WHERE device_id=?', (value, device_id))
            receipt = dict(rosterDigestBefore=evidence.roster_digest,
                populationRevisionBefore=evidence.population_revision, allocationRevision=evidence.allocation_revision,
                sourceIdentity=evidence.source_identity, sourceRevision=evidence.source_revision,
                evidenceRef=evidence.evidence_ref, observedAt=evidence.observed_at,
                commissionDigest=evidence.commission_digest)
            db.execute('INSERT INTO city_population_seed(singleton,fingerprint,bootstrap_binding,bootstrap_adoption) '
                'VALUES(1,?,?,?) ON CONFLICT(singleton) DO UPDATE SET bootstrap_binding=excluded.bootstrap_binding,'
                "bootstrap_adoption=excluded.bootstrap_adoption,bootstrap_phase='bound'", (canonical(wanted), canonical(binding), canonical(receipt)))
            if changed:
                db.execute('UPDATE city_population_meta SET population_revision=population_revision+1 WHERE singleton=1')
            # Adoption leaves the current decision fields unchanged. Validate
            # them on the owning transaction after the write cache can spill.
            token = self._adoption_basis_connection.set(db)
            try:
                evidence.validate(binding, now=clock())
            finally:
                self._adoption_basis_connection.reset(token)
            return self._revision(db)

    def bind_bootstrap(self, binding, *, expected_revision):
        """Bind compiled identity facts to the SAME resident authority; never reset a fleet.

        Exact replay preserves population/allocation revisions and owners.
        Empty infrastructure-only initialization is a real durable seed.
        """
        wanted = {r['device_id']: canonical(r) for r in binding['residents']}
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            self._check_revision(db, expected_revision)
            old = db.execute('SELECT * FROM city_population_seed WHERE singleton=1').fetchone()
            existing = {r['device_id']: r['value'] for r in db.execute('SELECT device_id,value FROM city_residents')}
            if old and old['bootstrap_binding']:
                if old['bootstrap_phase'] == 'infrastructure':
                    raise PopulationError('POPULATION_NATIVE_ADOPTION_REQUIRED')
                if old['bootstrap_binding'] != canonical(binding) or existing != wanted:
                    raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
                return self._revision(db)
            if existing != wanted:
                if existing or (old and json.loads(old['fingerprint'])):
                    raise PopulationError('POPULATION_EXISTING_FLEET_REQUIRES_EXACT_ADOPTION')
                if db.execute('SELECT 1 FROM city_population_allocations LIMIT 1').fetchone():
                    raise PopulationError('POPULATION_HAS_ACTIVE_ALLOCATIONS')
                for raw in binding['residents']:
                    db.execute('INSERT INTO city_residents(device_id,citizen_id,subscription_key,value) VALUES(?,?,?,?)',
                        (raw['device_id'], raw['citizen_id'], canonical([raw['network_scope'], raw['supi']]), canonical(raw)))
                db.execute('UPDATE city_population_meta SET population_revision=population_revision+1 WHERE singleton=1')
            db.execute('INSERT INTO city_population_seed(singleton,fingerprint,bootstrap_binding) VALUES(1,?,?) '
                       'ON CONFLICT(singleton) DO UPDATE SET bootstrap_binding=excluded.bootstrap_binding',
                       (canonical(wanted), canonical(binding)))
            return self._revision(db)

    def bootstrap_record(self):
        with self._connection() as db:
            db.execute('BEGIN')
            row = db.execute('SELECT bootstrap_binding,bootstrap_commands,bootstrap_observation,bootstrap_schedule,bootstrap_phase FROM city_population_seed WHERE singleton=1').fetchone()
            decisions = self._bootstrap_decisions(json.loads(row[2]) if row and row[2] else None)
            return {**self._revision(db), 'binding': json.loads(row[0]) if row and row[0] else None,
                    'commands': json.loads(row[1]) if row else {},
                    'lastObservation': decisions['lastObservation'],
                    'currentBasis': decisions['currentBasis'],
                    'currentBasisIsWriteAuthority': False,
                    'currentBasisRequiresReobserve': decisions['currentBasis'] is not None,
                    'decisionVersion': decisions['version'],
                    'historicalDecisions': decisions['historicalDecisions'],
                    'schedule': json.loads(row[3]) if row else {},
                    'phase': row[4] if row and row[0] else 'unbound'}

    def registration_identity_record(self, target):
        """Compare the complete seed at both ends, decoding only this UE's parent."""
        with self._connection() as db:
            db.execute('BEGIN')
            revisions = self._revision(db)
            row = db.execute('SELECT bootstrap_binding,bootstrap_commands,bootstrap_observation,'
                             'bootstrap_schedule,bootstrap_phase FROM city_population_seed WHERE singleton=1').fetchone()
            command = (json.loads(row['bootstrap_commands']).get('ue:' + target) if row else None)
            # These private SQLite strings are immutable snapshots. Keeping
            # them raw avoids decoding the entire fleet's diagnostic history
            # twice per resident while still comparing every input byte.
            return {**revisions, 'parent': command, 'seed': tuple(row) if row else None}

    @staticmethod
    def _check_infrastructure_roster(db, binding):
        """Exact old identity authority; only known empty entitlement fields await proof."""
        wanted = {r['device_id']: r for r in binding['residents']}
        rows = list(db.execute('SELECT * FROM city_residents'))
        if {r['device_id'] for r in rows} != set(wanted):
            raise PopulationError('POPULATION_EXISTING_FLEET_REQUIRES_EXACT_ADOPTION')
        if (db.execute('SELECT 1 FROM city_population_allocations LIMIT 1').fetchone()
                or db.execute("SELECT 1 FROM city_population_owners WHERE status!='released' LIMIT 1").fetchone()):
            raise PopulationError('POPULATION_HAS_ACTIVE_ALLOCATIONS')
        for row in rows:
            old = json.loads(row['value'])
            if (row['citizen_id'] != old.get('citizen_id')
                    or row['subscription_key'] != canonical([old.get('network_scope'), old.get('supi')])):
                raise PopulationError('POPULATION_IDENTITY_OR_ENTITLEMENT_CONFLICT')
            expected = wanted[row['device_id']]
            candidate = dict(old)
            if candidate.get('service_ids', []) == []:
                candidate['service_ids'] = expected['service_ids']
            if candidate.get('subscription_ref') == '':
                candidate['subscription_ref'] = expected['subscription_ref']
            if candidate != expected:
                raise PopulationError('POPULATION_IDENTITY_OR_ENTITLEMENT_CONFLICT')

    def check_bootstrap_infrastructure(self, binding, *, require_bound=False, expected_revisions=None):
        """Read-only core-only roster authority; never usable by UE dispatch."""
        with self._connection() as db:
            db.execute('BEGIN')
            revisions = self._revision(db)
            if expected_revisions is not None and revisions != expected_revisions:
                raise PopulationError('POPULATION_REVISION_CONFLICT')
            seed = db.execute('SELECT * FROM city_population_seed WHERE singleton=1').fetchone()
            if require_bound and (not seed or not seed['bootstrap_binding']):
                raise PopulationError('POPULATION_COMPILED_ADOPTION_REQUIRED')
            if seed and seed['bootstrap_binding'] and seed['bootstrap_binding'] != canonical(binding):
                raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
            self._check_infrastructure_roster(db, binding)
            return revisions

    def bind_bootstrap_infrastructure(self, binding, *, expected_revision):
        """Persist a provisional execution binding without rewriting one resident."""
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            self._check_revision(db, expected_revision)
            self._check_infrastructure_roster(db, binding)
            seed = db.execute('SELECT * FROM city_population_seed WHERE singleton=1').fetchone()
            if not seed:
                raise PopulationError('POPULATION_EXISTING_FLEET_REQUIRES_EXACT_ADOPTION')
            if seed['bootstrap_binding']:
                if seed['bootstrap_binding'] != canonical(binding):
                    raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
                return self._revision(db)
            db.execute("UPDATE city_population_seed SET bootstrap_binding=?,bootstrap_phase='infrastructure' WHERE singleton=1",
                       (canonical(binding),))
            return self._revision(db)

    def bootstrap_continuation_history(self):
        """Private immutable approval history; not a configuration alias."""
        with self._connection() as db:
            row = db.execute('SELECT bootstrap_continuations FROM city_population_seed WHERE singleton=1').fetchone()
            return json.loads(row[0]) if row else []

    def continue_bootstrap_infrastructure(self, continuation, *, current_binding, scope,
            expected_revision, expected_binding_revision, claims_reader, final_guard, clock=time.time):
        """Explicit CAS only; normal bind remains strict and never invokes this.

        Composition must hold the enrolled host fence and provide a complete
        settled/native-verified claim cut. This method performs no native I/O,
        claim mutation, population adoption, operation replay or capacity grant.
        """
        from backend.onprem.domain.intents.bootstrap_continuation import (
            BootstrapContinuation, resident_profile_transition, validate_continuation_history)
        if type(continuation) is not BootstrapContinuation or not callable(claims_reader) or not callable(final_guard):
            raise PopulationError('POPULATION_CONTINUATION_AUTHORITY_REQUIRED')
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            self._check_revision(db, expected_revision)
            seed = db.execute('SELECT * FROM city_population_seed WHERE singleton=1').fetchone()
            if (not seed or not seed['bootstrap_binding']
                    or type(expected_binding_revision) is not int):
                raise PopulationError('POPULATION_CONTINUATION_REVISION_CONFLICT')
            previous = json.loads(seed['bootstrap_binding'])
            if (seed['bootstrap_phase'] != 'infrastructure'
                    and (seed['bootstrap_phase'] not in {'bound', 'full'}
                         or not resident_profile_transition(previous, current_binding))):
                raise PopulationError('POPULATION_CONTINUATION_REVISION_CONFLICT')
            commands = json.loads(seed['bootstrap_commands'])
            history = json.loads(seed['bootstrap_continuations'])
            document = continuation.document()
            validate_continuation_history(history)
            expected_actual = expected_binding_revision
            if seed['bootstrap_binding_revision'] != expected_actual:
                raise PopulationError('POPULATION_CONTINUATION_REVISION_CONFLICT')
            execution_digest = previous['digest']
            if history:
                for index, item in enumerate(history):
                    old = BootstrapContinuation.from_document(item['document'], expected_digest=item['approvalDigest']).document()
                    if (item['bindingRevision'] != index + 1
                            or index and old['previousDigest'] != history[index-1]['document']['currentDigest']
                            or old['executionDigest'] != history[0]['document']['executionDigest']):
                        raise PopulationError('POPULATION_CONTINUATION_HISTORY_CONFLICT')
                if history[-1]['document']['currentBinding'] != previous or len(history) != expected_actual:
                    raise PopulationError('POPULATION_CONTINUATION_HISTORY_CONFLICT')
                execution_digest = history[0]['document']['executionDigest']
            elif expected_binding_revision != 0:
                raise PopulationError('POPULATION_CONTINUATION_HISTORY_CONFLICT')
            self._check_infrastructure_roster(db, current_binding)
            revisions = dict(self._revision(db), bindingRevision=expected_binding_revision)
            values = {r['device_id']: r['value'] for r in db.execute('SELECT device_id,value FROM city_residents')}
            roster_digest = hashlib.sha256(canonical(values).encode()).hexdigest()
            def inspect():
                return continuation.inspect(previous_binding=previous, current_binding=current_binding,
                    execution_digest=execution_digest, commands=commands, claims=claims_reader(), scope=scope,
                    roster_digest=roster_digest, revisions=revisions, now=clock(),
                    history=history)
            final_guard()
            document = inspect()
            receipt = dict(approvalDigest=continuation.approval_digest, document=document,
                           bindingRevision=expected_binding_revision + 1)
            result = dict(bindingRevision=expected_binding_revision + 1, executionDigest=execution_digest,
                          approvalDigest=continuation.approval_digest, **self._revision(db))
            # Closing census uses independent read connections. In rollback
            # journal mode the large history update can spill pages and take
            # an exclusive lock. Complete the closing checks before that write,
            # under the same BEGIN IMMEDIATE transaction and host writer fence.
            inspect()
            final_guard()
            db.execute('UPDATE city_population_seed SET bootstrap_binding=?,bootstrap_continuations=?,bootstrap_binding_revision=? WHERE singleton=1',
                       (canonical(current_binding), canonical([*history, receipt]), expected_binding_revision + 1))
            return result

    def check_bootstrap(self, binding, *, require_bound=False, expected_revisions=None):
        """Read-only exact adoption gate, also used before publishing readiness."""
        with self._connection() as db:
            db.execute('BEGIN')
            revisions = self._revision(db)
            if expected_revisions is not None and revisions != expected_revisions:
                raise PopulationError('POPULATION_REVISION_CONFLICT')
            row = db.execute('SELECT bootstrap_binding,bootstrap_phase FROM city_population_seed WHERE singleton=1').fetchone()
            if row and row['bootstrap_phase'] == 'infrastructure':
                raise PopulationError('POPULATION_NATIVE_ADOPTION_REQUIRED')
            existing = {r['device_id']: r['value'] for r in db.execute('SELECT device_id,value FROM city_residents')}
            wanted = {r['device_id']: canonical(r) for r in binding['residents']}
            bound = bool(row and row[0])
            if require_bound and not bound:
                raise PopulationError('POPULATION_COMPILED_ADOPTION_REQUIRED')
            if ((bound and row[0] != canonical(binding)) or ((bound or existing) and existing != wanted)):
                raise PopulationError('POPULATION_EXISTING_FLEET_REQUIRES_EXACT_ADOPTION')
            return revisions

from contextvars import ContextVar
import math
from backend.onprem.domain.city.population import CityResident, GroupRequest, identifier
from backend.onprem.storage.core.connection import Journal
from backend.onprem.storage.city.resident_bootstrap_decisions import _ResidentBootstrapDecisionsMixin


class ResidentPopulationRepository(
    _ResidentBootstrapBindingMixin,
    _ResidentBootstrapDecisionsMixin,
    Journal,
):
    def capacity_census(self, *, deadline_at):
        from backend.onprem.storage.city.allocation_base import capacity_journal_census
        from backend.onprem.domain.intents.infrastructure import digest
        value = capacity_journal_census(self.path, source='resident-population',
            required_tables={'city_population_meta': ('singleton', 'population_revision', 'allocation_revision'),
                'city_residents': ('device_id', 'citizen_id', 'subscription_key', 'value'),
                'city_population_seed': ('singleton', 'fingerprint', 'bootstrap_binding', 'bootstrap_commands')},
            deadline_at=deadline_at)
        # The observation envelope is diagnostic history, not a resource claim.
        # Keep every other column/table (including binding/commands/schedule).
        for row in value['tables']['city_population_seed']:
            row.pop('bootstrap_observation', None)
        value['revision'] = digest({k:v for k,v in value.items() if k not in {'revision','observedAt'}})
        return value

    def __init__(self, path, *, initialize: bool = True):
        super().__init__(path, timeout=10, row=True, create=True, fenced=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._schema_initialized = False
        self._adoption_basis_connection = ContextVar('resident_adoption_basis_connection', default=None)
        if initialize:
            self.initialize_schema()

    def initialize_schema(self, *, final_guard=None, deadline=None):
        """Create durable inventory tables once, under the startup writer fence."""
        if self._schema_initialized:
            return
        with self._connection() as db:
            from backend.onprem.storage.core.host_admission import host_admission_gate
            gate = host_admission_gate(journal_path=self.path)
            original_identity = (self.path.stat().st_dev, self.path.stat().st_ino)
            if gate is not None and str(self.path.resolve()) != gate._policy()['journalPaths']['resident-population']:
                raise PopulationError('POPULATION_SCHEMA_HOST_ROLE_MISMATCH')
            db.execute('BEGIN IMMEDIATE')
            # Fixed local statements only: executescript would implicitly commit
            # this transaction and leave partial ALTERs durable on failure.
            statements = '''
                CREATE TABLE IF NOT EXISTS city_population_meta (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    population_revision INTEGER NOT NULL, allocation_revision INTEGER NOT NULL);
                INSERT OR IGNORE INTO city_population_meta VALUES(1,0,0);
                CREATE TABLE IF NOT EXISTS city_residents (
                    device_id TEXT PRIMARY KEY, citizen_id TEXT NOT NULL UNIQUE,
                    subscription_key TEXT NOT NULL UNIQUE, value TEXT NOT NULL,
                    unavailable_reason TEXT NOT NULL DEFAULT '');
                CREATE TABLE IF NOT EXISTS city_population_owners (
                    owner TEXT PRIMARY KEY, request TEXT NOT NULL,
                    status TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '');
                CREATE TABLE IF NOT EXISTS city_population_allocations (
                    device_id TEXT PRIMARY KEY, owner TEXT NOT NULL,
                    group_id TEXT NOT NULL, position TEXT NOT NULL,
                    position_confirmed INTEGER NOT NULL DEFAULT 0);
                CREATE INDEX IF NOT EXISTS city_allocation_owner ON city_population_allocations(owner);
                CREATE TABLE IF NOT EXISTS city_population_seed (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1), fingerprint TEXT NOT NULL);
            '''
            for statement in statements.split(';'):
                if statement.strip():
                    db.execute(statement)
            columns = {row['name'] for row in db.execute('PRAGMA table_info(city_population_allocations)')}
            if 'position_confirmed' not in columns:
                db.execute('ALTER TABLE city_population_allocations ADD COLUMN position_confirmed INTEGER NOT NULL DEFAULT 0')
            columns = {row['name'] for row in db.execute('PRAGMA table_info(city_population_seed)')}
            if 'bootstrap_binding' not in columns:
                db.execute('ALTER TABLE city_population_seed ADD COLUMN bootstrap_binding TEXT')
                db.execute("ALTER TABLE city_population_seed ADD COLUMN bootstrap_commands TEXT NOT NULL DEFAULT '{}'")
            if 'bootstrap_observation' not in columns:
                db.execute('ALTER TABLE city_population_seed ADD COLUMN bootstrap_observation TEXT')
            if 'bootstrap_schedule' not in columns:
                db.execute("ALTER TABLE city_population_seed ADD COLUMN bootstrap_schedule TEXT NOT NULL DEFAULT '{}'")
            if 'bootstrap_adoption' not in columns:
                db.execute('ALTER TABLE city_population_seed ADD COLUMN bootstrap_adoption TEXT')
            if 'bootstrap_phase' not in columns:
                db.execute("ALTER TABLE city_population_seed ADD COLUMN bootstrap_phase TEXT NOT NULL DEFAULT 'bound'")
            if 'bootstrap_continuations' not in columns:
                db.execute("ALTER TABLE city_population_seed ADD COLUMN bootstrap_continuations TEXT NOT NULL DEFAULT '[]'")
            if 'bootstrap_binding_revision' not in columns:
                db.execute("ALTER TABLE city_population_seed ADD COLUMN bootstrap_binding_revision INTEGER NOT NULL DEFAULT 0")
            # Re-enter the SAME already-held fence, including its identity and
            # policy checks, before _connection commits rather than only after.
            if final_guard is not None:
                final_guard(db)
            if gate is not None:
                with gate.enter():
                    policy = gate._policy()
            if (self.path.stat().st_dev, self.path.stat().st_ino) != original_identity:
                raise PopulationError('POPULATION_SCHEMA_DATABASE_REPLACED')
            if deadline is not None and (not math.isfinite(deadline) or time.monotonic() >= deadline):
                raise PopulationError('POPULATION_SCHEMA_OPERATION_DEADLINE')
        self._schema_initialized = True

    def _connection(self):
        return self.write(begin=None)

    @staticmethod
    def _revision(db):
        row = db.execute('SELECT * FROM city_population_meta WHERE singleton=1').fetchone()
        return {'populationRevision': row['population_revision'], 'allocationRevision': row['allocation_revision']}

    @classmethod
    def _check_revision(cls, db, population, allocation=None):
        revisions = cls._revision(db)
        for expected, name in ((population, 'populationRevision'), (allocation, 'allocationRevision')):
            if expected is not None and (type(expected) is not int or expected != revisions[name]):
                raise PopulationError('POPULATION_REVISION_CONFLICT')

    def initialize(self, residents, *, expected_revision=0):
        """Explicit provision/adoption of identities, never creates native resources.

        Exact roster replay is idempotent. Changing an initialized population must
        be an explicit administrative change, not a scenario side effect.
        """
        residents = tuple(residents)
        if not residents or any(type(r) is not CityResident for r in residents):
            raise PopulationError('POPULATION_TYPED_RESIDENTS_REQUIRED')
        for key in (lambda r: r.device_id, lambda r: r.citizen_id, lambda r: (r.network_scope, r.supi)):
            if len({key(r) for r in residents}) != len(residents):
                raise PopulationError('POPULATION_DUPLICATE_IDENTITY')
        wanted = {r.device_id: canonical(r.to_dict()) for r in residents}
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            existing = {r['device_id']: r['value'] for r in db.execute('SELECT device_id,value FROM city_residents')}
            seed = db.execute('SELECT fingerprint FROM city_population_seed WHERE singleton=1').fetchone()
            if existing == wanted or (existing and seed and json.loads(seed[0]) == wanted):
                return self._revision(db)
            self._check_revision(db, expected_revision)
            if existing:
                raise PopulationError('POPULATION_ALREADY_INITIALIZED')
            for resident in residents:
                db.execute('INSERT INTO city_residents(device_id,citizen_id,subscription_key,value) VALUES(?,?,?,?)',
                           (resident.device_id, resident.citizen_id, canonical([resident.network_scope, resident.supi]), wanted[resident.device_id]))
            db.execute('INSERT INTO city_population_seed(singleton,fingerprint) VALUES(1,?) '
                       'ON CONFLICT(singleton) DO UPDATE SET fingerprint=excluded.fingerprint', (canonical(wanted),))
            db.execute('UPDATE city_population_meta SET population_revision=population_revision+1 WHERE singleton=1')
            return self._revision(db)

    @staticmethod
    def _requests(requests):
        requests = tuple(requests)
        if not requests or any(type(r) is not GroupRequest for r in requests):
            raise PopulationError('POPULATION_TYPED_REQUESTS_REQUIRED')
        if len({r.group_id for r in requests}) != len(requests):
            raise PopulationError('POPULATION_DUPLICATE_GROUP')
        explicit = [i for r in requests for i in r.device_ids]
        if len(set(explicit)) != len(explicit):
            raise PopulationError('POPULATION_DUPLICATE_SELECTION')
        return requests

    @staticmethod
    def _select(db, requests):
        rows = {r['device_id']: r for r in db.execute('SELECT * FROM city_residents ORDER BY device_id')}
        if not rows:
            raise PopulationError('POPULATION_NOT_INITIALIZED')
        occupied = {r[0] for r in db.execute('SELECT device_id FROM city_population_allocations')}
        available = {key for key, row in rows.items()
                     if json.loads(row['value'])['enabled'] and not row['unavailable_reason'] and key not in occupied}
        # Honor all explicit selections before auto allocation so earlier groups
        # cannot accidentally consume a device explicitly selected by a later one.
        explicit = {key for r in requests for key in r.device_ids}
        if not explicit <= set(rows):
            raise PopulationError('POPULATION_DEVICE_NOT_FOUND')
        if not explicit <= available:
            raise PopulationError('POPULATION_DEVICE_UNAVAILABLE')
        free = sorted(available - explicit)
        result = []
        for request in requests:
            selected = request.device_ids or tuple(free[:request.count])
            if len(selected) != request.count:
                raise PopulationError('POPULATION_CAPACITY_EXCEEDED')
            if not request.device_ids:
                del free[:request.count]
            for device_id in selected:
                resident = json.loads(rows[device_id]['value'])
                result.append({'groupId': request.group_id, 'deviceId': device_id,
                    'citizenId': resident['citizen_id'], 'supi': resident['supi'],
                    'credentialGroup': resident['credential_group'], 'networkScope': resident['network_scope'],
                    'sourceLocation': request.position, 'state': 'reserved'})
        return result

    def preview(self, requests, *, expected_population_revision=None, expected_allocation_revision=None):
        requests = self._requests(requests)
        with self._connection() as db:
            db.execute('BEGIN')
            self._check_revision(db, expected_population_revision, expected_allocation_revision)
            return {**self._revision(db), 'allocations': self._select(db, requests)}

    def reserve(self, owner, requests, *, expected_population_revision=None, expected_allocation_revision=None):
        identifier(owner)
        requests = self._requests(requests)
        fingerprint = canonical([r.to_dict() for r in requests])
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            old = db.execute('SELECT * FROM city_population_owners WHERE owner=?', (owner,)).fetchone()
            if old:
                if old['request'] != fingerprint:
                    raise PopulationError('POPULATION_OWNER_CONFLICT')
                if old['status'] == 'released':
                    raise PopulationError('POPULATION_OWNER_RELEASED')
                return self._reservation(db, owner)
            self._check_revision(db, expected_population_revision, expected_allocation_revision)
            allocations = self._select(db, requests)
            db.execute('INSERT INTO city_population_owners(owner,request,status) VALUES(?,?,?)', (owner, fingerprint, 'reserved'))
            for item in allocations:
                db.execute('INSERT INTO city_population_allocations(device_id,owner,group_id,position) VALUES(?,?,?,?)',
                           (item['deviceId'], owner, item['groupId'], canonical(item['sourceLocation'])))
            db.execute('UPDATE city_population_meta SET allocation_revision=allocation_revision+1 WHERE singleton=1')
            return self._reservation(db, owner)

    @classmethod
    def _reservation(cls, db, owner):
        old = db.execute('SELECT * FROM city_population_owners WHERE owner=?', (owner,)).fetchone()
        if not old:
            return None
        result = []
        for row in db.execute('SELECT a.*,r.value FROM city_population_allocations a JOIN city_residents r ON a.device_id=r.device_id WHERE a.owner=? ORDER BY a.group_id,a.device_id', (owner,)):
            resident = json.loads(row['value'])
            result.append({'groupId': row['group_id'], 'deviceId': row['device_id'],
                'citizenId': resident['citizen_id'], 'supi': resident['supi'],
                'credentialGroup': resident['credential_group'], 'networkScope': resident['network_scope'],
                'sourceLocation': json.loads(row['position']), 'state': old['status']})
        return {**cls._revision(db), 'owner': owner, 'status': old['status'], 'allocations': result}

    def reservation(self, owner):
        with self._connection() as db:
            db.execute('BEGIN')
            return self._reservation(db, owner)

    def release(self, owner, *, verified_device_ids):
        """Caller supplies exact identities after native ownership/cleanup readback.

        A bool is deliberately insufficient: uncertain cleanup must quarantine.
        This method does not assert that the UE is registered or has a session.
        """
        identifier(owner)
        if isinstance(verified_device_ids, (str, bytes)):
            raise PopulationError('POPULATION_RELEASE_EVIDENCE_REQUIRED')
        verified = tuple(verified_device_ids)
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            current = self._reservation(db, owner)
            if current is None:
                raise PopulationError('POPULATION_OWNER_NOT_FOUND')
            if current['status'] == 'released':
                return current
            expected = {r['deviceId'] for r in current['allocations']}
            if len(verified) != len(set(verified)) or set(verified) != expected:
                raise PopulationError('POPULATION_RELEASE_EVIDENCE_REQUIRED')
            db.execute('DELETE FROM city_population_allocations WHERE owner=?', (owner,))
            db.execute("UPDATE city_population_owners SET status='released',reason='' WHERE owner=?", (owner,))
            db.execute('UPDATE city_population_meta SET allocation_revision=allocation_revision+1 WHERE singleton=1')
            return self._reservation(db, owner)

    def delete(self, *, expected_revision):
        """Explicit inventory removal; caller separately owns native destruction."""
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            self._check_revision(db, expected_revision)
            if db.execute('SELECT 1 FROM city_population_allocations LIMIT 1').fetchone():
                raise PopulationError('POPULATION_HAS_ACTIVE_ALLOCATIONS')
            db.execute('DELETE FROM city_residents')
            db.execute('DELETE FROM city_population_owners')
            db.execute('DELETE FROM city_population_seed')
            db.execute('UPDATE city_population_meta SET population_revision=population_revision+1,allocation_revision=allocation_revision+1 WHERE singleton=1')
            return self._revision(db)

    def reconcile(self, owner, *, verified_device_ids):
        """Clear recovery uncertainty only for the exact still-owned cohort."""
        if isinstance(verified_device_ids, (str, bytes)):
            raise PopulationError('POPULATION_RECOVERY_EVIDENCE_REQUIRED')
        verified = tuple(verified_device_ids)
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            current = self._reservation(db, owner)
            if current is None or current['status'] == 'released':
                raise PopulationError('POPULATION_OWNER_NOT_ACTIVE')
            if len(verified) != len(set(verified)) or set(verified) != {a['deviceId'] for a in current['allocations']}:
                raise PopulationError('POPULATION_RECOVERY_EVIDENCE_REQUIRED')
            if current['status'] == 'quarantined':
                db.execute("UPDATE city_population_owners SET status='reserved',reason='' WHERE owner=?", (owner,))
                db.execute('UPDATE city_population_meta SET allocation_revision=allocation_revision+1 WHERE singleton=1')
            return self._reservation(db, owner)

    def snapshot(self):
        """Public allocation status; neither subscriptions nor native proof."""
        with self._connection() as db:
            db.execute('BEGIN')
            rows = db.execute('''SELECT r.*,a.owner,a.position AS assigned_position,
                a.position_confirmed,o.status FROM city_residents r
                LEFT JOIN city_population_allocations a ON a.device_id=r.device_id
                LEFT JOIN city_population_owners o ON o.owner=a.owner ORDER BY r.device_id''').fetchall()
            residents = []
            for row in rows:
                value = json.loads(row['value'])
                state = ('unavailable' if not value['enabled'] or row['unavailable_reason'] or row['status'] == 'quarantined'
                         else 'allocated' if row['owner'] else 'available')
                assigned = json.loads(row['assigned_position']) if row['owner'] else None
                confirmed = bool(row['owner'] and row['position_confirmed'])
                location = assigned if confirmed else None
                residents.append({'citizenId': value['citizen_id'], 'deviceId': value['device_id'],
                    'sourceLocation': location, 'position': location.get('position', location) if location else None,
                    'allocation': {'owner': row['owner'], 'status': row['status'],
                                   'sourceLocation': assigned, 'positionConfirmed': confirmed} if row['owner'] else None,
                    'enabled': value['enabled'], 'status': state, 'scenarioId': row['owner']})
            return {'schemaVersion': 'cityverse.city-population/v1', **self._revision(db),
                'initialized': bool(rows) or bool(db.execute('SELECT 1 FROM city_population_seed WHERE singleton=1').fetchone()),
                'total': len(residents), **{key: sum(r['status'] == key for r in residents)
                                          for key in ('available', 'allocated', 'unavailable')}, 'residents': residents}
