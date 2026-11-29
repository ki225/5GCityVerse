"""Persist city allocation state and transact site capacity grants."""
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS city_allocations (
        id TEXT PRIMARY KEY, principal_id TEXT NOT NULL, infrastructure_intent_id TEXT NOT NULL UNIQUE,
        revision INTEGER NOT NULL CHECK(revision BETWEEN 1 AND 9007199254740991),
        status TEXT NOT NULL CHECK(status IN ('active','releasing','released')),
        active_demand_id TEXT, payload_json TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS city_allocation_requests (
        principal_id TEXT NOT NULL, action TEXT NOT NULL, idempotency_key TEXT NOT NULL,
        request_digest TEXT NOT NULL, allocation_id TEXT NOT NULL REFERENCES city_allocations(id),
        result_id TEXT NOT NULL,
        PRIMARY KEY(principal_id,action,idempotency_key))""",
    """CREATE TABLE IF NOT EXISTS city_demands (
        id TEXT PRIMARY KEY, allocation_id TEXT NOT NULL REFERENCES city_allocations(id),
        round_id TEXT NOT NULL UNIQUE, revision INTEGER NOT NULL CHECK(revision BETWEEN 1 AND 9007199254740991),
        status TEXT NOT NULL CHECK(status IN ('accepted','planning_infrastructure','preparing_infrastructure','admitting_sessions','measuring','operating','blocked','recovery_required','draining_demand','released')),
        resume_status TEXT, payload_json TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL)""",
    """CREATE UNIQUE INDEX IF NOT EXISTS city_one_active_demand ON city_demands(allocation_id)
        WHERE status NOT IN ('accepted','released')""",
    """CREATE TABLE IF NOT EXISTS city_session_bindings (
        id TEXT PRIMARY KEY, allocation_id TEXT NOT NULL REFERENCES city_allocations(id),
        device_id TEXT NOT NULL, logical_session_id TEXT NOT NULL, native_session_key TEXT,
        revision INTEGER NOT NULL CHECK(revision BETWEEN 1 AND 9007199254740991),
        status TEXT NOT NULL CHECK(status IN ('pending','admitting','serving','retiring','retired','recovery_required')),
        replacement_of TEXT REFERENCES city_session_bindings(id),
        payload_json TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL)""",
    """CREATE UNIQUE INDEX IF NOT EXISTS city_live_native_session ON city_session_bindings(native_session_key)
        WHERE native_session_key IS NOT NULL AND status != 'retired'""",
    """CREATE UNIQUE INDEX IF NOT EXISTS city_serving_logical_session ON city_session_bindings(allocation_id,logical_session_id)
        WHERE status = 'serving'""",
    """CREATE TABLE IF NOT EXISTS city_allocation_operations (
        operation_id TEXT PRIMARY KEY REFERENCES operations(id),
        allocation_id TEXT NOT NULL REFERENCES city_allocations(id), demand_id TEXT REFERENCES city_demands(id),
        purpose TEXT NOT NULL CHECK(purpose IN ('activation','service_optimization','demand_release','allocation_release')),
        scope_json TEXT NOT NULL, request_digest TEXT NOT NULL, actor_id TEXT NOT NULL,
        action TEXT NOT NULL, idempotency_key TEXT NOT NULL, created_at REAL NOT NULL,
        UNIQUE(actor_id,allocation_id,action,idempotency_key))""",
    """CREATE TABLE IF NOT EXISTS city_allocation_outbox (
        command_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL REFERENCES city_allocation_operations(operation_id),
        child_key TEXT NOT NULL, target TEXT NOT NULL, payload_json TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('prepared','dispatched','confirmed','unknown')),
        receipt_ref TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL,
        UNIQUE(operation_id,child_key))""",
    """CREATE TABLE IF NOT EXISTS city_site_grants (
        allocation_id TEXT NOT NULL REFERENCES city_allocations(id), site_id TEXT NOT NULL,
        backing_id TEXT NOT NULL, backing_uid TEXT NOT NULL, catalog_digest TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(revision BETWEEN 1 AND 9007199254740991),
        cpu_millicores INTEGER NOT NULL CHECK(cpu_millicores >= 0),
        memory_mib INTEGER NOT NULL CHECK(memory_mib >= 0),
        created_at REAL NOT NULL, updated_at REAL NOT NULL,
        PRIMARY KEY(allocation_id,site_id,backing_id))""",
    """CREATE INDEX IF NOT EXISTS city_site_grants_backing ON city_site_grants(backing_id)""",
    """CREATE TABLE IF NOT EXISTS city_site_grant_operations (
        operation_id TEXT PRIMARY KEY, allocation_id TEXT NOT NULL REFERENCES city_allocations(id),
        action TEXT NOT NULL CHECK(action IN ('reserve','transfer')),
        request_digest TEXT NOT NULL, result_json TEXT NOT NULL, created_at REAL NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS city_baseline_dependencies (
        allocation_id TEXT NOT NULL REFERENCES city_allocations(id), resource_id TEXT NOT NULL,
        revision INTEGER NOT NULL, payload_json TEXT NOT NULL,
        PRIMARY KEY(allocation_id,resource_id))""",
    """CREATE TABLE IF NOT EXISTS city_dependency_leases (
        id TEXT PRIMARY KEY, allocation_id TEXT NOT NULL REFERENCES city_allocations(id),
        demand_id TEXT NOT NULL REFERENCES city_demands(id), resource_id TEXT NOT NULL,
        revision INTEGER NOT NULL, status TEXT NOT NULL CHECK(status IN ('active','releasing','released','quarantined')),
        payload_json TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
        UNIQUE(demand_id,resource_id),
        FOREIGN KEY(allocation_id,resource_id) REFERENCES city_baseline_dependencies(allocation_id,resource_id))""",
    """CREATE TABLE IF NOT EXISTS city_demand_preparations (
        demand_id TEXT PRIMARY KEY REFERENCES city_demands(id), receipt_digest TEXT NOT NULL,
        receipt_json TEXT NOT NULL, prepared_json TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS city_demand_observations (
        demand_id TEXT PRIMARY KEY REFERENCES city_demands(id), sequence INTEGER NOT NULL,
        generation INTEGER NOT NULL, evidence_ref TEXT NOT NULL, receipt_digest TEXT NOT NULL,
        receipt_json TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS city_demand_release_authority (
        operation_id TEXT PRIMARY KEY REFERENCES operations(id),
        native_command_id TEXT NOT NULL UNIQUE, demand_id TEXT NOT NULL UNIQUE REFERENCES city_demands(id),
        value TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS city_deployment_claims (
        id TEXT PRIMARY KEY, owner_kind TEXT NOT NULL CHECK(owner_kind IN ('bootstrap','allocation')),
        owner_ref TEXT NOT NULL, operation_id TEXT NOT NULL, target_key TEXT NOT NULL,
        backing_id TEXT NOT NULL, backing_uid TEXT NOT NULL, site_id TEXT,
        cpu_millicores INTEGER NOT NULL CHECK(cpu_millicores>=0),
        memory_bytes INTEGER NOT NULL CHECK(memory_bytes>=0),
        revision INTEGER NOT NULL, status TEXT NOT NULL CHECK(status IN
        ('held','dispatch_unknown','committed','released')),
        payload_json TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL)""",
    """CREATE UNIQUE INDEX IF NOT EXISTS city_deployment_live_target ON city_deployment_claims(target_key)
        WHERE status!='released'""",
    """CREATE UNIQUE INDEX IF NOT EXISTS city_deployment_operation_target ON city_deployment_claims(owner_kind,owner_ref,operation_id,target_key)""",
    """CREATE TABLE IF NOT EXISTS city_resize_claims (
        id TEXT PRIMARY KEY, operation_id TEXT NOT NULL, principal_id TEXT NOT NULL,
        allocation_id TEXT NOT NULL REFERENCES city_allocations(id), round_id TEXT NOT NULL,
        pod_uid TEXT NOT NULL, site_id TEXT NOT NULL, backing_id TEXT NOT NULL,
        backing_uid TEXT NOT NULL, revision INTEGER NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('held','dispatch_unknown','committed')),
        payload_json TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL)""",
    """CREATE UNIQUE INDEX IF NOT EXISTS city_resize_outstanding ON city_resize_claims(pod_uid)
        WHERE status IN ('held','dispatch_unknown')""",
    """CREATE TABLE IF NOT EXISTS city_config_revisions (
        id TEXT PRIMARY KEY, claim_id TEXT NOT NULL REFERENCES city_deployment_claims(id),
        revision INTEGER NOT NULL, status TEXT NOT NULL CHECK(status IN ('held','dispatch_unknown','committed')),
        payload_json TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL)""",
    """CREATE UNIQUE INDEX IF NOT EXISTS city_config_revision_pending ON city_config_revisions(claim_id)
        WHERE status != 'committed'""",
    """CREATE TABLE IF NOT EXISTS city_registration_batches (
        id TEXT PRIMARY KEY, commission_digest TEXT NOT NULL, idempotency_key TEXT NOT NULL,
        selected_json TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('admitting','admitted','rejected')),
        reason TEXT, created_at REAL NOT NULL, UNIQUE(commission_digest,idempotency_key))""",
    """CREATE TABLE IF NOT EXISTS city_registration_batch_targets (
        batch_id TEXT NOT NULL REFERENCES city_registration_batches(id), ue_id TEXT NOT NULL,
        claim_id TEXT NOT NULL, status TEXT NOT NULL
            CHECK(status IN ('held','dispatch_unknown','pending','registered','failed','not_sent')),
        evidence_ref TEXT, pod_uid TEXT, sent_at REAL, entered_at REAL, retired_claim_json TEXT, native_registration_ref TEXT, native_registration_details_json TEXT,
        PRIMARY KEY(batch_id,ue_id), UNIQUE(batch_id,claim_id))""",
    """CREATE UNIQUE INDEX IF NOT EXISTS city_registration_live_claim
        ON city_registration_batch_targets(claim_id) WHERE status IN ('held','dispatch_unknown','pending')""",
)

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import time

from backend.onprem.domain.intents.allocations import (
    AllocationConflict, require_digest, require_id, require_revision,
)
from backend.onprem.domain.intents.pod_spec import receiver_tmpdir_manifest
from backend.onprem.storage.core.codec import row_dict, dumps
from backend.onprem.storage.core.connection import Journal, journal_census, open_db


def capacity_journal_census(path, *, source, required_tables, deadline_at, metadata=None):
    """Whole-journal capacity census with this layer's conflict type and digest."""
    from backend.onprem.domain.intents.infrastructure import digest
    return journal_census(path, source=source, required_tables=required_tables, deadline_at=deadline_at,
                          metadata=metadata, conflict=AllocationConflict, revision=digest)


_UNSET = object()
_PFCP_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")


def _ref(value: dict) -> dict:
    if not isinstance(value, dict) or set(value) != {"id", "revision", "digest"}:
        raise ValueError("invalid ref")
    require_id(value["id"])
    require_revision(value["revision"])
    require_digest(value["digest"])
    return dict(value)


def _city_site_ceilings(reader) -> tuple[str, dict[str, tuple[int, int]]]:
    """Read server-owned city values; a request cannot supply or raise ceilings."""
    if not callable(reader):
        raise AllocationConflict("city site capacity not_configured")
    try:
        city = reader()
        sites = city["sites"]
        if not isinstance(sites, dict) or not sites:
            raise ValueError("invalid sites")
        ceilings = {}
        for site_id, site in sites.items():
            require_id(site_id)
            budget = site["admissionBudget"]
            from backend.onprem.core.config_files import memory_bytes
            cpu, memory = budget["cpuMillicores"], memory_bytes(budget)
            if type(cpu) is not int or cpu < 0:
                raise ValueError("invalid site ceiling")
            ceilings[site_id] = (cpu, memory)
        digest = "sha256:" + sha256(dumps(city, compact=False).encode()).hexdigest()
        return digest, ceilings
    except Exception as exc:
        raise AllocationConflict("city site capacity not_configured") from exc


def _grant_digest(action: str, values: dict) -> str:
    return "sha256:" + sha256(dumps({"action": action, **values}).encode()).hexdigest()


class AllocationBase(Journal):
    def __init__(self, path: str | Path, *, clock=time.time, site_catalog_reader=None):
        super().__init__(path, timeout=5, row=True, foreign_keys=True, create=True, fenced=True, mkdir=True)
        self.clock = clock
        self.site_catalog_reader = site_catalog_reader

    def connect(self):
        return self.write(begin=None)

    def initialize(self) -> None:
        with self.write() as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='operations'").fetchone() is None:
                raise RuntimeError("IntentRepository.initialize must run first")
            for statement in SCHEMA:
                db.execute(statement)
            if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
                raise RuntimeError("city foreign key integrity failed")

    def config_revision(self, revision_id):
        with self.connect() as db:
            return row_dict(db.execute('SELECT * FROM city_config_revisions WHERE id=?', (revision_id,)).fetchone())

    def effective_deployment_manifest(self, claim_id):
        with self.connect() as db:
            row = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
            if row is None:
                raise AllocationConflict('deployment claim missing')
            return self._effective_deployment_manifest(db, row)

    @staticmethod
    def _effective_deployment_manifest(db, claim):
        rows = [row_dict(r) for r in db.execute('SELECT * FROM city_config_revisions WHERE claim_id=? ORDER BY rowid',
                                            (claim['id'],))]
        if any(row['status'] != 'committed' for row in rows):
            raise AllocationConflict('config revision unresolved')
        body = claim['payload']
        manifest = rows[-1]['payload']['request']['desired_manifest'] if rows else body['request']['manifest']
        if body.get('receiver_tmpdir_replacement', {}).get('new_uid'):
            manifest = AllocationBase.receiver_tmpdir_manifest(manifest)
        replacements = [*body.get('resident_replacement_history', ()), body.get('resident_replacement')]
        for replacement in replacements:
            if (replacement and 'managed_handoff' in replacement
                    and replacement['phase'] in {'create-ready', 'create-unknown', 'committed'}):
                from backend.onprem.domain.city.population import resident_manifest
                manifest = resident_manifest(manifest, replacement['managed_handoff'])
            if (replacement and 'ue_image' in replacement
                    and replacement['phase'] in {'create-ready', 'create-unknown', 'committed'}):
                from copy import deepcopy

                manifest = deepcopy(manifest)
                container, = (c for c in manifest['spec']['containers'] if c['name'] == 'ue')
                container['image'] = replacement['ue_image']
        return manifest

    receiver_tmpdir_manifest = staticmethod(receiver_tmpdir_manifest)

    def deployment_revision_predecessors(self, claim_id, *, pending_revision_id=None):
        """Exact retired templates; pending closure belongs only to its readback."""
        from backend.onprem.domain.intents.config_revision import config_revision_lineage
        from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
        with self.connect() as db:
            claim = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
            rows = [row_dict(r) for r in db.execute('SELECT * FROM city_config_revisions WHERE claim_id=? ORDER BY rowid', (claim_id,))]
        if claim is None:
            raise AllocationConflict('revision original claim missing')
        committed = rows
        pending = None
        if pending_revision_id is not None:
            if not rows or rows[-1]['id'] != pending_revision_id or rows[-1]['status'] not in {'dispatch_unknown','committed'}:
                raise AllocationConflict('revision pending readback identity differs')
            if rows[-1]['status'] == 'dispatch_unknown':
                committed, pending = rows[:-1], rows[-1]
        effective = config_revision_lineage([claim], committed)[claim_id]
        if pending is not None:
            request = pending['payload']['request']
            if (request['before_manifest'] != effective or request['expected_uid'] != claim['payload']['pod_uid']
                    or request['claim_digest'] != 'sha256:'+sha256(dumps(claim).encode()).hexdigest()
                    or not gnb_readiness_revision(effective, request['desired_manifest'])):
                raise AllocationConflict('revision pending predecessor differs')
        from backend.onprem.domain.intents.config_revision import adopted_config_revision
        predecessors = []
        for row in rows:
            req = row['payload']['request']
            if (gnb_readiness_revision(req['before_manifest'], req['desired_manifest']) or
                    row['status'] == 'committed' and adopted_config_revision(req['before_manifest'], req['desired_manifest'])):
                predecessors.append(req['before_manifest'])
        return tuple(predecessors)

    def reserve_config_revision(self, *, revision_id, claim_id, request):
        require_id(revision_id)
        require_id(request['plan_id'])
        with self.write() as db:
            old = row_dict(db.execute('SELECT * FROM city_config_revisions WHERE id=?', (revision_id,)).fetchone())
            if old:
                if old['claim_id'] != claim_id or old['payload']['request'] != request:
                    raise AllocationConflict('config revision replay differs')
                return old
            claim = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
            if (claim is None or claim['status'] != 'committed' or
                    'sha256:' + sha256(dumps(claim).encode()).hexdigest() != request['claim_digest'] or
                    claim['payload']['pod_uid'] != request['expected_uid']):
                raise AllocationConflict('config original CREATE identity differs')
            previous = [row_dict(r) for r in db.execute('SELECT * FROM city_config_revisions WHERE claim_id=? ORDER BY rowid', (claim_id,))]
            expected = previous[-1]['payload']['request']['desired_manifest'] if previous else claim['payload']['request']['manifest']
            if any(r['status'] != 'committed' for r in previous) or expected != request['before_manifest']:
                raise AllocationConflict('config revision predecessor differs')
            before, desired = request['before_manifest'], request['desired_manifest']
            meta = before.get('metadata', {})
            from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
            config_only = (before.get('kind') == 'ConfigMap' and before.get('apiVersion') == 'v1' and
                    meta.get('namespace') == 'free5gc-onprem' and meta.get('name') in
                    {'cityverse-city-inventory', 'cityverse-transport-delay', 'cityverse-virtual-sites',
                     'cityverse-bootstrap-contract'} and
                    {k:v for k,v in before.items() if k not in {'data','binaryData'}} ==
                    {k:v for k,v in desired.items() if k not in {'data','binaryData'}})
            from backend.onprem.domain.intents.config_revision import adopted_config_revision
            if (not (config_only or gnb_readiness_revision(before, desired) or adopted_config_revision(before, desired)) or
                    before == desired or not request['expected_resource_version']):
                raise AllocationConflict('config revision outside explicit scope')
            stamp = self.clock()
            db.execute('INSERT INTO city_config_revisions VALUES (?,?,1,?,?,?,?)',
                (revision_id, claim_id, 'held', dumps(dict(request=request)), stamp, stamp))
            return row_dict(db.execute('SELECT * FROM city_config_revisions WHERE id=?', (revision_id,)).fetchone())

    def claim_config_revision_dispatch(self, revision_id, expected_revision):
        with self.write() as db:
            result = db.execute("UPDATE city_config_revisions SET status='dispatch_unknown',revision=revision+1,updated_at=? WHERE id=? AND revision=? AND status='held'",
                                (self.clock(), revision_id, expected_revision))
            if result.rowcount != 1:
                raise AllocationConflict('config revision already dispatched')

    def commit_config_revision(self, revision_id, receipt, *, deadline_at, commit_guard):
        def check_boundary():
            if not callable(commit_guard):
                raise AllocationConflict('config revision commit guard required')
            commit_guard()
            if deadline_at.tzinfo is None or self.clock() >= deadline_at.timestamp():
                raise AllocationConflict('config revision deadline expired in transaction')
        with self.write() as db:
            check_boundary()
            row = row_dict(db.execute('SELECT * FROM city_config_revisions WHERE id=?', (revision_id,)).fetchone())
            if row is None or row['status'] not in {'dispatch_unknown','committed'}:
                raise AllocationConflict('config revision not dispatched')
            if (receipt['uid'] != row['payload']['request']['expected_uid'] or
                    not receipt['resource_version'] or not receipt['evidence_ref'] or
                    not age_fresh(self.clock()-iso_datetime(receipt['observed_at'], normalize_z=False).timestamp(), NO_SKEW_WINDOW)):
                raise AllocationConflict('config revision receipt invalid')
            if row['status'] == 'committed':
                return row
            db.execute("UPDATE city_config_revisions SET status='committed',revision=revision+1,payload_json=?,updated_at=? WHERE id=?",
                (dumps(dict(row['payload'], receipt=receipt)), self.clock(), revision_id))
            result = row_dict(db.execute('SELECT * FROM city_config_revisions WHERE id=?', (revision_id,)).fetchone())
            # A late guard/deadline failure rolls back the pending UPDATE.
            check_boundary()
            return result

    def outbox_pending(self) -> list[dict]:
        with self.connect() as db:
            return [row_dict(r) for r in db.execute("SELECT * FROM city_allocation_outbox WHERE status!='confirmed' ORDER BY created_at,command_id")]

    def read_context(self, allocation_id: str) -> dict:
        require_id(allocation_id)
        with self.connect() as db:
            allocation = row_dict(db.execute("SELECT * FROM city_allocations WHERE id=?", (allocation_id,)).fetchone())
            if allocation is None:
                raise AllocationConflict("allocation not found")
            return {
                "allocation": allocation,
                "demands": [row_dict(r) for r in db.execute("SELECT * FROM city_demands WHERE allocation_id=? ORDER BY created_at,id", (allocation_id,))],
                "resources": [dict(id=r['resource_id'], allocation_id=allocation_id, revision=r['revision'],
                                   kind=json.loads(r['payload_json'])['kind'], status='ready',
                                   payload=dict(json.loads(r['payload_json']), phase='ready'))
                              for r in db.execute('SELECT * FROM city_baseline_dependencies WHERE allocation_id=? ORDER BY resource_id', (allocation_id,))],
                "leases": [row_dict(r) for r in db.execute('SELECT * FROM city_dependency_leases WHERE allocation_id=? ORDER BY id', (allocation_id,))],
                "session_bindings": [row_dict(r) for r in db.execute("SELECT * FROM city_session_bindings WHERE allocation_id=? ORDER BY id", (allocation_id,))],
                "operations": [row_dict(r) for r in db.execute("SELECT * FROM city_allocation_operations WHERE allocation_id=? ORDER BY created_at,operation_id", (allocation_id,))],
                "outbox": [row_dict(r) for r in db.execute("SELECT o.* FROM city_allocation_outbox o JOIN city_allocation_operations a "
                                                      "ON a.operation_id=o.operation_id WHERE a.allocation_id=? "
                                                      "ORDER BY o.created_at,o.command_id", (allocation_id,))],
            }

    def capacity_census(self, *, deadline_at: datetime) -> dict:
        """Whole existing ledger, read-only SQLite snapshot; never initializes it.

        Include every allocation/backing so a foreign alias cannot hide pending
        capacity. Projection reconciles these rows with exact native Pod UIDs.
        """
        from backend.onprem.domain.intents.infrastructure import digest
        now = datetime.now(timezone.utc)
        if deadline_at.tzinfo is None or not now < deadline_at or not self.path.is_file():
            raise AllocationConflict("capacity census unavailable")
        before = self.path.stat()
        with open_db(self.path, mode='ro', row=True, snapshot=True, fenced=False,
                     timeout=(deadline_at - now).total_seconds()) as db:
            db.set_progress_handler(lambda: int(datetime.now(timezone.utc) >= deadline_at), 100)
            grants = [dict(row) for row in db.execute("SELECT * FROM city_site_grants ORDER BY allocation_id,site_id,backing_id")]
            dependencies = [dict(row) for row in db.execute(
                "SELECT allocation_id,resource_id,revision,payload_json FROM city_baseline_dependencies ORDER BY allocation_id,resource_id")]
            deployment_claims = [row_dict(row) for row in db.execute(
                "SELECT * FROM city_deployment_claims WHERE status!='released' ORDER BY id")]
            resize_claims = [row_dict(row) for row in db.execute('SELECT * FROM city_resize_claims ORDER BY created_at,id')]
            for claim in deployment_claims:
                request_digest = claim['payload']['request']['request_digest']
                manifest = claim['payload']['request']['manifest']
                labels = manifest.get('metadata', {}).get('labels', {})
                application_identity = ({key: labels.get('cityverse.io/application-' + key)
                    for key in ('target', 'owner', 'operation')}
                    if labels.get('cityverse.io/application-target') else None)
                bootstrap_basis = claim['payload'].get('bootstrap_basis')
                claim['payload'] = {key: claim['payload'].get(key) for key in
                    ('native_pods', 'pod_uid', 'expires_at', 'observed_at', 'evidence_ref')}
                if bootstrap_basis is not None:
                    claim['payload']['bootstrap_basis'] = bootstrap_basis
                claim['payload']['request_digest'] = request_digest
                if application_identity is not None:
                    claim['payload']['application_identity'] = application_identity
            # Only identity/accounting fields, not opaque operation/config bodies.
            for row in dependencies:
                payload = json.loads(row.pop("payload_json"))
                row["payload"] = {k: payload.get(k) for k in
                    ("native_uid", "native_epoch", "kind", "site_id", "node_id", "configuration_digest")}
            result = dict(schemaVersion="cityverse.capacity-journal-census/v1", source="city-allocations",
                observedAt=now.isoformat(), reservations=[], resources=[],
                grants=grants, dependencies=dependencies, deployment_claims=deployment_claims,
                resize_claims=resize_claims, complete=True)
            after = self.path.stat()
            if (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino) or datetime.now(timezone.utc) >= deadline_at:
                raise AllocationConflict("capacity census identity or deadline changed")
            result["revision"] = digest({k: v for k, v in result.items() if k != "observedAt"})
            return result

    def confirm_outbox(self, command_id: str, *, receipt_ref: str) -> dict:
        require_id(command_id)
        require_id(receipt_ref)
        with self.write() as db:
            row = db.execute("SELECT * FROM city_allocation_outbox WHERE command_id=?", (command_id,)).fetchone()
            if row is None or (row["status"] == "confirmed" and row["receipt_ref"] != receipt_ref):
                raise AllocationConflict("outbox receipt conflict")
            db.execute("UPDATE city_allocation_outbox SET status='confirmed',receipt_ref=?,updated_at=? WHERE command_id=?",
                       (receipt_ref, self.clock(), command_id))
            return row_dict(db.execute("SELECT * FROM city_allocation_outbox WHERE command_id=?", (command_id,)).fetchone())

from backend.onprem.domain.intents.allocation_ports import BackingCapacityReceipt


class Grants:
    def _grant_replay(self, db, operation_id: str, allocation_id: str,
                      action: str, request_digest: str) -> dict | None:
        prior = db.execute("SELECT * FROM city_site_grant_operations WHERE operation_id=?",
                           (operation_id,)).fetchone()
        if prior is None:
            return None
        if (prior["allocation_id"] != allocation_id or prior["action"] != action
                or prior["request_digest"] != request_digest):
            raise AllocationConflict("site grant operation id reused with different request")
        return json.loads(prior["result_json"])

    def _grant_backing(self, backing_id: str, receipt: BackingCapacityReceipt) -> None:
        if not isinstance(receipt, BackingCapacityReceipt) or receipt.backing_id != backing_id:
            raise AllocationConflict("verified backing capacity required")
        # Receipt timestamps have microsecond precision. Compare at that same
        # precision rather than introducing a negative float ULP on Windows.
        age = (datetime.fromtimestamp(self.clock(), timezone.utc) - receipt.observed_at).total_seconds()
        if not age_fresh(age, NO_SKEW_WINDOW):
            raise AllocationConflict("backing capacity observation is stale or future-dated")

    def _grant_owner(self, db, allocation_id: str, expected_revision: int,
                     catalog_digest: str) -> None:
        owner = db.execute("SELECT revision,status,payload_json FROM city_allocations WHERE id=?",
                           (allocation_id,)).fetchone()
        if owner is None or owner["revision"] != expected_revision or owner["status"] != "active":
            raise AllocationConflict("allocation revision or status changed")
        payload = json.loads(owner["payload_json"])
        if payload.get("recovery_required") is not False:
            raise AllocationConflict("allocation recovery state is unresolved")
        if payload.get('budget_ref', {}).get('id') == 'host-budgets':
            # Formal host policy pins the compiler revision. Existing grants
            # still bind the full projection digest used to compute ceilings.
            from backend.onprem.domain.intents.infrastructure import commissioned_host_budget_digest
            city = self.site_catalog_reader()
            if ("sha256:" + sha256(dumps(city, compact=False).encode()).hexdigest() != catalog_digest
                    or city.get('configRevision') != 'sha256:' + city['configDigest']
                    or payload['budget_ref']['digest'] != commissioned_host_budget_digest(city)):
                raise AllocationConflict("city site catalog changed")
            catalog_digest = city['configRevision']
        if payload["catalog_ref"]["digest"] != catalog_digest:
            raise AllocationConflict("city site catalog changed")

    def _grant_backing_identity(self, db, backing_id: str, receipt: BackingCapacityReceipt) -> None:
        if db.execute("SELECT 1 FROM city_site_grants WHERE backing_id!=? AND backing_uid=? LIMIT 1",
                      (backing_id, receipt.backing_uid)).fetchone() is not None:
            raise AllocationConflict("physical backing has another logical ID")
        if db.execute("SELECT 1 FROM city_site_grants WHERE backing_id=? AND backing_uid!=? LIMIT 1",
                      (backing_id, receipt.backing_uid)).fetchone() is not None:
            raise AllocationConflict("physical backing identity changed")

    def _grant_host_total(self, db, backing_id: str) -> tuple[int, int]:
        grants = db.execute("SELECT COALESCE(SUM(cpu_millicores),0) AS cpu,"
                            "COALESCE(SUM(memory_mib),0) AS memory FROM city_site_grants WHERE backing_id=?",
                            (backing_id,)).fetchone()
        return grants["cpu"], grants["memory"]

    def reserve_site_grant(self, *, allocation_id: str, site_id: str, backing_id: str,
                           cpu_millicores: int, memory_mib: int, expected_allocation_revision: int,
                           expected_site_revision: int, operation_id: str,
                           backing_capacity: BackingCapacityReceipt) -> dict:
        """Add an unspent site allowance under fixed site and shared-host ceilings."""
        for value in (allocation_id, site_id, backing_id, operation_id):
            require_id(value)
        require_revision(expected_allocation_revision)
        if type(expected_site_revision) is not int or expected_site_revision < 0:
            raise ValueError("invalid expected site revision")
        if (type(cpu_millicores) is not int or type(memory_mib) is not int
                or cpu_millicores < 0 or memory_mib < 0 or not (cpu_millicores or memory_mib)):
            raise ValueError("positive site grant delta required")
        if not isinstance(backing_capacity, BackingCapacityReceipt) or backing_capacity.backing_id != backing_id:
            raise AllocationConflict("verified backing capacity required")
        digest = _grant_digest("reserve", dict(allocation_id=allocation_id, site_id=site_id,
            backing_id=backing_id, backing_uid=backing_capacity.backing_uid,
            cpu=cpu_millicores, memory=memory_mib, allocation_revision=expected_allocation_revision,
            site_revision=expected_site_revision))
        with self.connect() as db:
            prior = self._grant_replay(db, operation_id, allocation_id, "reserve", digest)
            if prior is not None:
                return prior
        catalog_digest, ceilings = _city_site_ceilings(self.site_catalog_reader)
        if site_id not in ceilings:
            raise AllocationConflict("site is outside fixed catalog")
        self._grant_backing(backing_id, backing_capacity)
        with self.write() as db:
            prior = self._grant_replay(db, operation_id, allocation_id, "reserve", digest)
            if prior is not None:
                return prior
            self._grant_owner(db, allocation_id, expected_allocation_revision, catalog_digest)
            self._grant_backing_identity(db, backing_id, backing_capacity)
            if db.execute("SELECT 1 FROM city_site_grants WHERE site_id=? AND catalog_digest!=? LIMIT 1",
                          (site_id, catalog_digest)).fetchone() is not None:
                raise AllocationConflict("site ceiling catalog changed")
            current = db.execute("SELECT * FROM city_site_grants WHERE allocation_id=? AND site_id=? AND backing_id=?",
                                 (allocation_id, site_id, backing_id)).fetchone()
            if (current is None and expected_site_revision != 0) or (
                    current is not None and (current["revision"] != expected_site_revision
                                             or current["backing_uid"] != backing_capacity.backing_uid
                                             or current["catalog_digest"] != catalog_digest)):
                raise AllocationConflict("site grant revision or backing changed")
            new_cpu = (current["cpu_millicores"] if current else 0) + cpu_millicores
            new_memory = (current["memory_mib"] if current else 0) + memory_mib
            other_site_grants = db.execute("SELECT COALESCE(SUM(cpu_millicores),0) AS cpu,"
                                           "COALESCE(SUM(memory_mib),0) AS memory FROM city_site_grants "
                                           "WHERE site_id=? AND NOT (allocation_id=? AND backing_id=?)",
                                           (site_id, allocation_id, backing_id)).fetchone()
            if (new_cpu + other_site_grants["cpu"] > ceilings[site_id][0]
                    or (new_memory + other_site_grants["memory"]) * 1024**2 > ceilings[site_id][1]):
                raise AllocationConflict("fixed site ceiling exceeded")
            now = self.clock()
            if current is None:
                db.execute("INSERT INTO city_site_grants VALUES (?,?,?,?,?,?,?,?,?,?)",
                           (allocation_id, site_id, backing_id, backing_capacity.backing_uid,
                            catalog_digest, 1, new_cpu, new_memory, now, now))
            else:
                db.execute("UPDATE city_site_grants SET revision=revision+1,cpu_millicores=?,"
                           "memory_mib=?,updated_at=? WHERE allocation_id=? AND site_id=? AND backing_id=?",
                           (new_cpu, new_memory, now, allocation_id, site_id, backing_id))
            total_cpu, total_memory = self._grant_host_total(db, backing_id)
            if total_cpu > backing_capacity.cpu_millicores or total_memory > backing_capacity.memory_mib:
                raise AllocationConflict("physical backing capacity exceeded")
            db.execute("UPDATE city_allocations SET revision=revision+1,updated_at=? WHERE id=? AND revision=?",
                       (now, allocation_id, expected_allocation_revision))
            result = row_dict(db.execute("SELECT * FROM city_site_grants WHERE allocation_id=? AND site_id=? AND backing_id=?",
                                     (allocation_id, site_id, backing_id)).fetchone())
            db.execute("INSERT INTO city_site_grant_operations VALUES (?,?,?,?,?,?)",
                       (operation_id, allocation_id, "reserve", digest, dumps(result), now))
            return result

    def transfer_unused_site_grant(self, *, allocation_id: str, source_site_id: str,
                                   target_site_id: str, backing_id: str, cpu_millicores: int,
                                   memory_mib: int, expected_allocation_revision: int,
                                   expected_source_revision: int, expected_target_revision: int,
                                   operation_id: str, backing_capacity: BackingCapacityReceipt) -> dict:
        """Atomically move only allowance not held by any native resource reservation."""
        for value in (allocation_id, source_site_id, target_site_id, backing_id, operation_id):
            require_id(value)
        if source_site_id == target_site_id:
            raise ValueError("source and target sites must differ")
        for value in (expected_allocation_revision, expected_source_revision):
            require_revision(value)
        if type(expected_target_revision) is not int or expected_target_revision < 0:
            raise ValueError("invalid expected target revision")
        if (type(cpu_millicores) is not int or type(memory_mib) is not int
                or cpu_millicores < 0 or memory_mib < 0 or not (cpu_millicores or memory_mib)):
            raise ValueError("positive grant transfer required")
        if not isinstance(backing_capacity, BackingCapacityReceipt) or backing_capacity.backing_id != backing_id:
            raise AllocationConflict("verified backing capacity required")
        digest = _grant_digest("transfer", dict(allocation_id=allocation_id,
            source_site_id=source_site_id, target_site_id=target_site_id, backing_id=backing_id,
            backing_uid=backing_capacity.backing_uid, cpu=cpu_millicores, memory=memory_mib,
            allocation_revision=expected_allocation_revision, source_revision=expected_source_revision,
            target_revision=expected_target_revision))
        with self.connect() as db:
            prior = self._grant_replay(db, operation_id, allocation_id, "transfer", digest)
            if prior is not None:
                return prior
        catalog_digest, ceilings = _city_site_ceilings(self.site_catalog_reader)
        if source_site_id not in ceilings or target_site_id not in ceilings:
            raise AllocationConflict("site is outside fixed catalog")
        self._grant_backing(backing_id, backing_capacity)
        with self.write() as db:
            prior = self._grant_replay(db, operation_id, allocation_id, "transfer", digest)
            if prior is not None:
                return prior
            self._grant_owner(db, allocation_id, expected_allocation_revision, catalog_digest)
            self._grant_backing_identity(db, backing_id, backing_capacity)
            if db.execute("SELECT 1 FROM city_site_grants WHERE site_id IN (?,?) "
                          "AND catalog_digest!=? LIMIT 1",
                          (source_site_id, target_site_id, catalog_digest)).fetchone() is not None:
                raise AllocationConflict("site ceiling catalog changed")
            source = db.execute("SELECT * FROM city_site_grants WHERE allocation_id=? AND site_id=? AND backing_id=?",
                                (allocation_id, source_site_id, backing_id)).fetchone()
            target = db.execute("SELECT * FROM city_site_grants WHERE allocation_id=? AND site_id=? AND backing_id=?",
                                (allocation_id, target_site_id, backing_id)).fetchone()
            if (source is None or source["revision"] != expected_source_revision
                    or source["backing_uid"] != backing_capacity.backing_uid
                    or source["catalog_digest"] != catalog_digest
                    or (target is None and expected_target_revision != 0)
                    or (target is not None and (target["revision"] != expected_target_revision
                                                or target["backing_uid"] != backing_capacity.backing_uid
                                                or target["catalog_digest"] != catalog_digest))):
                raise AllocationConflict("site grant revision or backing changed")
            source_cpu = source["cpu_millicores"] - cpu_millicores
            source_memory = source["memory_mib"] - memory_mib
            target_cpu = (target["cpu_millicores"] if target else 0) + cpu_millicores
            target_memory = (target["memory_mib"] if target else 0) + memory_mib
            if source_cpu < 0 or source_memory < 0:
                raise AllocationConflict("source grant remains occupied or native outcome unknown")
            other_target_grants = db.execute("SELECT COALESCE(SUM(cpu_millicores),0) AS cpu,"
                                             "COALESCE(SUM(memory_mib),0) AS memory FROM city_site_grants "
                                             "WHERE site_id=? AND NOT (allocation_id=? AND backing_id=?)",
                                             (target_site_id, allocation_id, backing_id)).fetchone()
            if (target_cpu + other_target_grants["cpu"] > ceilings[target_site_id][0]
                    or (target_memory + other_target_grants["memory"]) * 1024**2 > ceilings[target_site_id][1]):
                raise AllocationConflict("fixed site ceiling exceeded")
            total_cpu, total_memory = self._grant_host_total(db, backing_id)
            if total_cpu > backing_capacity.cpu_millicores or total_memory > backing_capacity.memory_mib:
                raise AllocationConflict("physical backing capacity exceeded")
            now = self.clock()
            db.execute("UPDATE city_site_grants SET revision=revision+1,cpu_millicores=?,"
                       "memory_mib=?,updated_at=? WHERE allocation_id=? AND site_id=? AND backing_id=?",
                       (source_cpu, source_memory, now, allocation_id, source_site_id, backing_id))
            if target is None:
                db.execute("INSERT INTO city_site_grants VALUES (?,?,?,?,?,?,?,?,?,?)",
                           (allocation_id, target_site_id, backing_id, backing_capacity.backing_uid,
                            catalog_digest, 1, target_cpu, target_memory, now, now))
            else:
                db.execute("UPDATE city_site_grants SET revision=revision+1,cpu_millicores=?,"
                           "memory_mib=?,updated_at=? WHERE allocation_id=? AND site_id=? AND backing_id=?",
                           (target_cpu, target_memory, now, allocation_id, target_site_id, backing_id))
            db.execute("UPDATE city_allocations SET revision=revision+1,updated_at=? WHERE id=? AND revision=?",
                       (now, allocation_id, expected_allocation_revision))
            result = {"source": row_dict(db.execute("SELECT * FROM city_site_grants WHERE allocation_id=? AND site_id=? AND backing_id=?",
                                                (allocation_id, source_site_id, backing_id)).fetchone()),
                      "target": row_dict(db.execute("SELECT * FROM city_site_grants WHERE allocation_id=? AND site_id=? AND backing_id=?",
                                                (allocation_id, target_site_id, backing_id)).fetchone())}
            db.execute("INSERT INTO city_site_grant_operations VALUES (?,?,?,?,?,?)",
                       (operation_id, allocation_id, "transfer", digest, dumps(result), now))
            return result
