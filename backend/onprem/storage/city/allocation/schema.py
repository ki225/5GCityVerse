"""Current city allocation schema, created directly on an empty database."""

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
