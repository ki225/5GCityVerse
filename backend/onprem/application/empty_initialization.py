"""Hold the formal repository writer fence while committing an empty bootstrap intent."""
from contextlib import contextmanager
from backend.onprem.runtime.ue import EvidenceUnavailable

@contextmanager
def empty_intent_fence(context):
    repository = getattr(getattr(context, 'intent_service', None), 'repository', None)
    if repository is None:
        raise EvidenceUnavailable('Formal ownership repository required for empty initialization')
    with repository.connect() as db:
        db.execute('BEGIN IMMEDIATE')
        for table in ('leases','policy_claims','qos_claims','session_admission_resources','intent_traffic_resources'):
            if db.execute('SELECT 1 FROM '+table+' LIMIT 1').fetchone():
                raise EvidenceUnavailable('Formal resource ownership forbids empty initialization')
        # A stale observation or compensated degraded result remains in history.
        # Only the same owner's completed release of that exact revision can
        # retire this historical blocker; live/uncertain operations still block.
        if db.execute("""SELECT 1 FROM operations o
            WHERE o.status NOT IN ('completed','failed','blocked','cancelled','needs_definition','traffic_admission_failed')
            AND NOT (o.status IN ('stale','degraded') AND o.kind='reconcile' AND EXISTS (
                SELECT 1 FROM operations r WHERE r.intent_id=o.intent_id AND r.owner=o.owner
                AND r.revision=o.revision AND r.kind='release' AND r.status='completed'
                AND r.created>o.updated)) LIMIT 1""").fetchone():
            raise EvidenceUnavailable('An operation forbids empty initialization')
        yield
