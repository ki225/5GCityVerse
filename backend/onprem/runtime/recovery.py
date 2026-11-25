from __future__ import annotations
"""Durable recovery journal selection and unresolved-state execution fences."""
from backend.onprem.storage.sql import runtime as runtime_sql
from backend.onprem.storage.ue import records as state_records
import json
from enum import Enum


def assert_recovery_clear(store, db, *, require_fresh=False, require_release=False):
    from backend.onprem.errors import EvidenceUnavailable
    tables = {row[0] for row in state_records.execute(db, runtime_sql.Query.SELECT_SQLITE_MASTER_ASSERT_RECOVERY_CLEAR)}
    markers = (store.path.with_name(store.path.name + suffix) for suffix in (
        ".host-loss-intent.json", ".unrecorded-reboot-quarantine.json"))
    legacy_state = any(path.exists() or path.is_symlink() for path in markers)
    legacy_state |= bool(tables.intersection({
        "ue_gen263_migration", "ue_host_state_loss_reconciliations", "ue_unrecorded_host_reboots",
    }))
    if "ue_exceptional_recoveries" in tables:
        legacy_state |= state_records.execute(db, runtime_sql.Query.SELECT_UE_EXCEPTIONAL_RECOVERIES_ASSERT_RECOVERY_CLEAR).fetchone() is not None
    latest = (state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_SAVE).fetchone()
              if "generations" in tables else None)
    if latest:
        try:
            status = json.loads(latest[1])
            mode = status.get("recoveryMode")
            if mode in {"host-state-loss", "exceptional-state-loss"}:
                legacy_state = True
                table = ("ue_host_state_loss_reconciliations" if mode == "host-state-loss"
                         else "ue_exceptional_recoveries")
                if table not in tables or state_records.recovery_record(db, table, latest[0]).fetchone() is None:
                    raise EvidenceUnavailable("Recovery status has no matching durable recovery record")
        except (TypeError, ValueError, AttributeError):
            raise EvidenceUnavailable("Generation recovery status is malformed") from None
    if not legacy_state:
        return

    raise EvidenceUnavailable('Archived generation recovery state requires operator reconciliation')


class RecoveryKind(str, Enum):
    UNSTARTED = 'ue_unstarted_cancellation'
    UNESTABLISHED = 'ue_unestablished_compensation'


def read_journal(db, *, kind):
    if type(kind) is not RecoveryKind:
        raise TypeError('Explicit recovery journal kind required')
    if not state_records.execute(db, runtime_sql.Query.SELECT_SQLITE_MASTER_READ_RECORD, (kind.value,)).fetchone():
        return None
    query = {
        RecoveryKind.UNSTARTED: runtime_sql.Query.SELECT_UE_UNSTARTED_CANCELLATION_READ_RECORD,
        RecoveryKind.UNESTABLISHED: runtime_sql.Query.SELECT_UE_UNESTABLISHED_COMPENSATION_READ_RECORD,
    }[kind]
    row = state_records.execute(db, query).fetchone()
    return json.loads(row[0]) if row else None


def assert_journal_clear(db, *, kind):
    from backend.onprem.errors import EvidenceUnavailable
    record = read_journal(db, kind=kind)
    if record and record.get('state') != 'completed':
        messages = {
            RecoveryKind.UNSTARTED: 'Unstarted allocation cancellation owns native reconciliation',
            RecoveryKind.UNESTABLISHED: 'Unestablished compensation owns reconciliation',
        }
        raise EvidenceUnavailable(messages[kind])
