from backend.onprem.storage.core.sql import execute as execute
"""Fixed acceptance records statements; caller retains its existing transaction."""
from backend.onprem.storage.core.sql import Statement


class Query(Statement):
    TYPED_WEB_RECEIPTS_47 = ('execute', 'PRAGMA query_only=ON')
    TYPED_WEB_RECEIPTS_85 = ('execute', 'PRAGMA query_only=ON')
    TYPED_WEB_RECEIPTS_49 = ('execute', "SELECT json_extract(snapshot,'$.generation') FROM rounds WHERE round_id=?")
    TYPED_WEB_RECEIPTS_51 = ('execute', 'SELECT receipt FROM intent_traffic_window_archive WHERE round_id=? AND action_id=?')
    TYPED_WEB_RECEIPTS_86 = ('execute', 'SELECT snapshot,released FROM rounds WHERE round_id=?')
    TYPED_WEB_RECEIPTS_48 = ('execute', "SELECT 1 FROM sqlite_master WHERE type='table' AND name='intent_traffic_window_archive'")
    TYPED_WEB_RECEIPTS_65 = ('execute', 'SELECT binding_sha,raw_sha,reports_sha FROM batch_archived_receipts WHERE round_id=? AND action_id=?')
    TYPED_WEB_RECEIPTS_72 = ('execute', 'SELECT binding_sha,reports_sha,reports_json FROM canonical_batch_reports WHERE round_id=? AND action_id=?')
    DELETED_NETWORK_RECOVERY_174 = ('execute', 'BEGIN IMMEDIATE')
    DELETED_NETWORK_RECOVERY_198 = ('execute', 'INSERT INTO main.generations(desired,allocation,created,status) VALUES(?,?,?,?)')
    DELETED_NETWORK_RECOVERY_211 = ('execute', 'UPDATE main.generations SET status=? WHERE id=?')
    DELETED_NETWORK_RECOVERY_213 = ('execute', "UPDATE main.city_resident_native SET phase='released',record=? WHERE owner=?")
    DELETED_NETWORK_RECOVERY_214 = ('execute', 'DELETE FROM population.city_population_allocations WHERE owner=?')
    DELETED_NETWORK_RECOVERY_215 = ('execute', "UPDATE population.city_population_owners SET status='released',reason='verified_namespace_deleted' WHERE owner=?")
    DELETED_NETWORK_RECOVERY_216 = ('execute', 'UPDATE population.city_population_meta SET allocation_revision=allocation_revision+1 WHERE singleton=1')
    DELETED_NETWORK_RECOVERY_220 = ('execute', 'UPDATE scenario.rounds SET snapshot=?,released=1 WHERE round_id=?')
    DELETED_NETWORK_RECOVERY_221 = ('execute', 'CREATE TABLE IF NOT EXISTS main.city_deleted_network_recoveries (old_namespace_uid TEXT PRIMARY KEY,receipt TEXT NOT NULL,old_generation TEXT NOT NULL,old_round TEXT NOT NULL)')
    DELETED_NETWORK_RECOVERY_223 = ('execute', 'INSERT INTO main.city_deleted_network_recoveries VALUES(?,?,?,?)')
    DELETED_NETWORK_RECOVERY_92 = ('execute', 'SELECT id,desired,allocation,status FROM main.generations ORDER BY id DESC LIMIT 1')
    DELETED_NETWORK_RECOVERY_105 = ('execute', 'SELECT round_id,request_id,snapshot FROM scenario.rounds WHERE released=0')
    DELETED_NETWORK_RECOVERY_124 = ('execute', "SELECT owner,generation,phase,record FROM main.city_resident_native WHERE phase!='released'")
    DELETED_NETWORK_RECOVERY_134 = ('execute', "SELECT owner,status FROM population.city_population_owners WHERE status!='released'")
    DELETED_NETWORK_RECOVERY_137 = ('execute', 'SELECT a.device_id,r.value FROM population.city_population_allocations a JOIN population.city_residents r ON r.device_id=a.device_id WHERE a.owner=?')
    DELETED_NETWORK_RECOVERY_141 = ('execute', 'SELECT 1 FROM population.city_population_allocations WHERE owner!=? LIMIT 1')
    DELETED_NETWORK_RECOVERY_151 = ('execute', "SELECT 1 FROM intent.intents WHERE state NOT IN ('needs_definition','rejected','expired','released','failed') LIMIT 1")
    DELETED_NETWORK_RECOVERY_152 = ('execute', "SELECT 1 FROM intent.operations WHERE status NOT IN ('completed','failed','needs_definition','cancelled') LIMIT 1")
    DELETED_NETWORK_RECOVERY_154 = ('execute', "SELECT 1 FROM scenario.scenario_submissions WHERE state IN ('queued','dispatching','blocked') LIMIT 1")
    DELETED_NETWORK_RECOVERY_176 = ('execute', 'SELECT receipt FROM city_deleted_network_recoveries WHERE old_namespace_uid=?')
    CONSTRAINED_94 = ('execute', 'CREATE TABLE IF NOT EXISTS policy_actions (id TEXT PRIMARY KEY, record TEXT NOT NULL)')



def _schema(value):
    if value not in {'main', 'scenario', 'population', 'intent'}:
        raise ValueError('Unknown recovery database')
    return value


def recovery_tables(db, schema):
    return {row[0] for row in db.execute(f"SELECT name FROM {_schema(schema)}.sqlite_master WHERE type='table'")}


def recovery_table_nonempty(db, schema, table):
    import re
    if not isinstance(table, str) or not re.fullmatch('[A-Za-z_][A-Za-z0-9_]*', table):
        raise ValueError('Invalid recovery table identity')
    if table not in recovery_tables(db, schema):
        raise ValueError('Missing recovery table')
    return db.execute(f'SELECT 1 FROM {_schema(schema)}."{table}" LIMIT 1')


def attach_recovery_store(db, schema, path):
    return db.execute(f'ATTACH DATABASE ? AS {_schema(schema)}', (path,))


def recovery_journal_mode(db, schema):
    return db.execute(f'PRAGMA {_schema(schema)}.journal_mode')


def full_recovery_synchronous(db, schema):
    return db.execute(f'PRAGMA {_schema(schema)}.synchronous=FULL')

