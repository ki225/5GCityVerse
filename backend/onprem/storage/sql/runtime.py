"""Fixed execution-state SQL; callers cannot supply SQL or table names."""
from enum import Enum


class Query(Enum):
    CREATE_UE_OWNED_DRAIN_CURRENT_INITIALIZE = 'CREATE TABLE IF NOT EXISTS ue_owned_drain_current(slot INTEGER PRIMARY KEY CHECK(slot=1),value TEXT NOT NULL)'
    CREATE_UE_OWNED_NORMAL_STOP_INITIALIZE = 'CREATE TABLE IF NOT EXISTS ue_owned_normal_stop(slot INTEGER PRIMARY KEY CHECK(slot=1),value TEXT NOT NULL,completed INTEGER NOT NULL DEFAULT 0)'
    CREATE_UE_POPULATION_CURRENT_INITIALIZE = 'CREATE TABLE IF NOT EXISTS ue_population_current (slot INTEGER PRIMARY KEY CHECK(slot=1), value TEXT NOT NULL)'
    INSERT_UE_POPULATION_CURRENT_SAVE = 'INSERT OR REPLACE INTO ue_population_current VALUES (1,?)'
    BEGIN_TRANSACTION_TRANSACTION = 'BEGIN IMMEDIATE'
    UPDATE_GENERATIONS_ALLOCATION = 'UPDATE generations SET allocation=?,desired=? WHERE id=?'
    CREATE_UE_HELD_RESERVATION_INITIALIZE = 'CREATE TABLE IF NOT EXISTS ue_held_reservation (slot INTEGER PRIMARY KEY CHECK(slot=1),value TEXT NOT NULL)'
    INSERT_UE_HELD_RESERVATION_SAVE = 'INSERT OR REPLACE INTO ue_held_reservation VALUES (1,?)'
    INSERT_GENERATIONS_STOP = 'INSERT INTO generations(desired,allocation,created,status) VALUES (?,?,?,?)'
    UPDATE_GENERATIONS_STOP = 'UPDATE generations SET status=? WHERE id=?'
    INSERT_UE_OWNED_DRAIN_CURRENT_STOP = 'INSERT OR REPLACE INTO ue_owned_drain_current VALUES(1,?)'
    ALTER_UE_OWNED_NORMAL_STOP_INITIALIZE = 'ALTER TABLE ue_owned_normal_stop ADD COLUMN completed INTEGER NOT NULL DEFAULT 0'
    UPDATE_UE_OWNED_NORMAL_STOP_COMPLETE = 'UPDATE ue_owned_normal_stop SET completed=1 WHERE slot=1'
    INSERT_UE_OWNED_NORMAL_STOP_STOP = 'INSERT OR REPLACE INTO ue_owned_normal_stop(slot,value,completed) VALUES(1,?,0)'
    CREATE_GENERATIONS_INIT = 'CREATE TABLE IF NOT EXISTS generations (id INTEGER PRIMARY KEY AUTOINCREMENT, desired TEXT NOT NULL, allocation TEXT NOT NULL, created REAL NOT NULL, status TEXT NOT NULL)'
    CREATE_UE_RECONCILIATION_WATCHDOGS_INIT = 'CREATE TABLE IF NOT EXISTS ue_reconciliation_watchdogs (generation_id INTEGER PRIMARY KEY, last_established REAL NOT NULL)'
    CREATE_UE_EXCEPTIONAL_RECOVERIES_INIT = 'CREATE TABLE IF NOT EXISTS ue_exceptional_recoveries (generation_id INTEGER PRIMARY KEY, plan_sha TEXT NOT NULL, baseline_sha TEXT NOT NULL, phase TEXT NOT NULL, record TEXT NOT NULL)'
    INSERT_GENERATIONS_REQUEST = 'INSERT INTO generations(desired, allocation, created, status) VALUES (?, ?, ?, ?)'
    UPDATE_GENERATIONS_SAVE = 'UPDATE generations SET status=? WHERE id=? AND id=(SELECT MAX(id) FROM generations)'
    INSERT_UE_RECONCILIATION_WATCHDOGS_CHECKPOINT = 'INSERT INTO ue_reconciliation_watchdogs(generation_id,last_established) VALUES (?,?) ON CONFLICT(generation_id) DO UPDATE SET last_established=MAX(last_established,excluded.last_established)'
    UPDATE_GENERATIONS_RESERVE = 'UPDATE generations SET allocation=? WHERE id=?'
    BEGIN_TRANSACTION_READ_OWNED = 'BEGIN'
    SELECT_UE_OWNED_DRAIN_CURRENT_READ = 'SELECT value FROM ue_owned_drain_current WHERE slot=1'
    SELECT_UE_POPULATION_CURRENT_READ = 'SELECT value FROM ue_population_current WHERE slot=1'
    SELECT_UE_HELD_RESERVATION_READ = 'SELECT value FROM ue_held_reservation WHERE slot=1'
    PRAGMA_TRANSACTION_INITIALIZE = 'PRAGMA table_info(ue_owned_normal_stop)'
    SELECT_UE_OWNED_NORMAL_STOP_READ = 'SELECT value FROM ue_owned_normal_stop WHERE slot=1'
    SELECT_UE_OWNED_NORMAL_STOP_ACTIVE = 'SELECT completed FROM ue_owned_normal_stop WHERE slot=1'
    SELECT_UE_EXCEPTIONAL_RECOVERIES_STOP = "SELECT 1 FROM ue_exceptional_recoveries WHERE generation_id=? AND phase!='completed'"
    SELECT_SQLITE_MASTER_INIT = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='generations'"
    SELECT_GENERATIONS_INIT = 'SELECT g.id,g.desired,g.created,g.status FROM generations g LEFT JOIN ue_reconciliation_watchdogs w ON w.generation_id=g.id WHERE w.generation_id IS NULL AND g.id=(SELECT MAX(id) FROM generations)'
    SELECT_UE_EXCEPTIONAL_RECOVERIES_EXCEPTIONAL_RECORD = 'SELECT plan_sha,baseline_sha,phase,record FROM ue_exceptional_recoveries WHERE generation_id=?'
    SELECT_GENERATIONS_ASSERT_NO_ACTIVE_EXCEPTIONAL = 'SELECT id FROM generations ORDER BY id DESC LIMIT 1'
    SELECT_GENERATIONS_HISTORY_ALLOCATIONS = 'SELECT allocation FROM generations'
    SELECT_GENERATIONS_SAVE = 'SELECT id,status FROM generations ORDER BY id DESC LIMIT 1'
    SELECT_GENERATIONS_SAVE_2 = 'SELECT desired, created FROM generations WHERE id=?'
    SELECT_GENERATIONS_OWNED = 'SELECT MAX(id) FROM generations'
    SELECT_GENERATIONS_REPLAY = 'SELECT * FROM generations ORDER BY id DESC LIMIT 1'
    SELECT_GENERATIONS_CURRENT = 'SELECT g.*, w.last_established FROM generations g LEFT JOIN ue_reconciliation_watchdogs w ON w.generation_id=g.id ORDER BY g.id DESC LIMIT 1'
    SELECT_GENERATIONS_READ_GENERATION = 'SELECT * FROM generations WHERE id=?'
    SELECT_SQLITE_MASTER_INIT_2 = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='ue_host_state_loss_reconciliations'"
    SELECT_SQLITE_MASTER_INIT_3 = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='ue_unrecorded_host_reboots'"
    CREATE_OWNED_TEARDOWN_NAS_REQUEST_V1_NAS_PREVIOUS_REQUEST = 'CREATE TABLE IF NOT EXISTS owned_teardown_nas_request_v1 (target_digest TEXT PRIMARY KEY,request_binding TEXT NOT NULL)'
    SELECT_OWNED_TEARDOWN_DRAIN_BINDINGS_V1_CHECK_NAS_BINDING = 'SELECT baseline,stop_receipt FROM owned_teardown_drain_bindings_v1 WHERE operation_id=?'
    SELECT_OWNED_TEARDOWN_TARGETS_V2_CHECK_NAS_BINDING = 'SELECT digest FROM owned_teardown_targets_v2 WHERE operation_id=? AND target_id=?'
    INSERT_OWNED_TEARDOWN_NAS_V1_RESERVE_NAS_REQUEST = "INSERT INTO owned_teardown_nas_v1 VALUES(?,'dispatch_reserved')"
    INSERT_OWNED_TEARDOWN_NAS_REQUEST_V1_RESERVE_NAS_REQUEST = 'INSERT INTO owned_teardown_nas_request_v1 VALUES(?,?)'
    UPDATE_OWNED_TEARDOWN_NAS_V1_BLOCK_NAS_REQUEST_NOT_SENT = "UPDATE owned_teardown_nas_v1 SET status='blocked_not_sent' WHERE target_digest=? AND status='dispatch_reserved' AND EXISTS(SELECT 1 FROM owned_teardown_nas_request_v1 r WHERE r.target_digest=owned_teardown_nas_v1.target_digest AND r.request_binding=?)"
    SELECT_LEASES_CHECK = 'SELECT operation_id FROM leases WHERE scope=?'
    SELECT_OWNED_TEARDOWN_NAS_REQUEST_V1_NAS_PREVIOUS_REQUEST = 'SELECT request_binding FROM owned_teardown_nas_request_v1 WHERE target_digest=?'
    SELECT_OWNED_TEARDOWN_NAS_V1_RESERVE_NAS_REQUEST = 'SELECT status FROM owned_teardown_nas_v1 WHERE target_digest=?'
    UPDATE_OWNED_TEARDOWN_NAS_REQUEST_V1_RESERVE_NAS_REQUEST = 'UPDATE owned_teardown_nas_request_v1 SET request_binding=? WHERE target_digest=? AND request_binding=?'
    UPDATE_OWNED_TEARDOWN_NAS_V1_RESERVE_NAS_REQUEST = "UPDATE owned_teardown_nas_v1 SET status='dispatch_reserved' WHERE target_digest=? AND status='blocked_not_sent'"
    SELECT_SQLITE_MASTER_ASSERT_RECOVERY_CLEAR = "SELECT name FROM sqlite_master WHERE type='table'"
    SELECT_UE_EXCEPTIONAL_RECOVERIES_ASSERT_RECOVERY_CLEAR = 'SELECT 1 FROM ue_exceptional_recoveries LIMIT 1'
    CREATE_CITY_RESIDENT_NATIVE_INIT = 'CREATE TABLE IF NOT EXISTS city_resident_native (\n                owner TEXT PRIMARY KEY,generation INTEGER NOT NULL,request TEXT NOT NULL,\n                phase TEXT NOT NULL,record TEXT NOT NULL)'
    CREATE_CITY_RESIDENT_MIGRATIONS_INIT = 'CREATE TABLE IF NOT EXISTS city_resident_migrations (\n                generation INTEGER PRIMARY KEY,source_revision INTEGER NOT NULL,\n                source_record TEXT NOT NULL,native_snapshot TEXT NOT NULL,source_digest TEXT NOT NULL)'
    UPDATE_CITY_RESIDENT_NATIVE_SAVE = 'UPDATE city_resident_native SET phase=?,record=? WHERE owner=? AND generation=?'
    INSERT_CITY_RESIDENT_MIGRATIONS_ADOPT_CURRENT = 'INSERT INTO city_resident_migrations VALUES(?,?,?,?,?)'
    UPDATE_UE_POPULATION_CURRENT_ADOPT_CURRENT = 'UPDATE ue_population_current SET value=? WHERE slot=1'
    INSERT_CITY_RESIDENT_NATIVE_PREPARE = 'INSERT INTO city_resident_native VALUES(?,?,?,?,?)'
    UPDATE_GENERATIONS_ADVANCE = 'UPDATE generations SET desired=?,allocation=?,status=? WHERE id=?'
    UPDATE_CITY_RESIDENT_NATIVE_ADVANCE = 'UPDATE city_resident_native SET phase=?,record=? WHERE owner=?'
    UPDATE_CITY_RESIDENT_NATIVE_RELEASE = 'UPDATE city_resident_native SET phase=?,record=? WHERE owner=? AND generation=? AND record=?'
    SELECT_CITY_RESIDENT_NATIVE_PLANS = "SELECT record FROM city_resident_native WHERE generation=? AND phase!='released' ORDER BY rowid"
    SELECT_CITY_RESIDENT_NATIVE_RELEASED_BINDINGS = "SELECT record FROM city_resident_native WHERE generation=? AND phase='released' ORDER BY rowid"
    SELECT_CITY_RESIDENT_MIGRATIONS_IS_ADOPTED = 'SELECT source_digest FROM city_resident_migrations WHERE generation=?'
    SELECT_GENERATIONS_ADOPT_CURRENT = 'SELECT id,allocation FROM generations ORDER BY id DESC LIMIT 1'
    SELECT_CITY_RESIDENT_NATIVE_MANAGES = 'SELECT 1 FROM city_resident_native WHERE generation=? LIMIT 1'
    SELECT_CITY_RESIDENT_NATIVE_PREPARE = 'SELECT request,record FROM city_resident_native WHERE owner=?'
    SELECT_CITY_RESIDENT_NATIVE_RELEASE = 'SELECT record FROM city_resident_native WHERE owner=?'
    SELECT_SQLITE_MASTER_RECONCILE = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='city_resident_native'"
    SELECT_UE_UNESTABLISHED_COMPENSATION_READ_RECORD = 'SELECT value FROM ue_unestablished_compensation WHERE slot=1'
    CREATE_UE_UNESTABLISHED_COMPENSATION_SAVE = 'CREATE TABLE IF NOT EXISTS ue_unestablished_compensation(slot INTEGER PRIMARY KEY CHECK(slot=1),value TEXT NOT NULL)'
    INSERT_UE_UNESTABLISHED_COMPENSATION_SAVE = 'INSERT OR REPLACE INTO ue_unestablished_compensation VALUES(1,?)'
    INSERT_GENERATIONS_COMPENSATE = 'INSERT INTO generations(desired,allocation,created,status) VALUES(?,?,?,?)'
    UPDATE_UE_UNESTABLISHED_COMPENSATION_COMPENSATE = 'UPDATE ue_unestablished_compensation SET value=? WHERE slot=1'
    SELECT_SQLITE_MASTER_READ_RECORD = "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?"
    SELECT_UE_UNSTARTED_CANCELLATION_READ_RECORD = 'SELECT value FROM ue_unstarted_cancellation WHERE slot=1'
    CREATE_UE_UNSTARTED_CANCELLATION_CANCEL = 'CREATE TABLE IF NOT EXISTS ue_unstarted_cancellation(slot INTEGER PRIMARY KEY CHECK(slot=1), value TEXT NOT NULL)'
    UPDATE_UE_UNSTARTED_CANCELLATION_CANCEL = 'UPDATE ue_unstarted_cancellation SET value=? WHERE slot=1'
    INSERT_UE_UNSTARTED_CANCELLATION_CANCEL = 'INSERT OR REPLACE INTO ue_unstarted_cancellation VALUES(1,?)'
