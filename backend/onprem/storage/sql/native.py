"""Fixed native records statements; caller retains its existing transaction."""
from backend.onprem.storage.core.sql import Statement


class Query(Statement):
    APPLICATIONS_675 = ('execute', 'BEGIN IMMEDIATE')
    APPLICATIONS_908 = ('execute', 'SELECT id,value FROM service_route_flows LIMIT 129')
    GROUP_QER_76 = ('execute', 'PRAGMA journal_mode=WAL')
    GROUP_QER_77 = ('execute', 'PRAGMA synchronous=FULL')
    GROUP_QER_70 = ('execute', 'CREATE TABLE IF NOT EXISTS group_qer_actions (id TEXT PRIMARY KEY, round_id TEXT NOT NULL, record TEXT NOT NULL)')
    GROUP_QER_82 = ('execute', 'INSERT OR REPLACE INTO group_qer_actions VALUES (?, ?, ?)')
    GROUP_QER_87 = ('execute', 'SELECT record FROM group_qer_actions WHERE round_id=? ORDER BY rowid')
    GROUP_QER_411 = ('execute', 'UPDATE group_qer_actions SET record=? WHERE id=? AND record=?')
    GROUP_QER_360 = ('execute', 'SELECT record FROM group_qer_actions WHERE id=?')
    GROUP_QER_383 = ('execute', 'SELECT record FROM group_qer_actions WHERE id=?')
    SAFETY_67 = ('execute', 'BEGIN')
    SAFETY_31 = ('execute', 'SELECT id,record FROM policy_actions')
