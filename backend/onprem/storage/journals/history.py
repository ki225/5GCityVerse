"""Bounded reads of saved Agent and QER evidence in one read-only snapshot.

These records are historical facts, not execution authority. Callers own public
projection and validation; this module owns SQL, connection lifetime and limits.
No read creates a file or initializes a schema.
"""
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path

from backend.onprem.storage.core.connection import open_db


class SavedEvidenceReader:
    def __init__(self, connection):
        self._db = connection

    @classmethod
    @contextmanager
    def open(cls, path, *, resolve=False):
        path = Path(path) if path is not None else None
        if path is not None and not path.is_symlink() and path.is_file():
            if resolve:
                path = path.resolve(strict=True)
            if path.is_absolute():
                with open_db(path, mode='ro', timeout=5, snapshot=True) as db:
                    yield cls(db)
                return
        yield cls(None)

    def tables(self):
        if self._db is None:
            return set()
        return {row[0] for row in self._db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}

    def artifact(self, thread, ref):
        if not isinstance(ref, str):
            return None
        return self._db.execute(
            'SELECT value FROM graph_artifacts WHERE thread_id=? AND ref=?',
            (thread, ref)).fetchone()

    def cycle_artifacts(self, thread):
        return self._db.execute(
            "SELECT ref,value FROM graph_artifacts WHERE thread_id=? "
            "AND ref LIKE 'cycle_observability:%' ORDER BY rowid DESC LIMIT 200",
            (thread,)).fetchall()

    def outcomes(self, thread):
        return self._db.execute(
            'SELECT cycle,value FROM graph_outcomes WHERE thread_id=? '
            'ORDER BY cycle DESC LIMIT 200', (thread,)).fetchall()

    def recent_events(self, thread):
        return self._db.execute(
            'SELECT value FROM graph_events WHERE thread_id=? '
            'ORDER BY ordinal DESC LIMIT 200', (thread,)).fetchall()

    def latest_event(self, thread):
        if 'graph_events' not in self.tables():
            return None
        return self._db.execute(
            'SELECT value FROM graph_events WHERE thread_id=? '
            'ORDER BY ordinal DESC LIMIT 1', (thread,)).fetchone()

    def decision_events(self, thread):
        return self._db.execute(
            "SELECT value FROM graph_events WHERE thread_id=? "
            "AND json_extract(value,'$.kind')='decision' ORDER BY ordinal DESC LIMIT 400",
            (thread,)).fetchall()

    def tool_events(self, thread):
        return self._db.execute(
            "SELECT value FROM graph_events WHERE thread_id=? "
            "AND json_extract(value,'$.kind')='tool' "
            "AND json_extract(value,'$.status') IN ('started','completed','failed') "
            'ORDER BY ordinal DESC LIMIT 400', (thread,)).fetchall()

    def call_event(self, thread, call_id):
        return self._db.execute(
            "SELECT value FROM graph_events WHERE thread_id=? "
            "AND json_extract(value,'$.call_id')=? ORDER BY ordinal DESC LIMIT 1",
            (thread, call_id)).fetchone()

    def tool_artifacts(self, thread, *, topology_only=False):
        query = ("SELECT ref,json_remove(value,'$.savedLogs') FROM graph_artifacts "
                 "WHERE thread_id=? AND ref LIKE 'tool_observability:%'")
        if topology_only:
            query += " AND json_extract(value,'$.kind') IN ('resource','overview')"
        return self._db.execute(query + ' ORDER BY rowid DESC LIMIT 400', (thread,)).fetchall()

    def cycle_events(self, thread, cycle, call_id):
        query = "SELECT value FROM graph_events WHERE thread_id=? AND json_extract(value,'$.cycle')=?"
        parameters = [thread, cycle]
        if call_id is not None:
            query += " AND json_extract(value,'$.call_id')=?"
            parameters.append(call_id)
        return self._db.execute(query + ' ORDER BY ordinal DESC LIMIT 200', parameters).fetchall()

    def saved_log_rows(self, thread, after, cycle, round_id, generation, call_id, role):
        query = ("SELECT rowid,ref,value FROM graph_artifacts WHERE thread_id=? "
                 "AND ref LIKE 'tool_observability:%' AND rowid>=? "
                 "AND json_type(value,'$.savedLogs')='object' AND json_extract(value,'$.cycle')=? "
                 "AND json_extract(value,'$.roundId')=? AND json_extract(value,'$.generation')=?")
        parameters = [thread, after // 100, cycle, round_id, generation]
        for key, value in (('callId', call_id), ('role', role)):
            if value is not None:
                query += " AND json_extract(value,'$." + key + "')=?"
                parameters.append(value)
        return self._db.execute(query + ' ORDER BY rowid LIMIT 102', parameters).fetchall()

    def qer_action(self, action_id, round_id):
        return self._db.execute(
            'SELECT record FROM group_qer_actions WHERE id=? AND round_id=?',
            (action_id, round_id)).fetchone()

    def installed_qer_receipts(self, round_id, generation, action_id):
        return self._db.execute(
            "SELECT id,receipt FROM native_qer_receipts WHERE round_id=? AND generation=? "
            "AND json_extract(receipt,'$.actionId')=? AND json_extract(receipt,'$.phase')='installed' "
            'ORDER BY id DESC LIMIT 512', (round_id, generation, action_id)).fetchall()


def read_subscriber_records(database, expected):
    query = {'ueId': {'$in': list(expected)}}
    names = {'auth': 'subscriptionData.authenticationData.authenticationSubscription', 'am': 'subscriptionData.provisionedData.amData', 'sm': 'subscriptionData.provisionedData.smData', 'smf': 'subscriptionData.provisionedData.smfSelectionSubscriptionData'}
    fields = {'auth': ('encPermanentKey', 'encOpcKey', 'authenticationMethod'), 'am': ('servingPlmnId', 'nssai.singleNssais'), 'sm': ('servingPlmnId', 'singleNssai', 'dnnConfigurations.internet'), 'smf': ('servingPlmnId', 'subscribedSnssaiInfos')}
    tables = {}
    for key, name in names.items():
        projection = {'_id': 0, 'ueId': 1, **{field: 1 for field in fields[key]}}
        rows = list(database[name].find(query, projection).max_time_ms(3000))
        table = defaultdict(list)
        for row in rows:
            table[row['ueId']].append(row)
        tables[key] = table
    return tables
