"""Execution-state record helpers; callers retain their connection and transaction boundaries."""
from backend.onprem.storage.sql.runtime import Query


def prepare_path(path):
    path.parent.mkdir(parents=True, exist_ok=True)


def execute(db, query, parameters=()):
    if type(query) is not Query:
        raise TypeError('Fixed runtime record query required')
    return db.execute(query.value, parameters)


def recovery_record(db, table, generation):
    queries = {
        'ue_host_state_loss_reconciliations': 'SELECT 1 FROM ue_host_state_loss_reconciliations WHERE generation_id=?',
        'ue_exceptional_recoveries': 'SELECT 1 FROM ue_exceptional_recoveries WHERE generation_id=?',
    }
    if table not in queries:
        raise ValueError('Unknown recovery journal')
    return db.execute(queries[table], (generation,))


def resident_connection_scope(db, owner, generation):
    """Read the selected resident plan and competing owners on the caller's scope."""
    selected = db.execute(
        'SELECT record FROM city_resident_native WHERE owner=? AND generation=?',
        (owner, generation)).fetchone()
    neighbours = db.execute(
        "SELECT record FROM city_resident_native WHERE owner!=? AND generation=? AND phase!='released'",
        (owner, generation)).fetchall()
    return selected, neighbours
