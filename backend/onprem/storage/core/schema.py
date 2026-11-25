"""Table existence, schema creation and compare-and-swap updates.

Fresh databases are the only supported start (no migrations), so schema
creation is just executing the current DDL.
"""
import re

_IDENTIFIER = re.compile(r'[a-z_][a-z0-9_]*')
_SCHEMAS = frozenset({'main', 'temp', 'scenario', 'population', 'intent', 'city'})


def _identifier(name):
    """Table and column names are caller constants; anything else is refused."""
    if not isinstance(name, str) or not _IDENTIFIER.fullmatch(name):
        raise ValueError('Unsafe SQL identifier')
    return name


def table_exists(db, name, schema='main'):
    if schema not in _SCHEMAS:
        raise ValueError('Unknown database schema')
    return db.execute(f"SELECT 1 FROM {schema}.sqlite_master WHERE type='table' AND name=?",
                      (name,)).fetchone() is not None


def ensure_schema(db, ddl):
    """Execute each DDL statement; statements must be idempotent (IF NOT EXISTS)."""
    for statement in ddl:
        db.execute(statement)


def cas_update(db, table, values, where, *, revision=None, bump=True, conflict):
    """UPDATE one row guarded by ``where`` and optionally by its ``revision``.

    A rowcount other than one raises ``conflict(message)``. ``bump`` increments
    the revision column in the same statement. Identifiers must be constants.
    """
    _identifier(table)
    assignments = [f'{_identifier(key)}=?' for key in values]
    parameters = list(values.values())
    if bump and revision is not None:
        assignments.append('revision=revision+1')
    conditions = [f'{_identifier(key)}=?' for key in where]
    parameters.extend(where.values())
    if revision is not None:
        conditions.append('revision=?')
        parameters.append(revision)
    cursor = db.execute(f'UPDATE {table} SET {", ".join(assignments)} WHERE {" AND ".join(conditions)}',
                        parameters)
    if cursor.rowcount != 1:
        raise conflict(f'{table} update conflict')
