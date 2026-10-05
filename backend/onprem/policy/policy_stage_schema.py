"""Default-OFF empty stage-owner SQLite schema; no live journal integration.

Version 1 contains no historical rows. A future adapter must add typed
predecessor validation before it may share an owner with policy or traffic.
"""

import os
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile

from backend.onprem.policy.policy import PolicyBlocked


SCHEMA_VERSION = 1
APPLICATION_ID = 0x43565331  # CVS1; distinct from reviewed148 storage.
TABLES = {
    'policy_actions': (
        'CREATE TABLE policy_actions (id TEXT PRIMARY KEY,record TEXT NOT NULL)',
        [('id', 'TEXT', 0, None, 1), ('record', 'TEXT', 1, None, 0)],
    ),
    'policy_stage_traffic_raw': (
        'CREATE TABLE policy_stage_traffic_raw (stage_id TEXT PRIMARY KEY,binding_sha TEXT NOT NULL,raw_sha TEXT NOT NULL,raw_json TEXT NOT NULL)',
        [('stage_id', 'TEXT', 0, None, 1), ('binding_sha', 'TEXT', 1, None, 0),
         ('raw_sha', 'TEXT', 1, None, 0), ('raw_json', 'TEXT', 1, None, 0)],
    ),
}


def _need(condition):
    if not condition:
        raise PolicyBlocked('policy.stage_owner_schema')


def _compact(sql):
    return ''.join(sql.split()).lower()


def _target(path):
    requested = Path(path)
    _need(requested.is_absolute() and '..' not in requested.parts
          and not requested.is_symlink())
    resolved = requested.resolve(strict=False)
    _need(resolved == requested)  # Also rejects aliases through parent directories.
    return requested


def _no_sidecars(target):
    _need(all(not os.path.lexists(str(target) + suffix)
              for suffix in ('-wal', '-shm', '-journal')))


def _validate(db):
    _need(db.execute('PRAGMA user_version').fetchone()[0] == SCHEMA_VERSION
          and db.execute('PRAGMA application_id').fetchone()[0] == APPLICATION_ID)
    objects = db.execute('SELECT type,name,tbl_name,sql FROM sqlite_master').fetchall()
    expected = {('table', name, name) for name in TABLES}
    expected |= {('index', 'sqlite_autoindex_' + name + '_1', name) for name in TABLES}
    _need(len(objects) == len(expected)
          and {(kind, name, owner) for kind, name, owner, _ in objects} == expected)
    for name, (statement, columns) in TABLES.items():
        definition = next(sql for kind, ident, _, sql in objects
                          if kind == 'table' and ident == name)
        _need(type(definition) is str and _compact(definition) == _compact(statement))
        details = db.execute('PRAGMA table_xinfo(' + name + ')').fetchall()
        _need([(r[1], r[2], r[3], r[4], r[5]) for r in details] == columns
              and all(r[0] == i and r[6] == 0 for i, r in enumerate(details)))
        index = 'sqlite_autoindex_' + name + '_1'
        _need(db.execute('PRAGMA index_list(' + name + ')').fetchall()
              == [(0, index, 1, 'pk', 0)]
              and db.execute('PRAGMA index_info(' + index + ')').fetchall()
              == [(0, 0, columns[0][0])])
        _need(db.execute('SELECT 1 FROM ' + name + ' LIMIT 1').fetchone() is None)


def validate_empty_owner(path):
    """Read-only exact schema check; no migrations or historical-row trust."""
    target = _target(path)
    _need(target.is_file())
    _no_sidecars(target)
    try:
        with closing(sqlite3.connect(target.as_uri() + '?mode=ro', uri=True)) as db:
            db.execute('PRAGMA query_only=ON')
            _validate(db)
    except (sqlite3.Error, OSError, TypeError, ValueError) as error:
        raise PolicyBlocked('policy.stage_owner_schema') from error
    _no_sidecars(target)
    return {'schemaVersion': SCHEMA_VERSION, 'applicationId': APPLICATION_ID,
            'empty': True}


def create_empty_owner(path, *, enabled=False):
    """Build and validate privately, then publish only if target is absent."""
    _need(enabled is True)
    target = _target(path)
    _need(target.parent.is_dir() and not target.exists())
    _no_sidecars(target)
    temporary = None
    published = False
    validated = False
    identity = None
    try:
        handle, name = tempfile.mkstemp(prefix='.stage-owner-', suffix='.sqlite',
                                         dir=target.parent)
        temporary = Path(name)
        os.close(handle)
        with closing(sqlite3.connect(temporary)) as db:
            with db:
                db.execute('BEGIN IMMEDIATE')
                for statement, _ in TABLES.values():
                    db.execute(statement)
                db.execute('PRAGMA user_version=' + str(SCHEMA_VERSION))
                db.execute('PRAGMA application_id=' + str(APPLICATION_ID))
                _validate(db)
        validate_empty_owner(temporary)
        # Same-directory hard link is an atomic no-overwrite publication.
        _no_sidecars(target)
        identity = os.stat(temporary, follow_symlinks=False)
        os.link(temporary, target)
        published = True
        result = validate_empty_owner(target)
        validated = True
        return result
    except (sqlite3.Error, OSError, TypeError, ValueError) as error:
        raise PolicyBlocked('policy.stage_owner_schema') from error
    finally:
        if published and not validated:
            try:
                current = os.stat(target, follow_symlinks=False)
            except FileNotFoundError:
                current = None
            if current is not None and (current.st_dev, current.st_ino) == (identity.st_dev, identity.st_ino):
                target.unlink()
        if temporary is not None:
            temporary.unlink(missing_ok=True)
