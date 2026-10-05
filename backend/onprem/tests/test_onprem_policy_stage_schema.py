"""Temporary SQLite tests for the separate empty stage owner; no live DB."""

import sqlite3
import os
from pathlib import Path

import pytest

from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.policy import policy_stage_schema as schema


def test_default_off_creates_nothing(tmp_path):
    path = tmp_path / 'stage.sqlite'
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path)
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path, enabled=1)
    assert not path.exists()


def test_new_empty_owner_has_exact_versioned_shape(tmp_path):
    path = tmp_path / 'stage.sqlite'
    expected = {'schemaVersion': 1, 'applicationId': schema.APPLICATION_ID,
                'empty': True}
    assert schema.create_empty_owner(path, enabled=True) == expected
    assert schema.validate_empty_owner(path) == expected
    with sqlite3.connect(path) as db:
        assert db.execute('PRAGMA user_version').fetchone()[0] == 1
        assert db.execute('PRAGMA application_id').fetchone()[0] == schema.APPLICATION_ID
        assert {(kind, name) for kind, name in db.execute(
            'SELECT type,name FROM sqlite_master')} == {
                ('table', 'policy_actions'), ('index', 'sqlite_autoindex_policy_actions_1'),
                ('table', 'policy_stage_traffic_raw'),
                ('index', 'sqlite_autoindex_policy_stage_traffic_raw_1')}


def test_existing_owner_is_never_auto_migrated(tmp_path):
    path = tmp_path / 'existing.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE unrelated (id TEXT PRIMARY KEY)')
        db.execute("INSERT INTO unrelated VALUES ('keep')")
    before = path.read_bytes()
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path, enabled=True)
    with pytest.raises(PolicyBlocked):
        schema.validate_empty_owner(path)
    assert path.read_bytes() == before


def test_existing_empty_known_owner_is_not_recreated(tmp_path):
    path = tmp_path / 'stage.sqlite'
    schema.create_empty_owner(path, enabled=True)
    before = path.read_bytes()
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path, enabled=True)
    assert path.read_bytes() == before
    assert schema.validate_empty_owner(path)['empty'] is True


def test_atomic_publish_never_overwrites_a_racing_owner(tmp_path, monkeypatch):
    path = tmp_path / 'stage.sqlite'
    original_link = os.link
    def concurrent_create(source, target):
        path.write_bytes(b'foreign owner')
        return original_link(source, target)
    monkeypatch.setattr(schema.os, 'link', concurrent_create)
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path, enabled=True)
    assert path.read_bytes() == b'foreign owner'
    assert list(tmp_path.glob('.stage-owner-*.sqlite')) == []


@pytest.mark.parametrize('suffix', ['-wal', '-shm', '-journal'])
def test_sidecars_block_existing_owner_and_new_publish(tmp_path, suffix):
    path = tmp_path / 'stage.sqlite'
    schema.create_empty_owner(path, enabled=True)
    sidecar = Path(str(path) + suffix)
    sidecar.write_bytes(b'unreviewed')
    with pytest.raises(PolicyBlocked):
        schema.validate_empty_owner(path)
    new_path = tmp_path / 'new.sqlite'
    Path(str(new_path) + suffix).write_bytes(b'unreviewed')
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(new_path, enabled=True)
    assert not new_path.exists()


def test_post_publish_rejection_removes_only_our_inode(tmp_path, monkeypatch):
    path = tmp_path / 'stage.sqlite'
    original = schema.validate_empty_owner
    def reject_target(value):
        if Path(value) == path:
            raise PolicyBlocked('injected post-publish failure')
        return original(value)
    monkeypatch.setattr(schema, 'validate_empty_owner', reject_target)
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path, enabled=True)
    assert not path.exists()
    assert list(tmp_path.glob('.stage-owner-*.sqlite')) == []


def test_post_publish_foreign_replacement_is_preserved(tmp_path, monkeypatch):
    path = tmp_path / 'stage.sqlite'
    original = schema.validate_empty_owner
    def replace_target(value):
        if Path(value) == path:
            path.unlink()  # Simulate another owner replacing the published name.
            path.write_bytes(b'foreign owner')
            raise PolicyBlocked('injected foreign replacement')
        return original(value)
    monkeypatch.setattr(schema, 'validate_empty_owner', replace_target)
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path, enabled=True)
    assert path.read_bytes() == b'foreign owner'


def test_symlink_paths_are_never_resolved_as_owner(tmp_path):
    real = tmp_path / 'real.sqlite'
    alias = tmp_path / 'alias.sqlite'
    try:
        os.symlink(real, alias)
    except (OSError, NotImplementedError):
        pytest.skip('symlink creation unavailable')
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(alias, enabled=True)
    assert not real.exists()
    schema.create_empty_owner(real, enabled=True)
    with pytest.raises(PolicyBlocked):
        schema.validate_empty_owner(alias)


def test_failed_creation_rolls_back_all_schema_objects(tmp_path, monkeypatch):
    path = tmp_path / 'stage.sqlite'
    def fail_after_ddl(_):
        raise PolicyBlocked('injected schema validation failure')
    monkeypatch.setattr(schema, '_validate', fail_after_ddl)
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path, enabled=True)
    assert not path.exists()
    assert list(tmp_path.glob('.stage-owner-*.sqlite')) == []


@pytest.mark.parametrize('fault', [
    'version_zero', 'version_unknown', 'application_id', 'extra_table',
    'extra_view', 'extra_trigger', 'extra_column', 'column_alias',
    'extra_index', 'history_policy', 'orphan_raw'])
def test_known_owner_rejects_unknown_shape_or_any_history(tmp_path, fault):
    path = tmp_path / 'stage.sqlite'
    schema.create_empty_owner(path, enabled=True)
    with sqlite3.connect(path) as db:
        if fault == 'version_zero':
            db.execute('PRAGMA user_version=0')
        elif fault == 'version_unknown':
            db.execute('PRAGMA user_version=2')
        elif fault == 'application_id':
            db.execute('PRAGMA application_id=0')
        elif fault == 'extra_table':
            db.execute('CREATE TABLE unauthorized (id TEXT)')
        elif fault == 'extra_view':
            db.execute('CREATE VIEW unauthorized AS SELECT id FROM policy_actions')
        elif fault == 'extra_trigger':
            db.execute('CREATE TRIGGER unauthorized AFTER INSERT ON policy_actions BEGIN SELECT 1; END')
        elif fault == 'extra_column':
            db.execute('ALTER TABLE policy_actions ADD COLUMN trusted TEXT')
        elif fault == 'column_alias':
            db.execute('ALTER TABLE policy_actions RENAME COLUMN id TO action_id')
        elif fault == 'extra_index':
            db.execute('CREATE INDEX unauthorized ON policy_actions(record)')
        elif fault == 'history_policy':
            db.execute("INSERT INTO policy_actions VALUES ('old','{\"state\":\"released\"}')")
        else:
            db.execute("INSERT INTO policy_stage_traffic_raw VALUES ('orphan','a','b','{}')")
    before = path.read_bytes()
    with pytest.raises(PolicyBlocked):
        schema.validate_empty_owner(path)
    assert path.read_bytes() == before


def test_unknown_nonempty_version_is_rejected_without_migration(tmp_path):
    path = tmp_path / 'unknown.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE policy_actions (id TEXT PRIMARY KEY,record TEXT NOT NULL)')
        db.execute("INSERT INTO policy_actions VALUES ('old','{}')")
        db.execute('PRAGMA user_version=9')
    before = path.read_bytes()
    with pytest.raises(PolicyBlocked):
        schema.validate_empty_owner(path)
    with pytest.raises(PolicyBlocked):
        schema.create_empty_owner(path, enabled=True)
    assert path.read_bytes() == before
