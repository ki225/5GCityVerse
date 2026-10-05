"""External path-alias refusal checks for the separate empty owner schema."""

import os
from pathlib import Path

import pytest

from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.policy import policy_stage_schema as schema
from backend.onprem.policy.policy_stage_schema import create_empty_owner, validate_empty_owner


def test_symlink_destination_cannot_redirect_empty_owner_creation(tmp_path):
    destination = tmp_path / 'requested.sqlite'
    outside = tmp_path / 'elsewhere'
    outside.mkdir()
    actual = outside / 'redirected.sqlite'
    try:
        os.symlink(actual, destination)
    except (OSError, NotImplementedError) as error:
        pytest.skip(f'symlink creation unavailable: {type(error).__name__}')
    with pytest.raises(PolicyBlocked):
        create_empty_owner(destination, enabled=True)
    assert destination.is_symlink()
    assert not actual.exists()


def test_symlink_alias_cannot_validate_an_existing_owner(tmp_path):
    actual = tmp_path / 'actual.sqlite'
    create_empty_owner(actual, enabled=True)
    alias = tmp_path / 'alias.sqlite'
    try:
        os.symlink(actual, alias)
    except (OSError, NotImplementedError) as error:
        pytest.skip(f'symlink creation unavailable: {type(error).__name__}')
    with pytest.raises(PolicyBlocked):
        validate_empty_owner(alias)


@pytest.mark.parametrize('suffix', ['-wal', '-shm', '-journal'])
def test_sidecar_files_block_empty_owner_validation(tmp_path, suffix):
    actual = tmp_path / 'actual.sqlite'
    create_empty_owner(actual, enabled=True)
    sidecar = Path(str(actual) + suffix)
    sidecar.write_bytes(b'unreviewed journal data')
    with pytest.raises(PolicyBlocked):
        validate_empty_owner(actual)


def test_failed_post_publish_validation_leaves_no_owner(tmp_path, monkeypatch):
    destination = tmp_path / 'stage.sqlite'
    original = schema.validate_empty_owner
    def reject_published(path):
        if Path(path) == destination:
            raise PolicyBlocked('injected post-link failure')
        return original(path)
    monkeypatch.setattr(schema, 'validate_empty_owner', reject_published)
    with pytest.raises(PolicyBlocked):
        create_empty_owner(destination, enabled=True)
    assert not destination.exists()
