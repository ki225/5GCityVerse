"""Toy receipts and fake process inventory; these tests never start QEMU."""
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from infrastructure.onprem.kubeadm import isolated_boot as boot


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':')).encode()


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def toy():
    with tempfile.TemporaryDirectory(dir=Path.cwd() / '.tmp') as directory:
        workspace = Path(directory)
        proc = workspace / 'proc'
        proc.mkdir()
        rows = {}
        for name in boot.NAMES:
            disk, seed, stage_image, masked = (workspace / (name + suffix) for suffix in
                                                ('.source', '.seed', '.stage', '.masked'))
            disk.write_bytes((name + '-source').encode())
            seed.write_bytes((name + '-seed').encode())
            stage_image.write_bytes((name + '-stage').encode())
            masked.write_bytes((name + '-masked').encode())
            mask = {'schemaVersion': 'cityverse.offline-mask-reviewed/v1',
                    'sourceSha256': sha(disk), 'stageSha256': sha(stage_image),
                    'maskedImageSha256': sha(masked),
                    'maskedUnits': ['kubelet.service', 'containerd.service'],
                    'staticPodManifestSha256': {}, 'productionGuestSupported': True,
                    'startupAuthorized': False}
            mask_path = workspace / (name + '.mask.json')
            mask_path.write_bytes(canonical(mask))
            rows[name] = {'sourceDiskPath': str(disk), 'sourceDiskSha256': sha(disk),
                          'seedPath': str(seed), 'seedSha256': sha(seed),
                          'stageImagePath': str(stage_image), 'stageSha256': sha(stage_image),
                          'maskedImagePath': str(masked), 'maskedImageSha256': sha(masked),
                          'maskReceiptPath': str(mask_path), 'maskReceiptSha256': sha(mask_path)}
        stage_path = workspace / 'stage.json'
        stage_path.write_bytes(canonical({'schemaVersion': 'cityverse.isolated-boot-stage/v1',
                                          'guests': rows}))
        with patch.object(boot, 'PROC_ROOT', proc):
            yield workspace, stage_path, sha(stage_path), rows, proc


def enable_for(workspace, plan):
    receipt = {'schemaVersion': 'cityverse.isolated-no-nic-enable/v1',
               'guest': plan['guest'], 'reviewedStageSha256': plan['reviewedStageSha256'],
               'maskReceiptSha256': plan['maskReceiptSha256'],
               'planSha256': hashlib.sha256(canonical(plan)).hexdigest(), 'approved': True,
               'signature': 'synthetic-test-only'}
    path = workspace / 'enable.json'
    path.write_bytes(canonical(receipt))
    return path, sha(path)


def test_no_nic_plan_is_read_only_and_has_serial_monitor_readback(toy):
    workspace, stage, digest, _, _ = toy
    with patch.object(boot.subprocess, 'Popen') as spawn:
        plan = boot.plan_no_nic_boot(workspace, stage, digest, 'cv5g-cp')
    command = plan['command']
    assert command[command.index('-nic') + 1] == 'none'
    assert '-nodefaults' in command and '-no-user-config' in command
    assert not any(value in command for value in ('-netdev', '-device', '-net'))
    assert '-serial' in command and '-monitor' in command
    assert plan['startupAuthorized'] is False and plan['bootEffectVerified'] is False
    assert not (workspace / 'isolated-boot').exists()
    spawn.assert_not_called()


def test_missing_production_verifier_blocks_before_any_spawn(toy):
    workspace, stage, digest, _, _ = toy
    plan = boot.plan_no_nic_boot(workspace, stage, digest, 'cv5g-upf')
    enable, enable_sha = enable_for(workspace, plan)
    with patch.object(boot.subprocess, 'Popen') as spawn:
        with pytest.raises(boot.IsolatedBootBlocked, match='verifier not installed'):
            boot.launch_no_nic_boot(plan, stage, enable, enable_sha, workspace=workspace)
    spawn.assert_not_called()
    assert not (workspace / 'isolated-boot').exists()


def test_synthetic_verifier_only_emits_exact_no_nic_toy_command(toy):
    workspace, stage, digest, _, _ = toy
    plan = boot.plan_no_nic_boot(workspace, stage, digest, 'cv5g-ran')
    enable, enable_sha = enable_for(workspace, plan)
    verifier = SimpleNamespace(provenance_sha256='b' * 64, verify=lambda *a, **k: None)
    with patch.object(boot, 'TRUSTED_ENABLE_VERIFIER_SHA256', 'b' * 64), \
         patch.object(boot.subprocess, 'Popen', return_value=SimpleNamespace(pid=4444)) as spawn:
        result = boot.launch_no_nic_boot(plan, stage, enable, enable_sha,
                                         verifier=verifier, workspace=workspace)
    assert result['hostPid'] == 4444 and result['bootEffectVerified'] is False
    command = spawn.call_args.args[0]
    assert command == plan['command']
    assert command[command.index('-nic') + 1] == 'none'
    assert not any(value in command for value in ('-netdev', '-device', '-net'))


def test_plan_mutation_or_source_drift_cannot_reuse_approval(toy):
    workspace, stage, digest, rows, _ = toy
    plan = boot.plan_no_nic_boot(workspace, stage, digest, 'cv5g-cp')
    enable, enable_sha = enable_for(workspace, plan)
    verifier = SimpleNamespace(provenance_sha256='b' * 64, verify=lambda *a, **k: None)
    with patch.object(boot, 'TRUSTED_ENABLE_VERIFIER_SHA256', 'b' * 64), \
         patch.object(boot.subprocess, 'Popen') as spawn:
        altered = json.loads(json.dumps(plan))
        altered['command'] += ['-netdev', 'user']
        with pytest.raises(boot.IsolatedBootBlocked, match='plan or source identity drift'):
            boot.launch_no_nic_boot(altered, stage, enable, enable_sha,
                                    verifier=verifier, workspace=workspace)
        Path(rows['cv5g-cp']['maskedImagePath']).write_bytes(b'drift')
        with pytest.raises(boot.IsolatedBootBlocked, match='file identity drift'):
            boot.launch_no_nic_boot(plan, stage, enable, enable_sha,
                                    verifier=verifier, workspace=workspace)
    spawn.assert_not_called()


def test_existing_qemu_or_pid_blocks_plan(toy):
    workspace, stage, digest, _, proc = toy
    task = proc / '5610'
    task.mkdir()
    (task / 'cmdline').write_bytes(b'qemu-system-x86_64\0-name\0guest=cv5g-cp\0')
    with pytest.raises(boot.IsolatedBootBlocked, match='QEMU already running'):
        boot.plan_no_nic_boot(workspace, stage, digest, 'cv5g-cp')
    (task / 'cmdline').unlink()
    task.rmdir()
    run_dir = workspace / 'isolated-boot'
    run_dir.mkdir()
    (run_dir / 'cv5g-ran.pid').write_text('stale')
    with pytest.raises(boot.IsolatedBootBlocked, match='PID already exists'):
        boot.plan_no_nic_boot(workspace, stage, digest, 'cv5g-cp')


def test_staged_image_identity_drift_blocks_plan(toy):
    workspace, stage, digest, rows, _ = toy
    Path(rows['cv5g-upf']['stageImagePath']).write_bytes(b'drifted-stage')
    with patch.object(boot.subprocess, 'Popen') as spawn:
        with pytest.raises(boot.IsolatedBootBlocked, match='file identity drift'):
            boot.plan_no_nic_boot(workspace, stage, digest, 'cv5g-upf')
    spawn.assert_not_called()
