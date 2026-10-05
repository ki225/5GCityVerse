import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import hashlib
import json

import kvm_lab
from kvm_lab import cloud_config


class CloudInitRegressionTests(unittest.TestCase):
    def test_capture_key_secret_is_immutable_exact_and_never_accepts_placeholder(self):
        key = bytes(range(32))
        document = kvm_lab.capture_key_document(key)
        self.assertTrue(document['immutable'])
        self.assertEqual(document['metadata']['namespace'], 'free5gc-onprem')
        self.assertEqual(document['metadata']['labels']['cityverse.io/lifecycle'],
                         'explicit-commissioning')
        self.assertEqual(kvm_lab.base64.b64decode(document['data']['key']), key)
        for invalid in (b'', b'placeholder', b'x' * 31, b'x' * 33, 'x' * 32):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                kvm_lab.capture_key_document(invalid)

    def test_three_vm_shape_preserves_retained_guest_network_slots(self):
        self.assertEqual([name for name, _, _, _ in kvm_lab.NODES],
                         ['cv5g-cp', 'cv5g-upf', 'cv5g-ran'])
        self.assertEqual(kvm_lab.NODE_SLOTS,
                         {'cv5g-cp': 1, 'cv5g-upf': 3, 'cv5g-ran': 4})

    def test_kubelet_configuration_is_noninteractive_and_version_pinned(self):
        config = cloud_config('test', 11, 'ssh-ed25519 test')
        kubelet = next(x for x in config['write_files'] if x['path'] == '/etc/default/kubelet')
        self.assertTrue(kubelet['defer'])
        install = config['runcmd'][-1][2]
        self.assertIn('DEBIAN_FRONTEND=noninteractive', install)
        self.assertIn('Dpkg::Options::=--force-confold', install)
        for package in ('kubelet', 'kubeadm', 'kubectl'):
            self.assertIn(package + '=1.34.12-1.1', install)
        self.assertEqual(kubelet['content'], 'KUBELET_EXTRA_ARGS=--node-ip=192.168.240.11\n')


class LabOwnerRegressionTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cache = self.root / 'lab'
        self.cache.mkdir()
        self.proc = self.root / 'proc'
        self.proc.mkdir()
        self.meminfo = self.root / 'meminfo'
        self.meminfo.write_text('MemAvailable: 16777216 kB\n')
        for target, value in (('CACHE', self.cache), ('PROC_ROOT', self.proc),
                              ('MEMINFO', self.meminfo)):
            patcher = patch.object(kvm_lab, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def process(self, pid, argv):
        folder = self.proc / str(pid)
        folder.mkdir()
        (folder / 'cmdline').write_bytes(b'\x00'.join(x.encode() for x in argv) + b'\x00')

    def guest_files(self, name):
        for suffix in ('.qcow2', '-user.yaml', '-meta.yaml', '-network.yaml', '-seed.img'):
            (self.cache / (name + suffix)).write_bytes(('original-' + suffix).encode())

    def retained_manifest(self):
        guests = {}
        for name, _, _, _ in kvm_lab.NODES:
            self.guest_files(name)
            guests[name] = {
                'diskSha256': hashlib.sha256((self.cache / (name + '.qcow2')).read_bytes()).hexdigest(),
                'seedSha256': hashlib.sha256((self.cache / (name + '-seed.img')).read_bytes()).hexdigest(),
            }
        manifest = self.root / 'reviewed-identity.json'
        manifest.write_text(json.dumps({'schemaVersion': 'cityverse.kvm-retained-identity/v1',
                                        'guests': guests}, sort_keys=True))
        return manifest, hashlib.sha256(manifest.read_bytes()).hexdigest()

    def recovery_sources(self):
        manifest, _ = self.retained_manifest()
        content = json.loads(manifest.read_text())
        backing = self.cache / 'jammy.img'
        backing.write_bytes(b'reviewed-backing-image')
        content['schemaVersion'] = 'cityverse.kvm-recovery-sources/v1'
        content['backing'] = {'sha256': hashlib.sha256(backing.read_bytes()).hexdigest()}
        manifest.write_text(json.dumps(content, sort_keys=True))
        return manifest, hashlib.sha256(manifest.read_bytes()).hexdigest()

    def test_recovery_overlay_dry_run_is_read_only_and_never_invokes_qemu(self):
        manifest, sha = self.recovery_sources()
        before = {path: path.read_bytes() for path in self.cache.iterdir()}
        with patch.object(kvm_lab, '_qemu_img') as image, \
             patch.object(kvm_lab, 'run') as run, \
             patch.object(kvm_lab, 'prepare_network') as network, \
             patch.object(kvm_lab, 'firewall') as firewall, \
             patch.object(kvm_lab.subprocess, 'Popen') as spawn:
            plan = kvm_lab.prepare_recovery_overlays(manifest, sha, 'review-263')
        self.assertFalse(plan['startupAuthorized'])
        self.assertEqual(plan['isolatedBoot']['state'], 'not_authorized')
        self.assertEqual(before, {path: path.read_bytes() for path in self.cache.iterdir()})
        self.assertFalse((self.cache / 'recovery-overlays').exists())
        for action in (image, run, network, firewall, spawn):
            action.assert_not_called()

    def test_recovery_overlay_apply_is_disabled_before_any_host_side_effect(self):
        manifest, sha = self.recovery_sources()
        before = {path: path.read_bytes() for path in self.cache.iterdir()}
        with patch.object(kvm_lab, '_qemu_img') as image, \
             patch.object(kvm_lab, '_assert_recovery_guests_off') as processes, \
             patch.object(kvm_lab, 'run') as run, \
             patch.object(kvm_lab, 'prepare_network') as network, \
             patch.object(kvm_lab, 'firewall') as firewall, \
             patch.object(kvm_lab.subprocess, 'Popen') as spawn:
            with self.assertRaisesRegex(SystemExit, 'no verified source snapshot and path-pinning'):
                kvm_lab.prepare_recovery_overlays(manifest, sha, 'review-263', apply=True)
        self.assertEqual(before, {path: path.read_bytes() for path in self.cache.iterdir()})
        self.assertFalse((self.cache / 'recovery-overlays').exists())
        for action in (image, processes, run, network, firewall, spawn):
            action.assert_not_called()

    def test_recovery_overlay_apply_rejects_even_when_root_is_swapped_to_symlink(self):
        manifest, sha = self.recovery_sources()
        outside = self.root / 'outside'
        outside.mkdir()
        overlay_root = self.cache / 'recovery-overlays'
        # Mock the link state because Windows test runners may lack symlink rights.
        original_is_symlink = Path.is_symlink
        def swapped(path):
            return path == overlay_root or original_is_symlink(path)
        with patch.object(Path, 'is_symlink', swapped), patch.object(kvm_lab, '_qemu_img') as image:
            with self.assertRaisesRegex(SystemExit, 'apply blocked'):
                kvm_lab.prepare_recovery_overlays(manifest, sha, 'review-263', apply=True)
            image.assert_not_called()
        self.assertEqual(list(outside.iterdir()), [])
        self.assertFalse(overlay_root.exists())

    def test_retained_identity_exact_read_only_three_guest_check(self):
        manifest, sha = self.retained_manifest()
        before = {path: path.read_bytes() for path in self.cache.iterdir()}
        with patch.object(kvm_lab, 'run') as run, \
             patch.object(kvm_lab, 'prepare_network') as network, \
             patch.object(kvm_lab.subprocess, 'Popen') as spawn:
            receipt = kvm_lab.verify_retained_identity(manifest, sha)
        self.assertEqual(set(receipt['guests']), {'cv5g-cp', 'cv5g-upf', 'cv5g-ran'})
        self.assertFalse(receipt['startupAuthorized'])
        self.assertEqual(receipt['workloadFence'], 'unverified')
        self.assertEqual(before, {path: path.read_bytes() for path in self.cache.iterdir()})
        run.assert_not_called()
        network.assert_not_called()
        spawn.assert_not_called()

    def test_recovery_preboot_never_creates_disk_starts_vm_or_accepts_network(self):
        manifest, sha = self.retained_manifest()
        before = {path: path.read_bytes() for path in self.cache.iterdir()}
        with patch.object(kvm_lab, 'create') as create, \
             patch.object(kvm_lab, 'run') as run, \
             patch.object(kvm_lab, 'prepare_network') as network, \
             patch.object(kvm_lab, 'firewall') as firewall, \
             patch.object(kvm_lab.subprocess, 'Popen') as spawn:
            with self.assertRaisesRegex(SystemExit, 'no independently verified no-workload'):
                kvm_lab.recovery_preboot(manifest, sha)
        self.assertEqual(before, {path: path.read_bytes() for path in self.cache.iterdir()})
        for action in (create, run, network, firewall, spawn):
            action.assert_not_called()

    def test_retained_identity_missing_or_drifted_input_fails_closed(self):
        manifest, sha = self.retained_manifest()
        (self.cache / 'cv5g-ran-seed.img').unlink()
        with self.assertRaisesRegex(SystemExit, 'missing or linked'):
            kvm_lab.verify_retained_identity(manifest, sha)
        (self.cache / 'cv5g-ran-seed.img').write_bytes(b'drift')
        with self.assertRaisesRegex(SystemExit, 'identity drift'):
            kvm_lab.verify_retained_identity(manifest, sha)
        with self.assertRaisesRegex(SystemExit, 'manifest SHA256 drift'):
            kvm_lab.verify_retained_identity(manifest, '0' * 64)

    def test_retained_identity_rejects_incomplete_guest_set_and_symlink(self):
        manifest, _ = self.retained_manifest()
        content = json.loads(manifest.read_text())
        del content['guests']['cv5g-ran']
        manifest.write_text(json.dumps(content))
        sha = hashlib.sha256(manifest.read_bytes()).hexdigest()
        with self.assertRaisesRegex(SystemExit, 'guest set invalid'):
            kvm_lab.verify_retained_identity(manifest, sha)
        # Windows test runners often lack the privilege to create symlinks.
        with patch.object(Path, 'is_symlink', return_value=True):
            with self.assertRaisesRegex(SystemExit, 'missing or linked'):
                kvm_lab.verify_retained_identity(manifest, sha)

    def vm_owner(self, name, pid):
        pidfile = self.cache / (name + '.pid')
        disk = self.cache / (name + '.qcow2')
        pidfile.write_text(str(pid))
        self.process(pid, ['qemu-system-x86_64', '-name', name, '-pidfile', str(pidfile),
                           '-drive', 'file=' + str(disk) + ',if=virtio,format=qcow2'])
        return pidfile

    def test_stale_or_reused_vm_pid_refuses_before_network_and_files(self):
        for name, _, _, _ in kvm_lab.NODES:
            self.guest_files(name)
        (self.cache / 'cv5g-upf.pid').write_text('3054')
        self.process(3054, ['/usr/bin/containerd'])
        with patch.object(kvm_lab.os, 'geteuid', return_value=0, create=True), \
             patch.object(kvm_lab, 'prepare_network') as network:
            with self.assertRaisesRegex(SystemExit, 'belongs to another process'):
                kvm_lab.create()
            network.assert_not_called()
        self.assertEqual((self.cache / 'cv5g-upf.pid').read_text(), '3054')

    def test_memory_gate_refuses_all_pending_guests_before_network(self):
        for name, _, _, _ in kvm_lab.NODES:
            self.guest_files(name)
        self.meminfo.write_text('MemAvailable: 10000000 kB\n')
        with patch.object(kvm_lab.os, 'geteuid', return_value=0, create=True), \
             patch.object(kvm_lab, 'prepare_network') as network:
            with self.assertRaisesRegex(SystemExit, 'insufficient WSL MemAvailable'):
                kvm_lab.create()
            network.assert_not_called()

    def test_unclaimed_qemu_disk_refuses_duplicate_launch(self):
        for name, _, _, _ in kvm_lab.NODES:
            self.guest_files(name)
        disk = self.cache / 'cv5g-cp.qcow2'
        self.process(400, ['qemu-system-x86_64', '-drive',
                           'file=' + str(disk) + ',if=virtio,format=qcow2'])
        with self.assertRaisesRegex(SystemExit, 'unclaimed lab VM disk owner'):
            kvm_lab.preflight_create()

    def test_exact_vm_owner_and_existing_guest_files_preserved(self):
        for number, (name, _, _, _) in enumerate(kvm_lab.NODES, 100):
            self.guest_files(name)
            self.vm_owner(name, number)
        image = self.cache / 'jammy.img'
        image.write_bytes(b'fixture-cloud-image')
        (self.cache / 'SHA256SUMS').write_text(
            hashlib.sha256(image.read_bytes()).hexdigest() + ' jammy-server-cloudimg-amd64.img\n')
        (self.cache / 'id_ed25519').write_bytes(b'fixture-key')
        (self.cache / 'id_ed25519.pub').write_text('fixture-public-key')
        before = {(name, suffix): (self.cache / (name + suffix)).read_bytes()
                  for name, _, _, _ in kvm_lab.NODES
                  for suffix in ('-user.yaml', '-meta.yaml', '-network.yaml', '-seed.img')}
        with patch.object(kvm_lab.os, 'geteuid', return_value=0, create=True), \
             patch.object(kvm_lab, 'prepare_network'), \
             patch.object(kvm_lab, 'run') as run:
            kvm_lab.create()
            run.assert_not_called()
        self.assertEqual(before, {(name, suffix): (self.cache / (name + suffix)).read_bytes()
                                  for name, suffix in before})

    def test_reused_relay_pid_refuses_without_spawn_or_signal(self):
        (self.cache / 'api-relay.pid').write_text('3147')
        self.process(3147, ['/usr/bin/kubelet'])
        with patch.object(kvm_lab.subprocess, 'Popen') as spawn, \
             patch.object(kvm_lab.os, 'kill') as kill:
            with self.assertRaisesRegex(SystemExit, 'belongs to another process'):
                kvm_lab.start_relay()
            with self.assertRaisesRegex(SystemExit, 'belongs to another process'):
                kvm_lab.stop_lab()
            spawn.assert_not_called()
            kill.assert_not_called()

    def test_relay_target_must_exist_before_spawn(self):
        with patch.object(kvm_lab.socket, 'socket'), \
             patch.object(kvm_lab.socket, 'create_connection', side_effect=OSError), \
             patch.object(kvm_lab.subprocess, 'Popen') as spawn:
            with self.assertRaisesRegex(SystemExit, 'target unavailable'):
                kvm_lab.start_relay()
            spawn.assert_not_called()

    def test_relay_port_collision_refuses_before_spawn(self):
        with patch.object(kvm_lab.socket, 'socket') as socket_factory, \
             patch.object(kvm_lab.subprocess, 'Popen') as spawn:
            socket_factory.return_value.__enter__.return_value.bind.side_effect = OSError()
            with self.assertRaisesRegex(SystemExit, 'port already owned'):
                kvm_lab.start_relay()
            spawn.assert_not_called()

    def test_stop_rejects_reused_vm_pid_before_any_shutdown(self):
        (self.cache / 'cv5g-upf.pid').write_text('3054')
        self.process(3054, ['/usr/bin/containerd'])
        with patch.object(kvm_lab, 'ssh_node') as ssh:
            with self.assertRaisesRegex(SystemExit, 'belongs to another process'):
                kvm_lab.stop_lab()
            ssh.assert_not_called()


if __name__ == '__main__':
    unittest.main()
