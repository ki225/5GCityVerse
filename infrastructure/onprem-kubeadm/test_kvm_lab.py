import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import hashlib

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
