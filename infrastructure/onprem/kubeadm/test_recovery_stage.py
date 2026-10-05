"""Toy qcow2 only: never point these tests at retained lab images."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import kvm_lab
import recovery_stage


@unittest.skipUnless(os.name == 'posix', 'POSIX file descriptors required')
class RecoveryStageToyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cache = self.root / 'cache'
        self.cache.mkdir()
        self.stage = self.root / 'stage'
        self.stage.mkdir(mode=0o700)
        self.proc = self.root / 'proc'
        self.proc.mkdir()
        self.patches = [patch.object(kvm_lab, 'CACHE', self.cache),
                        patch.object(kvm_lab, 'PROC_ROOT', self.proc)]
        for item in self.patches:
            item.start()
            self.addCleanup(item.stop)
        self._qemu('create', '-f', 'qcow2', str(self.cache / 'jammy.img'), '1M')
        guests = {}
        for name, _, _, _ in kvm_lab.NODES:
            disk = self.cache / (name + '.qcow2')
            self._qemu('create', '-f', 'qcow2', '-F', 'qcow2', '-b',
                       str(self.cache / 'jammy.img'), str(disk))
            seed = self.cache / (name + '-seed.img')
            seed.write_bytes(('seed-' + name).encode())
            guests[name] = {'diskSha256': self._sha(disk), 'seedSha256': self._sha(seed)}
        self.manifest = self.root / 'reviewed.json'
        self.manifest.write_text(json.dumps({
            'schemaVersion': 'cityverse.kvm-recovery-sources/v1',
            'backing': {'sha256': self._sha(self.cache / 'jammy.img')},
            'guests': guests}, sort_keys=True))
        self.reviewed = self._sha(self.manifest)
        self.before = {path.name: self._sha(path) for path in self.cache.iterdir()}

    def _qemu(self, *args):
        subprocess.run(['qemu-img', *args], check=True, capture_output=True)

    def _sha(self, path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def test_stage_copies_rebases_and_creates_three_unbootable_overlays(self):
        receipt = recovery_stage.stage_recovery_overlays(
            self.manifest, self.reviewed, 'toy-1', self.stage)
        self.assertFalse(receipt['startupAuthorized'])
        self.assertEqual(receipt['network'], 'no-NIC')
        self.assertEqual(set(receipt['overlays']), {name for name, _, _, _ in kvm_lab.NODES})
        target = self.stage / 'toy-1'
        for name, _, _, _ in kvm_lab.NODES:
            disk = target / (name + '.qcow2')
            overlay = target / (name + '-overlay.qcow2')
            info = json.loads(subprocess.check_output(['qemu-img', 'info', '--output=json', str(disk)]))
            over_info = json.loads(subprocess.check_output(['qemu-img', 'info', '--output=json', str(overlay)]))
            self.assertEqual(info['backing-filename'], 'jammy.img')
            self.assertEqual(over_info['backing-filename'], name + '.qcow2')
        self.assertEqual(self.before, {path.name: self._sha(path) for path in self.cache.iterdir()})

    def test_partial_copy_fails_without_rebase_or_receipt(self):
        def partial(source_fd, target_fd, filename, expected):
            fd = os.open(filename, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=target_fd)
            os.write(fd, b'partial')
            os.close(fd)
            raise SystemExit('simulated partial copy')
        with patch.object(recovery_stage, '_copy_pinned', side_effect=partial), \
             patch.object(recovery_stage, '_image') as image:
            with self.assertRaisesRegex(SystemExit, 'partial copy'):
                recovery_stage.stage_recovery_overlays(self.manifest, self.reviewed, 'toy-2', self.stage)
            image.assert_not_called()
        self.assertFalse((self.stage / 'toy-2/staging-receipt.json').exists())
        self.assertEqual(self.before, {path.name: self._sha(path) for path in self.cache.iterdir()})

    def test_source_drift_during_copy_fails_before_qemu(self):
        original = recovery_stage._copy_pinned
        def drift(source_fd, target_fd, filename, expected):
            if filename == 'jammy.img':
                (self.cache / filename).write_bytes(b'drift')
            return original(source_fd, target_fd, filename, expected)
        with patch.object(recovery_stage, '_copy_pinned', side_effect=drift), \
             patch.object(recovery_stage, '_image') as image:
            with self.assertRaisesRegex(SystemExit, 'changed while copied'):
                recovery_stage.stage_recovery_overlays(self.manifest, self.reviewed, 'toy-3', self.stage)
            image.assert_not_called()
        self.assertFalse((self.stage / 'toy-3/staging-receipt.json').exists())

    def test_symlink_stage_root_and_existing_target_fail_before_copy(self):
        linked = self.root / 'linked'
        linked.symlink_to(self.stage, target_is_directory=True)
        with patch.object(recovery_stage, '_copy_pinned') as copy:
            with self.assertRaises(OSError):
                recovery_stage.stage_recovery_overlays(self.manifest, self.reviewed, 'toy-4', linked)
            copy.assert_not_called()
        (self.stage / 'toy-4').mkdir()
        with patch.object(recovery_stage, '_copy_pinned') as copy:
            with self.assertRaises(FileExistsError):
                recovery_stage.stage_recovery_overlays(self.manifest, self.reviewed, 'toy-4', self.stage)
            copy.assert_not_called()

    def test_ancestor_swap_after_fd_open_cannot_redirect_backing_or_publish_receipt(self):
        original = recovery_stage._image
        moved = self.root / 'moved-stage'
        outside = self.root / 'outside'
        outside.mkdir()
        calls = []
        def swap(target_fd, *args):
            if not calls:
                self.stage.rename(moved)
                self.stage.symlink_to(outside, target_is_directory=True)
            calls.append(args)
            return original(target_fd, *args)
        with patch.object(recovery_stage, '_image', side_effect=swap):
            with self.assertRaisesRegex(SystemExit, 'path changed or linked'):
                recovery_stage.stage_recovery_overlays(self.manifest, self.reviewed, 'toy-5', self.stage)
        self.assertTrue(any(args[0] == 'rebase' and args[args.index('-b') + 1] == 'jammy.img'
                            for args in calls))
        self.assertFalse((moved / 'toy-5/staging-receipt.json').exists())
        self.assertEqual(list(outside.iterdir()), [])
        self.assertEqual(self.before, {path.name: self._sha(path) for path in self.cache.iterdir()})

    def test_receipt_short_writes_are_completed_and_read_back(self):
        original = os.write
        short_writes = []
        def short(fd, data):
            path = os.readlink('/proc/self/fd/' + str(fd))
            if path.endswith('/.staging-receipt.json.tmp'):
                short_writes.append(len(data))
                return original(fd, data[:1])
            return original(fd, data)
        with patch.object(recovery_stage.os, 'write', side_effect=short):
            receipt = recovery_stage.stage_recovery_overlays(
                self.manifest, self.reviewed, 'toy-6', self.stage)
        self.assertGreater(len(short_writes), 1)
        persisted = json.loads((self.stage / 'toy-6/staging-receipt.json').read_text())
        self.assertEqual(persisted, receipt)


if __name__ == '__main__':
    unittest.main()
