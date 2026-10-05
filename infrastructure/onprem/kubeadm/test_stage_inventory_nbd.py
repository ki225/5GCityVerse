"""Synthetic NBD command tests; no kernel device or guest image is opened."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import stage_inventory_nbd as nbd


class NbdInventoryTests(unittest.TestCase):
    def setUp(self):
        self.disk = Path('/toy/stage/cv5g-cp.qcow2')
        self.device = '/dev/nbd7'
        self.layout = {'partitionTable': 'msdos', 'partitions': ['/dev/sda1'],
                       'partitionGeometry': [{'part_num': 1, 'part_start': 1048576,
                                              'part_size': 4096}],
                       'filesystems': {'/dev/sda1': 'ext4'}, 'rootDevice': '/dev/sda1',
                       'rootUuid': '12345678-1234-1234-1234-123456789abc',
                       'rootLabel': 'cloudimg-rootfs'}
        self.calls = []

    def run_fake(self, *args, **_):
        self.calls.append(args)
        return b''

    def text_fake(self, *args, **_):
        if args[0] == 'blockdev':
            return '1'
        if args[0] == 'sfdisk':
            return json.dumps({'partitiontable': {'label': 'dos', 'sectorsize': 512,
                'partitions': [{'node': '/dev/nbd7p1', 'start': 2048,
                                'size': 8, 'type': '83'}]}})
        if '-s' in args and args[args.index('-s') + 1] == 'TYPE':
            return 'ext4'
        if '-s' in args and args[args.index('-s') + 1] == 'UUID':
            return self.layout['rootUuid']
        if '-s' in args and args[args.index('-s') + 1] == 'LABEL':
            return self.layout['rootLabel']
        raise AssertionError(args)

    def inspect(self, *, pid=('123', '123'), owner=True, text=None):
        with (patch.object(nbd, '_preflight'),
              patch.object(nbd, '_pid', side_effect=pid),
              patch.object(nbd, '_owner_matches', return_value=owner),
              patch.object(nbd, '_run', side_effect=self.run_fake),
              patch.object(nbd, '_text', side_effect=text or self.text_fake),
              patch.object(nbd, '_guest_contents', return_value={'fstabSha256': 'a' * 64}) as contents):
            result = nbd.inspect_nbd(self.disk, self.layout, self.device)
            return result, contents

    def test_readonly_connect_lineage_and_owned_disconnect(self):
        result, contents = self.inspect()
        self.assertEqual(result['rootUuid'], self.layout['rootUuid'])
        contents.assert_called_once_with('/dev/nbd7p1', self.layout['rootUuid'], self.layout['rootLabel'])
        self.assertEqual(self.calls[0], ('qemu-nbd', '--read-only', '--format=qcow2',
                                         '--connect=/dev/nbd7', str(self.disk)))
        self.assertEqual(self.calls[-1], ('qemu-nbd', '--disconnect', '/dev/nbd7'))

    def test_partition_drift_blocks_and_disconnects(self):
        self.layout['partitionGeometry'][0]['part_start'] += 512
        with self.assertRaisesRegex(nbd.NbdInventoryBlocked, 'lineage differs'):
            self.inspect()
        self.assertEqual(self.calls[-1], ('qemu-nbd', '--disconnect', '/dev/nbd7'))

    def test_sparse_gpt_partition_numbers_and_label(self):
        self.layout.update(partitionTable='gpt',
                           partitions=['/dev/sda1', '/dev/sda14', '/dev/sda15'],
                           partitionGeometry=[
                               {'part_num': 1, 'part_start': 3145728, 'part_size': 8192},
                               {'part_num': 14, 'part_start': 1048576, 'part_size': 4096},
                               {'part_num': 15, 'part_start': 2097152, 'part_size': 4096}],
                           filesystems={'/dev/sda1': 'ext4', '/dev/sda15': 'vfat'})
        def gpt_text(*args, **kwargs):
            if args[0] == 'sfdisk':
                return json.dumps({'partitiontable': {'label': 'gpt', 'sectorsize': 512,
                    'partitions': [{'node': '/dev/nbd7p14', 'start': 2048, 'size': 8},
                                   {'node': '/dev/nbd7p15', 'start': 4096, 'size': 8},
                                   {'node': '/dev/nbd7p1', 'start': 6144, 'size': 16}]}})
            if args[0] == 'blkid' and args[-1].endswith('p14'):
                return None
            if args[0] == 'blkid' and args[-1].endswith('p15'):
                return 'vfat' if args[args.index('-s') + 1] == 'TYPE' else None
            return self.text_fake(*args, **kwargs)
        result, contents = self.inspect(text=gpt_text)
        self.assertEqual(result['partitions'], self.layout['partitions'])
        contents.assert_called_once_with('/dev/nbd7p1', self.layout['rootUuid'], self.layout['rootLabel'])

    def test_unknown_owner_blocks_without_disconnecting_it(self):
        with self.assertRaisesRegex(nbd.NbdInventoryBlocked, 'owner/read-only proof'):
            self.inspect(owner=False)
        self.assertNotIn(('qemu-nbd', '--disconnect', '/dev/nbd7'), self.calls)

    def test_invalid_device_fails_before_kernel_access(self):
        with self.assertRaisesRegex(nbd.NbdInventoryBlocked, 'preloaded, unused'):
            nbd._preflight('/dev/nbd7;rm')

    def test_debugfs_octal_mode_without_leading_zero(self):
        listing = (b'/437/120777/0/0/dbus-org.freedesktop.resolve1.service/44/\n'
                   b'/438/040755/0/0/multi-user.target.wants//\n'
                   b'/439/100644/0/0/custom.service/12/\n')
        with patch.object(nbd, '_stat', return_value=('directory', 0, None)), patch.object(
                nbd, '_debug', return_value=listing):
            result = nbd._listdir('/dev/nbd7p1', '/etc/systemd/system')
        self.assertEqual(result, {'dbus-org.freedesktop.resolve1.service': '012',
                                  'multi-user.target.wants': '040', 'custom.service': '010'})

    @unittest.skipUnless(os.name == 'posix', 'POSIX proc symlinks required')
    def test_host_namespace_pid_maps_to_unique_visible_qemu_with_fds(self):
        with tempfile.TemporaryDirectory() as root:
            proc = Path(root)
            visible = proc / '25448'
            fds = visible / 'fd'
            fds.mkdir(parents=True)
            (visible / 'cmdline').write_bytes(b'qemu-nbd\0--read-only\0--format=qcow2\0'
                b'--connect=/dev/nbd7\0/toy/stage/cv5g-cp.qcow2\0')
            (visible / 'exe').symlink_to('/usr/bin/qemu-nbd')
            (fds / '5').symlink_to(self.disk)
            (fds / '12').symlink_to(self.device)
            with patch.object(nbd, 'PROC_ROOT', proc), patch.object(nbd, '_pid', return_value='31340'):
                self.assertTrue(nbd._owner_matches('31340', self.disk, self.device))
                (fds / '5').unlink()
                self.assertFalse(nbd._owner_matches('31340', self.disk, self.device))


if __name__ == '__main__':
    unittest.main()
