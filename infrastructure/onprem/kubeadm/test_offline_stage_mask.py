"""Root-only toy ext4/qcow2 tests; never open retained VM disks."""
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from offline_stage_mask import StageMaskError, suppress_toy_stage


def run(*args):
    subprocess.run(args, check=True, capture_output=True, text=True)


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


@unittest.skipUnless(os.name == 'posix' and os.geteuid() == 0, 'requires toy loop mount as root')
class ToyOfflineStageMaskTests(unittest.TestCase):
    def setUp(self):
        repo_tmp = Path(__file__).resolve().parents[3] / '.tmp'
        repo_tmp.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(prefix='toy-stage-mask-', dir=repo_tmp)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def fixture(self, *, existing_override=False, linked_etc=False):
        raw = self.root / 'source.raw'
        with raw.open('wb') as stream:
            stream.truncate(32 * 1024 * 1024)
        run('mkfs.ext4', '-F', '-q', str(raw))
        mountpoint = self.root / 'build-mnt'
        mountpoint.mkdir()
        run('mount', '-t', 'ext4', '-o', 'loop', str(raw), str(mountpoint))
        try:
            if linked_etc:
                (mountpoint / 'etc').symlink_to(str(self.root))
            else:
                units = mountpoint / 'etc/systemd/system'
                units.mkdir(parents=True)
                wants = units / 'multi-user.target.wants'
                wants.mkdir()
                for name in ('cityverse-amf.service', 'free5gc-smf.service', 'other-agent.service'):
                    (wants / name).symlink_to('/lib/systemd/system/' + name)
                if existing_override:
                    (units / 'kubelet.service').write_text('unsafe override\n')
        finally:
            run('umount', str(mountpoint))
            mountpoint.rmdir()
        source, stage = self.root / 'source.qcow2', self.root / 'stage.qcow2'
        run('qemu-img', 'convert', '-f', 'raw', '-O', 'qcow2', str(raw), str(source))
        run('qemu-img', 'create', '-f', 'qcow2', '-F', 'qcow2', '-b', str(source), str(stage))
        raw.unlink()
        return sha(source), sha(stage)

    def partitioned_fixture(self):
        raw = self.root / 'source.raw'
        with raw.open('wb') as stream:
            stream.truncate(64 * 1024 * 1024)
        subprocess.run(['sfdisk', str(raw)], input='label: dos\nunit: sectors\n\n'
                       'start=2048,size=65536,type=83\n', text=True, check=True,
                       capture_output=True)
        offset, size = 2048 * 512, 65536 * 512
        loop = subprocess.check_output(['losetup', '--find', '--show', '--offset', str(offset),
                                        '--sizelimit', str(size), str(raw)], text=True).strip()
        mountpoint = self.root / 'build-mnt'
        mountpoint.mkdir()
        try:
            run('mkfs.ext4', '-F', '-q', loop)
            uuid = subprocess.check_output(['blkid', '-p', '-o', 'value', '-s', 'UUID', loop],
                                           text=True).strip()
            run('mount', '-t', 'ext4', '-o', 'nosuid,nodev,noexec', loop, str(mountpoint))
            try:
                units = mountpoint / 'etc/systemd/system'
                units.mkdir(parents=True)
                wants = units / 'multi-user.target.wants'
                wants.mkdir()
                (wants / 'cityverse-amf.service').symlink_to('/lib/systemd/system/cityverse-amf.service')
                (mountpoint / 'etc/fstab').write_text('UUID=' + uuid + ' / ext4 defaults 0 1\n')
                static = mountpoint / 'etc/kubernetes/manifests'
                static.mkdir(parents=True)
                (static / 'etcd.yaml').write_text('kind: Pod\nmetadata:\n  name: etcd\n')
            finally:
                run('umount', str(mountpoint))
        finally:
            run('losetup', '--detach', loop)
            mountpoint.rmdir()
        source, stage = self.root / 'source.qcow2', self.root / 'stage.qcow2'
        run('qemu-img', 'convert', '-f', 'raw', '-O', 'qcow2', str(raw), str(source))
        run('qemu-img', 'create', '-f', 'qcow2', '-F', 'qcow2', '-b', str(source), str(stage))
        raw.unlink()
        plan = {'label': 'dos', 'sectorSize': 512, 'startSectors': 2048,
                'sizeSectors': 65536, 'type': '83', 'rootUuid': uuid}
        return sha(source), sha(stage), plan

    def test_masked_output_is_new_and_sources_are_unchanged(self):
        source_sha, stage_sha = self.fixture()
        receipt = suppress_toy_stage(self.root, source_sha, stage_sha)
        self.assertFalse(receipt['startupAuthorized'])
        self.assertFalse(receipt['partitionedGuestSupported'])
        self.assertEqual(receipt['maskedUnits'], ['cityverse-amf.service', 'containerd.service',
                                                   'free5gc-smf.service', 'kubelet.service'])
        self.assertIn('other-agent.service', receipt['unclassifiedEnabledUnits'])
        self.assertEqual(sha(self.root / 'source.qcow2'), source_sha)
        self.assertEqual(sha(self.root / 'stage.qcow2'), stage_sha)
        self.assertEqual(sha(self.root / 'masked.qcow2'), receipt['maskedImageSha256'])
        self.assertFalse((self.root / 'mask-work.raw').exists())
        self.assertFalse((self.root / 'mask-work-mnt').exists())
        # Inspect only the generated toy output, never the source/stage images.
        output_raw = self.root / 'output-readback.raw'
        output_mnt = self.root / 'output-readback-mnt'
        output_mnt.mkdir()
        run('qemu-img', 'convert', '-f', 'qcow2', '-O', 'raw',
            str(self.root / 'masked.qcow2'), str(output_raw))
        run('mount', '-t', 'ext4', '-o', 'loop,ro,noload', str(output_raw), str(output_mnt))
        try:
            units = output_mnt / 'etc/systemd/system'
            for name in receipt['maskedUnits']:
                self.assertTrue((units / name).is_symlink())
                self.assertEqual(os.readlink(units / name), '/dev/null')
        finally:
            run('umount', str(output_mnt))
            output_mnt.rmdir()
            output_raw.unlink()

    def test_existing_override_fails_and_cleans_work_files(self):
        source_sha, stage_sha = self.fixture(existing_override=True)
        with self.assertRaisesRegex(StageMaskError, 'already overrides'):
            suppress_toy_stage(self.root, source_sha, stage_sha)
        self.assertEqual(sha(self.root / 'source.qcow2'), source_sha)
        self.assertEqual(sha(self.root / 'stage.qcow2'), stage_sha)
        for name in ('mask-work.raw', 'mask-work-mnt', 'masked.qcow2'):
            self.assertFalse((self.root / name).exists())

    def test_missing_pin_and_wrong_stage_backing_fail_before_mount(self):
        source_sha, stage_sha = self.fixture()
        with self.assertRaisesRegex(StageMaskError, 'reviewed SHA256 required'):
            suppress_toy_stage(self.root, '', stage_sha)
        self.assertFalse((self.root / 'mask-work-mnt').exists())

    def test_linked_etc_cannot_escape_staged_filesystem(self):
        source_sha, stage_sha = self.fixture(linked_etc=True)
        with self.assertRaisesRegex(StageMaskError, 'linked'):
            suppress_toy_stage(self.root, source_sha, stage_sha)
        self.assertFalse((self.root / 'systemd').exists())
        self.assertFalse((self.root / 'mask-work-mnt').exists())

    def test_partitioned_toy_pins_geometry_fstab_and_static_pods(self):
        source_sha, stage_sha, plan = self.partitioned_fixture()
        receipt = suppress_toy_stage(self.root, source_sha, stage_sha, partition_plan=plan)
        self.assertTrue(receipt['partitionedGuestSupported'])
        self.assertFalse(receipt['productionGuestSupported'])
        self.assertFalse(receipt['startupAuthorized'])
        self.assertIn('cityverse-amf.service', receipt['maskedUnits'])
        self.assertIn('etcd.yaml', receipt['staticPodManifestSha256'])
        self.assertEqual(sha(self.root / 'source.qcow2'), source_sha)
        self.assertEqual(sha(self.root / 'stage.qcow2'), stage_sha)

    def test_partitioned_toy_wrong_geometry_fails_without_output(self):
        source_sha, stage_sha, plan = self.partitioned_fixture()
        plan['startSectors'] += 1
        with self.assertRaisesRegex(StageMaskError, 'partition lineage drift'):
            suppress_toy_stage(self.root, source_sha, stage_sha, partition_plan=plan)
        for name in ('mask-work.raw', 'mask-work-mnt', 'masked.qcow2'):
            self.assertFalse((self.root / name).exists())
        (self.root / 'stage.qcow2').unlink()
        run('qemu-img', 'create', '-f', 'qcow2', str(self.root / 'stage.qcow2'), '32M')
        with self.assertRaisesRegex(StageMaskError, 'backing/size contract'):
            suppress_toy_stage(self.root, source_sha, sha(self.root / 'stage.qcow2'))
        self.assertFalse((self.root / 'mask-work-mnt').exists())


if __name__ == '__main__':
    unittest.main()
