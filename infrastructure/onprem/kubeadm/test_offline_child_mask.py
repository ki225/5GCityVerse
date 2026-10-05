"""Temporary-directory only mounted-child transformation fault tests."""
import hashlib
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import offline_child_mask as mask


class MountedChildMaskTests(unittest.TestCase):
    def setUp(self):
        repo_tmp = Path(__file__).resolve().parents[3] / '.tmp'
        repo_tmp.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=repo_tmp)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.units = self.root / 'etc/systemd/system'
        self.static = self.root / 'etc/kubernetes/manifests'
        self.units.mkdir(parents=True)
        self.static.mkdir(parents=True)
        (self.static / '.kubelet-keep').write_bytes(b'')
        self.wants = self.units / 'multi-user.target.wants'
        self.wants.mkdir()
        for name in ('kubelet.service', 'containerd.service', 'cloud-init.service'):
            (self.wants / name).symlink_to('/lib/systemd/system/' + name)

    def reviewed(self):
        enabled, overrides = mask._systemd_inventory(self.units)
        return {'reviewed_enabled': enabled, 'reviewed_overrides': overrides,
                'reviewed_static': mask._static_inventory(self.static)}

    def test_upf_masks_preserves_definition_and_readback(self):
        requires = self.units / 'kubelet.service.requires'
        requires.mkdir()
        (requires / 'cityverse-gtp5g-qos.service').symlink_to(
            '/etc/systemd/system/cityverse-gtp5g-qos.service')
        (self.units / 'cityverse-gtp5g-qos.service').write_text('[Service]\nExecStart=/bin/true\n')
        (self.units / 'kubelet.service').symlink_to('/lib/systemd/system/kubelet.service')
        reviewed = self.reviewed()
        receipt = mask.mask_mounted_child(self.root, 'cv5g-upf', **reviewed)
        held = self.root / 'etc/cityverse-recovery-held/systemd'
        self.assertFalse(receipt['startupAuthorized'])
        self.assertEqual(os.readlink(self.units / 'cityverse-gtp5g-qos.service'), '/dev/null')
        self.assertEqual((held / 'cityverse-gtp5g-qos.service').read_text(),
                         '[Service]\nExecStart=/bin/true\n')
        self.assertEqual(os.readlink(held / 'kubelet.service'), '/lib/systemd/system/kubelet.service')
        self.assertEqual(os.readlink(self.units / 'cloud-init.service'), '/dev/null')
        self.assertEqual(mask._static_inventory(self.static), {'.kubelet-keep': mask.EMPTY_SHA})

    def test_cp_holds_exact_four_static_manifests(self):
        contents = {name: ('kind: Pod\nmetadata:\n  name: ' + name + '\n').encode()
                    for name in mask.CP_MANIFESTS}
        for name, content in contents.items():
            (self.static / name).write_bytes(content)
        pins = {name: hashlib.sha256(content).hexdigest() for name, content in contents.items()}
        with patch.object(mask, 'CP_MANIFESTS', pins):
            reviewed = self.reviewed()
            receipt = mask.mask_mounted_child(self.root, 'cv5g-cp', **reviewed)
        held = self.root / 'etc/cityverse-recovery-held/static-pods'
        self.assertEqual(receipt['heldStaticPodManifestSha256'], pins)
        self.assertEqual(mask._static_inventory(held), pins)
        self.assertEqual(mask._static_inventory(self.static), {'.kubelet-keep': mask.EMPTY_SHA})

    def test_unknown_static_manifest_blocks_before_any_mutation(self):
        (self.static / 'surprise.yaml').write_text('kind: Pod\n')
        reviewed = self.reviewed()
        with self.assertRaisesRegex(mask.ChildMaskBlocked, 'static Pod manifest'):
            mask.mask_mounted_child(self.root, 'cv5g-ran', **reviewed)
        self.assertFalse((self.root / 'etc/cityverse-recovery-held').exists())
        self.assertFalse((self.units / 'kubelet.service').exists())

    def test_unreviewed_nf_launcher_blocks_before_mutation(self):
        (self.wants / 'cityverse-surprise.service').symlink_to('/lib/systemd/system/cityverse-surprise.service')
        reviewed = self.reviewed()
        with self.assertRaisesRegex(mask.ChildMaskBlocked, 'unreviewed application autostart'):
            mask.mask_mounted_child(self.root, 'cv5g-ran', **reviewed)
        self.assertFalse((self.root / 'etc/cityverse-recovery-held').exists())

    def test_reviewed_enabled_drift_and_second_use_block(self):
        reviewed = self.reviewed()
        reviewed['reviewed_enabled'] = {}
        with self.assertRaisesRegex(mask.ChildMaskBlocked, 'systemd autostart differs'):
            mask.mask_mounted_child(self.root, 'cv5g-ran', **reviewed)
        reviewed = self.reviewed()
        mask.mask_mounted_child(self.root, 'cv5g-ran', **reviewed)
        with self.assertRaisesRegex(mask.ChildMaskBlocked, 'one-shot'):
            mask.mask_mounted_child(self.root, 'cv5g-ran', **reviewed)

    @unittest.skipUnless(os.name == 'posix', 'POSIX symlinked directory test')
    def test_symlinked_ancestor_blocks_without_touching_target(self):
        reviewed = self.reviewed()
        external = self.root / 'outside'
        external.mkdir()
        (external / 'sentinel').write_text('safe')
        (self.root / 'etc/kubernetes').rename(self.root / 'saved-kubernetes')
        (self.root / 'etc/kubernetes').symlink_to(external, target_is_directory=True)
        with self.assertRaisesRegex(mask.ChildMaskBlocked, 'missing or linked'):
            mask.mask_mounted_child(self.root, 'cv5g-ran', **reviewed)
        self.assertEqual((external / 'sentinel').read_text(), 'safe')
        self.assertFalse((self.root / 'etc/cityverse-recovery-held').exists())


if __name__ == '__main__':
    unittest.main()
