"""Mounted-root transformation for a separately pinned, new COW child only.

This function does not prove the root is a child or mount it. Its caller must
pin that lineage, then keep any failure from becoming boot authorization.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import re
import stat


CP_MANIFESTS = {
    'etcd.yaml': '3469238db554997249cd59518600ab7ae060d3515dfa69ac1f0889a874b375ae',
    'kube-apiserver.yaml': 'db6bd48f90ddd32d5f506653e66c333be576429e90c5e51b7a8ef42af05017ee',
    'kube-controller-manager.yaml': '0127c5db8ce94f7e490e16edf6fa2b5be7d41822015403ea684da061c2f5c614',
    'kube-scheduler.yaml': 'f80deb6ff87bb98facd3be73c7929f9cfd55021025fbbdff12f54d76b50018d7',
}
EMPTY_SHA = hashlib.sha256(b'').hexdigest()
BASE_MASKS = frozenset({
    'kubelet.service', 'containerd.service',
    'cloud-init-local.service', 'cloud-init.service', 'cloud-config.service',
    'cloud-final.service', 'cloud-init-hotplugd.service',
    'cloud-init-hotplugd.socket', 'cloud-init.target',
})
UPF_MASKS = frozenset({'cityverse-gtp5g-qos.service'})
UNIT_SUFFIXES = ('.service', '.socket', '.timer', '.path', '.target', '.mount', '.automount')
NAME = re.compile(r'[A-Za-z0-9_.@-]+\Z')


class ChildMaskBlocked(RuntimeError):
    pass


def _regular_sha(path: Path) -> str:
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ChildMaskBlocked('regular child file required: ' + path.name)
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _safe_dir(path: Path) -> None:
    if not path.is_absolute():
        raise ChildMaskBlocked('absolute mounted child root required')
    for item in (*reversed(path.parents), path):
        if item.is_symlink() or not item.is_dir():
            raise ChildMaskBlocked('child directory missing or linked: ' + str(item))


def _unit_entry(path: Path) -> str:
    mode = path.lstat().st_mode
    if stat.S_ISLNK(mode):
        return 'symlink:' + os.readlink(path)
    if stat.S_ISREG(mode):
        return 'sha256:' + _regular_sha(path)
    raise ChildMaskBlocked('unit definition is neither file nor link: ' + path.name)


def _systemd_inventory(directory: Path) -> tuple[dict[str, str], dict[str, str]]:
    enabled, overrides = {}, {}
    for entry in directory.iterdir():
        if NAME.fullmatch(entry.name) is None:
            raise ChildMaskBlocked('systemd entry name invalid')
        if entry.name.endswith(('.wants', '.requires')):
            _safe_dir(entry)
            for unit in entry.iterdir():
                if NAME.fullmatch(unit.name) is None or not unit.is_symlink():
                    raise ChildMaskBlocked('enabled unit entry invalid')
                enabled[entry.name + '/' + unit.name] = os.readlink(unit)
        elif entry.name.endswith(UNIT_SUFFIXES):
            overrides[entry.name] = _unit_entry(entry)
    return dict(sorted(enabled.items())), dict(sorted(overrides.items()))


def _static_inventory(directory: Path) -> dict[str, str]:
    found = {}
    for entry in directory.iterdir():
        if NAME.fullmatch(entry.name) is None:
            raise ChildMaskBlocked('static manifest name invalid')
        found[entry.name] = _regular_sha(entry)
    return dict(sorted(found.items()))


def _app_unit(name: str) -> bool:
    value = name.lower()
    return (value.startswith(('cityverse-', 'free5gc-', 'ueransim-', 'gnb-'))
            or value in {'upf.service', 'gnb.service', 'mongodb.service'})


def mask_mounted_child(root, guest: str, *, reviewed_enabled: dict[str, str],
                       reviewed_overrides: dict[str, str], reviewed_static: dict[str, str]) -> dict:
    """Mask reviewed service launchers and hold CP static Pods on this child.

    Caller must establish mounted COW-child identity before invoking. The
    function is one-shot; any partial failure leaves the child unauthorized.
    """
    if guest not in ('cv5g-cp', 'cv5g-upf', 'cv5g-ran'):
        raise ChildMaskBlocked('guest outside reviewed three-guest scope')
    root = Path(root)
    _safe_dir(root)
    etc = root / 'etc'
    units = etc / 'systemd/system'
    static = etc / 'kubernetes/manifests'
    for directory in (etc, etc / 'systemd', units, etc / 'kubernetes', static):
        _safe_dir(directory)
    held = etc / 'cityverse-recovery-held'
    if held.exists() or held.is_symlink():
        raise ChildMaskBlocked('child hold directory already exists; one-shot only')
    enabled_before, overrides_before = _systemd_inventory(units)
    static_before = _static_inventory(static)
    if (not isinstance(reviewed_enabled, dict) or enabled_before != reviewed_enabled
            or not isinstance(reviewed_overrides, dict) or overrides_before != reviewed_overrides):
        raise ChildMaskBlocked('child systemd autostart differs from reviewed inventory')
    expected_static = {'.kubelet-keep': EMPTY_SHA}
    if guest == 'cv5g-cp':
        expected_static.update(CP_MANIFESTS)
    if reviewed_static != expected_static or static_before != expected_static:
        raise ChildMaskBlocked('child static Pod manifest set/hash differs from reviewed pin')
    targets = set(BASE_MASKS | (UPF_MASKS if guest == 'cv5g-upf' else frozenset()))
    app_names = {path.rsplit('/', 1)[-1] for path in enabled_before} | set(overrides_before)
    unknown_app = sorted(name for name in app_names if _app_unit(name) and name not in targets)
    if unknown_app:
        raise ChildMaskBlocked('unreviewed application autostart unit: ' + ','.join(unknown_app))
    # Validate every destination before the first rename. Existing masks are
    # treated as unexpected child state, not silently accepted.
    for name in targets:
        entry = units / name
        if entry.is_symlink() and os.readlink(entry) == '/dev/null':
            raise ChildMaskBlocked('pre-existing mask differs from one-shot state: ' + name)
        if entry.exists() or entry.is_symlink():
            _unit_entry(entry)
    held.mkdir(mode=0o700)
    held_units, held_static = held / 'systemd', held / 'static-pods'
    held_units.mkdir(mode=0o700)
    held_static.mkdir(mode=0o700)
    preserved = {}
    for name in sorted(targets):
        entry = units / name
        if entry.exists() or entry.is_symlink():
            identity = _unit_entry(entry)
            entry.rename(held_units / name)
            preserved[name] = identity
        entry.symlink_to('/dev/null')
    held_manifests = {}
    if guest == 'cv5g-cp':
        for name in sorted(CP_MANIFESTS):
            source = static / name
            source.rename(held_static / name)
            held_manifests[name] = CP_MANIFESTS[name]
    for name in targets:
        entry = units / name
        if not entry.is_symlink() or os.readlink(entry) != '/dev/null':
            raise ChildMaskBlocked('child mask readback failed: ' + name)
    for name, identity in preserved.items():
        if _unit_entry(held_units / name) != identity:
            raise ChildMaskBlocked('held unit definition readback failed: ' + name)
    if _static_inventory(static) != {'.kubelet-keep': EMPTY_SHA}:
        raise ChildMaskBlocked('active static Pod directory not empty after hold')
    if _static_inventory(held_static) != held_manifests:
        raise ChildMaskBlocked('held static Pod manifest readback failed')
    after_enabled, after_overrides = _systemd_inventory(units)
    if after_enabled != enabled_before or any(after_overrides.get(name) != 'symlink:/dev/null' for name in targets):
        raise ChildMaskBlocked('systemd enabled/mask readback drift')
    return {'schemaVersion': 'cityverse.mounted-child-mask/v1', 'guest': guest,
            'maskedUnits': sorted(targets), 'heldUnitDefinitions': preserved,
            'heldStaticPodManifestSha256': held_manifests,
            'activeStaticPodManifestSha256': {'.kubelet-keep': EMPTY_SHA},
            'reviewedEnabledEntries': len(reviewed_enabled),
            'startupAuthorized': False}
