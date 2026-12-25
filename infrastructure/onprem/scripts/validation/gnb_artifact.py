"""Verify actual local image integrity and capabilities, without hash approval."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from oci_artifact import inspect_oci, require, sha
from artifact_profiles import HISTORICAL_GNB, LEGACY_UL_TNL_PATCH, PAIR_PROFILES, UL_TNL_PATCH

CAPABILITY = "cityverse.free-ran-gnb.snssai-list/v1"
SOURCE = "f5f7848585d69dabe2e2023de388833bb80e6581"
BASE = "sha256:be15100a4ce6fa74161ee982657d3f61ff4438b11378160992a7b09a32682228"
PATCHES = {"fru-gnb-ngap-id-guard.patch", "fru-gnb-initial-nas-length.patch",
           "fru-gnb-pdu-timeout.patch", "fru-gnb-uplink-order.patch", "fru-gnb-service-slices.patch"}
RECIPE = {"backend/onprem/images/fru-gnb-image/build.py",
          "backend/onprem/images/fru-gnb-image/capability_checks.py",
          "backend/onprem/images/oci_overlay.py"} | {"backend/onprem/images/patches/" + p for p in PATCHES}


def regular_file(root, relative):
    path = root / relative
    require(not Path(relative).is_absolute() and ".." not in Path(relative).parts,
            "artifact path escapes root")
    require(path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(root.resolve()),
            "artifact file missing or indirect: " + relative)
    return path


def select_pair_profile(receipt):
    """The one known pair profile whose mode and exact capability list equal the receipt's."""
    matches = [p for p in PAIR_PROFILES
               if receipt.get("mode") == p.mode and receipt.get("capabilities") == list(p.capabilities)]
    require(len(matches) == 1, "trusted build lacks required tests/capability")
    return matches[0]


def verify_from_environment(image, gnb_configuration, *, profile=HISTORICAL_GNB, registration_profile=None):
    """profile: HISTORICAL_GNB, or PAIR_PROFILES to accept exactly one known pair profile chosen from the receipt."""
    require(profile == HISTORICAL_GNB or profile == PAIR_PROFILES, "unsupported reviewed artifact profile")
    directory = os.environ.get("CITYVERSE_GNB_ARTIFACT_DIR")
    if not directory:
        return False
    root = Path(directory).resolve(strict=True)
    receipt_bytes = regular_file(root, "build-receipt.json").read_bytes()
    receipt = json.loads(receipt_bytes)
    if profile == PAIR_PROFILES:
        profile = select_pair_profile(receipt)
    pair = profile in PAIR_PROFILES
    patches = PATCHES | ({"fru-registration-v1.patch", "fru-membership-v1.patch", "fru-registration-nssai-v1.patch"}
                         if pair else set()) | {name for name, _ in profile.pinned_patches}
    for name, digest in profile.pinned_patches:
        actual = receipt.get("patchesSha256", {}).get(name)
        legacy = (name, digest) == UL_TNL_PATCH and (name, actual) == LEGACY_UL_TNL_PATCH
        require(actual == digest or legacy, "unexpected pinned patch identity: " + name)
    recipe = {"backend/onprem/images/" + profile.builder + "/" + name
              for name in ("build.py", "capability_checks.py")}
    recipe |= {"backend/onprem/images/oci_overlay.py"} | {"backend/onprem/images/patches/" + p for p in patches}
    cell_patch = 'fru-gnb-serving-cell.patch'
    if pair and cell_patch in receipt['patchesSha256']:
        require(receipt['patchesSha256'][cell_patch]=='c14ca2e5b67b811b468cc99ee35baf124189b61bc12f32c4180a8c9748abf30b',
                'unexpected serving-cell identity patch')
        patches.add(cell_patch)
        recipe.add('backend/onprem/images/patches/'+cell_patch)
    require(receipt["schemaVersion"] == "cityverse.native-image-capability/v1"
            and receipt["sourceRepository"] == "https://github.com/free-ran-ue/free-ran-ue"
            and receipt["sourceCommit"] == SOURCE and receipt["baseManifestDigest"] == BASE
            and receipt["mode"] == profile.mode and receipt["goVersion"] == "go version go1.25.5 linux/amd64",
            "artifact is not the reviewed pinned gNB recipe")
    require(receipt["image"] == image and image.rsplit("@", 1)[-1] == receipt["manifestDigest"],
            "artifact image does not match rendered workload")
    require(receipt["testsPassed"] is True and receipt["capabilities"] == list(profile.capabilities),
            "trusted build lacks required tests/capability")
    # Previously commissioned images retain their original recipe paths.
    legacy_recipe = (recipe - {"backend/onprem/images/oci_overlay.py"}) | {"scripts/onprem/package_nas_fix_oci.py"}
    require(set(receipt["recipeSha256"]) in (recipe, legacy_recipe) and set(receipt["patchesSha256"]) == patches,
            "artifact recipe file set differs")
    for patch, digest in receipt["patchesSha256"].items():
        require(receipt["recipeSha256"]["backend/onprem/images/patches/" + patch] == digest,
                "artifact patch map mismatch")
    require(receipt["patchSha256"] == "sha256:" + receipt["patchesSha256"][profile.capability_patch],
            "artifact capability patch mismatch")
    source = root / "source"
    actual_files = {p.relative_to(source).as_posix() for p in source.rglob("*")
                    if p.is_file() and ".git" not in p.relative_to(source).parts}
    require(actual_files == set(receipt["sourceFilesSha256"]), "artifact source file census mismatch")
    for relative, digest in receipt["sourceFilesSha256"].items():
        require(hashlib.sha256(regular_file(source, relative).read_bytes()).hexdigest() == digest,
                "artifact source checksum mismatch: " + relative)
    tests = regular_file(root, "tests.log").read_bytes()
    require(b"FAIL" not in tests and b"PASS" in tests, "artifact test evidence failed")
    if cell_patch in patches:
        require(all(b"PASS: TestServingCellIdentityOnNGAPWire/"+cell in tests
                    for cell in (b"000351",b"000352",b"000353",b"000354")),
                "artifact lacks four distinct NGAP cell-location tests")
    binary = inspect_oci(regular_file(root, profile.archive).read_bytes(), receipt)
    require(sha(regular_file(root, "free-ran-ue").read_bytes()) == sha(binary), "loose and OCI binary differ")
    # Execute image bytes only after integrity checks, never an unrelated path.
    require(os.name == "posix", "offline executable verification requires Linux")
    with tempfile.TemporaryDirectory(prefix="cityverse-gnb-proof-") as temporary:
        work = Path(temporary)
        executable = work / "free-ran-ue"
        executable.write_bytes(binary)
        executable.chmod(0o500)
        configuration = work / "gnb.json"
        configuration.write_text(json.dumps(gnb_configuration), encoding="utf-8")
        command = [str(executable), "gnb", "--validate-config", "--config", str(configuration)]
        result = subprocess.run(command, cwd=work, capture_output=True, text=True,
                                timeout=15, env={"PATH": "/usr/bin:/bin", "LANG": "C"})
        require(result.returncode == 0, "verified binary rejects rendered gNB configuration")
        expected = {"capability": CAPABILITY, "legacySingular": False, "networkStarted": False,
                    "snssaiList": gnb_configuration["gnb"]["snssaiList"]}
        require(json.loads(result.stdout) == expected, "verified binary capability response differs")
        invalid = dict(gnb_configuration, gnb=dict(gnb_configuration["gnb"], snssaiList=[]))
        configuration.write_text(json.dumps(invalid), encoding="utf-8")
        result = subprocess.run(command, cwd=work, capture_output=True, text=True,
                                timeout=15, env={"PATH": "/usr/bin:/bin", "LANG": "C"})
        require(result.returncode != 0, "verified binary accepts empty service list")
        if pair:
            from pair_checks import check_pair_cli
            check_pair_cli(executable, work, gnb_configuration, source, registration_profile)
    return True
