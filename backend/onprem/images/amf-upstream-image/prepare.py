"""Archive the pinned upstream AMF commit and apply the CityVerse image patches."""
import argparse
import hashlib
import io
import json
import re
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import tarfile

COMMIT = "d2020abc0a0853907ffe635ae4d1749400f07b0f"
PR242 = "4203de52da3cd0170bb63c3c1899a0f230883b5f"
CAS_SHA256 = "34ccdeebf197727bd7246de084836a8cf149c088ae950e13f94598c718cc45e4"
MEMBERSHIP_SHA256 = "ccf99b8d3b1ee46783572e5166801014dadcf377bbdd281590ad2982a906f1f4"
OAM_EMPTY_ARRAY_SHA256 = "7ce029ddc1696d303cf30a5967094915dd1690f4b2470481e5cbb587e835b456"
SM_CONTEXT_SHA256 = "bfdc6dd10622af7ac700cc846ad273b4219f484dc5638281976faed321ae803e"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-repo", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--module-cache", type=Path, help="Optional public Go download cache; copy exact go.mod versions only")
    parser.add_argument("--legacy", action="store_true",
                        help="Omit the N1 Content-ID fix (the AMF pinned in value.yaml)")
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    patch = here.parent / "patches/amf-stale-context-map.patch"
    if hashlib.sha256(patch.read_bytes()).hexdigest() != CAS_SHA256:
        raise ValueError("CAS patch checksum mismatch")
    membership_patch = here.parent / 'patches/amf-membership-v1.patch'
    if hashlib.sha256(membership_patch.read_bytes()).hexdigest() != MEMBERSHIP_SHA256:
        raise ValueError('Membership patch checksum mismatch')
    oam_patch = here.parent / "patches/amf-oam-empty-array.patch"
    if hashlib.sha256(oam_patch.read_bytes()).hexdigest() != OAM_EMPTY_ARRAY_SHA256:
        raise ValueError("OAM empty-array patch checksum mismatch")
    image_patches = [membership_patch, oam_patch]
    # Local packaging choice: --legacy keeps the pinned AMF's content, so it omits this fix.
    if not args.legacy:
        sm_context_patch = here.parent / "patches/amf-create-sm-context.patch"
        if hashlib.sha256(sm_context_patch.read_bytes()).hexdigest() != SM_CONTEXT_SHA256:
            raise ValueError("Create SM Context patch checksum mismatch")
        image_patches.append(sm_context_patch)
    def git(*argv):
        return subprocess.check_output(["git", "-C", str(args.source_repo), *argv])
    if git("rev-parse", "--verify", COMMIT + "^{commit}").decode().strip() != COMMIT:
        raise ValueError("Source commit mismatch")
    git("merge-base", "--is-ancestor", PR242, COMMIT)
    archive = git("archive", "--format=tar", COMMIT)
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    source = out / "source"
    source.mkdir()
    with tarfile.open(fileobj=io.BytesIO(archive)) as bundle:
        for member in bundle.getmembers():
            path = PurePosixPath(member.name)
            if path.is_absolute() or ".." in path.parts or not (member.isfile() or member.isdir()):
                raise ValueError("Unsafe archive member")
        bundle.extractall(source)
    subprocess.run(["git", "init", "-q"], cwd=source, check=True)
    for argv in (["git", "apply", "--check", str(patch)], ["git", "apply", str(patch)]):
        subprocess.run(argv, cwd=source, check=True)
    # Upstream generated OpenAPI names changed; adapt test enums only, no production edits.
    test = source / "internal/gmm/common/cityverse_stale_remove_test.go"
    test.write_text(test.read_text().replace("AccessType__3_GPP_ACCESS", "AccessType_3_GPP_ACCESS"))
    for image_patch in image_patches:
        subprocess.run(["git", "apply", "--check", str(image_patch)], cwd=source, check=True)
        subprocess.run(["git", "apply", str(image_patch)], cwd=source, check=True)
    # TS 29.500 §5.4: a multipart body part is referenced by its Content-ID, so
    # the JSON reference must match the "N1Msg" header sent by smf_service.go.
    if not args.legacy:
        handler = source / "internal/gmm/handler.go"
        code = handler.read_bytes()
        wrong = b'ContentId: "N1SmMsg",'
        if code.count(wrong) != 1:
            raise ValueError("Expected exactly one N1SmMsg Content-ID reference")
        handler.write_bytes(code.replace(wrong, b'ContentId: "N1Msg",'))
    for name in ("Dockerfile", "Dockerfile.dockerignore"):
        shutil.copyfile(here / name, out / name)
    cache = out / "modules-cache"
    cache.mkdir()
    if args.module_cache:
        for module, version in re.findall(r"^\s*([^\s()]+)\s+(v[^\s]+)", (source / "go.mod").read_text(), re.MULTILINE):
            escaped = "".join("!" + c.lower() if c.isupper() else c for c in module)
            for suffix in ("mod", "info", "zip", "ziphash"):
                relative = Path(escaped) / "@v" / (version + "." + suffix)
                candidate = args.module_cache / relative
                if candidate.is_file():
                    target = cache / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(candidate, target)
    receipt = dict(sourceRepository="https://github.com/free5gc/amf", sourceCommit=COMMIT,
                   containsPR242Merge=PR242, sourceArchiveSha256=hashlib.sha256(archive).hexdigest(),
                   casPatchSha256=CAS_SHA256, testOnlyAdaptation="AccessType enum rename",
                   membershipPatchSha256=MEMBERSHIP_SHA256,
                   oamEmptyArrayPatchSha256=OAM_EMPTY_ARRAY_SHA256,
                   n1ContentIdSourceFix=None if args.legacy else "N1SmMsg -> N1Msg",
                   capabilities=['cityverse.amf-membership/v1'],
                   recipeSha256={name: hashlib.sha256((here/name).read_bytes()).hexdigest()
                                 for name in ("Dockerfile", "Dockerfile.dockerignore", "prepare.py", "build.py")},
                   sourceFilesSha256={str(p.relative_to(source)): hashlib.sha256(p.read_bytes()).hexdigest()
                                      for p in sorted(source.rglob("*")) if p.is_file() and ".git" not in p.relative_to(source).parts},
                   moduleCacheSha256={str(p.relative_to(cache)): hashlib.sha256(p.read_bytes()).hexdigest()
                                      for p in sorted(cache.rglob("*")) if p.is_file()},
                   built=False, deployed=False)
    if not args.legacy:
        receipt["createSmContextPatchSha256"] = SM_CONTEXT_SHA256
    (out / "source-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()
