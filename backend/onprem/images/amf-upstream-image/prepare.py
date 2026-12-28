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

COMMIT = "c4da2f5652debb645bb9c665ce58c0dd546251d5"
MEMBERSHIP_SHA256 = "da3300990532747a4c91a736ca60d2599f7c7f4bd57cd1a8ae4fe2855ca8ecef"
SM_CONTEXT_SHA256 = "bfdc6dd10622af7ac700cc846ad273b4219f484dc5638281976faed321ae803e"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-repo", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--module-cache", type=Path, help="Optional public Go download cache; copy exact go.mod versions only")
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    membership_patch = here.parent / 'patches/amf-membership-v1.patch'
    if hashlib.sha256(membership_patch.read_bytes()).hexdigest() != MEMBERSHIP_SHA256:
        raise ValueError('Membership patch checksum mismatch')
    sm_context_patch = here.parent / "patches/amf-create-sm-context.patch"
    if hashlib.sha256(sm_context_patch.read_bytes()).hexdigest() != SM_CONTEXT_SHA256:
        raise ValueError("Create SM Context patch checksum mismatch")
    def git(*argv):
        return subprocess.check_output(["git", "-C", str(args.source_repo), *argv])
    if git("rev-parse", "--verify", COMMIT + "^{commit}").decode().strip() != COMMIT:
        raise ValueError("Source commit mismatch")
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
    for image_patch in (membership_patch, sm_context_patch):
        subprocess.run(["git", "apply", "--check", str(image_patch)], cwd=source, check=True)
        subprocess.run(["git", "apply", str(image_patch)], cwd=source, check=True)
    # TS 29.500 §5.4: a multipart body part is referenced by its Content-ID, so
    # the JSON reference must match the "N1Msg" header sent by smf_service.go.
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
                   sourceArchiveSha256=hashlib.sha256(archive).hexdigest(),
                   membershipPatchSha256=MEMBERSHIP_SHA256,
                   createSmContextPatchSha256=SM_CONTEXT_SHA256,
                   n1ContentIdSourceFix="N1SmMsg -> N1Msg",
                   capabilities=['cityverse.amf-membership/v1'],
                   recipeSha256={name: hashlib.sha256((here/name).read_bytes()).hexdigest()
                                 for name in ("Dockerfile", "Dockerfile.dockerignore", "prepare.py", "build.py")},
                   sourceFilesSha256={str(p.relative_to(source)): hashlib.sha256(p.read_bytes()).hexdigest()
                                      for p in sorted(source.rglob("*")) if p.is_file() and ".git" not in p.relative_to(source).parts},
                   moduleCacheSha256={str(p.relative_to(cache)): hashlib.sha256(p.read_bytes()).hexdigest()
                                      for p in sorted(cache.rglob("*")) if p.is_file()},
                   built=False, deployed=False)
    (out / "source-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()
