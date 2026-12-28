"""Build a local AMF image on a digest-pinned upstream runtime base; never deploy/push."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

BASE = "free5gc/amf:v4.3.1@sha256:13fc25a8807a50c8ad1095be0415b9f966426308153021bb414532dc749d875b"
TAG = "cityverse/amf:c4da2f56-membership-v1-n1-id"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, type=Path)
    args = parser.parse_args()
    receipt = json.loads((args.context / "source-receipt.json").read_text())
    if receipt["sourceCommit"] != "c4da2f5652debb645bb9c665ce58c0dd546251d5":
        raise ValueError("Unexpected source commit")
    source = args.context / "source"
    actual = {str(p.relative_to(source)): hashlib.sha256(p.read_bytes()).hexdigest()
              for p in sorted(source.rglob("*")) if p.is_file() and ".git" not in p.relative_to(source).parts}
    if actual != receipt["sourceFilesSha256"]:
        raise ValueError("Prepared source tree differs from provenance receipt")
    cache = args.context / "modules-cache"
    actual_cache = {str(p.relative_to(cache)): hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in sorted(cache.rglob("*")) if p.is_file()}
    if actual_cache != receipt["moduleCacheSha256"]:
        raise ValueError("Prepared public dependency cache differs from provenance receipt")
    here = Path(__file__).resolve().parent
    for name, expected in receipt["recipeSha256"].items():
        if hashlib.sha256((here / name).read_bytes()).hexdigest() != expected:
            raise ValueError("Recipe differs from prepared provenance receipt: " + name)
    for name in ("Dockerfile", "Dockerfile.dockerignore"):
        if (args.context / name).read_bytes() != (here / name).read_bytes():
            raise ValueError("Prepared Docker recipe differs: " + name)
    subprocess.run(["docker", "buildx", "build", "--builder", "default", "--load", "--progress", "plain",
                    "--network", "host", "--build-arg", "RUNTIME_IMAGE=" + BASE,
                    # `docker save` must hold one image manifest, not an attestation index.
                    "--provenance=false",
                    "--tag", TAG, str(args.context)], check=True)
    image = json.loads(subprocess.check_output(["docker", "image", "inspect", TAG]))[0]
    build_receipt = dict(
        imageTag=TAG, dockerImageId=image["Id"], repoDigests=image.get("RepoDigests", []),
        runtimeBaseImage=BASE, sourceCommit=receipt["sourceCommit"],
        capabilities=receipt['capabilities'], membershipPatchSha256=receipt['membershipPatchSha256'],
        createSmContextPatchSha256=receipt["createSmContextPatchSha256"],
        deployed=False, pushed=False)
    (args.context / "build-receipt.json").write_text(json.dumps(build_receipt, indent=2) + "\n")


if __name__ == "__main__":
    main()
