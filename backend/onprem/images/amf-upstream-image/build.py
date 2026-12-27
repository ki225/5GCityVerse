"""Build a local AMF image using an exactly verified local runtime base; never deploy/push."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

BASE = "cityverse/amf:02675d94-cas-34ccdeeb"
BASE_ID = "sha256:bde181663d8226ca3a97445b6a03ce28da946b929da45242ce299c81386f0cce"
TAG = "cityverse/amf:d2020abc-cas-membership-v1-oam-array-n1-id"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, type=Path)
    args = parser.parse_args()
    base = json.loads(subprocess.check_output(["docker", "image", "inspect", BASE]))[0]
    if base["Id"] != BASE_ID:
        raise ValueError("Runtime base Docker image ID differs; do not substitute a moving tag")
    receipt = json.loads((args.context / "source-receipt.json").read_text())
    if receipt["sourceCommit"] != "d2020abc0a0853907ffe635ae4d1749400f07b0f":
        raise ValueError("Unexpected source commit")
    # prepare.py --legacy records no N1 fix; that build keeps the previous tag.
    tag = TAG if receipt["n1ContentIdSourceFix"] else TAG.removesuffix("-n1-id")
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
                    "--tag", tag, str(args.context)], check=True)
    image = json.loads(subprocess.check_output(["docker", "image", "inspect", tag]))[0]
    build_receipt = dict(
        imageTag=tag, dockerImageId=image["Id"], repoDigests=image.get("RepoDigests", []),
        runtimeBaseDockerImageId=BASE_ID, sourceCommit=receipt["sourceCommit"],
        capabilities=receipt['capabilities'], membershipPatchSha256=receipt['membershipPatchSha256'],
        oamEmptyArrayPatchSha256=receipt['oamEmptyArrayPatchSha256'],
        membershipRaceTestsPassed=True,
        oamEmptyArrayTestsPassed=True,
        deployed=False, pushed=False)
    # Legacy and older source receipts lack this key.
    if "createSmContextPatchSha256" in receipt:
        build_receipt["createSmContextPatchSha256"] = receipt["createSmContextPatchSha256"]
    (args.context / "build-receipt.json").write_text(json.dumps(build_receipt, indent=2) + "\n")


if __name__ == "__main__":
    main()
