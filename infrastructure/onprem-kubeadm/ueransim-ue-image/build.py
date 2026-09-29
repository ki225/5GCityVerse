"""Build-only pinned UE image; never imports to Kubernetes or launches a UE."""
from __future__ import annotations

import argparse
import hashlib
import json
import io
import shutil
import subprocess
import tarfile
from pathlib import Path

SOURCE = "1d1e154f869260b5e98f6905827b1bd9b8663afc"
PATCH_SHA = "a029ae14970f8a554cedb430c32897012fdbee8688c28f233730b852eb1515da"
RUNTIME = "free5gc/ueransim:v4.0.1@sha256:4a6745b0c9f0c60173833f8bef89816324e84636e220917bdc682555a299e8ba"
TAG = "docker.io/cityverse/ueransim-ue:v327-category-a029ae14"


def run(*args: str, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


def export_oci(docker_archive: Path, output: Path) -> dict:
    """Lossless config/layer conversion; hashes are of actual emitted OCI blobs."""
    with tarfile.open(docker_archive) as source, tarfile.open(output, "w") as target:
        def member(name, data):
            info = tarfile.TarInfo(name)
            info.size = len(data)
            info.mode = 0o644
            target.addfile(info, io.BytesIO(data))

        def blob(data, media):
            digest = hashlib.sha256(data).hexdigest()
            member("blobs/sha256/" + digest, data)
            return {"mediaType": media, "digest": "sha256:" + digest, "size": len(data)}

        def canonical(value):
            return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()

        entries = json.load(source.extractfile("manifest.json"))
        if len(entries) != 1:
            raise ValueError("Expected exactly one built image")
        entry = entries[0]
        config_data = source.extractfile(entry["Config"]).read()
        config = json.loads(config_data)
        if config["architecture"] != "amd64" or config["os"] != "linux":
            raise ValueError("Unexpected image platform")
        layers = []
        for name, diff_id in zip(entry["Layers"], config["rootfs"]["diff_ids"], strict=True):
            data = source.extractfile(name).read()
            layer = blob(data, "application/vnd.oci.image.layer.v1.tar")
            if layer["digest"] != diff_id:
                raise ValueError("Docker layer bytes do not match config diff_id")
            layers.append(layer)
        manifest = {"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "config": blob(config_data, "application/vnd.oci.image.config.v1+json"), "layers": layers}
        descriptor = blob(canonical(manifest), manifest["mediaType"])
        descriptor["platform"] = {"architecture": "amd64", "os": "linux"}
        descriptor["annotations"] = {"org.opencontainers.image.ref.name": TAG}
        member("index.json", canonical({"schemaVersion": 2, "manifests": [descriptor]}))
        member("oci-layout", canonical({"imageLayoutVersion": "1.0.0"}))
    return {"manifestDigest": descriptor["digest"], "configDigest": manifest["config"]["digest"],
            "format": "OCI image-layout archive; uncompressed layer media types", "archive": str(output)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="Local official UERANSIM git repository")
    parser.add_argument("--output", type=Path, required=True, help="New, empty task-owned artifact directory")
    parser.add_argument("--execute", action="store_true", help="Build locally only; default is plan only")
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    patch = here.parent / "patches/ueransim-cell-category.patch"
    if hashlib.sha256(patch.read_bytes()).hexdigest() != PATCH_SHA:
        raise SystemExit("Reviewed patch SHA mismatch")
    commit = run("git", "-C", str(args.source), "rev-parse", SOURCE + "^{commit}", capture_output=True, text=True).stdout.strip()
    if commit != SOURCE:
        raise SystemExit("Source pin mismatch")
    plan = {"sourceCommit": SOURCE, "patchSha256": PATCH_SHA, "runtime": RUNTIME,
            "tag": TAG, "buildOnly": True, "distribution": False, "deployment": False,
            "sourceProvenance": "reconstructed pinned v3.2.7; opaque original image exact source unknown"}
    print(json.dumps(plan, indent=2))
    if not args.execute:
        return
    out = args.output.resolve()
    if out.exists():
        raise SystemExit("Output directory must not already exist; preserve previous evidence")
    out.mkdir(parents=True)
    context = out / "context"
    context.mkdir()
    for name in ("Dockerfile", ".dockerignore"):
        shutil.copyfile(here / name, context / name)
    shutil.copyfile(patch, context / "category.patch")
    run("git", "-C", str(args.source), "archive", "--format=tar", "--output=" + str(context / "source.tar"), SOURCE)
    plan["sourceArchiveSha256"] = hashlib.sha256((context / "source.tar").read_bytes()).hexdigest()
    (out / "inputs.json").write_text(json.dumps(plan, indent=2) + "\n")
    with (out / "build.log").open("w") as log:
        run("docker", "buildx", "build", "--platform=linux/amd64", "--network=host", "--provenance=false", "--progress=plain",
            "--load", "--tag", TAG, "--metadata-file", str(out / "build-metadata.json"), str(context),
            stdout=log, stderr=subprocess.STDOUT)
    inspect = json.loads(run("docker", "image", "inspect", TAG, capture_output=True, text=True).stdout)[0]
    (out / "image-inspect.json").write_text(json.dumps(inspect, indent=2) + "\n")
    # Docker save is local distribution material, not itself a registry manifest digest.
    run("docker", "image", "save", "--output", str(out / "image.docker.tar"), TAG)
    receipt = export_oci(out / "image.docker.tar", out / "image.oci.tar")
    receipt["configId"] = inspect["Id"]
    if receipt["configDigest"] != inspect["Id"]:
        raise ValueError("Built image/config export mismatch")
    (out / "oci-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps(receipt))


if __name__ == "__main__":
    main()
