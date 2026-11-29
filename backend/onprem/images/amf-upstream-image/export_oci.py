"""Export a local Docker image to an OCI layout without a registry or daemon changes."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    blobs = args.output / "blobs/sha256"
    blobs.mkdir(parents=True)
    def blob(data, media):
        digest = hashlib.sha256(data).hexdigest()
        (blobs / digest).write_bytes(data)
        return {"mediaType": media, "digest": "sha256:" + digest, "size": len(data)}
    def encoded(value):
        return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()
    with tempfile.TemporaryDirectory(prefix="cityverse-amf-export-") as stage:
        saved = Path(stage) / "image.tar"
        subprocess.run(["docker", "image", "save", "--output", str(saved), args.image], check=True)
        with tarfile.open(saved) as archive:
            entries = json.load(archive.extractfile("manifest.json"))
            if len(entries) != 1:
                raise ValueError("Expected exactly one Docker image")
            entry = entries[0]
            config_data = archive.extractfile(entry["Config"]).read()
            config = json.loads(config_data)
            layers = []
            for name, diff_id in zip(entry["Layers"], config["rootfs"]["diff_ids"], strict=True):
                data = archive.extractfile(name).read()
                desc = blob(data, "application/vnd.oci.image.layer.v1.tar")
                if desc["digest"] != diff_id:
                    raise ValueError("Layer bytes differ from rootfs diff ID")
                layers.append(desc)
            manifest = {"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json",
                        "config": blob(config_data, "application/vnd.oci.image.config.v1+json"), "layers": layers}
            desc = blob(encoded(manifest), manifest["mediaType"])
            desc["annotations"] = {"org.opencontainers.image.ref.name": args.image}
            (args.output / "index.json").write_bytes(encoded({"schemaVersion": 2, "manifests": [desc]}))
            (args.output / "oci-layout").write_bytes(encoded({"imageLayoutVersion": "1.0.0"}))
            print(json.dumps({"imageTag": args.image, "ociManifestDigest": desc["digest"],
                              "dockerConfigurationDigest": manifest["config"]["digest"],
                              "path": str(args.output)}, indent=2))


if __name__ == "__main__":
    main()
