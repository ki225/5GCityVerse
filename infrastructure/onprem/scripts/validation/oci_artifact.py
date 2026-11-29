"""Read-only OCI integrity inspection. Never extracts or executes image layers."""

import gzip
import hashlib
import io
import json
import re
import tarfile


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def inspect_oci(raw, receipt):
    require(sha(raw) == receipt["archiveSha256"], "OCI archive checksum mismatch")
    entries = {}
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as archive:
        for member in archive:
            require(member.isfile() and member.name not in entries,
                    "OCI contains non-file or duplicate member")
            require(member.name in {"index.json", "oci-layout"}
                    or re.fullmatch(r"blobs/sha256/[0-9a-f]{64}", member.name),
                    "OCI contains unexpected path")
            entries[member.name] = archive.extractfile(member).read()
    require(json.loads(entries["oci-layout"]) == {"imageLayoutVersion": "1.0.0"},
            "unsupported OCI layout")
    for name, data in entries.items():
        if name.startswith("blobs/"):
            require(sha(data) == "sha256:" + name.rsplit("/", 1)[-1], "OCI blob name checksum mismatch")
    used = {"index.json", "oci-layout"}

    def blob(descriptor):
        digest = descriptor["digest"]
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", digest), "unsupported OCI digest")
        name = "blobs/sha256/" + digest[7:]
        data = entries[name]
        require(sha(data) == digest and len(data) == descriptor["size"], "OCI descriptor mismatch")
        used.add(name)
        return data

    index = json.loads(entries["index.json"])
    require(index["schemaVersion"] == 2 and len(index["manifests"]) == 1, "exactly one OCI image required")
    descriptor = index["manifests"][0]
    require(descriptor["digest"] == receipt["manifestDigest"], "OCI image identity mismatch")
    manifest = json.loads(blob(descriptor))
    require(manifest["schemaVersion"] == 2, "unsupported OCI manifest")
    config = json.loads(blob(manifest["config"]))
    require(config["os"] == "linux" and config["architecture"] == "amd64", "unsupported OCI platform")
    require(config["rootfs"]["type"] == "layers", "unsupported OCI rootfs")
    require(config["config"].get("WorkingDir") == "/free-ran-ue", "OCI binary working directory differs")
    layers, diffs = manifest["layers"], config["rootfs"]["diff_ids"]
    require(len(layers) == len(diffs) and bool(layers), "OCI layer count mismatch")
    for descriptor, expected in zip(layers, diffs):
        compressed = blob(descriptor)
        require(descriptor["mediaType"] in {
            "application/vnd.oci.image.layer.v1.tar+gzip",
            "application/vnd.docker.image.rootfs.diff.tar.gzip"}, "unsupported layer compression")
        plain = gzip.decompress(compressed)
        require(sha(plain) == expected, "OCI uncompressed diffID mismatch")
    require(used == set(entries), "OCI has unreferenced blobs")
    # The reviewed recipe appends one replacement binary as its last layer.
    with tarfile.open(fileobj=io.BytesIO(plain), mode="r:") as layer:
        members = layer.getmembers()
        require(len(members) == 1 and members[0].isfile()
                and members[0].name == "free-ran-ue/free-ran-ue"
                and members[0].mode & 0o111, "unexpected binary replacement layer")
        binary = layer.extractfile(members[0]).read()
    require(sha(binary) == receipt["binarySha256"], "OCI binary mismatch")
    labels = config["config"]["Labels"]
    for field, value in {"cityverse.base.digest": receipt["baseManifestDigest"],
                         "cityverse.patch.sha256": receipt["patchSha256"],
                         "cityverse.binary.sha256": receipt["binarySha256"]}.items():
        require(labels.get(field) == value, "OCI recipe label mismatch: " + field)
    require(binary[:5] == b"\x7fELF\x02" and int.from_bytes(binary[18:20], "little") == 62,
            "verified binary is not Linux amd64 ELF")
    return binary
