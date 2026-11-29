"""Capture private, read-only migration diagnostics; never a database backup.

All subprocess output, including errors that may contain credentials, stays in
an exclusively created private directory. No resource mutation is performed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
from datetime import datetime, timezone
from typing import Callable


def _private_write(path: Path, content: bytes) -> str:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        os.fchmod(stream.fileno(), 0o600)
        metadata = os.fstat(stream.fileno())
        if not stat.S_ISREG(metadata.st_mode) or stat.S_IMODE(metadata.st_mode) != 0o600 or metadata.st_uid != os.geteuid():
            raise ValueError("Filesystem does not enforce private owned-file permissions")
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())
    return hashlib.sha256(content).hexdigest()


def capture(
    *, context: str, namespace: str, release: str, output_parent: Path,
    timeout_seconds: int, runner: Callable = subprocess.run,
) -> dict:
    """Return only nonsensitive receipt metadata, not captured command output."""
    if os.name != "posix":
        raise ValueError("Private capture requires a POSIX filesystem; use WSL")
    if not context or context != context.strip() or "\x00" in context:
        raise ValueError("An explicit Kubernetes context is required")
    for label, value in (("namespace", namespace), ("release", release)):
        if len(value) > 63 or not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?", value):
            raise ValueError(f"Invalid {label}")
    if type(timeout_seconds) is not int or not 1 <= timeout_seconds <= 300:
        raise ValueError("timeout_seconds must be an integer between 1 and 300")
    if not output_parent.is_absolute() or output_parent.resolve() != output_parent:
        raise ValueError("Output parent must be an absolute, non-symlink path")
    if not output_parent.is_dir():
        raise ValueError("Output parent must already exist")
    destination = Path(tempfile.mkdtemp(prefix="cityverse-diagnostics-", dir=output_parent))
    os.chmod(destination, 0o700)
    metadata = destination.lstat()
    if not stat.S_ISDIR(metadata.st_mode) or stat.S_IMODE(metadata.st_mode) != 0o700 or metadata.st_uid != os.geteuid():
        raise ValueError("Filesystem does not enforce private owned-directory permissions")
    # Probe actual file semantics before ANY subprocess can return sensitive data.
    # Merely running in WSL is insufficient: DrvFS may ignore POSIX chmod.
    _private_write(destination / "permissions-check", b"")
    kube = ["kubectl", f"--context={context}", f"--request-timeout={timeout_seconds}s"]
    scoped = [*kube, f"--namespace={namespace}"]
    commands = [
        ("namespace", [*kube, "get", "namespace", namespace, "-o", "json"]),
        ("nodes", [*kube, "get", "nodes", "-o", "json"]),
        ("resources", [*scoped, "get", ",".join((
            "deployments", "statefulsets", "daemonsets", "replicasets", "pods",
            "jobs", "cronjobs", "services", "endpoints", "configmaps", "secrets",
            "persistentvolumeclaims", "serviceaccounts", "roles", "rolebindings",
            "networkpolicies",
        )), "-o", "json"]),
        ("network-attachments", [*scoped, "get", "network-attachment-definitions.k8s.cni.cncf.io", "-o", "json"]),
        ("events", [*scoped, "get", "events", "-o", "json"]),
        ("helm-release", ["helm", f"--kube-context={context}", f"--namespace={namespace}", "get", "all", release]),
    ]
    entries = []

    def execute(name: str, argv: list[str]) -> bytes | None:
        started = datetime.now(timezone.utc).isoformat()
        try:
            result = runner(argv, capture_output=True, timeout=timeout_seconds, check=False)
            stdout, stderr, code = result.stdout, result.stderr, result.returncode
            failure = None
        except subprocess.TimeoutExpired as exc:
            stdout, stderr, code = exc.stdout or b"", exc.stderr or b"", None
            failure = "timeout"
        except OSError:
            stdout, stderr, code, failure = b"", b"", None, "command_unavailable"
        stdout_hash = _private_write(destination / f"{name}.stdout", stdout)
        stderr_hash = _private_write(destination / f"{name}.stderr", stderr)
        entries.append({"name": name, "argv": argv, "startedAt": started,
                        "returncode": code, "failure": failure,
                        "stdoutSha256": stdout_hash, "stderrSha256": stderr_hash})
        return stdout if code == 0 else None

    volumes: set[str] = set()
    for name, argv in commands:
        output = execute(name, argv)
        if name == "resources" and output is not None:
            try:
                document = json.loads(output)
                for item in document["items"]:
                    if item.get("kind") == "PersistentVolumeClaim":
                        volume = item.get("spec", {}).get("volumeName")
                        if volume:
                            if not isinstance(volume, str) or not re.fullmatch(r"[a-z0-9][-a-z0-9.]*", volume):
                                raise ValueError("Invalid PV reference")
                            volumes.add(volume)
            except (ValueError, KeyError, TypeError):
                entries[-1]["failure"] = "invalid_resource_inventory"
    for index, volume in enumerate(sorted(volumes)):
        execute(f"pv-{index}", [*kube, "get", "persistentvolume", volume, "-o", "json"])
    complete = all(entry["returncode"] == 0 and entry["failure"] is None for entry in entries)
    receipt = {
        "schemaVersion": "cityverse.migration-diagnostics/v1",
        "context": context, "namespace": namespace, "release": release,
        "capturedAt": datetime.now(timezone.utc).isoformat(),
        "status": "captured" if complete else "incomplete",
        "databaseBackup": False, "atomicSnapshot": False,
        "readyToMigrate": False, "entries": entries,
    }
    _private_write(destination / "receipt.json", json.dumps(receipt, indent=2).encode())
    return {"path": str(destination), "status": receipt["status"],
            "databaseBackup": False, "readyToMigrate": False}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--release", required=True)
    parser.add_argument("--output-parent", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=int, required=True)
    arguments = parser.parse_args()
    result = capture(**vars(arguments))
    print(json.dumps(result))
    return 0 if result["status"] == "captured" else 1


if __name__ == "__main__":
    raise SystemExit(main())
