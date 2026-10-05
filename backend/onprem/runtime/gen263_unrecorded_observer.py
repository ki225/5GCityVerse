"""Bounded read-only host observation for unrecorded gen263 reboot quarantine.

An observation is a dated host snapshot, never proof of 5GC zero state.
Unreachable sources are explicitly recorded as unknown. The receipt only
authorizes installation of a permanent quarantine block, not its release.
The local file hash and collector source hash detect drift, but do not attest
that this collector actually ran. Independent operator review remains required.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time

from backend.onprem.runtime.ue import EvidenceUnavailable

SCHEMA = "cityverse.unrecorded-reboot-observation/v3"
SOURCES = {
    "qemu": "wsl-ps-comm/v1",
    "bridge": "wsl-ip-link-json/v1",
    "apiDirect": "wsl-python-tcp/v1",
    "apiRelay": "windows-python-tcp/v1",
}
BRIDGES = ("cv5g-mgmt", "cv5g-data", "cv5g-dn")
DIRECT = "192.168.240.11:6443"
RELAY = "127.0.0.1:16443"


def _canonical(value: dict) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def source_sha256() -> str:
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def receipt_path(ledger: Path, sha: str) -> Path:
    return Path(ledger).parent / "unrecorded-reboot-observations" / (sha + ".json")


def _is_vm_tap(name: str) -> bool:
    return name.startswith(("tap", "vnet")) or bool(re.fullmatch(r"cv5g[0-9]+n[0-9]+", name))


def validate_receipt(value: dict, *, now: float | None = None) -> None:
    now = time.time() if now is None else now
    if not isinstance(value, dict) or set(value) != {
        "schemaVersion", "source", "collectorSourceSha256", "evidenceState",
        "hostStateLossProof", "recoveryAuthorized", "collectionPhase",
        "startedAt", "completedAt", "observations", "errors",
    }:
        raise EvidenceUnavailable("Unrecorded reboot observation schema unavailable")
    if (value["schemaVersion"] != SCHEMA or value["source"] != "bounded-read-only-wsl-kvm-host/v1"
            or value["collectorSourceSha256"] != source_sha256()
            or value["evidenceState"] != "unknown"
            or value["hostStateLossProof"] is not False
            or value["recoveryAuthorized"] is not False
            or value["collectionPhase"] != "after-reboot"
            or not isinstance(value["errors"], list)
            or any(not isinstance(error, dict)
                   or set(error) != {"source", "errorType"}
                   or error["source"] not in SOURCES
                   or error["errorType"] not in ("Timeout", "Unavailable")
                   for error in value["errors"])):
        raise EvidenceUnavailable("Unrecorded reboot observation provenance unavailable")
    start, end = value["startedAt"], value["completedAt"]
    if (type(start) not in (float, int) or type(end) not in (float, int)
            or start <= 0 or end < start or end - start > 45
            or not 0 <= now - end <= 300):
        raise EvidenceUnavailable("Unrecorded reboot observation time unavailable")
    obs = value["observations"]
    if not isinstance(obs, dict) or set(obs) != set(SOURCES):
        raise EvidenceUnavailable("Unrecorded reboot observation scope unavailable")
    for name, source in SOURCES.items():
        item = obs[name]
        if (not isinstance(item, dict) or item.get("source") != source
                or type(item.get("observedAt")) not in (float, int)
                or not start <= item["observedAt"] <= end):
            raise EvidenceUnavailable("Unrecorded reboot observation lineage unavailable")
    qemu = obs["qemu"]
    ids = qemu.get("processIds")
    if (set(qemu) != {"source", "observedAt", "processIds", "complete"}
            or (qemu.get("complete") is True and
                (not isinstance(ids, list) or any(type(pid) is not int or pid <= 0 for pid in ids)
                 or ids != sorted(set(ids))))
            or (qemu.get("complete") is False and ids is not None)
            or type(qemu.get("complete")) is not bool):
        raise EvidenceUnavailable("QEMU observation schema unavailable")
    bridge = obs["bridge"]
    bridge_names = bridge.get("bridgeNames")
    links = bridge.get("linkNames")
    taps = bridge.get("vmTapInterfaces")
    if (set(bridge) != {"source", "observedAt", "linkNames", "bridgeNames",
                       "vmTapInterfaces", "complete"}
            or (bridge.get("complete") is True and
                (not isinstance(links, list) or links != sorted(set(links))
                 or any(not isinstance(name, str) or not name for name in links)
                 or bridge_names != sorted(set(links).intersection(BRIDGES))
                 or taps != sorted(name for name in links if _is_vm_tap(name))))
            or (bridge.get("complete") is False and
                (links is not None or bridge_names is not None or taps is not None))
            or type(bridge.get("complete")) is not bool):
        raise EvidenceUnavailable("Bridge observation schema unavailable")
    for name, target in (("apiDirect", DIRECT), ("apiRelay", RELAY)):
        item = obs[name]
        reason = item.get("reasonCode")
        allowed = {"Reachable": True, "ConnectionRefused": False,
                   "ConnectEagain": None, "NetworkUnreachable": False,
                   "NoRoute": False, "Inconclusive": None, "Unavailable": None}
        if (set(item) != {"source", "observedAt", "target", "reachable", "reasonCode"}
                or item.get("target") != target or reason not in allowed
                or item.get("reachable") is not allowed[reason]
                or (name == "apiRelay" and reason not in
                    ("Reachable", "ConnectionRefused", "Inconclusive", "Unavailable"))):
            raise EvidenceUnavailable("API observation schema unavailable")


def load_receipt(ledger: Path, path: Path, sha: str) -> dict:
    expected = receipt_path(ledger, sha)
    if (len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha)
            or Path(path) != expected or expected.is_symlink()
            or expected.parent.is_symlink()):
        raise EvidenceUnavailable("Observation receipt path unavailable")
    try:
        raw = expected.read_bytes()
    except OSError as exc:
        raise EvidenceUnavailable("Observation receipt unavailable") from exc
    if len(raw) > 16_384 or hashlib.sha256(raw).hexdigest() != sha:
        raise EvidenceUnavailable("Observation receipt hash drift")
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise EvidenceUnavailable("Observation receipt JSON unavailable") from exc
    if _canonical(value) != raw:
        raise EvidenceUnavailable("Observation receipt encoding unavailable")
    validate_receipt(value)
    return value


def _wsl(distro: str, *command: str) -> str:
    result = subprocess.run(["wsl.exe", "-d", distro, "--", *command],
                            text=True, capture_output=True, timeout=8, check=False)
    if result.returncode or len(result.stdout) > 131_072:
        raise EvidenceUnavailable("WSL observation unavailable")
    return result.stdout


def _tcp(host: str, port: int) -> str:
    try:
        with socket.create_connection((host, port), timeout=2):
            return "Reachable"
    except ConnectionRefusedError:
        return "ConnectionRefused"
    except (OSError, TimeoutError):
        return "Inconclusive"


def _qemu_process_ids(ps_output: str) -> list[int]:
    """Treat QEMU/KVM executable aliases as live, including truncated Linux comm."""
    pids = []
    for line in ps_output.splitlines():
        fields = line.split(None, 1)
        if len(fields) != 2:
            raise EvidenceUnavailable("Process observation incomplete")
        pid, comm = fields
        if not pid.isdecimal():
            raise EvidenceUnavailable("Process observation incomplete")
        # Linux comm is truncated to 15 bytes. Be deliberately conservative:
        # qemu-system-x86_64, qemu-kvm and wrapper aliases must all block.
        if comm.casefold().startswith(("qemu", "kvm")):
            pids.append(int(pid))
    return sorted(pids)


def collect(ledger: Path, *, distro: str) -> tuple[Path, str]:
    """Create an O_EXCL receipt; never open or modify the ledger or cluster."""
    start = time.time()
    errors = []
    try:
        pids = _qemu_process_ids(_wsl(distro, "ps", "-eo", "pid=,comm="))
    except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired, ValueError) as exc:
        pids = None
        errors.append({"source": "qemu", "errorType": "Timeout" if isinstance(
            exc, subprocess.TimeoutExpired) else "Unavailable"})
    qemu = {"source": SOURCES["qemu"], "observedAt": time.time(),
            "processIds": pids, "complete": pids is not None}
    try:
        links = json.loads(_wsl(distro, "ip", "-j", "link", "show"))
        if not isinstance(links, list):
            raise ValueError("link schema")
        names = sorted({item["ifname"] for item in links})
        if any(not isinstance(name, str) or not name for name in names):
            raise ValueError("link name schema")
    except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired,
            ValueError, KeyError, TypeError) as exc:
        names = None
        errors.append({"source": "bridge", "errorType": "Timeout" if isinstance(
            exc, subprocess.TimeoutExpired) else "Unavailable"})
    bridge = {"source": SOURCES["bridge"], "observedAt": time.time(),
              "linkNames": names,
              "bridgeNames": sorted(set(names).intersection(BRIDGES)) if names is not None else None,
              "vmTapInterfaces": sorted(name for name in names if _is_vm_tap(name))
              if names is not None else None, "complete": names is not None}
    # Direct vantage runs inside WSL. Unknown errno remains unknown.
    direct_code = ("import socket; s=socket.socket(); s.settimeout(2); "
                   "r=s.connect_ex(('192.168.240.11',6443)); "
                   "print({0:'Reachable',111:'ConnectionRefused',11:'ConnectEagain',"
                   "101:'NetworkUnreachable',113:'NoRoute'}.get(r,'Inconclusive'))")
    try:
        direct_reason = _wsl(distro, "python3", "-c", direct_code).strip()
        if direct_reason not in ("Reachable", "ConnectionRefused", "ConnectEagain",
                                 "NetworkUnreachable", "NoRoute", "Inconclusive"):
            raise ValueError("direct probe schema")
    except (EvidenceUnavailable, OSError, subprocess.TimeoutExpired, ValueError) as exc:
        direct_reason = "Unavailable"
        errors.append({"source": "apiDirect", "errorType": "Timeout" if isinstance(
            exc, subprocess.TimeoutExpired) else "Unavailable"})
    direct = {"source": SOURCES["apiDirect"], "observedAt": time.time(),
              "target": DIRECT, "reachable": {"Reachable": True, "ConnectionRefused": False,
              "NetworkUnreachable": False, "NoRoute": False}.get(direct_reason),
              "reasonCode": direct_reason}
    relay_reason = _tcp("127.0.0.1", 16443)
    relay = {"source": SOURCES["apiRelay"], "observedAt": time.time(),
             "target": RELAY, "reachable": {"Reachable": True,
             "ConnectionRefused": False}.get(relay_reason),
             "reasonCode": relay_reason}
    receipt = {"schemaVersion": SCHEMA, "source": "bounded-read-only-wsl-kvm-host/v1",
               "collectorSourceSha256": source_sha256(), "evidenceState": "unknown",
               "hostStateLossProof": False, "recoveryAuthorized": False,
               "collectionPhase": "after-reboot", "startedAt": start,
               "completedAt": time.time(), "observations": {
                   "qemu": qemu, "bridge": bridge, "apiDirect": direct, "apiRelay": relay},
               "errors": errors}
    validate_receipt(receipt)
    raw = _canonical(receipt)
    sha = hashlib.sha256(raw).hexdigest()
    path = receipt_path(ledger, sha)
    path.parent.mkdir(mode=0o700, exist_ok=True)
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    if os.name != "nt":
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    return path, sha


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--distro", default="Ubuntu")
    args = parser.parse_args()
    path, sha = collect(args.ledger, distro=args.distro)
    print(json.dumps({"receiptPath": str(path), "sha256": sha}, sort_keys=True))


if __name__ == "__main__":
    main()
