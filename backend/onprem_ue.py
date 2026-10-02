"""Durable on-prem UE intent and identity-correlated evidence.

No observed counter is derived from intent, pod replicas, or success log text.
The collector contract is deliberately versioned; missing collectors fail closed.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from datetime import datetime, timezone
import ipaddress
import json
import math
import os
from pathlib import Path
import sqlite3
import time
from typing import Any
from urllib.request import Request, urlopen

SLICES = {
    "embb": {"sst": 1, "sd": "000001", "pool": "10.101.0.0/21"},
    "urllc": {"sst": 2, "sd": "000002", "pool": "10.102.0.0/21"},
    "mmtc": {"sst": 3, "sd": "000004", "pool": "10.103.0.0/21"},
    "v2x": {"sst": 4, "sd": "000005", "pool": "10.104.0.0/21"},
}
BASE_IMSI = 208930100000001
SOURCES = ("ue", "amf", "smf", "upf", "traffic")
ENDPOINTS = {name: f"172.22.{61 + index}.20" for index, name in enumerate(SLICES)}
COUNTERS = ("requested", "allocated", "registered", "pduEstablished", "trafficVerified", "failed")


def timestamp(value: float | None = None) -> str:
    return datetime.fromtimestamp(time.time() if value is None else value, timezone.utc).isoformat()


def seconds(value: Any) -> float:
    if not isinstance(value, str):
        raise ValueError("observation timestamp must be ISO 8601")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("observation timestamp must include timezone")
    return dt.timestamp()


def validate_counts(body: Any) -> dict[str, int]:
    if not isinstance(body, dict) or set(body) != set(SLICES):
        raise ValueError("Provide exactly embb, urllc, mmtc and v2x")
    if any(type(value) is not int or not 0 <= value <= 1000 for value in body.values()):
        raise ValueError("Each slice count must be an integer between 0 and 1000")
    if sum(body.values()) > 1000:
        raise ValueError("Total UE count must not exceed 1000")
    return {key: body[key] for key in SLICES}


def allocate(counts: dict[str, int]) -> list[dict[str, Any]]:
    """Stable credentials belong to immutable SUPI groups, not mutable slices."""
    result = []
    offset = 0
    for name, count in counts.items():
        for _ in range(count):
            result.append({"supi": f"imsi-{BASE_IMSI + offset}", "slice": name,
                           "credentialGroup": offset // 250})
            offset += 1
    return result


def shards(allocation: list[dict[str, Any]], batch_size: int = 50) -> list[dict[str, Any]]:
    """A fixed-count UERANSIM process is a launch unit (at most 250 UEs).

    Smaller units enforce the registration ramp; never cross credential groups.
    """
    if type(batch_size) is not int or not 1 <= batch_size <= 250:
        raise ValueError("batch_size must be between 1 and 250")
    result: list[dict[str, Any]] = []
    for item in allocation:
        if (not result or result[-1]["slice"] != item["slice"]
                or result[-1]["credentialGroup"] != item["credentialGroup"]
                or len(result[-1]["supis"]) >= batch_size):
            result.append({"slice": item["slice"], "credentialGroup": item["credentialGroup"], "supis": []})
        result[-1]["supis"].append(item["supi"])
    return result


def blank_status(generation: int = 0, counts: dict[str, int] | None = None) -> dict[str, Any]:
    counts = counts or {name: 0 for name in SLICES}
    slices = {name: {**{key: 0 for key in COUNTERS}, "requested": count,
                     "allocated": count if generation else 0, "status": "requested" if generation else "not_configured"}
              for name, count in counts.items()}
    return {"generation": generation, "status": "requested" if generation else "not_configured",
            **{key: sum(item[key] for item in slices.values()) for key in COUNTERS},
            "slices": slices, "observedAt": None, "evidenceSources": [], "errors": [],
            "stableSince": None, "perUe": [], "runtime": "kubeadm",
            "credentialModel": "shared-per-immutable-250-SUPI-group"}


def ran_connected(status, now=None):
    """RAN connectivity is independent of a clean/stopped zero-UE lifecycle."""
    now=time.time() if now is None else now
    health=status.get('ranHealth',{})
    try:
        return (health.get('source')=='native-ngap-sctp/v2' and health.get('connected') is True
                and set(health.get('slices',{}))==set(SLICES)
                and all(row.get('available') is True and row.get('ngapAssociated') is True
                        and row.get('source')=='native-ngap-sctp/v2'
                        and row.get('gnbIncarnation') and row.get('amfIncarnation') and row.get('peer',{}).get('ngSetupState')=='CONNECTED'
                        and -1<=now-seconds(row.get('observedAt'))<=15 for row in health['slices'].values()))
    except (ValueError,TypeError,KeyError):return False


class GenerationStore:
    """SQLite transactions serialize intent writers across server processes."""
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("CREATE TABLE IF NOT EXISTS generations (id INTEGER PRIMARY KEY AUTOINCREMENT, desired TEXT NOT NULL, allocation TEXT NOT NULL, created REAL NOT NULL, status TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS ue_reconciliation_watchdogs (generation_id INTEGER PRIMARY KEY, last_established REAL NOT NULL)")
            legacy = db.execute("SELECT g.id,g.desired,g.created,g.status FROM generations g LEFT JOIN ue_reconciliation_watchdogs w ON w.generation_id=g.id WHERE w.generation_id IS NULL AND g.id=(SELECT MAX(id) FROM generations)").fetchone()
            if legacy:
                result = json.loads(legacy[3])
                if result.get("generation") == legacy[0]:
                    # Migration retains an original historical observation, not
                    # restart time. It does not make public evidence fresh.
                    self._checkpoint(db, result, legacy[1], legacy[2], historical=True)

    def connect(self):
        return sqlite3.connect(self.path, timeout=30)

    @staticmethod
    def decode(row):
        if row is None:
            return None
        return {"generation": row[0], "desired": json.loads(row[1]), "allocation": json.loads(row[2]),
                "created": row[3], "result": json.loads(row[4]),
                "lastEstablishedAt": row[5] if len(row) > 5 else None}

    def current(self):
        with self.connect() as db:
            return self.decode(db.execute("SELECT g.*, w.last_established FROM generations g LEFT JOIN ue_reconciliation_watchdogs w ON w.generation_id=g.id ORDER BY g.id DESC LIMIT 1").fetchone())

    def history_allocations(self) -> set[str]:
        with self.connect() as db:
            return {item["supi"] for row in db.execute("SELECT allocation FROM generations") for item in json.loads(row[0])}

    def request(self, counts: dict[str, int]):
        counts = validate_counts(counts)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            current = self.decode(db.execute("SELECT * FROM generations ORDER BY id DESC LIMIT 1").fetchone())
            if current and current["desired"] == counts:
                return current, False
            cursor = db.execute("INSERT INTO generations(desired, allocation, created, status) VALUES (?, ?, ?, ?)",
                                (json.dumps(counts), json.dumps(allocate(counts)), time.time(), "{}"))
            result = blank_status(cursor.lastrowid, counts)
            db.execute("UPDATE generations SET status=? WHERE id=?", (json.dumps(result), cursor.lastrowid))
            return self.decode(db.execute("SELECT * FROM generations WHERE id=?", (cursor.lastrowid,)).fetchone()), True

    def save(self, result):
        with self.connect() as db:
            # An old reconciliation must never overwrite the active generation.
            updated = db.execute("UPDATE generations SET status=? WHERE id=? AND id=(SELECT MAX(id) FROM generations)",
                                 (json.dumps(result), result["generation"]))
            if not updated.rowcount:
                return
            desired, created = db.execute("SELECT desired, created FROM generations WHERE id=?", (result["generation"],)).fetchone()
            self._checkpoint(db, result, desired, created)

    @staticmethod
    def _checkpoint(db, result, desired, created, *, historical=False):
        requested = sum(json.loads(desired).values())
        try:
            observed = seconds(result.get("observedAt"))
        except (ValueError, TypeError, OverflowError):
            return
        # This is private watchdog state, never fresh public network evidence.
        age = time.time() - observed
        if (result.get("status") == "established" and requested > 0
                and created <= observed and age >= 0 and (historical or age <= 15)
                and all(type(result.get(key)) is int and result[key] == requested
                        for key in ("requested", "allocated", "registered", "pduEstablished", "trafficVerified"))
                and type(result.get("failed")) is int and result["failed"] == 0):
            db.execute("INSERT INTO ue_reconciliation_watchdogs(generation_id,last_established) VALUES (?,?) ON CONFLICT(generation_id) DO UPDATE SET last_established=MAX(last_established,excluded.last_established)",
                       (result["generation"], observed))


class EvidenceUnavailable(RuntimeError):
    pass


class HttpEvidenceAdapter:
    """Trusted read-only collector, NOT an API accepting evidence from the UI.

    v1 snapshot: generation, observedAt, sources (all five with available,
    source, observedAt), ues (one per SUPI), gnb (per-slice NGAP observation).
    The deployment must provide a native NF/PFCP collector implementing this
    contract. No generic Prometheus count is accepted as per-UE proof.
    """
    def __init__(self, url: str = "", token: str = ""):
        self.url, self.token = url, token

    def observe(self, generation: int):
        if not self.url:
            raise EvidenceUnavailable("CITYVERSE_ONPREM_EVIDENCE_URL is not configured")
        request = Request(f"{self.url.rstrip('/')}/v1/generations/{generation}/evidence",
                          headers={"Authorization": f"Bearer {self.token}"} if self.token else {})
        try:
            with urlopen(request, timeout=10) as response:
                data = json.load(response)
        except Exception:
            raise EvidenceUnavailable("NF evidence collector is unavailable") from None
        if not isinstance(data, dict) or data.get("schemaVersion") != "cityverse.evidence/v1":
            raise EvidenceUnavailable("Unsupported NF evidence collector schema")
        return data


class EvidenceVerifier:
    def __init__(self, max_age: float = 15, stable_seconds: float = 60, endpoints=None):
        self.max_age, self.stable_seconds = max_age, stable_seconds
        self.endpoints = dict(ENDPOINTS if endpoints is None else endpoints)
        self._generation = None
        self._epoch = None
        self._since: float | None = None
        self._last: float | None = None

    def reset(self):
        self._since = self._last = None

    def fresh(self, observed: Any, now: float, created: float, *, future_skew: float = 1):
        value = seconds(observed)
        return created <= value <= now + future_skew and now - value <= self.max_age

    def evaluate(self, generation: dict, evidence: dict, now: float | None = None):
        now = time.time() if now is None else now
        result = blank_status(generation["generation"], generation["desired"])
        # Retain original native source times/identities for UI and AI. Zero UE
        # cleanup can still be verified while transport health is unavailable.
        try:
            result['ranHealth']={'source':'native-ngap-sctp/v2','connected':True,
                                 'slices':json.loads(json.dumps(evidence.get('gnb',{})))}
            result['ranHealth']['connected']=bool(ran_connected(result,now))
            if evidence.get("generation") != generation["generation"]:
                raise EvidenceUnavailable("Evidence belongs to another generation")
            if not self.fresh(evidence.get("observedAt"), now, generation["created"]):
                raise EvidenceUnavailable("Evidence is stale or predates the generation")
            if result["requested"] == 0 and evidence.get("sources", {}).get("smf", {}).get("inventoryComplete") is False:
                raise EvidenceUnavailable("SMF exposes no complete context inventory; zero-session completion cannot be verified")
            for name in SOURCES:
                if name == "traffic" and result["requested"] == 0:
                    # A release-only snapshot deliberately does not run a UE
                    # traffic probe once no bearer should exist.
                    continue
                source = evidence.get("sources", {}).get(name, {})
                if source.get("available") is not True or not source.get("source") or not self.fresh(
                        source.get("observedAt"), now, generation["created"],
                        future_skew=5 if name in {"ue", "upf", "traffic"} else 1):
                    raise EvidenceUnavailable(f"{name} identity evidence is unavailable or stale")
                result["evidenceSources"].append(source["source"])
            rows = evidence.get("ues")
            if not isinstance(rows, list) or any(not isinstance(row, dict) or not isinstance(row.get("supi"), str) for row in rows):
                raise EvidenceUnavailable("Malformed per-UE evidence")
            identities = Counter(row["supi"] for row in rows)
            addresses = Counter(row.get("smf", {}).get("ip") for row in rows if row.get("smf", {}).get("ip"))
            interfaces = Counter((row.get("ue", {}).get("podUid"), row.get("ue", {}).get("tun")) for row in rows)
            pfcp_sessions = Counter((row.get("upf", {}).get("upf"), row.get("upf", {}).get("pfcpSeid")) for row in rows)
            uplink_tunnels = Counter((row.get("upf", {}).get("upf"), row.get("upf", {}).get("uplinkTeid")) for row in rows)
            expected = {item["supi"]: item["slice"] for item in generation["allocation"]}
            unexpected = [row["supi"] for row in rows if row["supi"] not in expected]
            if unexpected:
                result["errors"].append(f"Residual runtime contexts: {len(unexpected)}")
            by_supi = {row["supi"]: row for row in rows}
            try:
                upf_epochs = json.loads(evidence.get("sources", {}).get("upf", {}).get("epoch", "{}"))
            except (TypeError, ValueError):
                upf_epochs = {}
            if not isinstance(upf_epochs, dict):
                upf_epochs = {}
            for supi, name in expected.items():
                row = by_supi.get(supi, {})
                counts = result["slices"][name]
                amf, smf, upf, ue, probe = [row.get(source, {}) for source in ("amf", "smf", "upf", "ue", "traffic")]
                unique = identities[supi] == 1
                if row and (type(row.get("generation")) is not int or row["generation"] != generation["generation"]):
                    unique = False
                    result["errors"].append("Residual UE evidence from another generation")
                registered = unique and amf.get("registered") is True and self.fresh(amf.get("observedAt"), now, generation["created"])
                counts["registered"] += int(registered)
                ip = smf.get("ip")
                try:
                    network = ipaddress.ip_network(SLICES[name]["pool"])
                    address = ipaddress.ip_address(ip)
                    valid_ip = address in network and address not in {network.network_address, network.broadcast_address} and addresses[ip] == 1
                except (ValueError, TypeError):
                    valid_ip = False
                session_id = smf.get("sessionId")
                valid_session = isinstance(session_id, str) and session_id.isdigit() and 1 <= int(session_id) <= 255
                pdu = bool(registered and valid_session and type(smf.get("sessionCount")) is int and smf["sessionCount"] == 1
                           and smf.get("established") is True and type(smf.get("sst")) is int and smf["sst"] == SLICES[name]["sst"]
                           and smf.get("sd") == SLICES[name]["sd"] and smf.get("dnn") == "internet"
                           and smf.get("upf") == f"upf-{name}" and valid_ip
                           and self.fresh(smf.get("observedAt"), now, generation["created"]))
                counts["pduEstablished"] += int(pdu)
                traffic = bool(pdu and ue.get("running") is True and ue.get("podUid") and ue.get("tun")
                               and interfaces[(ue.get("podUid"), ue.get("tun"))] == 1
                               and ue.get("ip") == ip and ue.get("sessionId") == session_id
                               and upf.get("upf") == f"upf-{name}" and upf.get("sessionId") == session_id
                               and upf.get("ip") == ip and isinstance(upf.get("pfcpSeid"), str)
                               and upf["pfcpSeid"].isdigit() and 0 < int(upf["pfcpSeid"]) < 2**64
                               and pfcp_sessions[(upf.get("upf"), upf.get("pfcpSeid"))] == 1
                               and uplink_tunnels[(upf.get("upf"), upf.get("uplinkTeid"))] == 1
                               and all(type(upf.get(key)) is int and 0 < upf[key] < 2**32 for key in ("uplinkTeid", "downlinkTeid"))
                               and probe.get("success") is True and probe.get("interface") == ue.get("tun")
                               and probe.get("podUid") == ue.get("podUid") and probe.get("sourceIp") == ip
                               and probe.get("sessionId") == session_id and probe.get("endpoint") == self.endpoints.get(name)
                               and type(probe.get("received")) is int and type(probe.get("transmitted")) is int
                               and probe["received"] >= 1
                               and probe.get("transmitted", 0) >= probe.get("received", 0)
                               and self.fresh(ue.get("observedAt"), now, generation["created"], future_skew=5)
                               and self.fresh(upf.get("observedAt"), now, generation["created"], future_skew=5)
                               and self.fresh(probe.get("observedAt"), now, generation["created"], future_skew=5))
                counts["trafficVerified"] += int(traffic)
                nas = row.get('nas', {})
                nas_valid = (isinstance(nas, dict) and unique
                    and row.get('generation') == generation['generation']
                    and type(nas.get('generation')) is int and nas.get('generation') == generation['generation']
                    and nas.get('supi') == supi and bool(row.get('ownedPodUid'))
                    and nas.get('podUid') == row.get('ownedPodUid')
                    and nas.get('source') == 'owned-ueransim-nr-cli-status'
                    and self.fresh(nas.get('observedAt'), now, generation['created']))
                denied = bool(nas_valid and nas.get('rmState') == 'RM-DEREGISTERED'
                    and nas.get('updateState') == '5U3-ROAMING-NOT-ALLOWED'
                    and isinstance(nas.get('mmState'), str) and nas['mmState'].startswith('MM-DEREGISTERED/'))
                counts["failed"] += int(denied or bool(row.get("failed")) or not unique and supi in by_supi)
                # Whitelist every field; never forward arbitrary collector payload/secrets.
                result["perUe"].append({"supi": supi, "slice": name, "generation": row.get("generation"), "registered": registered,
                                        "pduEstablished": pdu, "trafficVerified": traffic,
                                        "ip": ip if valid_ip else None, "sessionId": session_id,
                                        "podUid": ue.get("podUid") or (nas.get('podUid') if nas_valid else None), "interface": ue.get("tun"),
                                        "failureCode": 'ue.registration_rejected' if denied else None,
                                        "nas": {key: nas.get(key) for key in ('source', 'supi', 'generation', 'podUid', 'observedAt', 'rmState', 'mmState', 'updateState')} if nas_valid else None,
                                        "upf": smf.get("upf"), "endpoint": probe.get("endpoint"),
                                        "smContextRef": smf.get("smContextRef"), "dnn": smf.get("dnn"),
                                        "sst": smf.get("sst"), "sd": smf.get("sd"),
                                        "pfcpSeid": upf.get("pfcpSeid"), "upfEpoch": upf_epochs.get(name),
                                        "observedAt": probe.get("observedAt") if traffic else None})
            for key in COUNTERS:
                result[key] = sum(item[key] for item in result["slices"].values())
            complete = (not result["errors"] and not unexpected and result["failed"] == 0 and all(result[key] == result["requested"] for key in COUNTERS[:-1]))
            epoch = evidence.get("sources", {}).get("upf", {}).get("epoch")
            if self._generation != result["generation"] or self._epoch != epoch or self._last is None or now - self._last > self.max_age:
                self._since = None
            self._epoch = epoch
            self._generation, self._last = result["generation"], now
            if complete:
                self._since = now if self._since is None else self._since
                result["stableSince"] = timestamp(self._since)
                # Collection can take seconds: evaluation time cannot extend
                # the native observation window, nor may tolerated clock skew.
                # Compare durations within their own precision domains: raw
                # evaluation clocks versus serialized observation clocks.
                observed_duration = max(0, min(now - self._since,
                    seconds(evidence["observedAt"]) - seconds(result["stableSince"])))
                result["status"] = ("established" if result["requested"] else "stopped") if observed_duration >= self.stable_seconds else "verifying_traffic"
            else:
                self._since = None
                result["status"] = "degraded" if unexpected else "registering" if result["registered"] < result["requested"] else "establishing_pdu" if result["pduEstablished"] < result["requested"] else "verifying_traffic"
            result["observedAt"] = evidence["observedAt"]
        except (EvidenceUnavailable, ValueError, TypeError, KeyError, AttributeError) as exc:
            self.reset()
            result = blank_status(generation["generation"], generation["desired"])
            result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Malformed identity evidence"])
        for item in result["slices"].values():
            item["status"] = result["status"]
        return result


class UEController:
    def __init__(self, store: GenerationStore, adapter=None, driver=None, poll_seconds: float = 2):
        self.store = store
        if adapter is None and os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") == "native":
            from backend.onprem_collector import configured_native_collector
            adapter = configured_native_collector(store, driver)
        self.adapter = adapter or HttpEvidenceAdapter(os.environ.get("CITYVERSE_ONPREM_EVIDENCE_URL", ""), os.environ.get("CITYVERSE_ONPREM_EVIDENCE_TOKEN", ""))
        if adapter is None and os.environ.get("CITYVERSE_ONPREM_AMF_OAM_URL"):
            from backend.onprem_oam import CombinedEvidenceAdapter, NativeOamAdapter
            self.adapter = CombinedEvidenceAdapter(NativeOamAdapter(
                os.environ["CITYVERSE_ONPREM_AMF_OAM_URL"], os.environ.get("CITYVERSE_ONPREM_SMF_OAM_URL", ""),
                os.environ.get("CITYVERSE_ONPREM_OAM_TOKEN", ""), reference_db=store.path.with_suffix(".oam.sqlite3")), self.adapter)
        self.driver = driver
        self.verifier = EvidenceVerifier()
        self.poll_seconds = poll_seconds
        self._lock = asyncio.Lock()
        self._process_lock = None
        self.timeout = float(os.environ.get("CITYVERSE_ONPREM_UE_TIMEOUT", "900"))
        # Never write recovery state until this process owns the OS fence.
        self._needs_recovery = True
        self._bootstrap = {"generation": 0, "desired": {name: 0 for name in SLICES}, "allocation": [], "created": time.time()}
        self._bootstrap_result = blank_status()

    def status(self):
        current = self.store.current()
        if not current:
            if self._bootstrap_result.get("status") == "stopped" and time.time() - seconds(self._bootstrap_result.get("observedAt")) > self.verifier.max_age:
                self._bootstrap_result = blank_status()
                self._bootstrap_result.update(status="verification_unavailable", errors=["Native bootstrap observation expired"])
            return self._bootstrap_result
        if self._needs_recovery:
            result = blank_status(current["generation"], current["desired"])
            result.update(status="verification_unavailable", errors=["Runtime reconciliation pending after backend restart"])
            for item in result["slices"].values():
                item["status"] = result["status"]
            return result
        result = current["result"]
        if result.get("status") in {"established", "stopped"} and (not result.get("observedAt") or time.time() - seconds(result["observedAt"]) > self.verifier.max_age):
            self.verifier.reset()
            result = blank_status(current["generation"], current["desired"])
            result.update(status="verification_unavailable", errors=["Last observation expired"])
            for item in result["slices"].values():
                item["status"] = result["status"]
        return result

    def acquire(self):
        """One controller process owns a state DB; OS releases lock on crash."""
        handle = open(str(self.store.path) + ".lock", "a+b")
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                if not handle.read(1):
                    handle.write(b"0")
                    handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise RuntimeError("Another on-prem UE controller already owns this state database") from None
        self._process_lock = handle
        current = self.store.current()
        if current:
            self.store.save(self.status())
        self._needs_recovery = False

    def release(self):
        if self._process_lock:
            self._process_lock.close()
            self._process_lock = None

    async def request(self, counts):
        async with self._lock:
            blocker = self.mutation_blocker(counts)
            if blocker:
                # All callers, including internal round/runtime adapters, must
                # obey the same residual-generation quarantine as the HTTP
                # route.  Do not let a new durable generation hide the failed
                # one before a separately authorized operator reconciliation.
                raise EvidenceUnavailable(blocker)
            current, changed = self.store.request(counts)
            if changed:
                self.verifier.reset()
            return current["result"]

    def mutation_blocker(self, counts):
        """Return a fixed fail-closed reason for unsafe generation changes."""
        current = self.store.current()
        if current is None or current.get("desired") == counts:
            return None
        status = self.status()
        rows = status.get("perUe", [])
        if (status.get("generation") != current.get("generation")
                or status.get("status") not in {"established", "stopped"}
                or status.get("errors")
                or any(row.get("generation") != current.get("generation") for row in rows)):
            return "Current UE generation requires operator reconciliation before resize or retirement"
        return None

    async def reconcile(self):
        async with self._lock:
            self._needs_recovery = False
            current = self.store.current()
            if current is None:
                if os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") == "native":
                    try:
                        evidence = await asyncio.to_thread(self.adapter.observe, 0)
                        self._bootstrap_result = self.verifier.evaluate(self._bootstrap, evidence)
                    except Exception as exc:
                        self.verifier.reset()
                        self._bootstrap_result = blank_status()
                        self._bootstrap_result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Native bootstrap evidence unavailable"])
                return self.status()
            try:
                # Zero is a persistent stop intent, not an expiring launch.
                # Its old-generation Pods must continue through ordinary guarded
                # retirement; cleanup(current_generation) cannot find those Pods.
                timeout_anchor = current["created"]
                last_established = current.get("lastEstablishedAt")
                if (type(last_established) in (int, float) and math.isfinite(last_established)
                        and timeout_anchor <= last_established <= time.time()):
                    timeout_anchor = last_established
                if self.driver is not None and sum(current["desired"].values()) > 0 and time.time() - timeout_anchor > self.timeout and current["result"].get("status") not in {"established", "stopped"}:
                    try:
                        evidence = await asyncio.to_thread(getattr(self.adapter, 'observe_release', self.adapter.observe), current["generation"])
                    except Exception:
                        evidence = None
                    cleanup_error = None
                    try:
                        await asyncio.to_thread(self.driver.cleanup, current["generation"], evidence)
                    except EvidenceUnavailable as exc:
                        cleanup_error = str(exc)
                    result = self.verifier.evaluate(current, evidence) if evidence else dict(current["result"])
                    result.update(status="degraded" if evidence is None or evidence.get("ues") else "failed",
                                  errors=["Reconciliation timed out; graceful UE shutdown requested; release remains independently verified"] + ([cleanup_error] if cleanup_error else []))
                    for item in result["slices"].values():
                        item["status"] = result["status"]
                    self.verifier.reset()
                    self.store.save(result)
                    return result
                retirement = self.driver is not None and hasattr(self.driver, 'retirement_required') and await asyncio.to_thread(self.driver.retirement_required, current)
                observer = getattr(self.adapter, 'observe_release', self.adapter.observe) if retirement else self.adapter.observe
                evidence = await asyncio.to_thread(observer, current["generation"])
                if self.driver is not None:
                    await asyncio.to_thread(self.driver.reconcile, current, evidence)
                result = self.verifier.evaluate(current, evidence)
            except Exception as exc:
                self.verifier.reset()
                result = blank_status(current["generation"], current["desired"])
                result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Runtime or identity evidence adapter is unavailable; no completion inferred"])
                for item in result["slices"].values():
                    item["status"] = result["status"]
            self.store.save(result)
            return result

    async def run(self, broadcast, stop=None):
        stop = stop if stop is not None else asyncio.Event()
        while not stop.is_set():
            # Cancelling a to_thread await does not stop its native operation.
            # Keep reconciliation alive until it finishes before releasing the
            # process fence, even if the surrounding server is cancelled.
            active = asyncio.create_task(self.reconcile())
            try:
                result = await asyncio.shield(active)
            except asyncio.CancelledError:
                await asyncio.shield(active)
                raise
            await broadcast({"type": "ue_status", "payload": result})
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.poll_seconds)
            except asyncio.TimeoutError:
                pass
