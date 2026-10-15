"""Durable, serial application-round admission; never infers network evidence."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
from backend.onprem.evidence import batch_receipts as batch_receipts
import hashlib
import json
import math
import re
from pathlib import Path
import sqlite3
from uuid import UUID, uuid4

EVENT_SLICES = {"concert": "embb", "typhoon": "urllc", "accident": "v2x",
                "medical": "urllc", "iot_surge": "mmtc"}
SCENARIO_SLICES = {"baseline": "embb", **EVENT_SLICES}
MAX_ROUND_UES = 100
STAGES = ("preflight", "allocating", "registering", "establishing_pdu",
          "verifying_connectivity", "measuring_baseline", "applying_policy",
          "verifying_policy", "measuring_result", "results_ready", "cleaning", "completed")


class RoundConflict(ValueError):
    pass


class ScenarioRequestError(ValueError):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code = code


class RequestIdConflict(RoundConflict):
    pass


class RoundUnavailable(RoundConflict):
    """Valid input cannot currently run against the native environment."""


def maintenance_pending(snapshot):
    """Unknown/malformed maintenance is quarantined, never automatically expired."""
    marker = snapshot.get("gen17PartialRelease", ...)
    gen17_pending = (marker is not ...
                     and (not isinstance(marker, dict) or marker.get("state") != "acknowledged"))
    gen34_marker = snapshot.get("gen34PartialRecovery", ...)
    gen34_pending = (gen34_marker is not ...
                     and (not isinstance(gen34_marker, dict)
                          or gen34_marker.get("state") != "acknowledged"))
    return (gen17_pending or gen34_pending
            or any("maintenance" in action and
               (not isinstance(action["maintenance"], dict) or
                action["maintenance"].get("state") != "acknowledged")
               for action in snapshot.get("actions", [])))


def maintenance_digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def _maintenance_time(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise RoundConflict("Invalid maintenance timestamp")
    return value


def _maintenance_uuid(value):
    try:
        return type(value) is str and str(UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


def _validate_gen13_zero_resident_reservation_sources(
        snapshot, historical_before, zero_bundle, writer_fence, *, now, database_path):
    """Validate the fixed gen13 Phase-A inputs under a held writer fence."""
    from backend.onprem.policy.gen13_round_owned_ue_stop import (
        ACTION_ID, POD_UID, ROUND_ID, digest, validate_before,
    )
    from backend.onprem.policy.wsl_gen14_zero_bundle_collector import (
        BEFORE_FILE_SHA, BEFORE_SHA, SCHEMA, STOP_ID,
    )

    now = _maintenance_time(now)
    try:
        if (not isinstance(historical_before, dict)
                or set(historical_before) != {"evidence", "sha256"}
                or historical_before.get("sha256") != BEFORE_SHA
                or digest(historical_before.get("evidence")) != BEFORE_SHA):
            raise ValueError("Historical envelope changed")
        before_evidence = historical_before["evidence"]
        before = validate_before(
            before_evidence.get("roundSnapshot", {}), historical_before,
            expected_sequence=368,
        )
        if (before.get("podUid") != POD_UID or before.get("residentCount") != 50):
            raise ValueError("Historical receiver identity changed")

        if (not isinstance(zero_bundle, dict) or set(zero_bundle) != {"evidence", "sha256"}
                or digest(zero_bundle.get("evidence")) != zero_bundle.get("sha256")):
            raise ValueError("Gen14 zero envelope changed")
        zero = zero_bundle["evidence"]
        zero_fields = {
            "schema", "roundId", "historicalGeneration", "historicalSequence",
            "historicalExecutionOutcome", "historicalResidentCount",
            "currentRoundSequence", "currentRoundSha256", "actionId", "ueStopId",
            "currentGeneration", "currentStatus", "currentStatusErrors", "currentDesired",
            "currentCounts", "beforeFileSha256",
            "beforeSha256", "oldPodUid", "core", "podInventory", "gnb", "upf",
            "physicalPreReadback", "startedAt", "finishedAt", "observedAt",
            "mutationAuthorized",
        }
        expected_zero = {
            "schema": SCHEMA, "roundId": ROUND_ID, "historicalGeneration": 13,
            "historicalSequence": 368, "historicalExecutionOutcome": "failed",
            "historicalResidentCount": 50, "currentRoundSequence": 372,
            "actionId": ACTION_ID, "ueStopId": STOP_ID, "currentGeneration": 14,
            "beforeFileSha256": BEFORE_FILE_SHA,
            "beforeSha256": BEFORE_SHA, "oldPodUid": POD_UID,
            "mutationAuthorized": False,
        }
        if (set(zero) != zero_fields
                or any(zero.get(key) != value for key, value in expected_zero.items())
                or zero.get("currentDesired") != {
                    "embb": 0, "urllc": 0, "mmtc": 0, "v2x": 0,
                }
                or not ((zero.get("currentStatus") == "stopped"
                         and zero.get("currentStatusErrors") == [])
                        or (zero.get("currentStatus") == "verification_unavailable"
                            and zero.get("currentStatusErrors") == [
                                "Native evidence unavailable: phase=native_oam; errorType=EvidenceUnavailable"
                            ]))
                or zero.get("currentCounts") != {
                    "requested": 0, "registered": 0, "pduEstablished": 0,
                    "trafficVerified": 0, "perUe": 0,
                }):
            raise ValueError("Gen14 zero identity changed")

        if (not isinstance(snapshot, dict) or snapshot.get("roundId") != ROUND_ID
                or snapshot.get("generation") != 13 or snapshot.get("sequence") != 372
                or snapshot.get("stage") != "cleaning"
                or snapshot.get("executionOutcome") != "failed"
                or snapshot.get("cleanupStatus") != "blocked"
                or len(snapshot.get("perUe", [])) != 50
                or digest(snapshot) != zero.get("currentRoundSha256")):
            raise ValueError("Current round snapshot changed")
        actions = [a for a in snapshot.get("actions", []) if a.get("id") == ACTION_ID]
        stops = [a for a in snapshot.get("actions", []) if a.get("id") == STOP_ID]
        if (len(actions) != 1 or actions[0].get("cleanupVerified") is not False
                or actions[0].get("token") != before.get("token")
                or digest(actions[0].get("jobs")) != before.get("jobsDigest")
                or digest(actions[0].get("bindings")) != before.get("bindingsDigest")
                or len(stops) != 1 or stops[0].get("kind") != "ue_stop"
                or stops[0].get("roundOwned") is not True
                or stops[0].get("accepted") is not True
                or stops[0].get("sourceGeneration") != 13
                or stops[0].get("sourceSequence") != 368
                or stops[0].get("zeroGeneration") != 14
                or stops[0].get("trafficActionId") != ACTION_ID
                or stops[0].get("receiverPodUid") != POD_UID
                or stops[0].get("beforeSha256") != BEFORE_SHA):
            raise ValueError("Gen13 to gen14 ownership lineage changed")

        leaf_fields = {"count", "complete", "source", "observedAt"}
        core_sources = {
            "amf": "direct-amf-oam-registered-ue-context",
            "smf": "direct-smf-oam-pinned-context-scope",
            "pcf": "direct-pcf-oam-pinned-am-sm-scope",
            "uePods": "two-pinned-kubernetes-namespace-pod-inventories",
        }
        slices = ("embb", "urllc", "mmtc", "v2x")
        if not isinstance(zero.get("core"), dict) or set(zero["core"]) != set(core_sources):
            raise ValueError("Core zero sources are incomplete")
        source_leaves = [(zero["core"][name], source) for name, source in core_sources.items()]
        for family, prefix in (("gnb", "direct-gnb-ue-context-"),
                               ("upf", "direct-upf-pfcp-session-")):
            if not isinstance(zero.get(family), dict) or set(zero[family]) != set(slices):
                raise ValueError("RAN/UPF zero sources are incomplete")
            source_leaves.extend((zero[family][name], prefix + name) for name in slices)

        top_times = [zero.get(key) for key in ("startedAt", "finishedAt", "observedAt")]
        if (any(type(value) not in (int, float) or not math.isfinite(value)
                for value in top_times)
                or not top_times[0] <= top_times[1] <= top_times[2] <= now
                or top_times[2] - top_times[0] > 15 or now - top_times[0] > 15):
            raise ValueError("Gen14 collection window is stale or invalid")
        for leaf, source in source_leaves:
            if (not isinstance(leaf, dict) or set(leaf) != leaf_fields
                    or leaf.get("count") != 0 or leaf.get("complete") is not True
                    or leaf.get("source") != source):
                raise ValueError("Zero source changed or is incomplete")
            stamp = datetime.fromisoformat(leaf.get("observedAt"))
            if (stamp.tzinfo is None or stamp.utcoffset() != timezone.utc.utcoffset(stamp)
                    or not top_times[0] <= stamp.timestamp() <= top_times[2]
                    or now - stamp.timestamp() > 15):
                raise ValueError("Nested zero source timestamp is stale")

        inventory = zero.get("podInventory")
        inventory_fields = {"beforeSha256", "afterSha256", "beforeObservedAt",
                            "afterObservedAt", "uePodCount", "complete", "nfIdentitySha256"}
        if (not isinstance(inventory, dict) or set(inventory) != inventory_fields
                or inventory.get("uePodCount") != 0 or inventory.get("complete") is not True
                or any(not isinstance(inventory.get(key), str)
                       or re.fullmatch(r"[0-9a-f]{64}", inventory[key]) is None
                       for key in ("beforeSha256", "afterSha256", "nfIdentitySha256"))
                or any(type(inventory.get(key)) not in (int, float)
                       or not math.isfinite(inventory[key])
                       for key in ("beforeObservedAt", "afterObservedAt"))
                or not top_times[0] <= inventory["beforeObservedAt"]
                <= inventory["afterObservedAt"] <= top_times[2]
                or now - inventory["beforeObservedAt"] > 15
                or zero["core"]["uePods"]["observedAt"] !=
                   datetime.fromtimestamp(inventory["beforeObservedAt"], timezone.utc).isoformat()):
            raise ValueError("Two-boundary UE Pod inventory provenance is incomplete")

        physical = zero.get("physicalPreReadback")
        physical_fields = {
            "schema", "beforeSha256", "oldPodUid", "oldSandboxId", "oldContainerId",
            "pidNamespace", "netNamespace", "cgroupCount", "socketInodeCount",
            "privilegedReadbackVerified", "retirementBlocked", "mutationAuthorized",
        }
        if (not isinstance(physical, dict) or set(physical) != physical_fields
                or physical.get("schema") != "cityverse.wsl-post-retirement-old-self-check/v1"
                or physical.get("beforeSha256") != BEFORE_SHA
                or physical.get("oldPodUid") != POD_UID
                or physical.get("oldSandboxId") != before_evidence.get("sandboxId")
                or physical.get("oldContainerId") != before_evidence.get("trafficContainerId")
                or physical.get("pidNamespace") != before_evidence.get("pidNamespace")
                or physical.get("netNamespace") != before_evidence.get("netNamespace")
                or type(physical.get("cgroupCount")) is not int
                or physical.get("cgroupCount") <= 0
                or type(physical.get("socketInodeCount")) is not int
                or physical.get("socketInodeCount") < 0
                or physical.get("privilegedReadbackVerified") is not True
                or physical.get("retirementBlocked") is not True
                or physical.get("mutationAuthorized") is not False):
            raise ValueError("Physical old receiver pre-readback is incomplete")

        fence_fields = {
            "backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
            "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent",
            "checkedDatabasePaths", "nodeBootId", "startedAt", "finishedAt", "observedAt",
        }
        checked = writer_fence.get("checkedDatabasePaths") if isinstance(writer_fence, dict) else None
        fence_times = ([writer_fence.get(k) for k in ("startedAt", "finishedAt", "observedAt")]
                       if isinstance(writer_fence, dict) else [])
        if (not isinstance(writer_fence, dict) or set(writer_fence) != fence_fields
                or any(writer_fence.get(k) is not True for k in
                       ("backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent"))
                or not isinstance(checked, list) or str(Path(database_path).resolve()) not in checked
                or len(checked) != len(set(checked))
                or writer_fence.get("nodeBootId") != before_evidence.get("nodeBootId")
                or any(type(value) not in (int, float) or not math.isfinite(value)
                       for value in fence_times)
                or not fence_times[0] <= fence_times[1] <= fence_times[2] <= now
                or now - fence_times[2] > 15):
            raise ValueError("Trusted OS writer fence is incomplete or stale")
    except (KeyError, TypeError, ValueError) as exc:
        raise RoundConflict("Invalid gen13 zero-resident reservation sources") from exc

    return {
        "roundId": ROUND_ID, "generation": 13, "sequence": 372,
        "actionId": ACTION_ID, "token": actions[0]["token"], "oldPodUid": POD_UID,
        "historicalBeforeSha256": BEFORE_SHA, "zeroBundleSha256": zero_bundle["sha256"],
        "writerFenceSha256": digest(writer_fence), "mutationAuthorized": False,
    }


def validate_round(body):
    """Validate the durable envelope, including historical commissioning rounds.

    Public admission must use validate_scenario_request before this validator.
    Historical 0/500-UE journals remain readable and recoverable.
    """
    if not isinstance(body, dict) or set(body) != {"requestId", "baselineUes", "events", "strategy"}:
        raise ValueError("Provide requestId, baselineUes, events and strategy")
    request_id = body["requestId"]
    if not isinstance(request_id, str) or not request_id.strip() or len(request_id) > 128:
        raise ValueError("requestId must be a nonempty string of at most 128 characters")
    events = body["events"]
    if not isinstance(events, dict) or set(events) != set(EVENT_SLICES):
        raise ValueError("Provide exactly the five event UE counts")
    values = [body["baselineUes"], *events.values()]
    if any(type(value) is not int or not 0 <= value <= 500 for value in values):
        raise ValueError("UE counts must be integers from 0 to 500")
    if sum(values) > 500:
        raise ValueError("Baseline plus all event UE counts must not exceed 500")
    if body["strategy"] not in ("none", "static", "ai"):
        raise ValueError("strategy must be none, static or ai")
    return deepcopy(body)


def validate_scenario_request(body):
    """Public traffic admission: exact counts, AI only, 1..100 participants."""
    # Validate types/shape before adding; bool and numeric strings are invalid.
    try:
        valid = validate_round(body)
    except ValueError as exc:
        # Counts above the historical envelope still have the public limit code.
        if (isinstance(body, dict) and set(body) == {"requestId", "baselineUes", "events", "strategy"}
                and isinstance(body.get("events"), dict) and set(body["events"]) == set(EVENT_SLICES)):
            values = [body["baselineUes"], *body["events"].values()]
            if all(type(n) is int and n >= 0 for n in values) and sum(values) > MAX_ROUND_UES:
                raise ScenarioRequestError("UE_LIMIT_EXCEEDED", f"Requested total {sum(values)} exceeds limit {MAX_ROUND_UES}") from None
        raise ScenarioRequestError("INVALID_SCENARIO_ALLOCATION", str(exc)) from None
    total = valid["baselineUes"] + sum(valid["events"].values())
    if total > MAX_ROUND_UES:
        raise ScenarioRequestError("UE_LIMIT_EXCEEDED", f"Requested total {total} exceeds limit {MAX_ROUND_UES}")
    if total == 0:
        raise ScenarioRequestError("EMPTY_TRAFFIC_REQUEST", "Request 1 to 100 traffic UEs; cancel an existing round to stop it")
    if valid["strategy"] != "ai":
        raise ScenarioRequestError("STRATEGY_DISABLED", "Only ai strategy is currently enabled")
    return valid


def slice_counts(allocation):
    counts = dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)
    counts["embb"] = allocation["baselineUes"]
    for event, count in allocation["events"].items():
        counts[EVENT_SLICES[event]] += count
    return counts


def bind_scenarios(allocation, identities):
    """Join allocated SUPIs to disjoint groups, never synthesize observed UEs."""
    queues = {name: [] for name in ("embb", "urllc", "mmtc", "v2x")}
    seen = set()
    for row in identities:
        if row["supi"] in seen or row["slice"] not in queues:
            raise ValueError("Duplicate SUPI or unknown slice")
        seen.add(row["supi"])
        queues[row["slice"]].append(deepcopy(row))
    if {key: len(value) for key, value in queues.items()} != slice_counts(allocation):
        raise ValueError("Observed allocation differs from reserved slice counts")
    groups = [("baseline", "embb", allocation["baselineUes"])]
    groups += [(event, slice_name, allocation["events"][event]) for event, slice_name in EVENT_SLICES.items()]
    result = []
    for scenario, slice_name, count in groups:
        rows, queues[slice_name] = queues[slice_name][:count], queues[slice_name][count:]
        result.extend({**row, "scenario": scenario} for row in rows)
    return result


def idle_snapshot():
    return {"roundId": None, "generation": None, "policyRevision": 0, "sequence": 0,
            "observedAt": None, "stage": "idle", "executionOutcome": None,
            "cleanupStatus": "not_started", "allocation": {"baselineUes": 0,
            "events": dict.fromkeys(EVENT_SLICES, 0), "total": 0},
            "counts": dict.fromkeys(("allocated", "registered", "pduEstablished", "trafficVerified")),
            "perUe": [], "fleetLease": None, "actions": [], "measurements": [], "errors": [],
            "capabilities": {"start": False, "staticPolicy": False, "aiPolicy": False,
                             "reason": "Native scenario capability verification is incomplete"}}


class RoundLedger:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._exclusive_connections = set()
        self._exclusive_precommit_guards = {}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connection() as db:
            db.execute("CREATE TABLE IF NOT EXISTS rounds (ordinal INTEGER PRIMARY KEY AUTOINCREMENT, "
                       "round_id TEXT UNIQUE NOT NULL, request_id TEXT UNIQUE NOT NULL, "
                       "fingerprint TEXT NOT NULL, snapshot TEXT NOT NULL, released INTEGER NOT NULL DEFAULT 0)")
            db.execute(batch_receipts.TABLE)

    @classmethod
    def open_existing(cls, path: Path):
        """Bind an existing ledger for offline recovery without schema writes."""
        source = Path(path)
        if source.is_symlink():
            raise RoundConflict("Existing RoundLedger authority is unavailable")
        path = source.resolve(strict=True)
        if not path.is_file():
            raise RoundConflict("Existing RoundLedger authority is unavailable")
        ledger = cls.__new__(cls)
        ledger.path = path
        ledger._exclusive_connections = set()
        ledger._exclusive_precommit_guards = {}
        with sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True, timeout=10) as db:
            db.execute("PRAGMA query_only=ON")
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"rounds", "batch_raw_receipts"} <= tables:
            raise RoundConflict("Existing RoundLedger schema is incomplete")
        return ledger

    @contextmanager
    def connection(self):
        db = sqlite3.connect(self.path, timeout=10)
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @contextmanager
    def exclusive_connection(self):
        """Hold the ledger writer fence across an operator physical mutation.

        Exceptional offline recovery transitions, including zero-resident
        retirement and missing-Pod shard cleanup, require this held connection.
        It keeps the SQLite fence across physical action, readback and CAS.
        """
        db = sqlite3.connect(self.path, timeout=10)
        marker = id(db)
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN EXCLUSIVE")
            self._exclusive_connections.add(marker)
            yield db
            guard = self._exclusive_precommit_guards.get(marker)
            if guard is not None:
                guard()
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            self._exclusive_precommit_guards.pop(marker, None)
            self._exclusive_connections.discard(marker)
            db.close()

    def register_exclusive_precommit(self, db, guard):
        """Run a one-transaction guard immediately before the durable commit."""
        marker = id(db)
        if (not isinstance(db, sqlite3.Connection)
                or marker not in self._exclusive_connections
                or not db.in_transaction or not callable(guard)
                or marker in self._exclusive_precommit_guards):
            raise RoundConflict("Exclusive precommit guard authority changed")
        self._exclusive_precommit_guards[marker] = guard

    def reserve_gen34_partial_retirement(self, db, ue_db, pods):
        """Quarantine exact gen34 before physical retirement; no DELETE authority.

        The caller must hold the backend lifetime and UE fences. This method
        only writes a durable startup quarantine marker under this ledger's
        exclusive connection. A separate future gate must freshly verify NF
        absence and exact Pod epochs before issuing UID-preconditioned DELETE.
        """
        from backend.onprem.policy.gen34_pre_registration_recovery import (
            CONTAINER_IDS, POD_UIDS, ROUND_ID, ROUND_RAW_SHA256,
            UE_STATUS_RAW_SHA256, _digest, inspect_durable_sources,
        )
        if (not isinstance(db, sqlite3.Connection)
                or id(db) not in self._exclusive_connections or not db.in_transaction
                or not isinstance(ue_db, sqlite3.Connection) or not ue_db.in_transaction):
            raise RoundConflict("Gen34 reservation requires held source transactions")
        row = db.execute("SELECT ordinal,round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
        if not row or row[1] != ROUND_ID or row[3] != 0:
            raise RoundConflict("Gen34 current round changed")
        try:
            snapshot = json.loads(row[2])
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            raise RoundConflict("Gen34 raw round changed") from exc
        marker = snapshot.get("gen34PartialRecovery")
        if snapshot.get("sequence") == 2261 and isinstance(marker, dict) and marker.get("state") == "reserved":
            receipt = marker.get("receipt")
            ue_row = ue_db.execute("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1").fetchone()
            if (isinstance(receipt, dict) and receipt.get("schema") == "cityverse.gen34-partial-retirement-intent/v1"
                    and receipt.get("roundId") == ROUND_ID and receipt.get("sequence") == 2261
                    and receipt.get("sourceRoundRawSha256") == ROUND_RAW_SHA256
                    and receipt.get("sourceUeStatusRawSha256") == UE_STATUS_RAW_SHA256
                    and receipt.get("podUids") == POD_UIDS
                    and receipt.get("containerIds") == CONTAINER_IDS
                    and receipt.get("mutationAuthorized") is False
                    and ue_row and ue_row[0] == 34
                    and hashlib.sha256(ue_row[1].encode()).hexdigest() == UE_STATUS_RAW_SHA256):
                return deepcopy(receipt)
            raise RoundConflict("Gen34 retirement intent replay changed")
        try:
            plan = inspect_durable_sources(db, ue_db, pods)
        except Exception as exc:
            raise RoundConflict("Gen34 frozen source validation failed") from exc
        if hashlib.sha256(row[2].encode()).hexdigest() != ROUND_RAW_SHA256:
            raise RoundConflict("Gen34 raw round CAS changed")
        receipt = {"schema": "cityverse.gen34-partial-retirement-intent/v1",
                   "roundId": ROUND_ID, "sequence": 2261,
                   "sourceRoundRawSha256": ROUND_RAW_SHA256,
                   "sourceUeStatusRawSha256": UE_STATUS_RAW_SHA256,
                   "sourcePlanSha256": _digest(plan),
                   "podUids": deepcopy(POD_UIDS), "containerIds": deepcopy(CONTAINER_IDS),
                   "state": "reserved", "mutationAuthorized": False}
        snapshot["gen34PartialRecovery"] = {"state": "reserved", "receipt": deepcopy(receipt)}
        snapshot["sequence"] = 2261
        if db.execute("UPDATE rounds SET snapshot=? WHERE ordinal=? AND snapshot=? AND released=0",
                      (json.dumps(snapshot, allow_nan=False), row[0], row[2])).rowcount != 1:
            raise RoundConflict("Gen34 retirement intent superseded")
        return receipt

    def reserve_gen34_checkpoint_retirement(self, db, ue_db, pods, observed, proof,
                                            evidence_path, evidence_sha256):
        """CAS a startup quarantine only after a fresh fenced gen34 window."""
        from backend.onprem.policy.gen34_pre_registration_recovery import (
            CONTAINER_IDS, POD_UIDS, ROUND_ID, ROUND_RAW_SHA256,
            UE_STATUS_RAW_SHA256, OBSERVED_NEW_UE_SHA256, _digest,
            inspect_pre_registration,
        )
        import os
        import stat
        import time
        from pathlib import Path
        from backend.onprem.policy.gen34_predelete_window import (
            CHECKPOINT_SHA256, EVIDENCE_DIR, _checkpoint, _read_frozen_and_live,
            verify_window,
        )
        if (not isinstance(db, sqlite3.Connection)
                or id(db) not in self._exclusive_connections or not db.in_transaction
                or not isinstance(ue_db, sqlite3.Connection) or not ue_db.in_transaction):
            raise RoundConflict("Gen34 checkpoint reservation requires held source transactions")
        row = db.execute(
            "SELECT ordinal,round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
        ).fetchone()
        if not row or row[1] != ROUND_ID or row[3] != 0:
            raise RoundConflict("Gen34 checkpoint round changed")
        if hashlib.sha256(row[2].encode()).hexdigest() != ROUND_RAW_SHA256:
            raise RoundConflict("Gen34 checkpoint raw round CAS changed")
        _checkpoint()
        snapshot, source, tick, live_sha = _read_frozen_and_live(db, ue_db)
        plan = inspect_pre_registration(snapshot, source, pods,
                                        round_raw_sha256=ROUND_RAW_SHA256,
                                        ue_status_raw_sha256=UE_STATUS_RAW_SHA256)
        verified = verify_window(plan, source, tick, live_sha, observed)
        now = time.time()
        if (verified != proof or live_sha != OBSERVED_NEW_UE_SHA256
                or type(observed.get("finishedAt")) not in (int, float)
                or not 0 <= now - observed["finishedAt"] <= 5
                or not 0 <= now - observed["startedAt"] <= 15
                or not isinstance(evidence_path, str)
                or not isinstance(evidence_sha256, str)
                or not re.fullmatch(r"[0-9a-f]{64}", evidence_sha256)):
            raise RoundConflict("Gen34 checkpoint proof or private artifact changed")
        try:
            root = EVIDENCE_DIR.resolve(strict=True)
            path = Path(evidence_path)
            resolved = path.resolve(strict=True)
            if (not path.is_absolute() or path.is_symlink() or resolved.parent != root
                    or not path.is_file() or path != resolved
                    or (os.name != "nt" and stat.S_IMODE(root.stat().st_mode) & 0o077)
                    or (os.name != "nt" and stat.S_IMODE(path.stat().st_mode) & 0o077)):
                raise ValueError("private evidence path or mode changed")
            raw = path.read_bytes()
            envelope = json.loads(raw)
            evidence = envelope["evidence"]
            from backend.onprem.policy.wsl_zero_resident_bundle_collector import canonical
            if (hashlib.sha256(raw).hexdigest() != evidence_sha256
                    or hashlib.sha256(canonical(evidence)).hexdigest() != envelope["sha256"]
                    or evidence != {
                        "proof": proof, "observations": observed, "scanPlan": plan,
                        "sourceGeneration": source, "observationTick": tick,
                        "actionResult": None, "mutationAuthorized": False,
                    }):
                raise ValueError("private evidence bytes changed")
        except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            raise RoundConflict("Gen34 private evidence is unavailable or changed") from exc
        receipt = {"schema": "cityverse.gen34-partial-retirement-intent/v2",
                   "roundId": ROUND_ID, "sequence": 2261,
                   "sourceRoundRawSha256": ROUND_RAW_SHA256,
                   "frozenUeStatusRawSha256": UE_STATUS_RAW_SHA256,
                   "sourceUeStatusRawSha256": live_sha,
                   "checkpointSha256": CHECKPOINT_SHA256,
                   "sourcePlanSha256": _digest(plan),
                   "proofSha256": _digest(proof),
                   "evidencePath": evidence_path,
                   "evidenceFileSha256": evidence_sha256,
                   "podUids": deepcopy(POD_UIDS),
                   "containerIds": deepcopy(CONTAINER_IDS),
                   "state": "reserved", "mutationAuthorized": False}
        snapshot["gen34PartialRecovery"] = {"state": "reserved", "receipt": deepcopy(receipt)}
        snapshot["sequence"] = 2261
        if db.execute("UPDATE rounds SET snapshot=? WHERE ordinal=? AND snapshot=? AND released=0",
                      (json.dumps(snapshot, allow_nan=False), row[0], row[2])).rowcount != 1:
            raise RoundConflict("Gen34 checkpoint intent superseded")
        return receipt

    def reserve_gen17_partial_release(self, db, *, before, expected_raw_sha256):
        """Raw-CAS the exact seq537 cancelled round before creating gen18."""
        from backend.onprem.policy.gen17_partial_round_owned_release import ROUND_ID, digest
        if not isinstance(db, sqlite3.Connection) or id(db) not in self._exclusive_connections or not db.in_transaction:
            raise RoundConflict("Gen17 reservation requires exclusive connection")
        row=db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?",(ROUND_ID,)).fetchone()
        if not row or row[1]: raise RoundConflict("Gen17 round unavailable")
        raw=row[0]; snapshot=json.loads(raw)
        if snapshot.get("sequence")==538 and snapshot.get("gen17PartialRelease",{}).get("state")=="reserved":
            receipt=snapshot["gen17PartialRelease"].get("receipt")
            if receipt and receipt.get("rawRoundSha256")==expected_raw_sha256 and receipt.get("beforeSha256")==digest(before):
                return deepcopy(receipt)
            raise RoundConflict("Gen17 reservation replay changed")
        raw_sha=hashlib.sha256(raw.encode()).hexdigest()
        if (snapshot.get("sequence")!=537 or snapshot.get("roundId")!=ROUND_ID
                or snapshot.get("generation")!=17 or snapshot.get("stage")!="cleaning"
                or snapshot.get("executionOutcome")!="cancelled" or snapshot.get("cleanupStatus")!="blocked"
                or snapshot.get("perUe")!=[] or snapshot.get("fleetLease")
                or raw_sha!=expected_raw_sha256 or before.get("rawRoundSha256")!=raw_sha
                or before.get("roundSnapshotSha256")!=digest(batch_receipts.hydrate(db,snapshot))):
            raise RoundConflict("Gen17 raw reservation ownership changed")
        receipt={"schema":"cityverse.gen17-partial-release-reservation/v1","roundId":ROUND_ID,
                 "sequence":538,"beforeSha256":digest(before),"rawRoundSha256":raw_sha,"state":"reserved"}
        snapshot["gen17PartialRelease"]={"state":"reserved","receipt":deepcopy(receipt)};snapshot["sequence"]=538
        if db.execute("UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
                      (json.dumps(snapshot,allow_nan=False),ROUND_ID,raw)).rowcount!=1:
            raise RoundConflict("Gen17 reservation superseded")
        return receipt

    def complete_gen17_partial_release(self, db, *, reservation, before, zero_receipt, zero_proof, now):
        """Release only the reserved cancelled round with fresh direct physical zero."""
        from backend.onprem.policy.gen17_partial_round_owned_release import ROUND_ID,digest,validate_zero
        if not isinstance(db,sqlite3.Connection) or id(db) not in self._exclusive_connections or not db.in_transaction:
            raise RoundConflict("Gen17 release requires exclusive connection")
        row=db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?",(ROUND_ID,)).fetchone()
        if not row: raise RoundConflict("Gen17 round unavailable")
        snapshot=json.loads(row[0])
        if row[1]:
            proof=snapshot.get("releaseProof",{})
            if (proof.get("physicalZeroSha256")==digest(zero_proof)
                    and proof.get("zeroReceiptSha256")==digest(zero_receipt)):
                return batch_receipts.hydrate(db,snapshot)
            raise RoundConflict("Gen17 release replay changed")
        stored=snapshot.get("gen17PartialRelease",{})
        try: validate_zero(zero_proof,before,now=now)
        except Exception as exc: raise RoundConflict("Invalid gen17 physical zero") from exc
        receipt_fields={"schema","roundId","sourceGeneration","zeroGeneration","reservationSha256","statusRawSha256","mutationAuthorized"}
        if (not isinstance(zero_receipt,dict) or set(zero_receipt)!=receipt_fields
                or zero_receipt.get("schema")!="cityverse.gen17-round-owned-zero-receipt/v1"
                or zero_receipt.get("roundId")!=ROUND_ID or zero_receipt.get("sourceGeneration")!=17
                or zero_receipt.get("zeroGeneration")!=18
                or zero_receipt.get("reservationSha256")!=digest(reservation)
                or not re.fullmatch(r"[0-9a-f]{64}",str(zero_receipt.get("statusRawSha256","")))
                or zero_proof.get("zeroStatusRawSha256")!=zero_receipt.get("statusRawSha256")
                or zero_receipt.get("mutationAuthorized") is not False):
            raise RoundConflict("Invalid durable gen18 zero receipt")
        if (snapshot.get("sequence")!=538 or stored.get("state")!="reserved"
                or stored.get("receipt")!=reservation or reservation.get("beforeSha256")!=digest(before)
                or zero_proof.get("zeroGeneration")!=18): raise RoundConflict("Gen17 reservation changed")
        original_history={k:deepcopy(snapshot.get(k)) for k in ("errors","measurements","actions")}
        stored["state"]="acknowledged";snapshot.update(stage="completed",cleanupStatus="verified",sequence=539)
        snapshot["releaseProof"]={"schema":"cityverse.gen17-partial-failed-round-release/v1",
            "roundId":ROUND_ID,"generation":17,"zeroGeneration":18,"trafficStopped":True,
            "policiesAbsent":True,"rulesRestored":True,"uesReleased":True,"podsAbsent":True,
            "normalGracefulTeardown":False,"scope":"exact-partial-registration-round",
            "beforeSha256":digest(before),"physicalZeroSha256":digest(zero_proof),
            "zeroReceiptSha256":digest(zero_receipt),
            "observedAt":zero_proof["writerFence"]["observedAt"]}
        if any(snapshot.get(k)!=v for k,v in original_history.items()) or snapshot.get("executionOutcome")!="cancelled":
            raise RoundConflict("Cancelled history changed")
        if db.execute("UPDATE rounds SET snapshot=?,released=1 WHERE round_id=? AND snapshot=? AND released=0",
            (json.dumps(snapshot,allow_nan=False),ROUND_ID,row[0])).rowcount!=1: raise RoundConflict("Gen17 release superseded")
        return batch_receipts.hydrate(db,snapshot)

    def current(self):
        with self.connection() as db:
            row = db.execute("SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            return batch_receipts.hydrate(db, json.loads(row[0])) if row else idle_snapshot()

    def released_snapshot_matches(self, snapshot):
        """Read-only proof that this exact snapshot is the latest released round."""
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("roundId"), str):
            return False
        with sqlite3.connect(self.path.resolve(strict=True).as_uri() + "?mode=ro",
                             uri=True, timeout=10) as db:
            db.execute("PRAGMA query_only=ON")
            row = db.execute(
                "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
            ).fetchone()
            return bool(row and row[0] == snapshot["roundId"] and row[2] == 1
                        and batch_receipts.hydrate(db, json.loads(row[1])) == snapshot)

    def completed_snapshot(self, round_id):
        """Read one released, successful round from this ledger without mutation."""
        if not isinstance(round_id, str) or not round_id:
            raise RoundConflict("Completed round identity is invalid")
        with sqlite3.connect(self.path, timeout=10) as db:
            db.execute("PRAGMA query_only=ON")
            row = db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?",
                             (round_id,)).fetchone()
            if row is None or row[1] != 1:
                raise RoundConflict("Completed calibration round is unavailable")
            snapshot = batch_receipts.hydrate(db, json.loads(row[0]))
        if (snapshot.get("roundId") != round_id or snapshot.get("stage") != "completed"
                or snapshot.get("executionOutcome") != "passed"
                or snapshot.get("cleanupStatus") != "verified"):
            raise RoundConflict("Calibration round is not a passed completed round")
        return snapshot

    def batch_control(self):
        """Fresh compact ownership read, never a measurement/acceptance snapshot."""
        with self.connection() as db:
            row = db.execute("SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            return batch_receipts.control_projection(db, json.loads(row[0]) if row else idle_snapshot())

    def replay_request(self, body):
        """Resolve retries before native reads, even after another round started."""
        fingerprint = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        with self.connection() as db:
            duplicate = db.execute("SELECT fingerprint,snapshot FROM rounds WHERE request_id=?",
                                   (body["requestId"],)).fetchone()
            if duplicate is None:
                return None
            if duplicate[0] != fingerprint:
                raise RequestIdConflict("requestId was already used for different input")
            return batch_receipts.hydrate(db, json.loads(duplicate[1]))

    def reserve(self, body, *, baseline_verified: bool, capabilities, fleet_lease=None):
        body = validate_round(body)
        fingerprint = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        with self.connection() as db:
            for existing in db.execute("SELECT snapshot FROM rounds"):
                if maintenance_pending(json.loads(existing[0])):
                    raise RoundConflict("Maintenance reservation is unresolved")
            duplicate = db.execute("SELECT fingerprint,snapshot FROM rounds WHERE request_id=?",
                                   (body["requestId"],)).fetchone()
            if duplicate:
                if duplicate[0] != fingerprint:
                    raise RequestIdConflict("requestId was already used for different input")
                return batch_receipts.hydrate(db, json.loads(duplicate[1]))
            if db.execute("SELECT 1 FROM rounds WHERE released=0").fetchone():
                raise RoundConflict("Previous round still owns reserved resources")
            if not baseline_verified or capabilities.get("start") is not True:
                raise RoundConflict("Fresh, verified clean resource baseline is required")
            if body["strategy"] != "none" and capabilities.get(body["strategy"] + "Policy") is not True:
                raise RoundConflict("Requested policy capability has not been verified")
            snapshot = idle_snapshot()
            previous = db.execute("SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            sequence = json.loads(previous[0])["sequence"] + 1 if previous else 1
            snapshot.update({"roundId": str(uuid4()), "stage": "preflight", "sequence": sequence,
                             "strategy": body["strategy"], "capabilities": deepcopy(capabilities),
                             "requestId": body["requestId"], "fleetLease": deepcopy(fleet_lease)})
            snapshot["allocation"] = {"baselineUes": body["baselineUes"], "events": body["events"],
                                      "total": body["baselineUes"] + sum(body["events"].values())}
            snapshot["requestedSliceUes"] = slice_counts(snapshot["allocation"])
            db.execute("INSERT INTO rounds(round_id,request_id,fingerprint,snapshot) VALUES(?,?,?,?)",
                       (snapshot["roundId"], body["requestId"], fingerprint, json.dumps(snapshot)))
            return snapshot

    def update(self, round_id, expected_sequence, patch):
        allowed = {"generation", "policyRevision", "observedAt", "stage", "executionOutcome",
                   "cleanupStatus", "counts", "perUe", "actions", "measurements", "errors",
                   "connectivityEvidence"}
        if set(patch) - allowed:
            raise ValueError("Patch attempts to change immutable allocation or ownership")
        with self.connection() as db:
            row = db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?", (round_id,)).fetchone()
            if not row:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            if maintenance_pending(snapshot):
                raise RoundConflict("Maintenance reservation is unresolved")
            if "actions" in patch:
                before = {a["id"]: a["maintenance"] for a in snapshot["actions"] if "maintenance" in a}
                after = {a["id"]: a["maintenance"] for a in patch["actions"] if "maintenance" in a}
                if before != after:
                    raise RoundConflict("Maintenance requires a typed ledger transition")
            if row[1] or snapshot["sequence"] != expected_sequence:
                raise RoundConflict("Round snapshot was superseded or already released")
            target = patch.get("stage", snapshot["stage"])
            if target not in STAGES or target == "completed":
                raise ValueError("Completion requires independently verified release")
            if STAGES.index(target) < STAGES.index(snapshot["stage"]):
                raise ValueError("Round stage cannot move backwards")
            outcome = patch.get("executionOutcome", snapshot["executionOutcome"])
            if outcome not in (None, "passed", "failed", "cancelled"):
                raise ValueError("Unknown execution outcome")
            if snapshot["executionOutcome"] is not None and outcome != snapshot["executionOutcome"]:
                raise ValueError("Cleanup must preserve execution outcome")
            snapshot.update(deepcopy(patch))
            snapshot = batch_receipts.compact(db, snapshot)
            snapshot["sequence"] += 1
            db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(snapshot), round_id))
            return batch_receipts.hydrate(db, snapshot)

    def batch_checkpoint(self, round_id, generation, token, jobs, phase, diagnostics, *, raw=None, raw_sha=None):
        """Typed diagnostic CAS; raw is inserted once, never loaded for appends.

        BEGIN IMMEDIATE serializes current-sequence read and compact update.
        No accepted measurement/current-freshness claim is made by this receipt.
        """
        phases = {'native_preflight','receiver_prepare','client_measurement','native_postflight',
                  'evidence_reduce','cleanup','final_freshness'}
        timing = {'observerNow'} | {name+suffix for name in
                  ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt') for suffix in ('Min','Max')}
        from backend.onprem.scenarios.batch_traffic import validate_batch_spans
        if (phase not in phases or set(diagnostics) not in (timing,timing|{'phaseSpans'})
                or any(v is not None and (type(v) not in (int,float) or not math.isfinite(v))
                       for k,v in diagnostics.items() if k!='phaseSpans')
                or ('phaseSpans' in diagnostics and not validate_batch_spans(diagnostics['phaseSpans']))
                or not isinstance(token,str) or re.fullmatch(r'[a-f0-9]{32}',token) is None):
            raise ValueError('Invalid batch checkpoint')
        with self.connection() as db:
            row = db.execute('SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
            if not row or row[0] != round_id or row[2]:
                raise RoundConflict('Batch checkpoint owner changed')
            snapshot = json.loads(row[1])
            if snapshot['generation'] != generation or maintenance_pending(snapshot) or snapshot['stage']=='completed':
                raise RoundConflict('Batch checkpoint generation/maintenance changed')
            matches = [a for a in snapshot['actions'] if a.get('kind')=='traffic_window' and a.get('token')==token]
            if len(matches)!=1 or batch_receipts.encoded(matches[0].get('jobs')) != batch_receipts.encoded(jobs):
                raise RoundConflict('Batch checkpoint manifest changed')
            action = matches[0]
            bind = batch_receipts.binding(snapshot,action)
            stored = db.execute('SELECT binding_sha,raw_sha FROM batch_raw_receipts WHERE round_id=? AND action_id=?',
                                (round_id,action['id'])).fetchone()
            if stored is None:
                if not isinstance(raw,dict) or action.get('workerDiagnostics') is not None:
                    raise ValueError('Missing original immutable raw receipt')
                text = batch_receipts.encoded(raw)
                if len(text.encode()) > 8*1024*1024 or set(raw) - {j['key'] for j in jobs}:
                    raise ValueError('Invalid raw receipt size/identity')
                raw_sha = batch_receipts.digest(text)
                db.execute('INSERT INTO batch_raw_receipts VALUES(?,?,?,?,?)',
                           (round_id,action['id'],bind,raw_sha,text))
                points=[]
            else:
                if raw is not None or stored != (bind,raw_sha):
                    raise ValueError('Immutable raw receipt binding/hash changed')
                current=action.get('workerDiagnostics',{})
                if current.get('rawRecordsRef') != {'schema':'cityverse.batch-raw/v1','sha256':raw_sha}:
                    raise ValueError('Missing immutable raw receipt reference')
                points=current['checkpoints']
            point={'phase':phase,**diagnostics}
            if not points or points[-1]!=point: points.append(point)
            if len(points)>8: raise ValueError('Too many batch checkpoints')
            action['workerDiagnostics']={'schemaVersion':'cityverse.batch-unvalidated/v1',
                'validated':False,'effectVerified':False,'rawRecordsRef':{'schema':'cityverse.batch-raw/v1','sha256':raw_sha},
                'checkpoints':points}
            expected_sequence=snapshot['sequence']
            snapshot['sequence']+=1
            changed=db.execute('UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0',
                               (json.dumps(snapshot,allow_nan=False),round_id,row[1])).rowcount
            if changed!=1: raise RoundConflict('Batch checkpoint sequence superseded')
            return {'sequence':expected_sequence+1,'rawSha256':raw_sha}

    def _publication_owner(self, db, round_id, generation):
        """Private transition input, never an API/evidence projection.

        Compact validates the actual immutable raw hashes without parsing or
        copying raw reports into the action tree. Public hydration is unchanged.
        """
        row = db.execute('SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
        if not row or row[0] != round_id or row[2]:
            raise RoundConflict('Publication owner changed')
        snapshot = json.loads(row[1])
        if (type(generation) is not int or snapshot['generation'] != generation
                or maintenance_pending(snapshot) or snapshot['executionOutcome'] is not None):
            raise RoundConflict('Publication generation/maintenance/outcome changed')
        return row[1], batch_receipts.compact(db, snapshot)

    @staticmethod
    def _publication_commit(db, original, snapshot):
        snapshot['sequence'] += 1
        changed = db.execute('UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0',
            (json.dumps(snapshot, allow_nan=False), snapshot['roundId'], original)).rowcount
        if changed != 1:
            raise RoundConflict('Publication snapshot superseded')
        return {'controlOnly': True, **{k:snapshot[k] for k in ('roundId','generation','sequence','stage')}}

    def finish_batch_action(self, round_id, generation, identifier, *, token, jobs,
                            stage, reports, measurements, observed_at, finished_at):
        """Persist already-validated batch result; does NOT validate measurements.

        Caller must retain all original reducers/native/cleanup gates. This
        typed transition cannot replace immutable diagnostic raw or identity.
        """
        if stage not in ('measuring_baseline','measuring_result'):
            raise RoundConflict('Invalid batch publication stage')
        with self.connection() as db:
            original, snapshot = self._publication_owner(db, round_id, generation)
            matches = [a for a in snapshot['actions'] if a.get('id') == identifier]
            if (snapshot['stage'] != stage or len(matches) != 1
                    or matches[0].get('kind') != 'traffic_window' or matches[0].get('mode') != 'batch'
                    or matches[0].get('stage') != stage or matches[0].get('token') != token
                    or not batch_receipts.same_json(matches[0].get('jobs'), jobs)
                    or not isinstance(matches[0].get('workerDiagnostics'), dict)
                    or 'rawRecordsRef' not in matches[0]['workerDiagnostics']
                    or matches[0].get('accepted') is True):
                raise RoundConflict('Batch publication identity/stage changed')
            matches[0].update(accepted=True, installed=True, effectVerified=True,
                cleanupVerified=True, finishedAt=finished_at, reports=deepcopy(reports))
            snapshot.update(measurements=deepcopy(measurements), observedAt=observed_at)
            return self._publication_commit(db, original, snapshot)

    def finish_batch_shards(self, round_id, generation, identifiers, *, stage, jobs, reports,
                            shard_receipts, aggregate, measurements, observed_at, finished_at):
        """Atomically publish one exact, independently reduced multi-shard window."""
        if stage not in ('measuring_baseline', 'measuring_result'):
            raise RoundConflict('Invalid shard publication stage')
        with self.connection() as db:
            original, snapshot = self._publication_owner(db, round_id, generation)
            prior_ids = {identifier for a in snapshot['actions']
                         if a.get('kind') == 'traffic_aggregate' and a.get('stage') == stage
                         for identifier in a.get('shardActionIds', [])}
            windows = [a for a in snapshot['actions'] if a.get('kind') == 'traffic_window'
                       and a.get('stage') == stage and a.get('id') not in prior_ids]
            if (snapshot['stage'] != stage or not isinstance(identifiers, list)
                    or len(windows) != len(identifiers) or not 2 <= len(windows) <= 10
                    or [a.get('id') for a in windows] != identifiers
                    or [a.get('shardIndex') for a in windows] != list(range(len(windows)))
                    or not isinstance(shard_receipts, list) or len(shard_receipts) != len(windows)
                    or any(a.get('shardCount') != len(windows) or a.get('mode') != 'batch'
                           or a.get('cleanupVerified') is not False or a.get('accepted') is True
                           or not isinstance(a.get('workerDiagnostics'), dict)
                           or 'rawRecordsRef' not in a['workerDiagnostics'] for a in windows)
                    or any(receipt != {'actionId': a['id'], 'token': a['token'],
                                         'shardIndex': index, 'cleanupVerified': True}
                           for index, (a, receipt) in enumerate(zip(windows, shard_receipts)))
                    or not batch_receipts.same_json([j for a in windows for j in a['jobs']], jobs)
                    or not isinstance(reports, list) or len(reports) != len(jobs)
                    or len(jobs) != 2 * len(snapshot.get('perUe', []))
                    or {(j.get('supi'), j.get('direction')) for j in jobs}
                       != {(r['supi'], direction) for r in snapshot['perUe'] for direction in ('ul', 'dl')}
                    or any(not isinstance(report, dict) or report.get('direction') != job.get('direction')
                           or not isinstance(report.get('binding'), dict)
                           or report['binding'].get('supi') != job.get('supi')
                           or report.get('source') != 'native-iperf3-receiver'
                           or any(type(report.get(k)) not in (int, float) or not math.isfinite(report[k])
                                  for k in ('effectiveStartedAt', 'effectiveFinishedAt'))
                           for job, report in zip(jobs, reports))
                    or not isinstance(aggregate, dict)
                    or set(aggregate) != {'effectiveStartedAt', 'effectiveFinishedAt', 'flowCount', 'source'}
                    or aggregate['flowCount'] != len(jobs)
                    or aggregate['source'] != 'native-iperf3-receiver'
                    or any(type(aggregate[k]) not in (int, float) or not math.isfinite(aggregate[k])
                           for k in ('effectiveStartedAt', 'effectiveFinishedAt'))
                    or aggregate['effectiveStartedAt'] != max(r['effectiveStartedAt'] for r in reports)
                    or aggregate['effectiveFinishedAt'] != min(r['effectiveFinishedAt'] for r in reports)
                    or aggregate['effectiveFinishedAt'] - aggregate['effectiveStartedAt'] < 8):
                raise RoundConflict('Incomplete or altered shard publication')
            offset = 0
            for window in windows:
                count = len(window['jobs'])
                window.update(accepted=True, installed=True, effectVerified=True,
                              cleanupVerified=True, finishedAt=finished_at,
                              reports=deepcopy(reports[offset:offset+count]))
                offset += count
            snapshot['actions'].append({'id': str(uuid4()), 'kind': 'traffic_aggregate',
                'stage': stage, 'shardActionIds': deepcopy(identifiers),
                **deepcopy(aggregate), 'accepted': True, 'cleanupVerified': True,
                'requested': False, 'installed': False,
                'effectVerified': True, 'finishedAt': finished_at})
            snapshot.update(measurements=deepcopy(measurements), observedAt=observed_at)
            return self._publication_commit(db, original, snapshot)

    def publish_batch_results(self, cursor):
        """Exact successor of validated result publication, original clock kept."""
        if not isinstance(cursor, dict) or cursor.get('controlOnly') is not True:
            raise RoundConflict('Publication cursor required')
        with self.connection() as db:
            original, snapshot = self._publication_owner(db, cursor.get('roundId'), cursor.get('generation'))
            if (type(cursor.get('sequence')) is not int or snapshot['sequence'] != cursor['sequence']
                    or snapshot['stage'] != 'measuring_result' or cursor.get('stage') != 'measuring_result'):
                raise RoundConflict('Result publication sequence/stage changed')
            aggregates = [a for a in snapshot['actions'] if a.get('kind') == 'traffic_aggregate'
                          and a.get('stage') == 'measuring_result']
            latest_ids = aggregates[-1].get('shardActionIds', []) if aggregates else []
            windows = [a for a in snapshot['actions'] if a.get('kind') == 'traffic_window'
                       and a.get('stage') == 'measuring_result'
                       and (not aggregates or a.get('id') in latest_ids)]
            single = len(windows) == 1 and not aggregates
            sharded = (bool(aggregates) and 2 <= len(windows) <= 10
                       and latest_ids == [a.get('id') for a in windows]
                       and aggregates[-1].get('flowCount') == 2 * len(snapshot.get('perUe', []))
                       and all(aggregates[-1].get(k) is True for k in
                               ('accepted', 'cleanupVerified', 'effectVerified')))
            if (not (single or sharded) or any(a.get(k) is not True for a in windows
                    for k in ('accepted','installed','effectVerified','cleanupVerified'))):
                raise RoundConflict('Verified batch result required')
            snapshot.update(stage='results_ready', executionOutcome='passed')
            return self._publication_commit(db, original, snapshot)

    def complete(self, round_id, expected_sequence, release_proof):
        common = {"trafficStopped", "policiesAbsent", "rulesRestored"}
        legacy_release = release_proof.get("uesReleased") is True and release_proof.get("podsAbsent") is True
        persistent_release = (release_proof.get("ueLeaseReleased") is True
                              and release_proof.get("fleetPreserved") is True
                              and release_proof.get("uesReleased") is False
                              and release_proof.get("podsAbsent") is False)
        if any(release_proof.get(key) is not True for key in common) or not (legacy_release or persistent_release):
            raise RoundConflict("Incomplete release proof; reservation remains active")
        with self.connection() as db:
            row = db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (round_id,)).fetchone()
            if not row:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            if maintenance_pending(snapshot):
                raise RoundConflict("Maintenance reservation is unresolved")
            if snapshot["sequence"] != expected_sequence or snapshot["stage"] != "cleaning":
                raise RoundConflict("Completion requires current cleaning snapshot")
            if snapshot["executionOutcome"] is None:
                raise RoundConflict("Execution outcome must be recorded before completion")
            # This exact pending observation is resolved by the verified release;
            # preserve execution failures and all other cleanup diagnostics.
            snapshot["errors"] = [error for error in snapshot["errors"]
                                  if error != "Cleanup probe: release.known_resources_remain"]
            snapshot.update(stage="completed", cleanupStatus="verified", sequence=expected_sequence + 1,
                            releaseProof=deepcopy(release_proof))
            db.execute("UPDATE rounds SET snapshot=?,released=1 WHERE round_id=?", (json.dumps(snapshot), round_id))
            return batch_receipts.hydrate(db, snapshot)

    def operator_reconcile_complete(self, round_id, expected_sequence, release_proof, provenance):
        """Atomically record explicit operator reconciliation and verified release.

        This path is intentionally narrower than normal cleanup. It preserves the
        failed execution and records that completion came from operator teardown
        plus fresh absence proof, not graceful UE shutdown.
        """
        required = {"trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"}
        if any(release_proof.get(key) is not True for key in required):
            raise RoundConflict("Incomplete release proof; reservation remains active")
        if (not isinstance(provenance, dict) or
                provenance.get("schema") != "cityverse.operator-reconciliation/v1" or
                provenance.get("roundId") != round_id or
                provenance.get("normalGracefulTeardown") is not False or
                provenance.get("globalInventoryClaim") is not False or
                not isinstance(provenance.get("bundleDigest"), str) or
                not re.fullmatch(r"[0-9a-f]{64}", provenance["bundleDigest"])):
            raise RoundConflict("Invalid operator reconciliation provenance")
        with self.connection() as db:
            row = db.execute(
                "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
            ).fetchone()
            if not row or row[0] != round_id:
                raise RoundConflict("Operator reconciliation must target the current round")
            snapshot = json.loads(row[1])
            if row[2]:
                proof = snapshot.get("releaseProof", {})
                if (snapshot.get("stage") == "completed" and
                        proof.get("operatorReconciliation", {}).get("bundleDigest") == provenance["bundleDigest"]):
                    return batch_receipts.hydrate(db, snapshot)
                raise RoundConflict("Round was already released by a different proof")
            if maintenance_pending(snapshot):
                raise RoundConflict("Maintenance reservation is unresolved")
            if snapshot["sequence"] != expected_sequence or snapshot["stage"] != "cleaning":
                raise RoundConflict("Completion requires current cleaning snapshot")
            if snapshot["executionOutcome"] not in ("failed", "cancelled"):
                raise RoundConflict("Operator reconciliation only closes failed or cancelled cleanup")
            if any(action.get("kind") == "operator_reconciliation" for action in snapshot.get("actions", [])):
                raise RoundConflict("Operator reconciliation is non-replayable")
            proof = deepcopy(release_proof)
            proof["operatorReconciliation"] = deepcopy(provenance)
            snapshot["actions"] = [*snapshot["actions"], {
                "id": str(uuid4()), "kind": "operator_reconciliation",
                "requested": False, "accepted": True, "installed": False,
                "effectVerified": True, "provenance": deepcopy(provenance),
                "observedAt": proof.get("observedAt"),
            }]
            snapshot.update(stage="completed", cleanupStatus="verified",
                            sequence=expected_sequence + 1, releaseProof=proof)
            db.execute("UPDATE rounds SET snapshot=?,released=1 WHERE round_id=?",
                       (json.dumps(snapshot), round_id))
            return batch_receipts.hydrate(db, snapshot)

    def complete_pre_ready_receiver_retirement(self, round_id, expected_sequence, proof, *, now):
        """Validate physical proof inside the CAS and mark only its owned action."""
        with self.connection() as db:
            row = db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?", (round_id,)).fetchone()
            if not row or row[1]:
                raise RoundConflict("Retirement must target the active round")
            snapshot = json.loads(row[0])
            if (snapshot.get("sequence") != expected_sequence or snapshot.get("stage") != "cleaning"
                    or snapshot.get("executionOutcome") not in ("failed", "cancelled")):
                raise RoundConflict("Retirement requires the current failed cleaning snapshot")
            from backend.onprem.policy.pre_ready_receiver_retirement import (
                PreReadyRetirementBlocked, validate,
            )
            try:
                receipt = validate(snapshot, proof, expected_sequence=expected_sequence, now=now)
            except PreReadyRetirementBlocked as exc:
                raise RoundConflict("Invalid pre-ready receiver retirement proof") from exc
            matches = [a for a in snapshot.get("actions", [])
                       if a.get("id") == receipt.get("actionId") and a.get("token") == receipt.get("token")]
            if (len(matches) != 1 or matches[0].get("kind") != "traffic_window"
                    or matches[0].get("mode") != "batch" or matches[0].get("cleanupVerified") is not False):
                raise RoundConflict("Retirement action ownership changed")
            matches[0]["cleanupVerified"] = True
            matches[0]["cleanupMethod"] = "receiver-pod-retirement/v1"
            matches[0]["exceptionalCleanup"] = deepcopy(receipt)
            snapshot["sequence"] = expected_sequence + 1
            changed = db.execute("UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
                                 (json.dumps(snapshot, allow_nan=False), round_id, row[0])).rowcount
            if changed != 1:
                raise RoundConflict("Retirement snapshot superseded")
            return batch_receipts.hydrate(db, snapshot)

    def complete_reserved_pre_ready_receiver_retirement(
            self, db, *, round_id, expected_reserved_sequence, proof, writer_fence, now):
        """Complete a committed pre-ready reservation under the held OS/DB fence."""
        if (not isinstance(db, sqlite3.Connection) or id(db) not in self._exclusive_connections
                or not db.in_transaction):
            raise RoundConflict("Pre-ready completion requires the held exclusive ledger transaction")
        now = _maintenance_time(now)
        row = db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?", (round_id,)).fetchone()
        if not row or row[1]:
            raise RoundConflict("Pre-ready completion must target the active round")
        original = row[0]
        snapshot = json.loads(original)
        from backend.onprem.policy.pre_ready_receiver_retirement import (
            PreReadyRetirementBlocked, digest, validate,
        )
        action_id = proof.get("actionId") if isinstance(proof, dict) else None
        matches = [a for a in snapshot.get("actions", []) if a.get("id") == action_id]
        if len(matches) != 1:
            raise RoundConflict("Reserved pre-ready action is unavailable")
        action = matches[0]

        # A lost acknowledgement may replay after the committed CAS.  Only the exact
        # already-recorded proof is accepted; no stale evidence is reinterpreted.
        closure = action.get("exceptionalCleanup")
        if (snapshot.get("sequence") == expected_reserved_sequence + 1
                and action.get("cleanupVerified") is True
                and action.get("cleanupMethod") == "receiver-pod-retirement/v2"
                and isinstance(closure, dict) and closure.get("proofDigest") == digest(proof)
                and action.get("maintenance", {}).get("state") == "acknowledged"):
            return batch_receipts.hydrate(db, snapshot)

        maintenance = action.get("maintenance")
        required_maintenance = {"schema", "state", "planSha256", "drainSha256", "plan", "drain"}
        if (snapshot.get("sequence") != expected_reserved_sequence
                or not isinstance(maintenance, dict) or set(maintenance) != required_maintenance
                or maintenance.get("schema") != "cityverse.pre-ready-receiver-retirement-reservation/v1"
                or maintenance.get("state") != "reserved"):
            raise RoundConflict("Exact pre-ready reservation is unavailable")
        from backend.onprem.policy.pre_ready_receiver_reservation import canonical_digest
        plan, drain = maintenance.get("plan"), maintenance.get("drain")
        if (not isinstance(plan, dict) or not isinstance(drain, dict)
                or canonical_digest(plan) != maintenance.get("planSha256")
                or canonical_digest(drain) != maintenance.get("drainSha256")
                or plan.get("roundId") != round_id
                or plan.get("sequence") + 1 != expected_reserved_sequence
                or plan.get("actionId") != action_id):
            raise RoundConflict("Pre-ready reservation digest or owner changed")
        base = deepcopy(snapshot)
        base_action = next(a for a in base["actions"] if a.get("id") == action_id)
        del base_action["maintenance"]
        base["sequence"] = plan["sequence"]
        if canonical_digest(base) != plan.get("snapshotDigest"):
            raise RoundConflict("Reserved snapshot contains changes beyond the maintenance delta")

        fence_fields = {"backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent",
                        "checkedDatabasePaths", "nodeBootId", "startedAt", "finishedAt", "observedAt"}
        checked = writer_fence.get("checkedDatabasePaths") if isinstance(writer_fence, dict) else None
        times = [writer_fence.get(k) for k in ("startedAt", "finishedAt", "observedAt")] \
            if isinstance(writer_fence, dict) else []
        if (not isinstance(writer_fence, dict) or set(writer_fence) != fence_fields
                or any(writer_fence.get(k) is not True for k in
                       ("backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent"))
                or not isinstance(checked, list) or str(self.path.resolve()) not in checked
                or len(checked) != len(set(checked))
                or writer_fence.get("nodeBootId") != drain.get("nodeBootId")
                or len(times) != 3
                or any(type(value) not in (int, float) or not math.isfinite(value) for value in times)
                or not times[0] <= times[1] <= times[2] <= now or now - times[2] > 15):
            raise RoundConflict("Fresh trusted OS writer fence is required")
        try:
            receipt = validate(base, proof, expected_sequence=plan["sequence"], now=now)
        except PreReadyRetirementBlocked as exc:
            raise RoundConflict("Invalid reserved pre-ready physical proof") from exc
        if (proof.get("nodeBootId") != writer_fence.get("nodeBootId")
                or receipt.get("actionId") != plan.get("actionId")
                or receipt.get("token") != plan.get("token")
                or receipt.get("oldPodUid") != plan.get("podUid")):
            raise RoundConflict("Physical proof changed from the reservation")
        action["cleanupVerified"] = True
        action["cleanupMethod"] = "receiver-pod-retirement/v2"
        action["exceptionalCleanup"] = deepcopy(receipt)
        maintenance["state"] = "acknowledged"
        maintenance["acknowledgement"] = deepcopy(receipt)
        maintenance["closureWriterFenceSha256"] = canonical_digest(writer_fence)
        snapshot["sequence"] = expected_reserved_sequence + 1
        changed = db.execute("UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
                             (json.dumps(snapshot, allow_nan=False), round_id, original)).rowcount
        if changed != 1:
            raise RoundConflict("Reserved pre-ready completion was superseded")
        return batch_receipts.hydrate(db, snapshot)

    def complete_zero_resident_receiver_retirement(self, db, *, preflight,
                                                    historical_before, zero_bundle,
                                                    post_proof, writer_fence, now):
        """Close one exceptional pre-ready action under the held writer fence.

        Inputs are private collector products, not API request fields.  The
        caller must keep ``exclusive_connection()`` and the backend lifetime
        flock held from before Pod deletion through this CAS.
        """
        if (not isinstance(db, sqlite3.Connection) or id(db) not in self._exclusive_connections
                or not db.in_transaction):
            raise RoundConflict("Zero-resident retirement requires the held exclusive ledger transaction")
        now = _maintenance_time(now)
        row = db.execute(
            "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
        ).fetchone()
        if not row or row[2]:
            raise RoundConflict("Zero-resident retirement requires the current active round")
        original = row[1]
        snapshot = json.loads(original)

        from backend.onprem.policy.zero_resident_retirement_preflight import (
            ZeroResidentPreflightBlocked, digest as zero_digest, evaluate as evaluate_zero,
        )
        try:
            if (not isinstance(historical_before, dict)
                    or set(historical_before) != {"evidence", "sha256"}
                    or not isinstance(zero_bundle, dict)
                    or set(zero_bundle) != {"evidence", "sha256"}
                    or zero_digest(zero_bundle.get("evidence")) != zero_bundle.get("sha256")):
                raise ZeroResidentPreflightBlocked("Pinned evidence envelope changed")
            action_candidates = [a for a in snapshot.get("actions", [])
                                 if a.get("id") == preflight.get("actionId")]
            reservation_record = (action_candidates[0].get("maintenance")
                                  if len(action_candidates) == 1 else None)
            if (not isinstance(reservation_record, dict)
                    or reservation_record.get("schema") !=
                       "cityverse.zero-resident-receiver-retirement-reservation/v1"
                    or reservation_record.get("state") != "reserved"
                    or reservation_record.get("preflight") != preflight):
                raise ZeroResidentPreflightBlocked("Zero-resident reservation is unavailable")
            base_snapshot = deepcopy(snapshot)
            base_action = next(a for a in base_snapshot["actions"]
                               if a.get("id") == preflight.get("actionId"))
            del base_action["maintenance"]
            base_snapshot["sequence"] -= 1
            expected_preflight = evaluate_zero(
                historical_before, base_snapshot, zero_bundle["evidence"], now=now)
            stable = set(expected_preflight) - {"zeroReadbackSha256"}
            if any(expected_preflight.get(key) != preflight.get(key) for key in stable):
                raise ZeroResidentPreflightBlocked("Zero-resident ownership changed")
        except (ZeroResidentPreflightBlocked, TypeError, ValueError) as exc:
            raise RoundConflict("Invalid zero-resident retirement preflight") from exc

        action_matches = [a for a in snapshot.get("actions", [])
                          if a.get("id") == expected_preflight["actionId"]]
        if len(action_matches) != 1:
            raise RoundConflict("Zero-resident retirement action changed")
        action = action_matches[0]
        before = historical_before["evidence"]
        maintenance = action.get("maintenance")
        if (not isinstance(maintenance, dict)
                or maintenance.get("historicalBeforeSha256") != historical_before["sha256"]
                or any(maintenance.get(key) != value for key, value in {
                    "roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"),
                    "actionId": action.get("id"), "token": action.get("token"),
                    "pod": before.get("pod"), "podUid": before.get("podUid"),
                }.items())
                or maintenance.get("jobsDigest") != zero_digest(action.get("jobs"))
                or maintenance.get("bindingsDigest") != zero_digest(action.get("bindings"))
                or action.get("cleanupVerified") is not False):
            raise RoundConflict("Zero-resident maintenance reservation changed")

        fence_fields = {"backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent",
                        "checkedDatabasePaths", "nodeBootId", "startedAt", "finishedAt", "observedAt"}
        checked = writer_fence.get("checkedDatabasePaths") if isinstance(writer_fence, dict) else None
        if (not isinstance(writer_fence, dict) or set(writer_fence) != fence_fields
                or any(writer_fence.get(key) is not True for key in
                       ("backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent"))
                or not isinstance(checked, list) or len(checked) != len(set(checked))
                or str(self.path.resolve()) not in checked
                or writer_fence.get("nodeBootId") != before.get("nodeBootId")):
            raise RoundConflict("Trusted OS writer fence is incomplete")
        fence_times = [writer_fence.get(k) for k in ("startedAt", "finishedAt", "observedAt")]
        if (any(type(value) not in (int, float) or not math.isfinite(value) for value in fence_times)
                or not fence_times[0] <= fence_times[1] <= fence_times[2] <= now
                or now - fence_times[2] > 15):
            raise RoundConflict("Trusted OS writer fence is stale or unbounded")

        post_fields = {"schema", "beforeSha256", "roundId", "generation", "actionId", "token",
                       "oldPodUid", "oldSandboxId", "oldContainerId", "oldPidNamespace",
                       "oldNetNamespace", "oldPodAbsent", "oldSandboxAbsent", "oldContainerAbsent",
                       "oldPidNamespaceAbsent", "oldNetNamespaceAbsent", "oldCgroupAbsent",
                       "oldSocketInodesAbsent", "namespaceScanComplete", "cgroupScanComplete",
                       "socketScanComplete", "newPodUid", "newOwnerUid", "newNode", "newImage",
                       "newReady", "newRestartCount", "newTokenAbsent", "newWorkers",
                       "newFlowSockets", "observedAt", "mutationAuthorized"}
        if not isinstance(post_proof, dict) or set(post_proof) != post_fields:
            raise RoundConflict("Complete historical-v1 post-retirement proof is required")
        expected_post = {
            "schema": "cityverse.wsl-zero-resident-post-retirement/v1",
            "beforeSha256": historical_before["sha256"], "roundId": snapshot.get("roundId"),
            "generation": snapshot.get("generation"), "actionId": action.get("id"),
            "token": action.get("token"), "oldPodUid": before.get("podUid"),
            "oldSandboxId": before.get("sandboxId"),
            "oldContainerId": before.get("trafficContainerId"),
            "oldPidNamespace": before.get("pidNamespace"),
            "oldNetNamespace": before.get("netNamespace"),
            "newOwnerUid": before.get("deploymentUid"), "newNode": before.get("node"),
            "newImage": before.get("trafficImageId"), "newRestartCount": 0,
            "newWorkers": [], "newFlowSockets": [], "mutationAuthorized": False,
        }
        if (any(post_proof.get(key) != value for key, value in expected_post.items())
                or post_proof.get("newPodUid") == before.get("podUid")
                or any(post_proof.get(key) is not True for key in
                       ("oldPodAbsent", "oldSandboxAbsent", "oldContainerAbsent",
                        "oldPidNamespaceAbsent", "oldNetNamespaceAbsent", "oldCgroupAbsent",
                        "oldSocketInodesAbsent", "namespaceScanComplete", "cgroupScanComplete",
                        "socketScanComplete", "newReady", "newTokenAbsent"))):
            raise RoundConflict("Physical post-retirement ownership or absence proof changed")
        post_times = post_proof.get("observedAt")
        expected_clocks = {"pod", "runtime", "pidNamespace", "netNamespace", "cgroup",
                           "sockets", "replacement"}
        if (not isinstance(post_times, dict) or set(post_times) != expected_clocks
                or any(type(value) not in (int, float) or not math.isfinite(value)
                       or not 0 <= now - value <= 15 for value in post_times.values())):
            raise RoundConflict("Physical post-retirement proof is stale")

        receipt = {"schema": "cityverse.zero-resident-receiver-retirement-closure/v1",
                   "preflightSha256": zero_digest(preflight),
                   "historicalBeforeSha256": historical_before["sha256"],
                   "zeroBundleSha256": zero_bundle["sha256"],
                   "postProofSha256": zero_digest(post_proof),
                   "writerFenceSha256": zero_digest(writer_fence),
                   "oldPodUid": before["podUid"], "newPodUid": post_proof["newPodUid"],
                   "normalCancel": False, "effectEvidence": False,
                   "observedAt": deepcopy(post_times)}
        action["cleanupVerified"] = True
        action["cleanupMethod"] = "zero-resident-receiver-pod-retirement/v1"
        action["exceptionalCleanup"] = receipt
        maintenance["state"] = "acknowledged"
        maintenance["acknowledgement"] = deepcopy(receipt)
        maintenance["closureWriterFenceSha256"] = zero_digest(writer_fence)
        snapshot["sequence"] += 1
        changed = db.execute(
            "UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
            (json.dumps(snapshot, allow_nan=False), snapshot["roundId"], original)
        ).rowcount
        if changed != 1:
            raise RoundConflict("Zero-resident retirement snapshot superseded")
        return {"completed": True, "roundFailurePreserved": True,
                "roundId": snapshot["roundId"], "generation": snapshot["generation"],
                "sequence": snapshot["sequence"], "actionId": action["id"],
                "cleanupMethod": action["cleanupMethod"],
                "closureSha256": zero_digest(receipt)}

    def reserve_zero_resident_receiver_retirement(self, db, *, preflight,
                                                   historical_before, zero_bundle,
                                                   writer_fence, now):
        """Create the pre-delete reservation inside an already exclusive transaction."""
        if (not isinstance(db, sqlite3.Connection) or id(db) not in self._exclusive_connections
                or not db.in_transaction):
            raise RoundConflict("Zero-resident reservation requires the held exclusive ledger transaction")
        now = _maintenance_time(now)
        row = db.execute(
            "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
        ).fetchone()
        if not row or row[2]:
            raise RoundConflict("Zero-resident reservation requires the current active round")
        snapshot = json.loads(row[1])
        from backend.onprem.policy.zero_resident_retirement_preflight import (
            ZeroResidentPreflightBlocked, digest as zero_digest, evaluate as evaluate_zero,
        )
        actions = [a for a in snapshot.get("actions", []) if a.get("id") == preflight.get("actionId")]
        if len(actions) != 1:
            raise RoundConflict("Zero-resident retirement action changed")
        action = actions[0]
        existing = action.get("maintenance")
        validation_snapshot = snapshot
        if isinstance(existing, dict) and existing.get("schema") == \
                "cityverse.zero-resident-receiver-retirement-reservation/v1":
            validation_snapshot = deepcopy(snapshot)
            validation_action = next(a for a in validation_snapshot["actions"]
                                     if a.get("id") == preflight.get("actionId"))
            del validation_action["maintenance"]
            validation_snapshot["sequence"] -= 1
        try:
            if (not isinstance(historical_before, dict)
                    or set(historical_before) != {"evidence", "sha256"}
                    or not isinstance(zero_bundle, dict)
                    or set(zero_bundle) != {"evidence", "sha256"}
                    or zero_digest(zero_bundle.get("evidence")) != zero_bundle.get("sha256")):
                raise ZeroResidentPreflightBlocked("Pinned reservation evidence changed")
            fresh_preflight = evaluate_zero(
                historical_before, validation_snapshot, zero_bundle["evidence"], now=now)
            if existing is None:
                if fresh_preflight != preflight:
                    raise ZeroResidentPreflightBlocked("Pinned reservation evidence changed")
            else:
                stable = set(fresh_preflight) - {"zeroReadbackSha256"}
                if any(fresh_preflight.get(key) != preflight.get(key) for key in stable):
                    raise ZeroResidentPreflightBlocked("Reserved ownership changed")
        except (ZeroResidentPreflightBlocked, TypeError, ValueError) as exc:
            raise RoundConflict("Invalid zero-resident retirement reservation") from exc
        fence_fields = {"backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent",
                        "checkedDatabasePaths", "nodeBootId", "startedAt", "finishedAt", "observedAt"}
        checked = writer_fence.get("checkedDatabasePaths") if isinstance(writer_fence, dict) else None
        times = ([writer_fence.get(k) for k in ("startedAt", "finishedAt", "observedAt")]
                 if isinstance(writer_fence, dict) else [])
        if (not isinstance(writer_fence, dict) or set(writer_fence) != fence_fields
                or any(writer_fence.get(key) is not True for key in
                       ("backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent"))
                or not isinstance(checked, list) or str(self.path.resolve()) not in checked
                or writer_fence.get("nodeBootId") != historical_before["evidence"].get("nodeBootId")
                or any(type(value) not in (int, float) or not math.isfinite(value) for value in times)
                or not times[0] <= times[1] <= times[2] <= now or now - times[2] > 15):
            raise RoundConflict("Trusted OS writer fence is incomplete or stale")
        before = historical_before["evidence"]
        if existing is not None:
            expected = {"schema": "cityverse.zero-resident-receiver-retirement-reservation/v1",
                        "state": "reserved", "roundId": snapshot["roundId"],
                        "generation": snapshot["generation"], "actionId": action["id"],
                        "token": action["token"], "pod": before["pod"],
                        "podUid": before["podUid"], "jobsDigest": zero_digest(action.get("jobs")),
                        "bindingsDigest": zero_digest(action.get("bindings")),
                        "historicalBeforeSha256": historical_before["sha256"],
                        "preflight": preflight}
            if (not isinstance(existing, dict)
                    or any(existing.get(key) != value for key, value in expected.items())):
                raise RoundConflict("Zero-resident retirement action is already reserved differently")
            return {"reserved": True, "roundId": snapshot["roundId"],
                    "generation": snapshot["generation"], "sequence": snapshot["sequence"],
                    "actionId": action["id"], "token": action["token"],
                    "preflightSha256": zero_digest(preflight)}
        action["maintenance"] = {
            "schema": "cityverse.zero-resident-receiver-retirement-reservation/v1",
            "state": "reserved", "roundId": snapshot["roundId"],
            "generation": snapshot["generation"], "actionId": action["id"],
            "token": action["token"], "pod": before["pod"], "podUid": before["podUid"],
            "jobsDigest": zero_digest(action.get("jobs")),
            "bindingsDigest": zero_digest(action.get("bindings")),
            "historicalBeforeSha256": historical_before["sha256"],
            "reservationWriterFenceSha256": zero_digest(writer_fence),
            "preflight": deepcopy(preflight),
            "reservedAt": now,
        }
        snapshot["sequence"] += 1
        changed = db.execute(
            "UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
            (json.dumps(snapshot, allow_nan=False), snapshot["roundId"], row[1])
        ).rowcount
        if changed != 1:
            raise RoundConflict("Zero-resident reservation snapshot superseded")
        return {"reserved": True, "roundId": snapshot["roundId"],
                "generation": snapshot["generation"], "sequence": snapshot["sequence"],
                "actionId": action["id"], "token": action["token"],
                "preflightSha256": zero_digest(preflight)}

    def complete_zero_resident_failed_round(self, db, *, round_id, expected_sequence,
                                            execution_proof,
                                            closure_post_envelope, physical_post_envelope,
                                            zero_bundle, native_zero_bundle, writer_fence, now):
        """Release a failed zero-resident round from its exact seq303 closure."""
        if (not isinstance(db, sqlite3.Connection) or id(db) not in self._exclusive_connections
                or not db.in_transaction):
            raise RoundConflict("Zero-resident release requires the held exclusive ledger transaction")
        now = _maintenance_time(now)
        row = db.execute(
            "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
        ).fetchone()
        if not row or row[0] != round_id or row[2]:
            raise RoundConflict("Zero-resident release must target the current active round")
        original = row[1]
        snapshot = json.loads(original)
        if (expected_sequence != 303 or snapshot.get("sequence") != expected_sequence
                or snapshot.get("stage") != "cleaning"
                or snapshot.get("executionOutcome") != "failed"
                or snapshot.get("cleanupStatus") != "blocked"):
            raise RoundConflict("Zero-resident release requires the exact failed cleaning closure")
        from backend.onprem.policy.zero_resident_retirement_preflight import digest as zero_digest
        windows = [a for a in snapshot.get("actions", []) if a.get("kind") == "traffic_window"]
        exceptional = [a for a in windows
                       if a.get("cleanupMethod") == "zero-resident-receiver-pod-retirement/v1"]
        if (len(exceptional) != 1 or any(a.get("cleanupVerified") is not True for a in windows)):
            raise RoundConflict("Exact completed traffic cleanup is required")
        action = exceptional[0]
        closure = action.get("exceptionalCleanup")
        closure_fields = {"schema", "preflightSha256", "historicalBeforeSha256",
                          "zeroBundleSha256", "postProofSha256", "writerFenceSha256",
                          "oldPodUid", "newPodUid", "normalCancel", "effectEvidence", "observedAt"}
        maintenance = action.get("maintenance")
        if (not isinstance(closure, dict) or set(closure) != closure_fields
                or closure.get("schema") != "cityverse.zero-resident-receiver-retirement-closure/v1"
                or closure.get("normalCancel") is not False
                or closure.get("effectEvidence") is not False
                or not isinstance(maintenance, dict) or maintenance.get("state") != "acknowledged"
                or maintenance.get("acknowledgement") != closure
                or maintenance.get("roundId") != round_id
                or maintenance.get("generation") != snapshot.get("generation")
                or maintenance.get("actionId") != action.get("id")
                or maintenance.get("token") != action.get("token")):
            raise RoundConflict("Zero-resident action closure changed")

        execution_fields = {"schema", "roundId", "generation", "sequence", "actionId",
                            "token", "nodeBootId", "journalFileSha256", "closureSha256",
                            "postSha256", "physicalPostSha256", "zeroBundleSha256",
                            "nativeZeroSha256", "writerFenceSha256", "mutationAuthorized"}
        if (not isinstance(execution_proof, dict) or set(execution_proof) != execution_fields
                or execution_proof.get("schema") != "cityverse.zero-resident-execution-pin/v1"
                or any(execution_proof.get(key) != value for key, value in {
                    "roundId": round_id, "generation": snapshot.get("generation"),
                    "sequence": expected_sequence, "actionId": action.get("id"),
                    "token": action.get("token"), "closureSha256": zero_digest(closure),
                    "postSha256": closure.get("postProofSha256"),
                    "mutationAuthorized": False}.items())
                or not _maintenance_uuid(execution_proof.get("nodeBootId"))
                or any(re.fullmatch(r"[a-f0-9]{64}", str(execution_proof.get(key))) is None
                       for key in ("journalFileSha256", "closureSha256", "postSha256",
                                   "physicalPostSha256", "zeroBundleSha256", "nativeZeroSha256",
                                   "writerFenceSha256"))):
            raise RoundConflict("Root-private execution journal pin changed")

        def envelope(value, name):
            if (not isinstance(value, dict) or set(value) != {"evidence", "sha256"}
                    or zero_digest(value.get("evidence")) != value.get("sha256")):
                raise RoundConflict(f"Invalid {name} envelope")
            return value["evidence"]

        closure_post = envelope(closure_post_envelope, "closure physical post")
        physical_post = envelope(physical_post_envelope, "fresh physical post")
        if closure_post_envelope["sha256"] != closure.get("postProofSha256"):
            raise RoundConflict("Closure physical post digest changed")
        post_fields = {"schema", "beforeSha256", "roundId", "generation", "actionId", "token",
                       "oldPodUid", "oldSandboxId", "oldContainerId", "oldPidNamespace",
                       "oldNetNamespace", "oldPodAbsent", "oldSandboxAbsent", "oldContainerAbsent",
                       "oldPidNamespaceAbsent", "oldNetNamespaceAbsent", "oldCgroupAbsent",
                       "oldSocketInodesAbsent", "namespaceScanComplete", "cgroupScanComplete",
                       "socketScanComplete", "newPodUid", "newOwnerUid", "newNode", "newImage",
                       "newReady", "newRestartCount", "newTokenAbsent", "newWorkers",
                       "newFlowSockets", "observedAt", "mutationAuthorized"}
        stable_post = post_fields - {"observedAt"}
        if (set(closure_post) != post_fields or set(physical_post) != post_fields
                or any(physical_post.get(key) != closure_post.get(key) for key in stable_post)
                or physical_post.get("oldPodUid") != closure.get("oldPodUid")
                or physical_post.get("newPodUid") != closure.get("newPodUid")
                or any(physical_post.get(key) is not True for key in
                       ("oldPodAbsent", "oldSandboxAbsent", "oldContainerAbsent",
                        "oldPidNamespaceAbsent", "oldNetNamespaceAbsent", "oldCgroupAbsent",
                        "oldSocketInodesAbsent", "namespaceScanComplete", "cgroupScanComplete",
                        "socketScanComplete", "newReady", "newTokenAbsent"))):
            raise RoundConflict("Fresh physical post proof changed")
        clocks = physical_post.get("observedAt")
        if (not isinstance(clocks, dict)
                or set(clocks) != {"pod", "runtime", "pidNamespace", "netNamespace", "cgroup",
                                   "sockets", "replacement"}
                or any(type(value) not in (int, float) or not math.isfinite(value)
                       or not 0 <= now - value <= 15 for value in clocks.values())):
            raise RoundConflict("Fresh physical post proof is stale")

        zero = envelope(zero_bundle, "fresh core zero")
        if (not isinstance(zero, dict)
                or set(zero) != {"schema", "roundId", "generation", "native", "smf", "pcf",
                                "uePods", "mutationAuthorized"}
                or zero.get("schema") != "cityverse.zero-resident-native-readback/v1"
                or zero.get("roundId") != round_id
                or zero.get("generation") != snapshot.get("generation")
                or zero.get("mutationAuthorized") is not False):
            raise RoundConflict("Fresh AMF/SMF/PCF/UE zero evidence changed")
        from datetime import datetime, timezone
        def iso_fresh(value):
            try:
                stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                return 0 <= now - stamp.astimezone(timezone.utc).timestamp() <= 15
            except (TypeError, ValueError, OverflowError):
                return False
        core_sources = {
            "native": "direct-amf-oam-registered-ue-context",
            "smf": "direct-smf-oam-pinned-context-scope",
            "pcf": "direct-pcf-oam-pinned-am-sm-scope",
            "uePods": "pinned-kubernetes-namespace-pod-inventory",
        }
        for name, source in core_sources.items():
            item = zero.get(name)
            if (not isinstance(item, dict) or set(item) != {"count", "complete", "source", "observedAt"}
                    or item.get("count") != 0 or item.get("complete") is not True
                    or item.get("source") != source
                    or not iso_fresh(item.get("observedAt"))):
                raise RoundConflict(f"Fresh {name} zero evidence is incomplete")

        native = envelope(native_zero_bundle, "fresh gNB/UPF zero")
        native_fields = {"schema", "roundId", "generation", "actionId", "token", "oldPodUid",
                         "newPodUid", "gnb", "upf", "startedAt", "finishedAt", "observedAt",
                         "mutationAuthorized"}
        if (not isinstance(native, dict) or set(native) != native_fields
                or native.get("schema") != "cityverse.zero-resident-ran-upf-readback/v1"
                or any(native.get(key) != value for key, value in {
                    "roundId": round_id, "generation": snapshot.get("generation"),
                    "actionId": action.get("id"), "token": action.get("token"),
                    "oldPodUid": closure.get("oldPodUid"), "newPodUid": closure.get("newPodUid"),
                    "mutationAuthorized": False}.items())):
            raise RoundConflict("Fresh gNB/UPF zero ownership changed")
        slices = {"embb", "urllc", "mmtc", "v2x"}
        for kind in ("gnb", "upf"):
            sources = native.get(kind)
            if not isinstance(sources, dict) or set(sources) != slices:
                raise RoundConflict(f"Fresh {kind} per-slice zero evidence is incomplete")
            for slice_name, item in sources.items():
                expected_source = f"direct-{kind}-{'ue-context' if kind == 'gnb' else 'pfcp-session'}-{slice_name}"
                if (not isinstance(item, dict)
                        or set(item) != {"count", "complete", "source", "observedAt"}
                        or item != {"count": 0, "complete": True, "source": expected_source,
                                    "observedAt": item.get("observedAt")}
                        or not iso_fresh(item.get("observedAt"))):
                    raise RoundConflict(f"Fresh {kind} {slice_name} zero evidence is incomplete")
        native_times = [native.get(key) for key in ("startedAt", "finishedAt", "observedAt")]
        if (any(type(value) not in (int, float) or not math.isfinite(value) for value in native_times)
                or not native_times[0] <= native_times[1] <= native_times[2] <= now
                or now - native_times[2] > 15):
            raise RoundConflict("Fresh gNB/UPF collection window is stale")

        fence_fields = {"backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent",
                        "checkedDatabasePaths", "nodeBootId", "startedAt", "finishedAt", "observedAt"}
        fence_times = ([writer_fence.get(k) for k in ("startedAt", "finishedAt", "observedAt")]
                       if isinstance(writer_fence, dict) else [])
        if (not isinstance(writer_fence, dict) or set(writer_fence) != fence_fields
                or any(writer_fence.get(key) is not True for key in
                       ("backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent"))
                or not isinstance(writer_fence.get("checkedDatabasePaths"), list)
                or str(self.path.resolve()) not in writer_fence["checkedDatabasePaths"]
                or writer_fence.get("nodeBootId") != execution_proof.get("nodeBootId")
                or any(type(value) not in (int, float) or not math.isfinite(value) for value in fence_times)
                or not fence_times[0] <= fence_times[1] <= fence_times[2] <= now
                or now - fence_times[2] > 15):
            raise RoundConflict("Fresh release writer fence is incomplete")
        evidence_digests = {
            "physicalPostSha256": physical_post_envelope["sha256"],
            "zeroBundleSha256": zero_bundle["sha256"],
            "nativeZeroSha256": native_zero_bundle["sha256"],
            "writerFenceSha256": zero_digest(writer_fence),
        }
        if any(execution_proof.get(key) != value for key, value in evidence_digests.items()):
            raise RoundConflict("Root collector release evidence digests changed")

        release = {"schema": "cityverse.zero-resident-failed-round-release/v1",
                   "trafficStopped": True, "policiesAbsent": True, "rulesRestored": True,
                   "uesReleased": True, "podsAbsent": True,
                   "scope": "exceptional-zero-resident-failed-round",
                   "source": "wsl-root-amf-smf-pcf-ue-gnb-upf-physical-post",
                   "globalSmfInventoryComplete": True,
                   "roundId": round_id, "generation": snapshot["generation"],
                   "actionId": action["id"], "token": action["token"],
                   "closureSha256": zero_digest(closure),
                   "journalFileSha256": execution_proof["journalFileSha256"],
                   "closurePostSha256": closure_post_envelope["sha256"],
                   "physicalPostSha256": physical_post_envelope["sha256"],
                   "zeroBundleSha256": zero_bundle["sha256"],
                   "nativeZeroSha256": native_zero_bundle["sha256"],
                   "writerFenceSha256": zero_digest(writer_fence),
                   "oldPodUid": closure["oldPodUid"], "newPodUid": closure["newPodUid"],
                   "normalGracefulTeardown": False, "observedAt": now}
        snapshot.update(stage="completed", cleanupStatus="verified",
                        sequence=expected_sequence + 1, releaseProof=release)
        changed = db.execute(
            "UPDATE rounds SET snapshot=?,released=1 WHERE round_id=? AND snapshot=? AND released=0",
            (json.dumps(snapshot, allow_nan=False), round_id, original)
        ).rowcount
        if changed != 1:
            raise RoundConflict("Zero-resident failed round release was superseded")
        return {"completed": True, "roundFailurePreserved": True, "released": True,
                "roundId": round_id, "generation": snapshot["generation"],
                "sequence": snapshot["sequence"], "releaseSha256": zero_digest(release)}

    def reserve_pre_ready_receiver_retirement(self, plan, *, plan_sha256, drain, drain_sha256, now):
        """CAS an operator-only admission drain before physical Pod retirement."""
        with self.connection() as db:
            return self.reserve_pre_ready_receiver_retirement_exclusive(
                db, plan, plan_sha256=plan_sha256, drain=drain,
                drain_sha256=drain_sha256, now=now, _allow_regular=True)

    def reserve_gen13_round_owned_ue_stop(self, *, before_envelope, stop_id, now):
        """Durably authorize only the pinned failed round to retire its own UEs."""
        from backend.onprem.policy.gen13_round_owned_ue_stop import (
            ACTION_ID, ROUND_ID, SEQUENCE, SCHEMA, digest, validate_before,
        )
        if not _maintenance_uuid(stop_id):
            raise RoundConflict("Invalid round-owned UE stop identity")
        now = _maintenance_time(now)
        with self.connection() as db:
            row = db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?", (ROUND_ID,)).fetchone()
            if not row or row[1]: raise RoundConflict("Pinned failed round is unavailable")
            original = row[0]; snapshot = json.loads(original)
            existing = [a for a in snapshot.get("actions", []) if a.get("kind") == "ue_stop"
                        and a.get("id") == stop_id]
            if existing:
                if len(existing) == 1 and existing[0].get("roundOwned") is True:
                    return {"state": "completed" if existing[0].get("accepted") is True else "intent",
                            "roundId": ROUND_ID, "stopId": stop_id,
                            "sequence": snapshot["sequence"],
                            "beforeSha256": existing[0].get("beforeSha256"),
                            "intentSha256": digest(existing[0]) if existing[0].get("accepted") is False else None,
                            "mutationAuthorized": False}
                raise RoundConflict("UE stop identity changed")
            # SQLite stores large batch records by immutable reference.  The
            # collector pins the official hydrated view, so hydrate from the
            # same transaction while retaining the raw row for the CAS below.
            try:
                expected_sequence = before_envelope.get("evidence", {}).get("sequence")
                if (snapshot.get("roundId") != ROUND_ID or snapshot.get("generation") != 13
                        or type(expected_sequence) is not int or expected_sequence < SEQUENCE
                        or snapshot.get("sequence") != expected_sequence):
                    raise ValueError("Raw round identity changed")
                hydrated = batch_receipts.hydrate(db, snapshot)
                before = validate_before(hydrated, before_envelope,
                                         expected_sequence=expected_sequence)
            except Exception as exc: raise RoundConflict("Invalid gen13 UE stop before proof") from exc
            action = {"id": stop_id, "kind": "ue_stop", "roundOwned": True,
                      "requested": True, "accepted": False, "installed": False,
                      "effectVerified": False, "sourceGeneration": 13,
                      "sourceSequence": expected_sequence,
                      "trafficActionId": ACTION_ID, "receiverPodUid": before["podUid"],
                      "beforeSha256": before_envelope["sha256"],
                      "beforeSnapshotSha256": before["snapshotDigest"], "requestedAt": now}
            snapshot["actions"].append(action); snapshot["sequence"] = expected_sequence + 1
            changed = db.execute("UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
                (json.dumps(snapshot, allow_nan=False), ROUND_ID, original)).rowcount
            if changed != 1: raise RoundConflict("UE stop intent was superseded")
            return {"state": "intent", "roundId": ROUND_ID, "stopId": stop_id,
                    "sequence": expected_sequence + 1, "beforeSha256": before_envelope["sha256"],
                    "intentSha256": digest(action), "mutationAuthorized": False}

    def complete_gen13_round_owned_ue_stop(self, *, stop_id, result, now):
        """Record controller zero lineage without replacing gen13 round history."""
        from backend.onprem.policy.gen13_round_owned_ue_stop import ROUND_ID, SEQUENCE, digest
        now = _maintenance_time(now)
        with self.connection() as db:
            row = db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?", (ROUND_ID,)).fetchone()
            if not row or row[1]: raise RoundConflict("Pinned failed round is unavailable")
            original = row[0]; snapshot = json.loads(original)
            matches = [a for a in snapshot.get("actions", []) if a.get("id") == stop_id
                       and a.get("kind") == "ue_stop" and a.get("roundOwned") is True]
            if len(matches) != 1: raise RoundConflict("Round-owned UE stop intent changed")
            stop = matches[0]
            if stop.get("accepted") is True:
                if stop.get("acknowledgementSha256") == digest(result): return batch_receipts.hydrate(db, snapshot)
                raise RoundConflict("UE stop acknowledgement changed")
            source_sequence = stop.get("sourceSequence")
            if (type(source_sequence) is not int or source_sequence < SEQUENCE
                    or snapshot.get("sequence") != source_sequence + 1
                    or stop.get("accepted") is not False):
                raise RoundConflict("UE stop intent sequence changed")
            fields = ("requested", "allocated", "registered", "pduEstablished", "trafficVerified")
            if (not isinstance(result, dict) or type(result.get("generation")) is not int
                    or result["generation"] <= 13 or any(result.get(k) != 0 for k in fields)
                    or result.get("perUe") != []):
                raise RoundConflict("Controller zero acknowledgement is invalid")
            stop.update(accepted=True, installed=True, effectVerified=False,
                        zeroGeneration=result["generation"], acknowledgementSha256=digest(result),
                        acknowledgedAt=now)
            snapshot["sequence"] = source_sequence + 2
            changed = db.execute("UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
                (json.dumps(snapshot, allow_nan=False), ROUND_ID, original)).rowcount
            if changed != 1: raise RoundConflict("UE stop acknowledgement was superseded")
            return batch_receipts.hydrate(db, snapshot)

    def reserve_gen13_zero_resident_receiver_retirement(
            self, db, *, historical_before, zero_bundle, writer_fence, now):
        """Pin the gen13 receiver for retirement under the caller's writer fence.

        This only records intent. The Pod must remain until a separate effect
        transition proves the exact reserved identity and physical deletion.
        """
        if (not isinstance(db, sqlite3.Connection) or not db.in_transaction
                or id(db) not in self._exclusive_connections):
            raise RoundConflict("Gen13 reservation requires the held exclusive ledger transaction")
        row = db.execute(
            "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
        ).fetchone()
        if not row or row[2]:
            raise RoundConflict("Gen13 reservation requires the current active round")
        original = row[1]
        snapshot = json.loads(original)
        hydrated = batch_receipts.hydrate(db, snapshot)
        pinned = _validate_gen13_zero_resident_reservation_sources(
            hydrated, historical_before, zero_bundle, writer_fence,
            now=now, database_path=self.path,
        )
        if row[0] != pinned["roundId"] or maintenance_pending(snapshot):
            raise RoundConflict("Gen13 reservation ownership changed")
        actions = [a for a in snapshot.get("actions", [])
                   if a.get("id") == pinned["actionId"]]
        if len(actions) != 1 or "maintenance" in actions[0]:
            raise RoundConflict("Gen13 retirement action changed")
        actions[0]["maintenance"] = {
            "schema": "cityverse.gen13-zero-resident-receiver-retirement/v1",
            "state": "reserved", "roundId": pinned["roundId"],
            "generation": pinned["generation"], "actionId": pinned["actionId"],
            "token": pinned["token"], "oldPodUid": pinned["oldPodUid"],
            "historicalBeforeSha256": pinned["historicalBeforeSha256"],
            "zeroBundleSha256": pinned["zeroBundleSha256"],
            "writerFenceSha256": pinned["writerFenceSha256"],
            "originalSnapshotSha256": maintenance_digest(hydrated),
            "reservedAt": _maintenance_time(now), "mutationAuthorized": False,
        }
        snapshot["sequence"] = pinned["sequence"] + 1
        changed = db.execute(
            "UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
            (json.dumps(snapshot, allow_nan=False), pinned["roundId"], original),
        ).rowcount
        if changed != 1:
            raise RoundConflict("Gen13 reservation snapshot was superseded")
        return {"reserved": True, "roundId": pinned["roundId"],
                "generation": pinned["generation"], "sequence": snapshot["sequence"],
                "actionId": pinned["actionId"], "token": pinned["token"],
                "oldPodUid": pinned["oldPodUid"],
                "zeroBundleSha256": pinned["zeroBundleSha256"],
                "mutationAuthorized": False}

    def record_gen13_zero_resident_receiver_retirement_effect(
            self, db, *, historical_before, physical_post_envelope, writer_fence, now):
        """Durably record exact physical deletion before any failed-round release."""
        from backend.onprem.policy.gen13_round_owned_ue_stop import (
            ACTION_ID, POD_UID, ROUND_ID, digest,
        )
        if (not isinstance(db, sqlite3.Connection) or not db.in_transaction
                or id(db) not in self._exclusive_connections):
            raise RoundConflict("Gen13 effect recording requires the held exclusive ledger transaction")
        now = _maintenance_time(now)
        row = db.execute(
            "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
        ).fetchone()
        if not row or row[0] != ROUND_ID:
            raise RoundConflict("Pinned gen13 failed round is unavailable")
        original = row[1]
        snapshot = json.loads(original)
        actions = [a for a in snapshot.get("actions", []) if a.get("id") == ACTION_ID]
        action = actions[0] if len(actions) == 1 else None
        maintenance = action.get("maintenance") if isinstance(action, dict) else None
        if (not isinstance(maintenance, dict)
                or maintenance.get("schema") !=
                   "cityverse.gen13-zero-resident-receiver-retirement/v1"
                or any(maintenance.get(key) != value for key, value in {
                    "roundId": ROUND_ID, "generation": 13, "actionId": ACTION_ID,
                    "token": action.get("token"), "oldPodUid": POD_UID,
                    "mutationAuthorized": False,
                }.items())):
            raise RoundConflict("Exact gen13 retirement reservation is unavailable")

        def envelope(value):
            if (not isinstance(value, dict) or set(value) != {"evidence", "sha256"}
                    or digest(value.get("evidence")) != value.get("sha256")):
                raise RoundConflict("Invalid gen13 physical post envelope")
            return value["evidence"]

        if (not isinstance(historical_before, dict)
                or set(historical_before) != {"evidence", "sha256"}
                or digest(historical_before.get("evidence")) != historical_before.get("sha256")
                or historical_before["sha256"] != maintenance.get("historicalBeforeSha256")):
            raise RoundConflict("Gen13 physical post historical source changed")
        before = historical_before["evidence"]
        post = envelope(physical_post_envelope)
        post_sha = physical_post_envelope["sha256"]
        fence_sha = digest(writer_fence) if isinstance(writer_fence, dict) else None
        if maintenance.get("state") in ("effect_recorded", "acknowledged"):
            effect = maintenance.get("effect")
            if (isinstance(effect, dict) and effect.get("physicalPostSha256") == post_sha
                    and effect.get("writerFenceSha256") == fence_sha):
                return {"effectRecorded": True, "roundId": ROUND_ID, "generation": 13,
                        "sequence": snapshot.get("sequence"), "actionId": ACTION_ID,
                        "oldPodUid": POD_UID, "physicalPostSha256": post_sha}
            raise RoundConflict("Gen13 physical retirement effect replay changed")
        if row[2] or maintenance.get("state") != "reserved" or snapshot.get("sequence") != 373:
            raise RoundConflict("Gen13 retirement reservation state changed")

        fence_fields = {"backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent",
                        "checkedDatabasePaths", "nodeBootId", "startedAt", "finishedAt", "observedAt"}
        checked = writer_fence.get("checkedDatabasePaths") if isinstance(writer_fence, dict) else None
        times = ([writer_fence.get(k) for k in ("startedAt", "finishedAt", "observedAt")]
                 if isinstance(writer_fence, dict) else [])
        if (not isinstance(writer_fence, dict) or set(writer_fence) != fence_fields
                or any(writer_fence.get(key) is not True for key in
                       ("backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent"))
                or not isinstance(checked, list) or len(checked) != len(set(checked))
                or str(self.path.resolve()) not in checked
                or any(type(value) not in (int, float) or not math.isfinite(value) for value in times)
                or not times[0] <= times[1] <= times[2] <= now or now - times[2] > 15):
            raise RoundConflict("Gen13 effect writer fence is incomplete or stale")

        post_fields = {"schema", "beforeSha256", "roundId", "generation", "actionId", "token",
                       "oldPodUid", "oldSandboxId", "oldContainerId", "oldPidNamespace",
                       "oldNetNamespace", "oldPodAbsent", "oldSandboxAbsent", "oldContainerAbsent",
                       "oldPidNamespaceAbsent", "oldNetNamespaceAbsent", "oldCgroupAbsent",
                       "oldSocketInodesAbsent", "namespaceScanComplete", "cgroupScanComplete",
                       "socketScanComplete", "newPodUid", "newOwnerUid", "newNode", "newImage",
                       "newReady", "newRestartCount", "newTokenAbsent", "newWorkers",
                       "newFlowSockets", "observedAt", "mutationAuthorized"}
        required_true = ("oldPodAbsent", "oldSandboxAbsent", "oldContainerAbsent",
                         "oldPidNamespaceAbsent", "oldNetNamespaceAbsent", "oldCgroupAbsent",
                         "oldSocketInodesAbsent", "namespaceScanComplete", "cgroupScanComplete",
                         "socketScanComplete", "newReady", "newTokenAbsent")
        clocks = post.get("observedAt") if isinstance(post, dict) else None
        clock_names = {"pod", "runtime", "pidNamespace", "netNamespace", "cgroup",
                       "sockets", "replacement"}
        if (not isinstance(post, dict) or set(post) != post_fields
                or post.get("schema") != "cityverse.wsl-zero-resident-post-retirement/v1"
                or any(post.get(key) != value for key, value in {
                    "beforeSha256": maintenance.get("historicalBeforeSha256"),
                    "roundId": ROUND_ID, "generation": 13, "actionId": ACTION_ID,
                    "token": action.get("token"), "oldPodUid": POD_UID,
                    "oldSandboxId": before.get("sandboxId"),
                    "oldContainerId": before.get("trafficContainerId"),
                    "oldPidNamespace": before.get("pidNamespace"),
                    "oldNetNamespace": before.get("netNamespace"),
                    "newOwnerUid": before.get("deploymentUid"),
                    "newNode": before.get("node"),
                    "newImage": before.get("trafficImageId"),
                    "newRestartCount": 0, "newWorkers": [], "newFlowSockets": [],
                    "mutationAuthorized": False,
                }.items())
                or not _maintenance_uuid(post.get("newPodUid"))
                or post.get("newPodUid") == POD_UID
                or not _maintenance_uuid(post.get("newOwnerUid"))
                or any(post.get(key) is not True for key in required_true)
                or not isinstance(clocks, dict) or set(clocks) != clock_names
                or any(type(value) not in (int, float) or not math.isfinite(value)
                       or not 0 <= now - value <= 15 for value in clocks.values())):
            raise RoundConflict("Gen13 physical deletion evidence is incomplete or stale")
        effect = {
            "schema": "cityverse.gen13-zero-resident-receiver-retirement-effect/v1",
            "roundId": ROUND_ID, "generation": 13, "actionId": ACTION_ID,
            "token": action["token"], "oldPodUid": POD_UID,
            "newPodUid": post["newPodUid"], "physicalPostSha256": post_sha,
            "writerFenceSha256": fence_sha, "nodeBootId": writer_fence["nodeBootId"],
            "observedAt": deepcopy(clocks), "recordedAt": now,
        }
        maintenance["state"] = "effect_recorded"
        maintenance["effect"] = effect
        snapshot["sequence"] = 374
        changed = db.execute(
            "UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
            (json.dumps(snapshot, allow_nan=False), ROUND_ID, original),
        ).rowcount
        if changed != 1:
            raise RoundConflict("Gen13 physical retirement effect was superseded")
        return {"effectRecorded": True, "roundId": ROUND_ID, "generation": 13,
                "sequence": 374, "actionId": ACTION_ID, "oldPodUid": POD_UID,
                "physicalPostSha256": post_sha}

    def complete_gen13_zero_resident_receiver_retirement(
            self, db, *, physical_post_envelope, fresh_zero_bundle, writer_fence, now):
        """Release the failed gen13 round only after a fresh post-delete zero readback."""
        from backend.onprem.policy.gen13_round_owned_ue_stop import (
            ACTION_ID, POD_UID, ROUND_ID, digest,
        )
        if (not isinstance(db, sqlite3.Connection) or not db.in_transaction
                or id(db) not in self._exclusive_connections):
            raise RoundConflict("Gen13 completion requires the held exclusive ledger transaction")
        now = _maintenance_time(now)
        for value, label in ((physical_post_envelope, "physical post"),
                             (fresh_zero_bundle, "fresh post-delete zero")):
            if (not isinstance(value, dict) or set(value) != {"evidence", "sha256"}
                    or digest(value.get("evidence")) != value.get("sha256")):
                raise RoundConflict(f"Invalid gen13 {label} envelope")
        row = db.execute(
            "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
        ).fetchone()
        if not row or row[0] != ROUND_ID:
            raise RoundConflict("Pinned gen13 failed round is unavailable")
        original = row[1]
        snapshot = json.loads(original)
        actions = [a for a in snapshot.get("actions", []) if a.get("id") == ACTION_ID]
        action = actions[0] if len(actions) == 1 else None
        maintenance = action.get("maintenance") if isinstance(action, dict) else None
        effect = maintenance.get("effect") if isinstance(maintenance, dict) else None
        physical_sha = physical_post_envelope["sha256"]
        zero_sha = fresh_zero_bundle["sha256"]
        fence_sha = digest(writer_fence) if isinstance(writer_fence, dict) else None
        if isinstance(maintenance, dict) and maintenance.get("state") == "acknowledged":
            receipt = maintenance.get("acknowledgement")
            if (row[2] and isinstance(receipt, dict)
                    and receipt.get("physicalPostSha256") == physical_sha
                    and receipt.get("freshZeroSha256") == zero_sha
                    and receipt.get("writerFenceSha256") == fence_sha):
                return {"completed": True, "released": True, "roundFailurePreserved": True,
                        "roundId": ROUND_ID, "generation": 13,
                        "sequence": snapshot.get("sequence"), "actionId": ACTION_ID,
                        "closureSha256": digest(receipt)}
            raise RoundConflict("Gen13 completion replay changed")
        if (row[2] or snapshot.get("sequence") != 374
                or not isinstance(maintenance, dict)
                or maintenance.get("schema") !=
                   "cityverse.gen13-zero-resident-receiver-retirement/v1"
                or maintenance.get("state") != "effect_recorded"
                or not isinstance(effect, dict)
                or effect.get("physicalPostSha256") != physical_sha
                or effect.get("roundId") != ROUND_ID or effect.get("generation") != 13
                or effect.get("actionId") != ACTION_ID or effect.get("oldPodUid") != POD_UID
                or physical_post_envelope["evidence"].get("oldPodUid") != POD_UID):
            raise RoundConflict("Exact durable gen13 physical effect is unavailable")

        fence_fields = {"backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent",
                        "checkedDatabasePaths", "nodeBootId", "startedAt", "finishedAt", "observedAt"}
        checked = writer_fence.get("checkedDatabasePaths") if isinstance(writer_fence, dict) else None
        fence_times = ([writer_fence.get(k) for k in ("startedAt", "finishedAt", "observedAt")]
                       if isinstance(writer_fence, dict) else [])
        if (not isinstance(writer_fence, dict) or set(writer_fence) != fence_fields
                or any(writer_fence.get(key) is not True for key in
                       ("backendLifetimeLockHeld", "sqliteExclusiveLockHeld", "launcherAbsent",
                        "uvicornAbsent", "portForwardsAbsent", "dbWritersAbsent"))
                or not isinstance(checked, list) or str(self.path.resolve()) not in checked
                or writer_fence.get("nodeBootId") != effect.get("nodeBootId")
                or any(type(value) not in (int, float) or not math.isfinite(value)
                       for value in fence_times)
                or not fence_times[0] <= fence_times[1] <= fence_times[2] <= now
                or now - fence_times[2] > 15):
            raise RoundConflict("Gen13 completion writer fence is incomplete or stale")

        zero = fresh_zero_bundle["evidence"]
        zero_fields = {"schema", "roundId", "generation", "sequence", "actionId", "token",
                       "oldPodUid", "physicalPostSha256", "currentGeneration", "currentStatus",
                       "currentStatusErrors", "currentDesired",
                       "core", "podInventory", "gnb", "upf", "startedAt", "finishedAt", "observedAt",
                       "mutationAuthorized"}
        if (not isinstance(zero, dict) or set(zero) != zero_fields
                or any(zero.get(key) != value for key, value in {
                    "schema": "cityverse.gen13-zero-resident-post-retirement-zero/v1",
                    "roundId": ROUND_ID, "generation": 13, "sequence": 374,
                    "actionId": ACTION_ID, "token": action.get("token"),
                    "oldPodUid": POD_UID, "physicalPostSha256": physical_sha,
                    "currentGeneration": 14,
                    "mutationAuthorized": False,
                }.items())
                or zero.get("currentDesired") != {
                    "embb": 0, "urllc": 0, "mmtc": 0, "v2x": 0,
                }
                or not ((zero.get("currentStatus") == "stopped"
                         and zero.get("currentStatusErrors") == [])
                        or (zero.get("currentStatus") == "verification_unavailable"
                            and zero.get("currentStatusErrors") == [
                                "Native evidence unavailable: phase=native_oam; errorType=EvidenceUnavailable"
                            ]))):
            raise RoundConflict("Fresh gen13 post-delete zero identity changed")
        top_times = [zero.get(k) for k in ("startedAt", "finishedAt", "observedAt")]
        effect_observed = max(effect.get("observedAt", {}).values(), default=-1)
        if (any(type(value) not in (int, float) or not math.isfinite(value)
                for value in top_times)
                or not effect_observed <= top_times[0] <= top_times[1] <= top_times[2] <= now
                or top_times[2] - top_times[0] > 15 or now - top_times[0] > 15):
            raise RoundConflict("Fresh gen13 post-delete zero window is stale or precedes deletion")
        leaf_fields = {"count", "complete", "source", "observedAt"}
        sources = {"amf": "direct-amf-oam-registered-ue-context",
                   "smf": "direct-smf-oam-pinned-context-scope",
                   "pcf": "direct-pcf-oam-pinned-am-sm-scope",
                   "uePods": "two-pinned-kubernetes-namespace-pod-inventories"}
        leaves = []
        if not isinstance(zero.get("core"), dict) or set(zero["core"]) != set(sources):
            raise RoundConflict("Fresh gen13 core zero is incomplete")
        inventory = zero.get("podInventory")
        inventory_fields = {"beforeSha256", "afterSha256", "beforeObservedAt",
                            "afterObservedAt", "uePodCount", "complete", "nfIdentitySha256"}
        if (not isinstance(inventory, dict) or set(inventory) != inventory_fields
                or inventory.get("uePodCount") != 0 or inventory.get("complete") is not True
                or any(not isinstance(inventory.get(key), str)
                       or re.fullmatch(r"[0-9a-f]{64}", inventory[key]) is None
                       for key in ("beforeSha256", "afterSha256", "nfIdentitySha256"))
                or any(type(inventory.get(key)) not in (int, float)
                       or not math.isfinite(inventory[key])
                       for key in ("beforeObservedAt", "afterObservedAt"))
                or not top_times[0] <= inventory["beforeObservedAt"]
                <= inventory["afterObservedAt"] <= top_times[2]
                or zero["core"]["uePods"]["observedAt"] !=
                   datetime.fromtimestamp(inventory["beforeObservedAt"], timezone.utc).isoformat()):
            raise RoundConflict("Fresh gen13 UE Pod inventory provenance is incomplete")
        leaves.extend((zero["core"][name], source) for name, source in sources.items())
        slices = ("embb", "urllc", "mmtc", "v2x")
        for family, prefix in (("gnb", "direct-gnb-ue-context-"),
                               ("upf", "direct-upf-pfcp-session-")):
            if not isinstance(zero.get(family), dict) or set(zero[family]) != set(slices):
                raise RoundConflict("Fresh gen13 RAN/UPF zero is incomplete")
            leaves.extend((zero[family][name], prefix + name) for name in slices)
        try:
            for leaf, source in leaves:
                if (not isinstance(leaf, dict) or set(leaf) != leaf_fields
                        or leaf.get("count") != 0 or leaf.get("complete") is not True
                        or leaf.get("source") != source):
                    raise ValueError("zero leaf changed")
                stamp = datetime.fromisoformat(leaf.get("observedAt"))
                if (stamp.tzinfo is None or stamp.utcoffset() != timezone.utc.utcoffset(stamp)
                        or not top_times[0] <= stamp.timestamp() <= top_times[2]):
                    raise ValueError("zero leaf time changed")
        except (TypeError, ValueError) as exc:
            raise RoundConflict("Fresh gen13 cross-layer zero is incomplete") from exc

        receipt = {
            "schema": "cityverse.gen13-zero-resident-receiver-retirement-closure/v1",
            "roundId": ROUND_ID, "generation": 13, "actionId": ACTION_ID,
            "token": action["token"], "oldPodUid": POD_UID,
            "newPodUid": effect["newPodUid"], "physicalPostSha256": physical_sha,
            "freshZeroSha256": zero_sha, "writerFenceSha256": fence_sha,
            "normalGracefulTeardown": False, "effectEvidence": True,
            "observedAt": zero["observedAt"],
        }
        action["cleanupVerified"] = True
        action["cleanupMethod"] = "gen13-zero-resident-receiver-pod-retirement/v1"
        action["exceptionalCleanup"] = deepcopy(receipt)
        maintenance["state"] = "acknowledged"
        maintenance["acknowledgement"] = deepcopy(receipt)
        snapshot.update(sequence=375, stage="completed", cleanupStatus="verified",
                        releaseProof={
                            "scope": "gen13-zero-resident-failed-round",
                            "source": "durable-physical-effect-and-fresh-cross-layer-zero",
                            "roundId": ROUND_ID, "generation": 13,
                            "trafficStopped": True, "policiesAbsent": True,
                            "rulesRestored": True, "uesReleased": True, "podsAbsent": True,
                            "physicalPostSha256": physical_sha,
                            "freshZeroSha256": zero_sha, "observedAt": zero["observedAt"],
                        })
        changed = db.execute(
            "UPDATE rounds SET snapshot=?,released=1 WHERE round_id=? AND snapshot=? AND released=0",
            (json.dumps(snapshot, allow_nan=False), ROUND_ID, original),
        ).rowcount
        if changed != 1:
            raise RoundConflict("Gen13 failed round release was superseded")
        return {"completed": True, "released": True, "roundFailurePreserved": True,
                "roundId": ROUND_ID, "generation": 13, "sequence": 375,
                "actionId": ACTION_ID, "closureSha256": digest(receipt)}

    def reserve_pre_ready_receiver_retirement_exclusive(
            self, db, plan, *, plan_sha256, drain, drain_sha256, now, _allow_regular=False):
        """Persist Phase A through a caller-held exclusive transaction."""
        if (not isinstance(db, sqlite3.Connection) or not db.in_transaction
                or (not _allow_regular and id(db) not in self._exclusive_connections)):
            raise RoundConflict("Pre-ready reservation requires the held exclusive ledger transaction")
        from backend.onprem.policy.pre_ready_receiver_reservation import (
            _owned_action, canonical_digest, validate_drain, validate_plan,
        )
        try:
            pinned = validate_plan(plan, plan_sha256, now=now)
            receipt = validate_drain(drain, pinned, now=now)
            if canonical_digest(receipt) != drain_sha256:
                raise ValueError("Admission drain digest changed")
        except Exception as exc:
            raise RoundConflict("Invalid pre-ready receiver retirement reservation") from exc
        row = db.execute(
            "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
        ).fetchone()
        if not row or row[0] != pinned["roundId"] or row[2]:
            raise RoundConflict("Retirement reservation must own the current active round")
        snapshot = json.loads(row[1])
        try:
            action = _owned_action(snapshot, pinned)
        except Exception as exc:
            raise RoundConflict("Retirement reservation ownership changed") from exc
        action["maintenance"] = {
            "schema": "cityverse.pre-ready-receiver-retirement-reservation/v1",
            "state": "reserved", "planSha256": plan_sha256,
            "drainSha256": drain_sha256,
            "plan": deepcopy(pinned), "drain": deepcopy(receipt),
        }
        snapshot["sequence"] = pinned["sequence"] + 1
        changed = db.execute(
            "UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0",
            (json.dumps(snapshot, allow_nan=False), pinned["roundId"], row[1])
        ).rowcount
        if changed != 1:
            raise RoundConflict("Retirement reservation snapshot superseded")
        return {"roundId": pinned["roundId"], "generation": pinned["generation"],
                "sequence": snapshot["sequence"], "actionId": pinned["actionId"],
                "reservationId": pinned["id"], "state": "reserved",
                "planSha256": plan_sha256, "drainSha256": drain_sha256,
                "mutationAuthorized": False}

    def reserve_maintenance(self, plan, *, plan_sha256, drain, now):
        """Startup-only admission after OS fencing; neither dispatch nor network proof.

        The caller must independently establish graceful old-helper drain. The
        immutable operator plan contains ONLY the old epoch, never a guessed new ID.
        """
        required = {"schema", "id", "roundId", "generation", "actionId", "token", "jobsDigest",
                    "issuedAt", "expiresAt", "oldIdentity", "drainDigest"}
        if (not isinstance(plan, dict) or set(plan) != required or
                plan["schema"] != "cityverse.retired-epoch-plan/v1" or
                maintenance_digest(plan) != plan_sha256):
            raise RoundConflict("Invalid immutable maintenance plan")
        if not _maintenance_uuid(plan["id"]):
            raise RoundConflict("Invalid maintenance identity")
        old_fields = {"context", "namespace", "node", "nodeBootId", "pod", "podUid", "containerName",
                      "image", "oldContainerId", "oldPidNamespace", "oldPid", "oldStartTicks", "oldPid1",
                      "otherIdentitiesDigest", "bindingsDigest", "archiveDigest"}
        if not isinstance(plan["oldIdentity"], dict) or set(plan["oldIdentity"]) != old_fields:
            raise RoundConflict("Old container epoch is required")
        old = plan["oldIdentity"]
        from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
        if (old["containerName"] != "traffic" or old["image"] != TRAFFIC_IMAGE or
                not re.fullmatch(r"containerd://[0-9a-f]{64}", str(old["oldContainerId"])) or
                not re.fullmatch(r"pid:\[[1-9][0-9]*\]", str(old["oldPidNamespace"])) or
                any(type(old[k]) is not int or old[k] <= 0 for k in ("oldPid", "oldStartTicks")) or
                any(not re.fullmatch(r"[0-9a-f]{64}", str(old[k])) for k in
                    ("otherIdentitiesDigest", "bindingsDigest", "archiveDigest")) or
                not isinstance(old["oldPid1"], dict) or set(old["oldPid1"]) != {"pid", "comm", "startTicks"} or
                type(old["oldPid1"].get("pid")) is not int or old["oldPid1"]["pid"] != 1 or
                type(old["oldPid1"].get("startTicks")) is not int or old["oldPid1"]["startTicks"] <= 0 or
                type(old["oldPid1"].get("comm")) is not str or
                not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", old["oldPid1"]["comm"]) or
                not _maintenance_uuid(old["nodeBootId"]) or not _maintenance_uuid(old["podUid"]) or
                any(not isinstance(old[k], str) or not old[k] or len(old[k]) > 256 for k in
                    ("context", "namespace", "node", "nodeBootId", "pod", "podUid"))):
            raise RoundConflict("Invalid original container identity")
        if (not isinstance(drain, dict) or maintenance_digest(drain) != plan["drainDigest"] or
                drain.get("schema") != "cityverse.native-helper-drain/v1" or
                any(drain.get(k) is not True for k in
                    ("graceful", "controllerDrained", "roundTaskDrained", "transportsDrained", "processExited")) or
                drain.get("roundId") != plan["roundId"] or
                drain.get("generation") != plan["generation"]):
            raise RoundConflict("Explicit graceful helper drain is required")
        now = _maintenance_time(now)
        issued, expires = _maintenance_time(plan["issuedAt"]), _maintenance_time(plan["expiresAt"])
        if not issued <= now < expires <= issued + 900 or not issued <= _maintenance_time(drain.get("observedAt")) <= now:
            raise RoundConflict("Maintenance authorization expired or future dated")
        def transition(snapshot, action):
            existing = action.get("maintenance")
            if existing:
                if existing.get("id") == plan["id"] and existing.get("planSha256") == plan_sha256:
                    return False
                raise RoundConflict("Existing maintenance cannot be replaced")
            if any("maintenance" in a and a is not action for a in snapshot["actions"]):
                raise RoundConflict("Another maintenance action exists")
            if maintenance_digest(action.get("jobs")) != plan["jobsDigest"]:
                raise RoundConflict("Maintenance jobs changed")
            if maintenance_digest(action.get("bindings")) != old["bindingsDigest"]:
                raise RoundConflict("Maintenance bindings changed")
            jobs = action.get("jobs")
            if not isinstance(jobs, list) or not 1 <= len(jobs) <= 100 or any(
                    j.get("receiver_pod") != old["pod"] or j.get("receiver_uid") != old["podUid"] for j in jobs):
                raise RoundConflict("Maintenance receiver identity changed")
            action["maintenance"] = {"id": plan["id"], "state": "reserved",
                "planSha256": plan_sha256, "plan": deepcopy(plan), "drain": deepcopy(drain),
                "actionId": action["id"], "token": action["token"], "reservedAt": now}
            return True
        return self._maintenance_transition(plan["roundId"], plan["generation"], plan["actionId"], plan["token"], transition)

    def _maintenance_transition(self, round_id, generation, action_id, token, transition):
        if (type(generation) is not int or not 0 < generation < 2**63 or
                not _maintenance_uuid(round_id) or not _maintenance_uuid(action_id) or
                type(token) is not str or not re.fullmatch(r"[0-9a-f]{32}", token)):
            raise RoundConflict("Invalid maintenance owner identity")
        with self.connection() as db:
            row = db.execute("SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            if not row or row[0] != round_id or row[2]:
                raise RoundConflict("Maintenance does not own current round")
            snapshot = json.loads(row[1])
            if (snapshot["generation"] != generation or snapshot["stage"] != "cleaning" or
                    snapshot["executionOutcome"] not in ("failed", "cancelled")):
                raise RoundConflict("Maintenance requires failed owned cleanup")
            matches = [a for a in snapshot["actions"] if a.get("id") == action_id]
            if (len(matches) != 1 or matches[0].get("kind") != "traffic_window" or
                    matches[0].get("mode") != "batch" or matches[0].get("token") != token or
                    matches[0].get("cleanupVerified") is not False):
                raise RoundConflict("Maintenance traffic ownership changed")
            if transition(snapshot, matches[0]):
                snapshot["sequence"] += 1
                db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(snapshot, allow_nan=False), round_id))
            return batch_receipts.hydrate(db, snapshot)

    def claim_maintenance(self, approval, *, authorization_sha256, original_receipt, now):
        """One-shot claim only; replay cannot grant dispatch after lost acknowledgement."""
        now = _maintenance_time(now)
        if (maintenance_digest(approval) != authorization_sha256 or
                not _maintenance_time(approval["issuedAt"]) <= now < _maintenance_time(approval["expiresAt"]) <= approval["issuedAt"] + 900):
            raise RoundConflict("Invalid closure authorization")
        receipt_fields = {"schema", "approvalDigest", "approvalId", "reservationId",
                          "roundId", "generation", "actionId", "token", "oldContainerId", "newContainerId",
                          "proofDigest", "evidenceValidity"}
        expected_receipt = {key: approval[key] for key in ("approvalId", "reservationId", "roundId",
                            "generation", "actionId", "token", "oldContainerId", "newContainerId")}
        expected_receipt.update(schema="cityverse.retired-container-closure/v1", approvalDigest=authorization_sha256,
                                evidenceValidity=False)
        if (not isinstance(original_receipt, dict) or set(original_receipt) != receipt_fields or
                any(original_receipt.get(k) != v for k, v in expected_receipt.items()) or
                original_receipt.get("evidenceValidity") is not False or
                not re.fullmatch(r"[0-9a-f]{64}", str(original_receipt.get("proofDigest")))):
            raise RoundConflict("Original validated closure receipt required at claim")
        def transition(snapshot, action):
            record = action.get("maintenance", {})
            if (record.get("state") != "reserved" or record.get("id") != approval["reservationId"] or
                    record.get("planSha256") != approval["planDigest"]):
                raise RoundConflict("Closure claim is unavailable; do not replay")
            old = record["plan"]["oldIdentity"]
            if any(approval.get(key) != value for key, value in old.items()):
                raise RoundConflict("Closure authorization changed old epoch")
            record.update(state="closure_claimed", authorizationSha256=authorization_sha256,
                          approvalId=approval["approvalId"], authorization=deepcopy(approval),
                          originalReceipt=deepcopy(original_receipt), claimedAt=now)
            return True
        return self._maintenance_transition(approval["roundId"], approval["generation"], approval["actionId"], approval["token"], transition)

    def acknowledge_maintenance(self, round_id, generation, action_id, token, *, receipt, now):
        """Called only after trusted physical collector + fixed-worker readback.

        No startup or HTTP path calls this method in this implementation batch.
        """
        now = _maintenance_time(now)
        def transition(snapshot, action):
            record = action.get("maintenance", {})
            if record.get("state") not in ("closure_claimed", "unknown"):
                raise RoundConflict("No matching closure claim")
            expected = {"reservationId": record["id"], "planDigest": record["planSha256"],
                        "approvalDigest": record["authorizationSha256"], "actionId": action_id,
                        "token": token, "evidenceValidity": False}
            if (not isinstance(receipt, dict) or any(receipt.get(k) != v for k, v in expected.items()) or
                    receipt.get("originalReceipt") != record.get("originalReceipt") or
                    receipt.get("evidenceValidity") is not False or
                    receipt.get("closedReadbackVerified") is not True or
                    not record["claimedAt"] <= _maintenance_time(receipt.get("observedAt")) <= now or
                    receipt["observedAt"] < record.get("unknownAt", record["claimedAt"]) or
                    now - receipt["observedAt"] > 15):
                raise RoundConflict("Fresh independent closure acknowledgement required")
            record.update(state="acknowledged", acknowledgement=deepcopy(receipt), acknowledgedAt=now)
            return True
        return self._maintenance_transition(round_id, generation, action_id, token, transition)

    def mark_maintenance_unknown(self, round_id, generation, action_id, token, *, now):
        """Persist uncertain dispatch; expiry and restart never reset launch permission."""
        now = _maintenance_time(now)
        def transition(snapshot, action):
            record = action.get("maintenance", {})
            if record.get("state") not in ("closure_claimed", "unknown"):
                raise RoundConflict("No dispatched maintenance claim")
            record.update(state="unknown", unknownAt=now)
            return True
        return self._maintenance_transition(round_id, generation, action_id, token, transition)
