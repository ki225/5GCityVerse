"""Pinned round-owned UE retirement for the generation-13 failed round."""
from __future__ import annotations

from copy import deepcopy
from contextlib import asynccontextmanager
import asyncio
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Any, Mapping

ROUND_ID = "25ef2bb9-b56a-4a00-881d-89fa00e6d0d9"
GENERATION = 13
SEQUENCE = 366
ACTION_ID = "1ec1bfb9-00c7-45dd-a8ab-efc1a684fd38"
POD_UID = "06020838-ca6f-46ef-885c-b77524279e19"
SCHEMA = "cityverse.gen13-round-owned-ue-stop-intent/v1"


class Gen13UeStopBlocked(RuntimeError): pass


class Gen13RoundOwnedStopCoordinator:
    """Private bridge; the public compatibility UE route never receives this authority."""
    def __init__(self, ledger, resources, *, readiness_timeout=120, poll_seconds=2,
                 monotonic=None, sleep=asyncio.sleep):
        self.ledger, self.resources = ledger, resources
        self.readiness_timeout, self.poll_seconds = readiness_timeout, poll_seconds
        self.monotonic = monotonic or __import__("time").monotonic
        self.sleep = sleep
        self._before = None

    def reserve_ue_stop(self, *, envelope, stop_id, now):
        self._before = deepcopy(envelope.get("evidence"))
        return self.ledger.reserve_gen13_round_owned_ue_stop(
            before_envelope=envelope, stop_id=stop_id, now=now)

    async def request_round_owned_zero(self, intent):
        need(intent.get("roundId") == ROUND_ID and type(intent.get("sequence")) is int
             and intent.get("sequence") >= SEQUENCE + 1
             and intent.get("state") == "intent", "Round-owned zero authority changed")
        need(isinstance(self._before, Mapping), "Pinned resident readiness scope is unavailable")
        deadline = self.monotonic() + self.readiness_timeout
        while True:
            current = self.resources.current_generation()
            status = self.resources.status()
            desired = current.get("desired") if isinstance(current, Mapping) else None
            durable_result = current.get("result") if isinstance(current, Mapping) else None
            need(isinstance(current, Mapping) and current.get("generation") == GENERATION
                 and desired == {"embb": 50, "urllc": 0, "mmtc": 0, "v2x": 0}
                 and isinstance(durable_result, Mapping)
                 and durable_result.get("generation") == GENERATION
                 and durable_result.get("requested") == 50,
                 "Durable UE generation changed before round-owned stop")
            rows = status.get("perUe") if isinstance(status, Mapping) else None
            if (isinstance(rows, list) and rows
                    and native_identity_digest(rows) != self._before.get("nativeIdentityDigest")):
                raise Gen13UeStopBlocked("Resident identities changed before round-owned stop")
            try:
                observed = datetime.fromisoformat(str(status.get("observedAt")).replace("Z", "+00:00")).timestamp()
                fresh = 0 <= datetime.now(timezone.utc).timestamp() - observed <= 15
            except (ValueError, TypeError, OverflowError):
                fresh = False
            ready = (status.get("generation") == GENERATION and status.get("status") == "established"
                     and status.get("errors") == [] and rows is not None and len(rows) == 50
                     and native_identity_digest(rows) == self._before.get("nativeIdentityDigest") and fresh
                     and all(status.get(key) == 50 for key in
                             ("requested", "allocated", "registered", "pduEstablished", "trafficVerified")))
            if ready: break
            if self.monotonic() >= deadline:
                raise Gen13UeStopBlocked("Established gen13 readiness retry exhausted")
            await self.sleep(self.poll_seconds)
        return await self.resources.request({name: 0 for name in ("embb", "urllc", "mmtc", "v2x")})

    def complete_ue_stop(self, *, stop_id, result, now):
        return self.ledger.complete_gen13_round_owned_ue_stop(
            stop_id=stop_id, result=result, now=now)

    def record_ue_stop_failure(self, **_):
        # The committed intent is the durable recovery point.  An uncertain
        # controller result must be reconciled from the UE ledger, not rewritten.
        return None


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def native_identity_digest(rows):
    keys = ("supi", "podUid", "sessionId", "smContextRef", "pfcpSeid", "ueIp",
            "tun", "upf", "upfEpoch", "dnn", "sst", "sd")
    need(isinstance(rows, list), "Native resident identities are unavailable")
    projected = sorted(({key: (row.get("ip") if key == "ueIp" else
                               row.get("interface") if key == "tun" else row.get(key))
                         for key in keys} for row in rows), key=lambda row: str(row["supi"]))
    return digest(projected)


def need(value, message):
    if not value: raise Gen13UeStopBlocked(message)


def validate_before(snapshot: Mapping[str, Any], envelope: Mapping[str, Any], *, expected_sequence=None):
    need(isinstance(envelope, Mapping) and set(envelope) == {"evidence", "sha256"},
         "Immutable v2 before envelope is unavailable")
    before = envelope["evidence"]
    need(isinstance(before, Mapping) and before.get("schema") == "cityverse.wsl-pre-ready-before/v2"
         and before.get("mutationAuthorized") is False and digest(before) == envelope["sha256"],
         "Immutable v2 before envelope changed")
    sequence = before.get("sequence") if expected_sequence is None else expected_sequence
    need(type(sequence) is int and sequence >= SEQUENCE
         and snapshot.get("roundId") == ROUND_ID and snapshot.get("generation") == GENERATION
         and snapshot.get("sequence") == sequence and snapshot.get("stage") == "cleaning"
         and snapshot.get("executionOutcome") == "failed" and snapshot.get("cleanupStatus") == "blocked"
         and len(snapshot.get("perUe", [])) == 50 and before.get("roundId") == ROUND_ID
         and before.get("generation") == GENERATION and before.get("sequence") == sequence
         and before.get("actionId") == ACTION_ID and before.get("podUid") == POD_UID
         and before.get("snapshotDigest") == digest(snapshot), "Pinned gen13 ownership changed")
    matches = [a for a in snapshot.get("actions", []) if a.get("id") == ACTION_ID]
    need(len(matches) == 1 and matches[0].get("cleanupVerified") is False
         and matches[0].get("token") == before.get("token")
         and before.get("jobsDigest") == digest(matches[0].get("jobs"))
         and before.get("bindingsDigest") == digest(matches[0].get("bindings")),
         "Pinned batch action changed")
    need(before.get("residentCount") == 50
         and before.get("residentDigest") == digest(snapshot.get("perUe"))
         and re.fullmatch(r"[0-9a-f]{64}", str(before.get("nativeIdentityDigest", ""))) is not None
         and all(row.get("receiver_uid") == POD_UID for row in matches[0].get("jobs", []))
         and not any(a.get("kind") == "ue_stop" for a in snapshot.get("actions", [])),
         "Pinned resident or prior stop ownership changed")
    return deepcopy(dict(before))


async def execute(*, coordinator, admission_lock, envelope, stop_id, now):
    """Run only through the trusted round coordinator admission owner."""
    async with admission_lock:
        intent = coordinator.reserve_ue_stop(envelope=envelope, stop_id=stop_id, now=now())
        need(intent.get("state") in {"intent", "completed"}, "UE stop intent is unavailable")
        if intent["state"] == "completed": return intent
        try:
            zero = await coordinator.request_round_owned_zero(intent)
        except Exception as exc:
            coordinator.record_ue_stop_failure(stop_id=stop_id, reason=type(exc).__name__, now=now())
            raise Gen13UeStopBlocked("Round-owned UE zero request failed after durable intent") from exc
        need(isinstance(zero, Mapping) and zero.get("generation") > GENERATION
             and zero.get("requested") == zero.get("allocated") == zero.get("registered") == 0
             and zero.get("pduEstablished") == zero.get("trafficVerified") == 0
             and zero.get("perUe") == [], "Controller zero acknowledgement is invalid")
        return coordinator.complete_ue_stop(stop_id=stop_id, result=dict(zero), now=now())


def load_startup_intent(environ):
    path, expected = environ.get("CITYVERSE_GEN13_UE_STOP_FILE"), environ.get("CITYVERSE_GEN13_UE_STOP_SHA256")
    if path is None and expected is None: return None
    try:
        target = Path(path)
        info = target.lstat()
        if (not target.is_absolute() or target.is_symlink() or not stat.S_ISREG(info.st_mode)
                or (os.name == "posix" and (info.st_uid != 0 or stat.S_IMODE(info.st_mode) != 0o600))
                or re.fullmatch(r"[0-9a-f]{64}", expected or "") is None): raise ValueError()
        raw = target.read_bytes()
        if not 0 < len(raw) <= 2_100_000 or hashlib.sha256(raw).hexdigest() != expected: raise ValueError()
        value = json.loads(raw)
        need(set(value) == {"schema", "stopId", "expectedSequence", "beforeEnvelope"}
             and value["schema"] == "cityverse.gen13-round-owned-ue-stop-startup/v1",
             "Invalid gen13 startup intent")
        validate_before(value["beforeEnvelope"]["evidence"].get("roundSnapshot", {}),
                        value["beforeEnvelope"], expected_sequence=value["expectedSequence"])
        return value
    except (OSError, ValueError, TypeError, json.JSONDecodeError, Gen13UeStopBlocked):
        raise Gen13UeStopBlocked("Pinned root-private gen13 startup intent is invalid") from None


@asynccontextmanager
async def dual_lock(first, second):
    async with first:
        async with second:
            yield


async def run_startup_intent(*, intent, ledger, resources, application_lock, coordinator_lock, now):
    owner = Gen13RoundOwnedStopCoordinator(ledger, resources)
    return await execute(coordinator=owner,
                         admission_lock=dual_lock(application_lock, coordinator_lock),
                         envelope=intent["beforeEnvelope"], stop_id=intent["stopId"], now=now)
