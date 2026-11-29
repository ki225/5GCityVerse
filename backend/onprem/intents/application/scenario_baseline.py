"""Seal a current, native scenario traffic cohort before formal AI work."""

from __future__ import annotations

from backend.onprem.core.time_codec import EXTENDED_WINDOW, age_fresh
from hashlib import sha256
import json
import math

from backend.onprem.core.errors import ApplicationError, ContractError
from backend.onprem.domain.evidence.sessions import session_rows
from backend.onprem.domain.scenarios.readiness import completed_observation


def _blocked() -> ApplicationError:
    return ApplicationError(409, "SCENARIO_BASELINE_UNAVAILABLE",
                            "Current native scenario traffic baseline is unavailable")


def _digest(value: object) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"),
                         allow_nan=False).encode("utf-8")
    return sha256(encoded).hexdigest()


def require_same_live_cohort(sealed_ref: str, sealed_scope: dict, current: dict) -> None:
    """Keep the original receipt while allowing fresh windows on the same PDU cohort."""
    try:
        fresh = current['scope']
        if (type(sealed_ref) is not str or type(sealed_scope) is not dict
                or type(fresh) is not dict or _digest(sealed_scope) != sealed_ref
                or current['ref'] != _digest(fresh)
                or any(sealed_scope.get(key) != fresh.get(key) for key in
                       ('schemaVersion', 'owner', 'binding', 'populationRevision', 'members'))
                or type(sealed_scope.get('roundSequence')) is not int
                or type(fresh.get('roundSequence')) is not int
                or fresh['roundSequence'] < sealed_scope['roundSequence']):
            raise _blocked()
    except (KeyError, ValueError, TypeError, OverflowError, AttributeError):
        raise _blocked() from None


def seal_scenario_baseline(attachment: dict, raw: dict, owner: str, *, now: float) -> dict:
    """Require exact live round, PDU cohort and source timed UL/DL receipts.

    The scenario readiness reader independently verifies jobs against native
    receiver reports and producer load. We bind its successful read to the
    original reports, never to a UI flag or a later effect window.
    """
    try:
        binding = attachment["binding"]
        readiness = attachment["readiness"]
        if (type(raw) is not dict or type(binding) is not dict
                or type(readiness) is not dict or type(owner) is not str or not owner
                or type(now) not in (int, float) or not math.isfinite(now)
                or attachment.get("ready") is not True or readiness.get("ready") is not True
                or readiness.get("binding") != binding
                or set(binding) != {"roundId", "scenarioId", "generation", "requestId"}
                or binding["scenarioId"] != binding["roundId"]
                or any(raw.get(key) != binding[key] for key in ("roundId", "generation", "requestId"))
                or raw.get("schemaVersion") != "cityverse.current-state/v2"
                or raw.get("stage") != "measuring_baseline"
                or raw.get("executionOutcome") is not None or raw.get("cancelRequested")
                or type(raw.get("sequence")) is not int or raw["sequence"] < 1
                or type(raw.get("populationRevision")) is not int or raw["populationRevision"] < 0
                or readiness.get("populationRevision") != raw["populationRevision"]
                or set(readiness.get("checks", {})) != {
                    "nativeFresh", "registered", "pduEstablished", "approvedGnb",
                    "trafficJobsStarted", "receiverWindowFresh"}
                or any(value is not True for value in readiness["checks"].values())):
            raise _blocked()

        effective = completed_observation(raw, now=now)
        owners = session_rows(raw)
        if not owners or len(owners) > 1500:
            raise _blocked()
        members = {}
        for row in owners:
            member = {key: row[key] for key in ("sessionKey", "deviceId", "supi",
                      "pduSessionId", "sessionId", "smContextRef", "establishedEpoch",
                      "podUid", "upfEpoch", "generation")}
            if (not isinstance(member["sessionKey"], str) or not member["sessionKey"]
                    or member["generation"] != binding["generation"]
                    or member["sessionKey"] in members):
                raise _blocked()
            members[member["sessionKey"]] = member
        if readiness.get("requestedUes") != len({m["deviceId"] for m in members.values()}):
            raise _blocked()

        windows = {}
        for row in effective.get("measurements", ()):
            if (type(row) is not dict or row.get("roundId") != binding["roundId"]
                    or row.get("generation") != binding["generation"]
                    or row.get("source") != "receiver"):
                raise _blocked()
            for report in row.get("windows", ()):
                if type(report) is not dict or type(report.get("binding")) is not dict:
                    raise _blocked()
                identity = report["binding"]
                token = identity.get("sessionKey")
                member = members.get(token)
                direction = report.get("direction")
                if (member is None or direction not in ("ul", "dl")
                        or any(identity.get(key) != value for key, value in member.items())
                        or report.get("source") != "native-iperf3-receiver"
                        or type(report.get("startedAt")) not in (int, float)
                        or type(report.get("finishedAt")) not in (int, float)
                        or not math.isfinite(report["startedAt"])
                        or not math.isfinite(report["finishedAt"])
                        or report["startedAt"] >= report["finishedAt"]
                        or not age_fresh(now - report["finishedAt"], EXTENDED_WINDOW)
                        or type(report.get("offeredObservedMbps")) not in (int, float)
                        or not math.isfinite(report["offeredObservedMbps"])
                        or report["offeredObservedMbps"] <= 0
                        or type(report.get("receivedMbps")) not in (int, float)
                        or not math.isfinite(report["receivedMbps"])
                        or report["receivedMbps"] < 0
                        or not isinstance(report.get("receiverPodUid"), str)
                        or not report["receiverPodUid"]
                        or (token, direction) in windows):
                    raise _blocked()
                windows[(token, direction)] = {
                    "sessionKey": token, "direction": direction,
                    "receiverPodUid": report["receiverPodUid"],
                    "startedAt": report["startedAt"], "finishedAt": report["finishedAt"],
                    "offeredObservedMbps": report["offeredObservedMbps"],
                    "receivedMbps": report["receivedMbps"],
                    "receiptDigest": _digest(report),
                }
        if set(windows) != {(token, direction) for token in members for direction in ("ul", "dl")}:
            raise _blocked()
        scope = {"schemaVersion": "cityverse.scenario-baseline-seal/v1",
                 "owner": owner, "binding": dict(binding),
                 "roundSequence": raw["sequence"],
                 "populationRevision": raw["populationRevision"],
                 "members": [members[key] for key in sorted(members)],
                 "windows": [windows[key] for key in sorted(windows)]}
        return {"ref": _digest(scope), "scope": scope}
    except (KeyError, ValueError, TypeError, OverflowError, AttributeError, ContractError):
        raise _blocked() from None
