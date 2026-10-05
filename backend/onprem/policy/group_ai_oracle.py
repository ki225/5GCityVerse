"""Frozen, deterministic oracle for commissioned 500-UE event-group AI.

The artifact is operator-authored before a round and pinned by its raw SHA-256.
This module never calls a model or an actuator and never infers thresholds from
results.  Its output is therefore independent of the AI proposal.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import re
from typing import Any


SCHEMA = "cityverse.group-ai-commissioning/v1"
EVENT_TYPES = ("concert", "typhoon", "accident", "medical", "iot_surge")
IDENTITY_FIELDS = ("roundId", "generation", "sequence", "policyRevision")


class GroupOracleUnavailable(ValueError):
    pass


def _need(condition: bool, message: str) -> None:
    if not condition:
        raise GroupOracleUnavailable(message)


def _seconds(value: str) -> float:
    _need(isinstance(value, str), "Oracle timestamp is unavailable")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise GroupOracleUnavailable("Oracle timestamp is invalid") from None
    _need(parsed.tzinfo is not None, "Oracle timestamp must be timezone-aware")
    return parsed.timestamp()


def _finite(value: Any) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


@dataclass(frozen=True)
class FrozenGroupOracle:
    artifact: dict[str, Any]
    sha256: str

    @classmethod
    def from_file(cls, path: Path, expected_sha256: str) -> "FrozenGroupOracle":
        _need(path.is_absolute() and path.is_file() and not path.is_symlink(),
              "Frozen group-AI artifact must be an existing absolute regular file")
        _need(bool(re.fullmatch(r"[0-9a-f]{64}", expected_sha256)), "Frozen artifact SHA-256 is invalid")
        raw = path.read_bytes()
        _need(len(raw) <= 256 * 1024, "Frozen group-AI artifact is too large")
        _need(hashlib.sha256(raw).hexdigest() == expected_sha256, "Frozen artifact hash mismatch")
        try:
            artifact = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise GroupOracleUnavailable("Frozen group-AI artifact is invalid JSON") from None
        cls.validate_artifact(artifact)
        return cls(deepcopy(artifact), expected_sha256)

    @staticmethod
    def validate_artifact(value: Any) -> None:
        _need(isinstance(value, dict) and set(value) == {
            "schemaVersion", "artifactId", "createdAt", "maxEvidenceAgeSeconds", "rounds"
        }, "Frozen group-AI artifact schema is invalid")
        _need(value["schemaVersion"] == SCHEMA, "Frozen group-AI artifact version is unsupported")
        _need(isinstance(value["artifactId"], str) and 1 <= len(value["artifactId"]) <= 128,
              "Frozen artifact ID is invalid")
        _seconds(value["createdAt"])
        _need(type(value["maxEvidenceAgeSeconds"]) is int and 15 <= value["maxEvidenceAgeSeconds"] <= 120,
              "Frozen evidence age is outside commissioned bounds")
        rounds = value["rounds"]
        _need(isinstance(rounds, list) and len(rounds) == 2, "Exactly two commissioned event mixes are required")
        _need(len({row.get("mixId") for row in rounds if isinstance(row, dict)}) == 2,
              "Commissioned mix IDs must be unique")
        for row in rounds:
            FrozenGroupOracle._validate_mix(row)

    @staticmethod
    def _validate_mix(mix: Any) -> None:
        _need(isinstance(mix, dict) and set(mix) == {
            "mixId", "eventCounts", "partition", "objectives", "candidates", "effectThresholds"
        }, "Commissioned event mix schema is invalid")
        _need(isinstance(mix["mixId"], str) and mix["mixId"], "Commissioned mix ID is invalid")
        counts = mix["eventCounts"]
        _need(isinstance(counts, dict) and set(counts) == set(EVENT_TYPES)
              and all(type(n) is int and n > 1 for n in counts.values()) and sum(counts.values()) == 500,
              "Each commissioned mix must contain exactly 500 UEs across all five events")
        partition = mix["partition"]
        _need(isinstance(partition, dict) and set(partition) == {"algorithm", "salt", "treatmentNumerator", "denominator"}
              and partition["algorithm"] == "sha256-mod-v1" and isinstance(partition["salt"], str)
              and 1 <= len(partition["salt"]) <= 128 and type(partition["treatmentNumerator"]) is int
              and type(partition["denominator"]) is int
              and 0 < partition["treatmentNumerator"] < partition["denominator"] <= 1000,
              "Commissioned treatment partition is invalid")
        objectives = mix["objectives"]
        _need(isinstance(objectives, dict) and set(objectives) == set(EVENT_TYPES),
              "Every event requires one commissioned objective")
        for event, objective in objectives.items():
            _need(isinstance(objective, dict) and set(objective) == {
                "metric", "direction", "actionThreshold", "noOpThreshold"
            } and objective["metric"] in {"receivedUplinkMbps", "receivedDownlinkMbps", "rttMs", "lossPercent"}
              and objective["direction"] in {"increase", "decrease"}
              and _finite(objective["actionThreshold"]) and _finite(objective["noOpThreshold"])
              and objective["actionThreshold"] == objective["noOpThreshold"],
              f"Commissioned objective for {event} is invalid or ambiguous")
        candidates = mix["candidates"]
        _need(isinstance(candidates, list) and candidates, "Commissioned candidates are required")
        ids = set()
        for candidate in candidates:
            _need(isinstance(candidate, dict) and set(candidate) == {"id", "event", "profileId"}
                  and isinstance(candidate["id"], str) and candidate["id"]
                  and candidate["id"] not in ids and candidate["event"] in EVENT_TYPES
                  and isinstance(candidate["profileId"], str) and candidate["profileId"],
                  "Commissioned candidate is invalid")
            ids.add(candidate["id"])
        thresholds = mix["effectThresholds"]
        _need(isinstance(thresholds, dict) and set(thresholds) == {
            "minimumImprovementPercent", "holdoutTolerancePercent", "sameSliceTolerancePercent"
        } and all(_finite(n) and n >= 0 for n in thresholds.values()),
              "Commissioned effect thresholds are invalid")

    def mix(self, mix_id: str) -> dict[str, Any]:
        match = next((row for row in self.artifact["rounds"] if row["mixId"] == mix_id), None)
        _need(match is not None, "Round mix is not in the frozen artifact")
        return deepcopy(match)

    def partition(self, mix_id: str, event_id: str, supis: list[str]) -> dict[str, list[str]]:
        mix = self.mix(mix_id)
        _need(event_id in EVENT_TYPES and len(supis) == mix["eventCounts"][event_id]
              and supis == sorted(supis) and len(set(supis)) == len(supis)
              and all(re.fullmatch(r"imsi-[0-9]{15}", supi) for supi in supis),
              "Event membership differs from the frozen mix")
        rule = mix["partition"]
        treatment, holdout = [], []
        for supi in supis:
            digest = hashlib.sha256(
                f"{self.sha256}:{mix_id}:{event_id}:{rule['salt']}:{supi}".encode("utf-8")
            ).digest()
            target = treatment if int.from_bytes(digest[:8], "big") % rule["denominator"] < rule["treatmentNumerator"] else holdout
            target.append(supi)
        _need(treatment and holdout, "Frozen partition produced an empty treatment or holdout")
        return {"treatmentSupis": treatment, "holdoutSupis": holdout}

    def evaluate(self, snapshot: dict[str, Any], baseline: list[dict[str, Any]], *, now: float) -> dict[str, Any]:
        """Return the independently acceptable proposal set for one completed baseline."""
        _need(isinstance(snapshot, dict), "AI snapshot is unavailable")
        for field in IDENTITY_FIELDS:
            _need((isinstance(snapshot.get(field), str) and snapshot[field]) if field == "roundId"
                  else type(snapshot.get(field)) is int and snapshot[field] >= 0,
                  "AI snapshot identity is incomplete")
        frozen = snapshot.get("frozenOracle")
        _need(isinstance(frozen, dict) and frozen == {"sha256": self.sha256, "mixId": frozen.get("mixId")},
              "Round is not pinned to this frozen oracle")
        mix = self.mix(frozen["mixId"])
        groups = snapshot.get("eventGroups")
        _need(isinstance(groups, list) and len(groups) == len(EVENT_TYPES), "Exact event groups are unavailable")
        by_event = {}
        all_supis = []
        for group in groups:
            _need(isinstance(group, dict) and set(group) == {"eventId", "supis"}
                  and group["eventId"] in EVENT_TYPES and group["eventId"] not in by_event,
                  "Event group identity is invalid")
            self.partition(mix["mixId"], group["eventId"], group["supis"])
            by_event[group["eventId"]] = group["supis"]
            all_supis.extend(group["supis"])
        _need(len(all_supis) == 500 and len(set(all_supis)) == 500, "Event groups do not own exactly 500 UEs")
        _need(isinstance(baseline, list) and len(baseline) == 500, "Complete 500-UE baseline is required")
        rows = {}
        epochs = {}
        for row in baseline:
            _need(isinstance(row, dict) and row.get("supi") in all_supis and row["supi"] not in rows
                  and row.get("eventId") in EVENT_TYPES and row["supi"] in by_event[row["eventId"]]
                  and row.get("source") == "receiver"
                  and all(row.get(k) == snapshot[k] for k in IDENTITY_FIELDS)
                  and isinstance(row.get("upfEpoch"), str) and row["upfEpoch"],
                  "Baseline row is missing, duplicated or bound to another snapshot")
            age = now - _seconds(row.get("observedAt"))
            _need(-1 <= age <= self.artifact["maxEvidenceAgeSeconds"], "Baseline evidence is stale or future-dated")
            for metric in ("receivedUplinkMbps", "receivedDownlinkMbps", "rttMs", "lossPercent"):
                _need(_finite(row.get(metric)) and row[metric] >= 0, "Baseline metric is invalid")
            epoch_key = row.get("upf") or row.get("slice")
            _need(isinstance(epoch_key, str) and epoch_key, "Baseline UPF identity is unavailable")
            epochs.setdefault(epoch_key, set()).add(row["upfEpoch"])
            rows[row["supi"]] = row
        _need(len(rows) == 500 and all(len(values) == 1 for values in epochs.values()),
              "Baseline is incomplete or mixes UPF epochs")
        acceptable, deficient = [], []
        aggregates = {}
        for event in EVENT_TYPES:
            objective = mix["objectives"][event]
            metric = objective["metric"]
            values = [rows[supi][metric] for supi in by_event[event]]
            aggregate = sum(values) / len(values)
            aggregates[event] = {"metric": metric, "value": aggregate, "direction": objective["direction"]}
            needs_action = (aggregate < objective["actionThreshold"] if objective["direction"] == "increase"
                            else aggregate > objective["actionThreshold"])
            if needs_action:
                deficient.append(event)
                acceptable.extend(c["id"] for c in mix["candidates"] if c["event"] == event)
        return {"schemaVersion": "cityverse.group-ai-oracle-result/v1", "artifactSha256": self.sha256,
                "mixId": mix["mixId"], "snapshot": {k: snapshot[k] for k in IDENTITY_FIELDS},
                "acceptableCandidateIds": sorted(acceptable), "noOpAcceptable": not deficient,
                "deficientEvents": deficient, "aggregates": aggregates,
                "effectThresholds": deepcopy(mix["effectThresholds"])}


def validate_oracle_decision(decision: dict[str, Any], result: dict[str, Any]) -> None:
    """Fail closed unless the proposal belongs to the independently derived set."""
    _need(isinstance(decision, dict) and set(decision) == {"snapshot", "candidateId", "rationale"},
          "AI group decision schema is invalid")
    _need(isinstance(result, dict) and result.get("schemaVersion") == "cityverse.group-ai-oracle-result/v1",
          "Independent group oracle result is unavailable")
    chosen = decision["candidateId"]
    if chosen is None:
        _need(result.get("noOpAcceptable") is True, "AI no-op is not accepted by the frozen oracle")
    else:
        _need(isinstance(chosen, str) and chosen in result.get("acceptableCandidateIds", []),
              "AI candidate is not accepted by the frozen oracle")