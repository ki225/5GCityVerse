"""Validate measurements and native QER readback for observed service quality."""
from __future__ import annotations
"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import seconds
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, EVIDENCE_WINDOW, EXTENDED_MAX_AGE_SECONDS, FUTURE_SKEW_SECONDS, FreshnessWindow, age_fresh
from bisect import bisect_left
from datetime import datetime
import math
import time


def fresh(value, now=None):
    try:
        return age_fresh((time.time() if now is None else now) - seconds(value, measurement=True), EVIDENCE_WINDOW)
    except (TypeError, ValueError):
        return False


def resident_stable_window(status, created):
    """Use observed network time, not the renewing outage-watchdog checkpoint."""
    try:
        observed = seconds(status.get("observedAt"), measurement=True)
        stable = seconds(status.get("stableSince"), measurement=True)
        return (type(created) in (int, float) and math.isfinite(created)
                and created <= stable <= observed and observed - stable >= 60)
    except (TypeError, ValueError, OverflowError):
        return False


def _validate_window_measurements(job, report, *, allow_zero=False):
    """Shared owner, request and measured-window invariants; no authority grant."""
    from backend.onprem.core.errors import RoundRuntimeBlocked
    if (not isinstance(report, dict) or report.get("source") != "native-iperf3-receiver"
            or report.get("binding") != job["binding"]
            or any(report.get(field) != job[key] for field, key in (
                ("direction", "direction"), ("receiverPodUid", "receiver_uid"),
                ("endpoint", "endpoint"), ("port", "port"),
                ("durationSeconds", "duration"), ("offeredTargetMbps", "offered_mbps")))):
        raise RoundRuntimeBlocked("Receiver window identity or request does not match")
    fields = ("startedAt", "finishedAt", "receivedMbps", "offeredObservedMbps",
              "receivedBytes", "packets", "lostPackets")
    if any(type(report.get(k)) not in (int, float) or not math.isfinite(report[k])
           or report[k] < 0 for k in fields):
        raise RoundRuntimeBlocked("Receiver window requires finite nonnegative measurements")
    elapsed = report["finishedAt"] - report["startedAt"]
    if (not job["duration"] - 2 <= elapsed <= job["duration"] + 30
            or report["lostPackets"] > report["packets"]
            or (not allow_zero and (report["packets"] <= report["lostPackets"]
                or report["receivedBytes"] <= 0 or report["receivedMbps"] <= 0
                or report["offeredObservedMbps"] <= 0))):
        raise RoundRuntimeBlocked("Receiver window is stale, future-dated or incomplete")


def validate_window(job, report, *, now=None, maximum_age=EVIDENCE_MAX_AGE_SECONDS, allow_zero=False):
    """Legacy time-window receipt: retain the existing 15/35-second age gate."""
    from backend.onprem.core.errors import RoundRuntimeBlocked
    now = time.time() if now is None else now
    _validate_window_measurements(job, report, allow_zero=allow_zero)
    if maximum_age not in (EVIDENCE_MAX_AGE_SECONDS, EXTENDED_MAX_AGE_SECONDS) or not age_fresh(now - report['finishedAt'], FreshnessWindow(maximum_age, FUTURE_SKEW_SECONDS)):
        raise RoundRuntimeBlocked("Receiver window is stale, future-dated or incomplete")


def validate_current_window(job, report, *, now):
    """Current-source consumer's window integrity, not a standalone run permit."""
    from backend.onprem.core.errors import RoundRuntimeBlocked
    _validate_window_measurements(job, report)
    if type(now) not in (int, float) or not math.isfinite(now) or report['finishedAt'] > now:
        raise RoundRuntimeBlocked("Receiver window is future-dated or incomplete")


def number(value):
    return float(value) if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None


class NativeSlaObservationAdapter:
    """Retain the frozen cohort even when reports/UEs disappear."""
    IDENTITY = ("supi", "scenario", "slice", "sessionId", "podUid", "upf", "upfEpoch")

    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.owners = {r.get("supi"): r for r in snapshot.get("perUe", []) if isinstance(r, dict)}
        self.flows = {}
        self.spans = []
        actions = snapshot.get("actions", [])
        index = {a.get("id"): a for a in actions if isinstance(a, dict)}
        seen = set()
        self.windows = []
        self.latest_window_unavailable = False
        for action in actions:
            if (not isinstance(action, dict) or action.get("accepted") is not True
                    or action.get("stage") not in {"measuring_baseline", "measuring_result"}
                    or action.get("roundId", snapshot.get("roundId")) != snapshot.get("roundId")
                    or action.get("generation", snapshot.get("generation")) != snapshot.get("generation")):
                continue
            if action.get("kind") == "traffic_aggregate":
                self.latest_window_unavailable = True
                ids = action.get("shardActionIds", [])
                windows = [index.get(i, {}) for i in ids]
                if (not ids or len(ids) != len(set(ids)) or any(w.get("accepted") is not True
                        or w.get("kind") != "traffic_window" or w.get("stage") != action.get("stage")
                        or w.get("roundId", snapshot.get("roundId")) != snapshot.get("roundId")
                        or w.get("generation", snapshot.get("generation")) != snapshot.get("generation") for w in windows)):
                    continue
            elif action.get("kind") == "traffic_window" and action.get("shardCount", 1) == 1:
                self.latest_window_unavailable = True
                windows = [action]
            else:
                continue
            reports = [r for w in windows for r in w.get("reports", []) if isinstance(r, dict)]
            starts = [seconds(r.get("effectiveStartedAt", r.get("startedAt")), measurement=True) for r in reports]
            ends = [seconds(r.get("effectiveFinishedAt", r.get("finishedAt")), measurement=True) for r in reports]
            start = seconds(action.get("effectiveStartedAt"), measurement=True)
            end = seconds(action.get("effectiveFinishedAt"), measurement=True)
            start = start if start is not None else min((v for v in starts if v is not None), default=None)
            end = end if end is not None else max((v for v in ends if v is not None), default=None)
            if start is None or end is None or end <= start:
                continue
            self.latest_window_unavailable = False
            self.windows.append({"id": action["id"], "stage": action["stage"], "startedAt": start, "finishedAt": end})
            self.spans.append((start, end))
            for window in windows:
                if window.get("id") in seen:
                    continue
                seen.add(window.get("id"))
                grouped = {}
                for report in window.get("reports", []):
                    if not isinstance(report, dict):
                        continue
                    binding = report.get("binding", {})
                    owner = self.owners.get(binding.get("supi")) if isinstance(binding, dict) else None
                    if (not owner or any(not owner.get(k) or binding.get(k) != owner.get(k) for k in self.IDENTITY)
                            or binding.get("roundId", snapshot.get("roundId")) != snapshot.get("roundId")
                            or binding.get("generation", snapshot.get("generation")) != snapshot.get("generation")
                            or report.get("source") not in {"receiver", "native-iperf3-receiver"} or report.get("direction") not in {"ul", "dl"}):
                        continue
                    grouped.setdefault((binding["supi"], report["direction"]), []).append(report)
                for key, flow_reports in grouped.items():
                    if len(flow_reports) != 1:
                        continue  # Duplicate evidence cannot increase coverage.
                    report = flow_reports[0]
                    for interval in report.get("slaIntervals", []):
                        if not isinstance(interval, dict) or interval.get("source") != "native-iperf3-receiver-interval":
                            continue
                        a, b = seconds(interval.get("startedAt"), measurement=True), seconds(interval.get("finishedAt"), measurement=True)
                        if a is None or b is None or not start - .002 <= a < b <= end + .002:
                            continue
                        self.flows.setdefault(key, []).append(dict(interval))
        for key, rows in self.flows.items():
            rows.sort(key=lambda r: seconds(r["startedAt"], measurement=True))
        self._starts = {key: [seconds(r["startedAt"], measurement=True) for r in rows] for key, rows in self.flows.items()}

    def cohort(self, scenario=None, slice_name=None):
        return sorted(s for s, r in self.owners.items()
                      if (scenario is None or r.get("scenario") == scenario)
                      and (slice_name is None or r.get("slice") == slice_name))

    def flow(self, supi, direction, start, end, maximum_interval):
        rows = []
        key = (supi, direction)
        source = self.flows.get(key, [])
        offset = max(0, bisect_left(self._starts.get(key, []), start) - 1)
        for i in range(offset, len(source)):
            row = source[i]
            a, b = seconds(row["startedAt"], measurement=True), seconds(row["finishedAt"], measurement=True)
            if a >= end:
                break
            if b > start and a < end:
                if b - a > maximum_interval + .002:
                    return None  # Never subdivide a coarse aggregate into finer samples.
                rows.append((max(a, start), min(b, end), row))
        rows.sort(key=lambda r: r[0])
        cursor = start
        if not rows:
            return None
        received = offered = packets = lost = 0.
        packet_valid = offered_valid = True
        for a, b, row in rows:
            if abs(a - cursor) > .002 or b <= a:
                return None  # Gap or overlapping/replayed evidence.
            rate = number(row.get("receivedMbps"))
            if rate is None:
                return None
            duration = b - a
            received += rate * duration
            source_offered = number(row.get("offeredObservedMbps"))
            offered_valid &= source_offered is not None
            offered += (source_offered or 0) * duration
            p, l = row.get("packets"), row.get("lostPackets")
            if type(p) is not int or type(l) is not int or not 0 <= l <= p:
                packet_valid = False
            else:
                # Packet-ratio evidence is exact only for complete source intervals.
                packet_valid &= abs(a - seconds(row["startedAt"], measurement=True)) <= .002 and abs(b - seconds(row["finishedAt"], measurement=True)) <= .002
                packets += p; lost += l
            cursor = b
        if abs(cursor - end) > .002:
            return None
        duration = end - start
        return {"receivedMbps": received / duration,
                "offeredObservedMbps": offered / duration if offered_valid else None,
                "packets": packets if packet_valid else None, "lostPackets": lost if packet_valid else None}

    def indices(self, supis, start, end, step):
        """Visit observed bins only; missing hours remain unknown without fake samples."""
        result = set()
        for supi in supis:
            for direction in ("ul", "dl"):
                for row in self.flows.get((supi, direction), []):
                    a, b = seconds(row["startedAt"], measurement=True), seconds(row["finishedAt"], measurement=True)
                    if b <= start or a >= end or b - a > step + .002:
                        continue
                    first = max(0, math.floor((max(a, start) - start) / step))
                    last = max(first, math.ceil((min(b, end) - start) / step) - 1)
                    result.update(range(first, last + 1))
        return sorted(result)


def parse_rtt(output, bindings):
    from backend.onprem.core.errors import EvidenceUnavailable
    if not isinstance(output, str) or len(output.encode()) > 65536:
        raise EvidenceIntegrityFault("rtt.invalid_output")
    rows = {}
    for line in output.splitlines():
        parts = line.split("\t")
        if len(parts) != 5 or parts[0] not in bindings or parts[0] in rows or parts[1] != bindings[parts[0]][0]:
            raise EvidenceConflict("rtt.foreign_reply")
        try:
            tx, rx = int(parts[2]), int(parts[3])
            mean = float(parts[4]) if parts[4] != "-" else None
        except ValueError:
            raise EvidenceIntegrityFault("rtt.invalid_statistics") from None
        if not 0 <= rx <= tx <= 3 or (rx > 0 and (mean is None or not math.isfinite(mean) or not 0 <= mean <= 60000)):
            raise EvidenceIntegrityFault("rtt.invalid_statistics")
        rows[parts[0]] = {"transmitted": tx, "received": rx, "sampleCount": rx, "meanMs": mean if rx else None}
    if set(rows) != set(bindings):
        raise EvidenceUnavailable("rtt.incomplete_reply")
    return rows

from collections import defaultdict
from datetime import timezone
import hashlib
import json
from backend.onprem.domain.scenarios.demand import SCENARIO_SLICES
from backend.onprem.domain.evidence.sessions import V2, IDENTITY_FIELDS, session_rows

def _number(value):
    return value if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None

def _time(value):
    if isinstance(value, str):
        return value
    value = _number(value)
    if value is None:
        return None
    try:
        return datetime.fromtimestamp(value, timezone.utc).isoformat()
    except (ValueError, OSError, OverflowError):
        return None

def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

def _measurement_interval(report):
    """Explicit partial/invalid effective clocks cannot fall back to wrapper clocks."""
    effective = "effectiveStartedAt" in report or "effectiveFinishedAt" in report
    prefix = "effective" if effective else ""
    started = _number(report.get(prefix + "StartedAt" if effective else "startedAt"))
    finished = _number(report.get(prefix + "FinishedAt" if effective else "finishedAt"))
    return (started, finished) if started is not None and finished is not None and started < finished else (None, None)

def _loss_counts(reports):
    """Use the pinned receiver's sender denominator when raw iperf provides it."""
    denominators, losses = [], []
    for report in reports:
        packets, lost = report.get("packets"), report.get("lostPackets")
        if type(packets) is not int or packets <= 0 or type(lost) is not int or not 0 <= lost <= packets:
            return None, None
        denominator = packets
        if "client" in report or "server" in report:
            try:
                receiver = report["server"] if report["direction"] == "ul" else report["client"]
                sender = report["client"] if report["direction"] == "ul" else report["server"]
                received, sent = receiver_summary(receiver), sender_summary(sender)
                if received["packets"] != packets or received["lost_packets"] != lost:
                    return None, None
                local = receiver.get("end", {}).get("sum_sent", {}).get("packets", 0)
                if type(local) is not int or local < 0 or (local and local != sent["packets"]):
                    return None, None
                denominator = local or packets
                reported = received.get("lost_percent")
                if type(reported) not in (int, float) or not math.isfinite(reported) or not math.isclose(reported, 100 * lost / denominator, rel_tol=1e-6, abs_tol=1e-6):
                    return None, None
            except Exception:
                return None, None
        denominators.append(denominator)
        losses.append(lost)
    return sum(denominators), sum(losses)

def _same_scope(row, snapshot):
    return (isinstance(row, dict) and row.get("roundId") == snapshot.get("roundId")
            and row.get("generation") == snapshot.get("generation"))

def _iso_seconds(value):
    try:
        parsed = iso_datetime(value)
        return parsed.timestamp() if parsed.tzinfo is not None else None
    except (AttributeError, ValueError, TypeError, OverflowError):
        return None

def _sample_rtt(snapshot, action, scenario, owners):
    observation = snapshot.get("rttObservations", {}).get(action.get("id"))
    if (not isinstance(observation, dict) or not _same_scope(observation, snapshot)
            or observation.get("source") != "native-ue-tun-icmp" or observation.get("statistic") != "mean"
            or observation.get("relation") != "adjacent-probe-window" or observation.get("sameTrafficWindow") is not False):
        return None, None
    expected = {s: r for s, r in owners.items() if r.get("scenario") == scenario}
    rows = [r for r in observation.get("rows", []) if isinstance(r, dict) and r.get("scenario") == scenario]
    usable = []
    for row in rows:
        owner = expected.get(_owner_identity(row, snapshot))
        if (not owner or any(row.get(k) != owner.get(k) for k in ("sessionId", "podUid", "ueIp", "tun", "upf", "upfEpoch"))
                or type(row.get("transmitted")) is not int or type(row.get("received")) is not int
                or not 0 <= row["received"] <= row["transmitted"] <= 3
                or _iso_seconds(row.get("startedAt")) is None or _iso_seconds(row.get("finishedAt")) is None
                or _iso_seconds(row["startedAt"]) >= _iso_seconds(row["finishedAt"])
                or (row["received"] > 0 and _number(row.get("meanMs")) is None)):
            continue
        usable.append(row)
    unique = {_owner_identity(r, snapshot) for r in usable}
    complete = len(usable) == len(unique) == len(expected) and unique == set(expected)
    valid = sum(r["received"] > 0 for r in usable)
    tx, rx = sum(r["transmitted"] for r in usable), sum(r["received"] for r in usable)
    observed = observation.get("status") == "observed" and complete and valid == len(expected) and bool(expected)
    metadata = {"status": "observed" if observed else observation.get("status") if observation.get("status") in {"missing", "timeout", "unsupported"} else "missing",
        "source": "native-ue-tun-icmp", "statistic": "mean", "sampleCount": rx, "transmitted": tx, "received": rx,
        "validUeCount": valid, "expectedUeCount": len(expected),
        "startedAt": _time(min(_iso_seconds(r["startedAt"]) for r in usable)) if usable else _time(_iso_seconds(observation.get("startedAt"))),
        "finishedAt": _time(max(_iso_seconds(r["finishedAt"]) for r in usable)) if usable else _time(_iso_seconds(observation.get("finishedAt"))),
        "reason": observation.get("reason") if observation.get("reason") else None if observed else "rtt.incomplete_cohort",
        "relation": "adjacent-probe-window", "sameTrafficWindow": False}
    mean = sum(r["meanMs"] * r["received"] for r in usable) / rx if observed and rx else None
    return mean, metadata

def _qer_change_summaries(installed, receipt, snapshot):
    """Project historical settings without treating a planned profile as readback.

    qer_before is the Validator's saved native session inventory. The historical
    installation receipt proves the installed profile and affected
    cohort but deliberately contains no rates; after rates remain unknown.
    """
    selected = installed.get("selected", {})
    if not isinstance(selected, dict):
        return None, None
    supis = selected.get("treatmentSupis")
    if (not isinstance(supis, list) or not 1 <= len(supis) <= 100 or
            any(not isinstance(s, str) for s in supis) or len(set(supis)) != len(supis)):
        return None, None
    native = installed.get("qer_before")
    before = None
    if isinstance(native, dict) and set(supis) <= native.keys():
        try:
            rows = [_ambr_qer(native[s]["qers"])["mbrKbps"] for s in supis]
        except (GroupQerBlocked, KeyError, TypeError, ValueError):
            rows = []
        if rows:
            before = {"profileId": None, "ueCount": len(supis), "source": "native-qer-before", "state": "observed",
                "uplinkKbps": {"min": min(r["ul"] for r in rows), "max": max(r["ul"] for r in rows)},
                "downlinkKbps": {"min": min(r["dl"] for r in rows), "max": max(r["dl"] for r in rows)}}
    after = None
    if (receipt.get("state") == "installed" and receipt.get("installed") is True
            and receipt.get("roundId") == snapshot.get("roundId")
            and isinstance(receipt.get("profileId"), str) and 1 <= len(receipt["profileId"]) <= 64
            and receipt["profileId"] == selected.get("profileId")
            and receipt.get("eventId") in SCENARIO_SLICES and receipt.get("eventId") == selected.get("eventId")
            and isinstance(receipt.get("treatmentSupis"), list) and receipt["treatmentSupis"] == sorted(supis)):
        after = {"profileId": receipt["profileId"], "ueCount": len(supis), "source": "installed-policy-receipt",
                 "state": "installed", "uplinkKbps": None, "downlinkKbps": None}
    return before, after

def _owner_identity(row, snapshot):
    # SUPI identifies a device, never a unique PDU or its current incarnation.
    if snapshot.get('schemaVersion') == V2:
        key=row.get('sessionKey')
        return key if isinstance(key,str) and key else None
    return tuple(row.get(key) for key in ('supi','sessionId','podUid','upf'))

def measurement_samples(snapshot):
    """One sample per accepted action/window and scenario; old windows survive polling.

    Shards appear only through their accepted aggregate. The cursor uses durable
    action order, so a later result cannot replace an earlier sample. Packet
    counts come from receiver reports in this same window, never percentages
    averaged across directions/UEs. Missing RTT remains missing.
    """
    actions = snapshot.get("actions", [])
    index = {a.get("id"): a for a in actions if isinstance(a, dict)}
    try:
        owner_rows=session_rows(snapshot)
    except (ValueError,TypeError):
        # Malformed V2 must never fall back to a per-device legacy summary.
        return []
    owners = {_owner_identity(r,snapshot): r for r in owner_rows if isinstance(r,dict)}
    if len(owners)!=len(owner_rows) or None in owners:
        return []
    identity_fields=(IDENTITY_FIELDS+('pfcpSeid','sst','sd') if snapshot.get('schemaVersion')==V2 else
        ('supi','sessionId','podUid','upf','containerId','processEpoch','upfEpoch','ueIp','tun'))
    samples = []
    for ordinal, action in enumerate(actions, 1):
        if not isinstance(action, dict) or action.get("accepted") is not True:
            continue
        if action.get("roundId", snapshot.get("roundId")) != snapshot.get("roundId") or action.get("generation", snapshot.get("generation")) != snapshot.get("generation"):
            continue
        kind = action.get("kind")
        if kind == "traffic_aggregate":
            ids = action.get("shardActionIds", [])
            windows = [index.get(i, {}) for i in ids]
            if not ids or any(w.get("accepted") is not True for w in windows):
                continue
        elif kind == "traffic_window" and action.get("shardCount", 1) == 1:
            windows = [action]
        else:
            continue
        grouped = defaultdict(list)
        for window in windows:
            for report in window.get("reports", []):
                if not isinstance(report, dict):
                    continue
                binding = report.get("binding", {})
                if not isinstance(binding, dict):
                    continue
                owner = owners.get(_owner_identity(binding,snapshot), {})
                # Explicit foreign bindings are never merged into this round.
                if (binding.get("roundId", snapshot.get("roundId")) != snapshot.get("roundId")
                        or binding.get("generation", snapshot.get("generation")) != snapshot.get("generation")
                        or not owner or any(binding.get(k) != owner.get(k) for k in identity_fields if k in owner)):
                    continue
                scenario = binding.get("scenario", owner.get("scenario"))
                if scenario == owner.get("scenario") and scenario in SCENARIO_SLICES and report.get("direction") in ("ul", "dl"):
                    grouped[scenario].append(report)
        for scenario_index, scenario in enumerate(SCENARIO_SLICES, 1):
            reports = grouped.get(scenario)
            if not reports:
                continue
            identities = sorted({_owner_identity(r['binding'],snapshot) for r in reports})
            paired = {(_owner_identity(r['binding'],snapshot), r["direction"]) for r in reports}
            expected = {s for s, row in owners.items() if row.get("scenario") == scenario}
            complete = (len(reports) == len(paired) == len(identities) * 2
                        and paired == {(s, d) for s in expected for d in ("ul", "dl")})
            values = {}
            for direction, key in (("ul", "receivedUplinkMbps"), ("dl", "receivedDownlinkMbps")):
                rows = [r for r in reports if r["direction"] == direction]
                values[key] = (sum(r["receivedMbps"] for r in rows) if complete and rows
                               and all(_number(r.get("receivedMbps")) is not None for r in rows) else None)
            packets, lost = _loss_counts(reports) if complete else (None, None)
            intervals = [_measurement_interval(r) for r in reports]
            starts, ends = [r[0] for r in intervals], [r[1] for r in intervals]
            # A sharded aggregate owns the common receiver interval. Wrapper
            # clocks include setup/cleanup and are only a legacy fallback.
            has_aggregate_interval = kind == "traffic_aggregate" and any(k in action for k in ("effectiveStartedAt", "effectiveFinishedAt"))
            if has_aggregate_interval:
                started, finished = _measurement_interval(action)
                observed = finished
            else:
                started = min(starts) if all(v is not None for v in starts) else None
                finished = max(ends) if all(v is not None for v in ends) else None
                observed = min(ends) if all(v is not None for v in ends) else None
            temporal_valid = started is not None and finished is not None and all(a is not None and b is not None for a, b in intervals)
            if not temporal_valid:
                values = {key: None for key in values}
                packets = lost = None
            fingerprint = None
            if complete and temporal_valid and all(_number(r.get("offeredTargetMbps")) is not None for r in reports):
                offered = sorted((_owner_identity(r['binding'],snapshot), r["direction"], r["offeredTargetMbps"]) for r in reports)
                fingerprint = _digest([snapshot.get("roundId"), snapshot.get("generation"), scenario, identities, offered])
            policy_revisions = {r["binding"].get("policyRevision") for r in reports}
            mean_rtt, rtt = _sample_rtt(snapshot, action, scenario, owners)
            sample = {"id": f"{action.get('id', ordinal)}:{scenario}", "sequence": ordinal * 16 + scenario_index,
                "roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"),
                "scenario": scenario, "slice": SCENARIO_SLICES[scenario], "stage": action.get("stage"),
                "startedAt": _time(started), "finishedAt": _time(finished), "observedAt": _time(observed),
                **values, "rttMs": mean_rtt, "rttP95Ms": None, "rtt": rtt,
                "packets": packets, "lostPackets": lost, "lossPercent": 100 * lost / packets if packets else None,
                "sampleCount": len({r['binding'].get('deviceId',r['binding'].get('supi')) for r in reports}), "source": "native-iperf3-receiver",
                "quality": "observed" if complete and temporal_valid and all(v is not None for v in values.values()) else "missing",
                "comparisonFingerprint": fingerprint,
                "policyRevision": next(iter(policy_revisions)) if len(policy_revisions) == 1 else None}
            from backend.onprem.domain.scenarios.objectives import sample_objectives
            sample["targets"], sample["assessment"] = sample_objectives(snapshot, sample)
            samples.append(sample)
    return samples

from typing import Any
from backend.onprem.core.errors import LocalKubernetesError

def daily_observation_summary(observation: dict[str, Any], *, now: float, require_fresh: bool = True) -> dict[str, Any]:
    """Bounded aggregate view; AI callers additionally require point-fresh evidence."""
    if observation.get("available") is not True:
        raise LocalKubernetesError("Daily native observation is unavailable")
    try:
        observed_at = str(observation["observedAt"])
        age = now - iso_datetime(observed_at).timestamp()
    except (KeyError, TypeError, ValueError):
        raise LocalKubernetesError("Daily native observation timestamp is unavailable") from None
    if require_fresh and not age_fresh(age, EVIDENCE_WINDOW):
        raise LocalKubernetesError("Daily native observation is stale or future-dated")
    slices = observation.get("slices")
    if not isinstance(slices, dict):
        raise LocalKubernetesError("Daily native slice summary is unavailable")
    generation = observation.get("generation")
    if type(generation) is not int or generation < 0:
        raise LocalKubernetesError("Daily native generation is unavailable")
    bounded_slices = {}
    for name in ("embb", "urllc", "mmtc", "v2x"):
        value = slices.get(name)
        if not isinstance(value, dict):
            raise LocalKubernetesError("Daily native slice summary is incomplete")
        bounded_slices[name] = {
            "ueCount": value.get("ueCount", value.get("registered", 0)),
            "upfSessionCount": (value.get("upf") or {}).get("sessionCount", value.get("pduEstablished", 0)),
            "gnbSctpReciprocal": (value.get("gnb") or {}).get("sctpReciprocal"),
            "n6Observed": bool(value.get("n6")) if "n6" in value else value.get("n6Verified"),
            "available": value.get("available", True),
            "reason": value.get("reason"),
        }
    return {
        "snapshotId": observation["snapshotId"], "observedAt": observed_at,
        "generation": generation,
        "source": observation.get("source"), "availability": "available",
        "evidenceTrust": observation.get("evidenceTrust"),
        "criticalOperationEligible": False, "strongBinding": False,
        "ueCount": len(observation.get("ues", [])), "slices": bounded_slices,
    }

class GroupQerBlocked(RuntimeError):
    pass

def _rate(value):
    return type(value) is int and 1 <= value <= 500_000

def _ambr_qer(qers):
    """Pin the sole rate-bearing QER in the deployed AMBR/default-QER topology.

    The commissioned SMF writes AMBRQerMap only. Its separate non-GBR
    default-flow QER has zero MBR and must remain unchanged. Ambiguous
    positive-rate QoS topologies require a different actuator capability.
    """
    bounded = [q for q in qers if q["mbrKbps"] != {"ul": 0, "dl": 0}]
    if (len(bounded) != 1 or set(bounded[0]["mbrKbps"]) != {"ul", "dl"}
            or not all(_rate(bounded[0]["mbrKbps"].get(d)) for d in ("ul", "dl"))):
        raise GroupQerBlocked("Native session has no unambiguous rate-bearing AMBR QER")
    return bounded[0]

from backend.onprem.domain.intents.policy_errors import PolicyBlocked


class ReceiverWindowBlocked(PolicyBlocked):
    """Fixed failure with bounded numeric readout; never retain raw iperf JSON."""
    def __init__(self, diagnostic):
        super().__init__("Empty or inconsistent receiver window")
        self.diagnostic = diagnostic

def receiver_window_diagnostic(result):
    def bounded(value, maximum):
        return value if type(value) in (int, float) and math.isfinite(value) and 0 <= value <= maximum else None
    return {
        "secondsNonpositive": result["seconds"] <= 0,
        "packetsNonpositive": result["packets"] <= 0,
        "lossExceedsPackets": result["lost_packets"] > result["packets"],
        "noDeliveredPackets": result["lost_packets"] >= result["packets"],
        "bytesNonpositive": result["bytes"] <= 0,
        "rateNonpositive": result["bits_per_second"] <= 0,
        "seconds": bounded(result["seconds"], 120),
        "packets": bounded(result["packets"], 10_000_000),
        "lostPackets": bounded(result["lost_packets"], 10_000_000),
        "receivedBytes": bounded(result["bytes"], 1_000_000_000),
        "bitsPerSecond": bounded(result["bits_per_second"], 1_000_000_000),
    }

def sender_window_diagnostic(result):
    """Only bounded numeric iperf server sender counters; no peer or raw output."""
    def bounded(value, maximum):
        return value if type(value) in (int, float) and math.isfinite(value) and 0 <= value <= maximum else None
    return {"seconds": bounded(result["seconds"], 120),
            "packets": bounded(result["packets"], 10_000_000),
            "sentBytes": bounded(result["bytes"], 1_000_000_000),
            "bitsPerSecond": bounded(result["bits_per_second"], 1_000_000_000)}

def receiver_summary(report, *, allow_zero=False):
    if report.get("error"):
        raise PolicyBlocked("iperf receiver reported an error")
    end = report.get("end", {})
    result = end.get("sum_received") or end.get("sum")
    if not isinstance(result, dict) or result.get("sender") is not False:
        raise PolicyBlocked("Missing actual receiver summary")
    for key in ("bits_per_second", "seconds", "bytes", "packets", "lost_packets"):
        value = result.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise PolicyBlocked("Invalid receiver measurements")
    if (result["seconds"] <= 0 or result['lost_packets'] > result['packets']
            or (not allow_zero and (result["packets"] <= 0 or result["lost_packets"] >= result["packets"]
            or result["bytes"] <= 0 or result["bits_per_second"] <= 0))):
        raise ReceiverWindowBlocked(receiver_window_diagnostic(result))
    return result

def sender_summary(report, *, allow_zero=False):
    result = report.get("end", {}).get("sum_sent")
    if report.get("error") or not isinstance(result, dict) or result.get("sender") is not True:
        raise PolicyBlocked("Missing actual sender summary")
    for key in ("bits_per_second", "seconds", "bytes", "packets"):
        value = result.get(key)
        if (type(value) not in (int, float) or not math.isfinite(value) or value < 0
                or (value == 0 and (not allow_zero or key == 'seconds'))):
            raise PolicyBlocked("Invalid actual offered-load measurements")
    return result

from backend.onprem.core.errors import AgentLoopBlocked
from backend.onprem.domain.intents.action_contracts import QER_IDENTITY_FIELDS


def qer_inventory(snapshot, proof, *, captured_at, maximum_age_seconds=EVIDENCE_MAX_AGE_SECONDS):
    try:
        age = seconds(captured_at) - seconds(proof['observedAt'])
        sessions = proof['sessions']
        expected = {row['supi']: row for row in snapshot['perUe']}
    except (KeyError, TypeError, ValueError):
        raise AgentLoopBlocked('Native QER evidence is incomplete') from None
    if (proof.get('source') != 'native-upf-qer' or not age_fresh(age, FreshnessWindow(maximum_age_seconds, FUTURE_SKEW_SECONDS))
            or not isinstance(sessions, list) or len(expected) != len(snapshot['perUe'])):
        raise AgentLoopBlocked('Native QER evidence is unavailable or stale')
    actual = {}
    for session in sessions:
        if not isinstance(session, dict):
            raise AgentLoopBlocked('Native QER session is invalid')
        supi, qers = session.get('supi'), session.get('qers')
        if (supi not in expected or supi in actual or session.get('slice') != expected[supi]['slice']
                or any(not isinstance(session.get(key), str) or not session[key]
                       for key in ('sessionId', 'pfcpSeid', 'upf'))
                or not isinstance(qers, list) or not qers
                or len({q.get('id') for q in qers if isinstance(q, dict)}) != len(qers)
                or any(not isinstance(q, dict) or type(q.get('id')) is not int
                       or not isinstance(q.get('pdrIds'), list) or not q['pdrIds']
                       or any(type(pdr) is not int for pdr in q['pdrIds'])
                       or not isinstance(q.get('mbrKbps'), dict)
                       or set(q['mbrKbps']) != {'ul', 'dl'}
                       or any(type(rate) is not int or not 0 <= rate <= 500_000
                              for rate in q['mbrKbps'].values()) for q in qers)):
            raise AgentLoopBlocked('Native QER identity or fields are invalid')
        bounded = [q for q in qers if any(q['mbrKbps'].values())]
        if len(bounded) != 1 or any(rate <= 0 for rate in bounded[0]['mbrKbps'].values()):
            raise AgentLoopBlocked('Native AMBR QER target is ambiguous')
        actual[supi] = session
    if set(actual) != set(expected):
        raise AgentLoopBlocked('Native QER cohort differs from the round')
    return actual


def validate_installation(receipt, selected, before, after, requested):
    if (not isinstance(receipt, dict) or receipt.get('state') != 'installed'
            or receipt.get('installed') is not True
            or receipt.get('eventId') != selected['eventId']
            or receipt.get('profileId') != selected['profileId']
            or receipt.get('treatmentSupis') != sorted(selected['treatmentSupis'])
            or receipt.get('holdoutSupis') != sorted(selected['holdoutSupis'])):
        raise AgentLoopBlocked('Independent QER installation is unverified')
    if set(before) != set(after):
        raise AgentLoopBlocked('Native QER cohort changed during installation')
    treatment = set(selected['treatmentSupis'])
    for supi, old in before.items():
        new = after[supi]
        if ({key: old.get(key) for key in ('supi', 'slice', 'sessionId', 'pfcpSeid', 'upf')}
                != {key: new.get(key) for key in ('supi', 'slice', 'sessionId', 'pfcpSeid', 'upf')}):
            raise AgentLoopBlocked('Native QER session identity changed')
        original = sorted(old['qers'], key=lambda q: q['id'])
        installed = sorted(new['qers'], key=lambda q: q['id'])
        targets = [q['id'] for q in original if any(q['mbrKbps'].values())]
        if len(targets) != 1:
            raise AgentLoopBlocked('Native AMBR QER target is ambiguous')
        if ([(q['id'], q['pdrIds']) for q in original] != [(q['id'], q['pdrIds']) for q in installed]
                or any(q['mbrKbps'] != (requested if supi in treatment and q['id'] == targets[0]
                                         else prior['mbrKbps'])
                       for prior, q in zip(original, installed))):
            raise AgentLoopBlocked('Independent native QER readback differs from the action')


def session_qer_identity_preserved(before, after, *, identity_fields=QER_IDENTITY_FIELDS):
    for key, old in before["sessions"].items():
        new = after["sessions"].get(key, {})
        if any(new.get(f) != old.get(f) for f in identity_fields):
            return False
        old_qers = sorted(old["qers"], key=lambda q: q["id"])
        new_qers = sorted(new.get("qers", []), key=lambda q: q["id"])
        if [(q["id"], q["pdrIds"]) for q in old_qers] != [(q["id"], q["pdrIds"]) for q in new_qers]:
            return False
        target = _ambr_qer(old_qers)["id"]
        if any(q != old_qers[i] for i, q in enumerate(new_qers) if q["id"] != target):
            return False
    return True
