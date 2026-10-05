"""Read-only Windows WSL stop/start evidence adapter (offline candidate).

No shutdown/start command is executed here. Event semantics must come from an
independently reviewed map of real Windows Event Log records. Without that map
or an event reader, collection fails closed; command exit 0 is never proof.
"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Protocol

from backend.onprem.runtime.ue import EvidenceUnavailable


HEX64 = re.compile(r"^[0-9a-f]{64}$")
SERVICE_NAMES = frozenset({"WslService", "LxssManager"})
# No verified provider/channel/EventID mapping has been pinned from this host.
# The pure assessor supports offline fixtures; live collection remains blocked.
REVIEWED_EVENT_MAP_SHA256: str | None = None
REVIEWED_DUAL_OBSERVER_SHA256: str | None = None


def _fail(reason: str):
    raise EvidenceUnavailable("Windows WSL epoch evidence: " + reason)


def _digest(data: object) -> str:
    raw = json.dumps(data, sort_keys=True, separators=(",", ":"),
                     allow_nan=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class WindowsReadOnlySource(Protocol):
    """Implemented by a reviewed Windows CIM/Event Log reader, never WSL."""

    def processes(self) -> list[dict]: ...
    def services(self) -> list[dict]: ...
    def events(self, *, channels: tuple[str, ...], after: float,
               before: float) -> list[dict]: ...


def capture_sample(source: WindowsReadOnlySource, *, wall_clock, monotonic_clock) -> dict:
    """Bracket process/service reads against independent host clocks."""
    wall_before, mono_before = wall_clock(), monotonic_clock()
    processes = source.processes()
    services = source.services()
    wall_after, mono_after = wall_clock(), monotonic_clock()
    return {"wallBefore": wall_before, "wallAfter": wall_after,
            "monoBefore": mono_before, "monoAfter": mono_after,
            "processes": processes, "services": services}


def _sample(sample: dict, *, phase: str) -> dict:
    try:
        wb, wa = sample["wallBefore"], sample["wallAfter"]
        mb, ma = sample["monoBefore"], sample["monoAfter"]
        processes, services = sample["processes"], sample["services"]
    except (KeyError, TypeError):
        _fail(phase + " host sample missing")
    if (any(type(x) not in (int, float) for x in (wb, wa, mb, ma))
            or not 0 <= wa - wb <= 10 or not 0 <= ma - mb <= 10
            or abs((wa - wb) - (ma - mb)) > 1):
        _fail(phase + " clock bracket invalid")
    if not isinstance(processes, list) or not isinstance(services, list):
        _fail(phase + " process or service inventory unavailable")
    vmmem = [p for p in processes if isinstance(p, dict)
             and p.get("name", "").lower() in ("vmmemwsl", "vmmemwsl.exe")]
    if len(vmmem) != 1:
        _fail(phase + " exact vmmemWSL instance unavailable")
    process = vmmem[0]
    if (type(process.get("pid")) is not int or process["pid"] <= 0
            or type(process.get("createdAt")) not in (int, float)
            or process["createdAt"] > wb):
        _fail(phase + " vmmemWSL identity incomplete")
    wsl_services = [s for s in services if isinstance(s, dict)
                    and s.get("name") in SERVICE_NAMES]
    if (len(wsl_services) != 1 or wsl_services[0].get("state") != "Running"
            or type(wsl_services[0].get("pid")) is not int
            or wsl_services[0]["pid"] <= 0):
        _fail(phase + " WSL service identity unavailable")
    return {"bracket": (wb, wa, mb, ma), "process": process,
            "service": wsl_services[0]}


def _command(command: dict, *, action: str) -> dict:
    if not isinstance(command, dict):
        _fail(action + " command receipt missing")
    argv = command.get("argv")
    if (command.get("exe", "").lower() not in ("wsl.exe", "wsl")
            or not isinstance(argv, list) or not all(isinstance(x, str) for x in argv)
            or type(command.get("pid")) is not int or command["pid"] <= 0
            or not isinstance(command.get("operator"), str) or not command["operator"]
            or not isinstance(command.get("nonce"), str) or not command["nonce"]):
        _fail(action + " command identity unavailable")
    if action == "shutdown":
        if argv != ["--shutdown"]:
            _fail("shutdown command differs from reviewed invocation")
    elif argv != ["-d", "Ubuntu", "--", "/bin/true"]:
        _fail("start command differs from reviewed invocation")
    start, end = command.get("startedAt"), command.get("completedAt")
    mono_start, mono_end = command.get("monoStarted"), command.get("monoCompleted")
    if (type(start) not in (int, float) or type(end) not in (int, float)
            or type(mono_start) not in (int, float)
            or type(mono_end) not in (int, float)
            or not 0 < start <= end or end - start > 120
            or not 0 < mono_start <= mono_end
            or abs((end - start) - (mono_end - mono_start)) > 1
            or command.get("exitCode") != 0):
        _fail(action + " command timing or exit unavailable")
    return command


def _reviewed_events(events: list[dict], event_map: dict, *,
                     shutdown: dict, start: dict, pre: dict, post: dict) -> tuple[dict, dict]:
    """Map exact provider/channel/ID pairs; caller cannot infer from text."""
    if (not isinstance(event_map, dict) or event_map.get("reviewed") is not True
            or not HEX64.fullmatch(str(event_map.get("reviewReceiptSha256", "")))
            or set(event_map.get("kinds", {})) != {"shutdownComplete", "startupComplete"}):
        _fail("reviewed WSL event semantics unavailable")
    rules = event_map["kinds"]
    if (any(not isinstance(rule, dict)
            or set(rule) != {"provider", "channel", "eventId"}
            or not all(rule.get(k) for k in ("provider", "channel"))
            or type(rule.get("eventId")) is not int
            for rule in rules.values())):
        _fail("reviewed WSL event map malformed")
    if not isinstance(events, list):
        _fail("Windows Event Log source unavailable")
    matched = {}
    for kind, rule in rules.items():
        rows = [e for e in events if isinstance(e, dict)
                and all(e.get(key) == rule[key] for key in ("provider", "channel", "eventId"))]
        if len(rows) != 1:
            _fail(kind + " Windows Event Log record unavailable or ambiguous")
        event = rows[0]
        if (type(event.get("recordId")) is not int or event["recordId"] <= 0
                or type(event.get("timeCreated")) not in (int, float)
                or not HEX64.fullmatch(str(event.get("rawXmlSha256", "")))):
            _fail(kind + " Windows Event Log provenance invalid")
        matched[kind] = event
    stop, boot = matched["shutdownComplete"], matched["startupComplete"]
    if (stop["channel"] == boot["channel"] and stop["recordId"] >= boot["recordId"]):
        _fail("WSL EventRecordID order replayed")
    if (not shutdown["startedAt"] <= stop["timeCreated"] <= start["startedAt"]
            or not start["startedAt"] <= boot["timeCreated"] <= post["bracket"][1]
            or stop["timeCreated"] >= boot["timeCreated"]):
        _fail("WSL stop/start event time outside command/process boundary")
    if stop["timeCreated"] <= pre["bracket"][0]:
        _fail("old WSL instance not observed before stop event")
    return stop, boot


def assess_windows_epoch(*, pre_sample: dict, post_sample: dict,
                         shutdown_command: dict, start_command: dict,
                         events: list[dict] | None, event_map: dict | None) -> dict:
    """Assess supplied read-only evidence; no command execution or API mutation."""
    pre = _sample(pre_sample, phase="pre")
    post = _sample(post_sample, phase="post")
    shutdown = _command(shutdown_command, action="shutdown")
    start = _command(start_command, action="start")
    if (pre["bracket"][1] >= shutdown["startedAt"]
            or shutdown["completedAt"] >= start["startedAt"]
            or pre["bracket"][3] >= shutdown["monoStarted"]
            or shutdown["monoCompleted"] >= start["monoStarted"]
            or start["completedAt"] >= post["bracket"][0]
            or start["monoCompleted"] >= post["bracket"][2]
            or shutdown["nonce"] == start["nonce"]
            or shutdown["operator"] != start["operator"]):
        _fail("operator command/sample order or nonce invalid")
    old, new = pre["process"], post["process"]
    if (old["pid"] == new["pid"]
            or old["createdAt"] >= shutdown["startedAt"]
            or not start["startedAt"] <= new["createdAt"] <= post["bracket"][0]):
        _fail("old/new vmmemWSL process instances indistinguishable")
    stop, boot = _reviewed_events(events, event_map, shutdown=shutdown,
                                  start=start, pre=pre, post=post)
    if new["createdAt"] > boot["timeCreated"]:
        _fail("new vmmemWSL instance began after startup-complete event")
    # A process change or a successful command alone is insufficient: both
    # reviewed Event Log transitions and the service identity are recorded.
    receipt = {"schemaVersion": "cityverse.windows-wsl-host-epoch/v1",
               "source": "independent-windows-wsl-events/v1", "reviewed": True,
               "stoppedAt": stop["timeCreated"], "startedAt": boot["timeCreated"],
               "oldVmmem": old, "newVmmem": new,
               "preService": pre["service"], "postService": post["service"],
               "preBracket": pre["bracket"], "postBracket": post["bracket"],
               "shutdownCommand": shutdown, "startCommand": start,
               "stopEvent": stop, "startEvent": boot,
               "eventMapReviewSha256": event_map["reviewReceiptSha256"]}
    receipt["receiptSha256"] = _digest(receipt)
    return receipt


def collect_windows_epoch(source: WindowsReadOnlySource, *, pre_sample: dict,
                          post_sample: dict, shutdown_command: dict,
                          start_command: dict, event_map: dict | None) -> dict:
    """Read bounded Windows events only; no default map means unavailable."""
    if (event_map is None or REVIEWED_EVENT_MAP_SHA256 is None
            or _digest(event_map) != REVIEWED_EVENT_MAP_SHA256):
        _fail("reviewed WSL event map not configured")
    channels = tuple(sorted({rule["channel"] for rule in event_map.get("kinds", {}).values()}))
    if not channels:
        _fail("reviewed WSL Event Log channels unavailable")
    try:
        events = source.events(channels=channels,
                               after=pre_sample["wallBefore"],
                               before=post_sample["wallAfter"])
    except (OSError, TimeoutError, ValueError, KeyError):
        _fail("Windows Event Log read unavailable")
    return assess_windows_epoch(pre_sample=pre_sample, post_sample=post_sample,
                                shutdown_command=shutdown_command,
                                start_command=start_command,
                                events=events, event_map=event_map)


def assess_dual_observer_epoch(*, observations: dict, shutdown_command: dict,
                               start_command: dict, guest_boots: dict,
                               operator_review: dict) -> dict:
    """Offline-only eventless alternative; result is never production authority.

    Two independently identified Windows readers must each see old vmmemWSL,
    its complete absence during a bounded shutdown window, and a new instance.
    Three direct guest boot IDs and a distinct operator review are also needed.
    No Event Log semantics or command exit code alone can satisfy this proof.
    """
    if not isinstance(observations, dict) or set(observations) != {"observerA", "observerB"}:
        _fail("two independent Windows observers unavailable")
    shutdown = _command(shutdown_command, action="shutdown")
    start = _command(start_command, action="start")
    if (shutdown["completedAt"] >= start["startedAt"]
            or shutdown["monoCompleted"] >= start["monoStarted"]):
        _fail("operator stop/start command order invalid")
    old_new = []
    observer_sources = set()
    for name in ("observerA", "observerB"):
        item = observations[name]
        if (not isinstance(item, dict) or set(item) != {"source", "binarySha256",
                                                       "pre", "outage", "post"}
                or not isinstance(item["source"], str) or not item["source"]
                or not HEX64.fullmatch(str(item["binarySha256"]))):
            _fail("independent observer lineage unavailable")
        observer_sources.add((item["source"], item["binarySha256"]))
        pre = _sample(item["pre"], phase=name + " pre")
        post = _sample(item["post"], phase=name + " post")
        outage = item["outage"]
        try:
            wb, wa = outage["wallBefore"], outage["wallAfter"]
            mb, ma = outage["monoBefore"], outage["monoAfter"]
            processes = outage["processes"]
        except (KeyError, TypeError):
            _fail("shutdown-window process sample missing")
        if (any(type(x) not in (int, float) for x in (wb, wa, mb, ma))
                or not 0 <= wa - wb <= 10 or not 0 <= ma - mb <= 10
                or abs((wa - wb) - (ma - mb)) > 1
                or not isinstance(processes, list)
                or any(isinstance(p, dict) and str(p.get("name", "")).lower()
                       in ("vmmemwsl", "vmmemwsl.exe") for p in processes)
                or item["outage"].get("inventoryComplete") is not True
                or item["pre"].get("inventoryComplete") is not True
                or item["post"].get("inventoryComplete") is not True):
            _fail("complete vmmemWSL absence not observed")
        if (not pre["bracket"][1] < shutdown["startedAt"]
                or not pre["bracket"][3] < shutdown["monoStarted"]
                or not shutdown["completedAt"] < wb <= wa < start["startedAt"]
                or not shutdown["monoCompleted"] < mb <= ma < start["monoStarted"]
                or not start["completedAt"] < post["bracket"][0]
                or not start["monoCompleted"] < post["bracket"][2]):
            _fail("three Windows samples do not bracket the actual outage")
        old, new = pre["process"], post["process"]
        if (old["pid"] == new["pid"] or old["createdAt"] >= shutdown["startedAt"]
                or not start["startedAt"] <= new["createdAt"] <= post["bracket"][0]):
            _fail("old/new vmmemWSL process epochs indistinguishable")
        old_new.append((old["pid"], old["createdAt"], new["pid"], new["createdAt"], wa))
    if len(observer_sources) != 2 or old_new[0][:4] != old_new[1][:4]:
        _fail("Windows observers are not independent or disagree on process epoch")
    if not isinstance(guest_boots, dict) or set(guest_boots) != {"cv5g-cp", "cv5g-upf", "cv5g-ran"}:
        _fail("three guest boot proofs unavailable")
    for name, guest in guest_boots.items():
        if (not isinstance(guest, dict) or not isinstance(guest.get("priorBootId"), str)
                or not guest["priorBootId"] or not isinstance(guest.get("bootId"), str)
                or not guest["bootId"] or guest["bootId"] == guest["priorBootId"]
                or type(guest.get("bootedAt")) not in (int, float)
                or guest["bootedAt"] <= max(x[4] for x in old_new)
                or guest["bootedAt"] > min(observations[n]["post"]["wallAfter"]
                                           for n in observations)
                or not HEX64.fullmatch(str(guest.get("sourceSha256", "")))):
            _fail(name + " new direct guest boot proof unavailable")
    evidence = {"observations": observations, "shutdownCommand": shutdown,
                "startCommand": start, "guestBoots": guest_boots}
    proof_sha = _digest(evidence)
    if (not isinstance(operator_review, dict)
            or operator_review.get("operator") in (None, "", shutdown["operator"])
            or operator_review.get("approved") is not True
            or operator_review.get("evidenceSha256") != proof_sha
            or not HEX64.fullmatch(str(operator_review.get("reviewReceiptSha256", "")))):
        _fail("independent operator review unavailable")
    return {"schemaVersion": "cityverse.windows-wsl-dual-observer-candidate/v1",
            "source": "offline-dual-observer-wsl-epoch/v1", "candidateOnly": True,
            "reviewed": False, "stoppedAt": max(x[4] for x in old_new),
            "startedAt": start["startedAt"],
            "proofSha256": proof_sha, "operatorReview": operator_review}


def collect_dual_observer_epoch(*_args, **_kwargs):
    """Live collection has no pinned independent readers; always fail closed."""
    _fail("reviewed dual-observer Windows provenance not configured")
