"""Synthetic Windows receipts only; no WSL, Event Log, or service invocation."""
import copy

import pytest

from backend.onprem.runtime.gen263_host_loss_windows import (
    _digest, assess_dual_observer_epoch, assess_windows_epoch,
    collect_dual_observer_epoch, collect_windows_epoch,
)
from backend.onprem.runtime.ue import EvidenceUnavailable


def _fixture():
    pre = {"wallBefore": 100, "wallAfter": 101,
           "monoBefore": 1000, "monoAfter": 1001,
           "processes": [{"name": "vmmemWSL", "pid": 201, "createdAt": 50}],
           "services": [{"name": "WslService", "state": "Running", "pid": 301}]}
    post = {"wallBefore": 140, "wallAfter": 141,
            "monoBefore": 1040, "monoAfter": 1041,
            "processes": [{"name": "vmmemWSL", "pid": 202, "createdAt": 122}],
            "services": [{"name": "WslService", "state": "Running", "pid": 301}]}
    shutdown = {"exe": "wsl.exe", "argv": ["--shutdown"], "pid": 501,
                "operator": "operator-1", "nonce": "shutdown-once",
                "startedAt": 110, "completedAt": 115,
                "monoStarted": 1010, "monoCompleted": 1015, "exitCode": 0}
    start = {"exe": "wsl.exe", "argv": ["-d", "Ubuntu", "--", "/bin/true"],
             "pid": 502, "operator": "operator-1", "nonce": "start-once",
             "startedAt": 120, "completedAt": 130,
             "monoStarted": 1020, "monoCompleted": 1030, "exitCode": 0}
    event_map = {"reviewed": True, "reviewReceiptSha256": "a" * 64,
                 "kinds": {
                     "shutdownComplete": {"provider": "reviewed-wsl-provider",
                                          "channel": "reviewed-wsl-channel", "eventId": 10},
                     "startupComplete": {"provider": "reviewed-wsl-provider",
                                         "channel": "reviewed-wsl-channel", "eventId": 11}}}
    events = [{"provider": "reviewed-wsl-provider", "channel": "reviewed-wsl-channel",
               "eventId": 10, "recordId": 700, "timeCreated": 114,
               "rawXmlSha256": "b" * 64},
              {"provider": "reviewed-wsl-provider", "channel": "reviewed-wsl-channel",
               "eventId": 11, "recordId": 701, "timeCreated": 128,
               "rawXmlSha256": "c" * 64}]
    return {"pre_sample": pre, "post_sample": post,
            "shutdown_command": shutdown, "start_command": start,
            "events": events, "event_map": event_map}


def test_exact_old_new_process_and_reviewed_event_receipt():
    receipt = assess_windows_epoch(**_fixture())
    assert receipt["stoppedAt"] == 114 and receipt["startedAt"] == 128
    assert receipt["oldVmmem"]["pid"] == 201 and receipt["newVmmem"]["pid"] == 202
    assert len(receipt["receiptSha256"]) == 64
    assert receipt["preService"]["pid"] == receipt["postService"]["pid"] == 301


@pytest.mark.parametrize("fault", [
    lambda r: r.update(events=[]),  # command exit 0 alone is insufficient
    lambda r: r.update(event_map=None),
    lambda r: r["post_sample"]["processes"][0].update(pid=201),
    lambda r: r["post_sample"]["processes"][0].update(createdAt=80),
    lambda r: r["post_sample"]["processes"][0].update(createdAt=135),
    lambda r: r["events"][1].update(recordId=700),
    lambda r: r["events"][0].update(timeCreated=90),
    lambda r: r["events"][1].update(timeCreated=145),
    lambda r: r["pre_sample"].update(monoAfter=1050),
    lambda r: r["shutdown_command"].update(monoCompleted=1030),
    lambda r: r["shutdown_command"].update(argv=["--terminate", "Ubuntu"]),
    lambda r: r["post_sample"]["services"][0].update(state="Stopped"),
    lambda r: r["event_map"].update(reviewed=False),
])
def test_missing_or_replayed_transition_fails_closed(fault):
    receipt = copy.deepcopy(_fixture())
    fault(receipt)
    with pytest.raises(EvidenceUnavailable):
        assess_windows_epoch(**receipt)


def test_collector_has_no_default_event_map():
    class FakeReadOnlySource:
        def events(self, *, channels, after, before):
            raise AssertionError("must not query an unreviewed Event Log mapping")

    receipt = _fixture()
    with pytest.raises(EvidenceUnavailable, match="not configured"):
        collect_windows_epoch(FakeReadOnlySource(),
                              pre_sample=receipt["pre_sample"],
                              post_sample=receipt["post_sample"],
                              shutdown_command=receipt["shutdown_command"],
                              start_command=receipt["start_command"],
                              event_map=None)
    with pytest.raises(EvidenceUnavailable, match="not configured"):
        collect_windows_epoch(FakeReadOnlySource(),
                              pre_sample=receipt["pre_sample"],
                              post_sample=receipt["post_sample"],
                              shutdown_command=receipt["shutdown_command"],
                              start_command=receipt["start_command"],
                              event_map=receipt["event_map"])


def _dual_fixture():
    base = _fixture()
    outage = {"wallBefore": 116, "wallAfter": 117,
              "monoBefore": 1016, "monoAfter": 1017,
              "processes": [], "services": [{"name": "WslService", "state": "Running", "pid": 301}],
              "inventoryComplete": True}
    observations = {}
    for index, name in enumerate(("observerA", "observerB")):
        pre = copy.deepcopy(base["pre_sample"])
        post = copy.deepcopy(base["post_sample"])
        pre["inventoryComplete"] = post["inventoryComplete"] = True
        observations[name] = {"source": name + "-windows-cim/v1",
                              "binarySha256": str(index + 1) * 64,
                              "pre": pre, "outage": copy.deepcopy(outage), "post": post}
    guests = {name: {"priorBootId": name + "-old", "bootId": name + "-new",
                     "bootedAt": 125, "sourceSha256": "e" * 64}
              for name in ("cv5g-cp", "cv5g-upf", "cv5g-ran")}
    evidence = {"observations": observations,
                "shutdownCommand": base["shutdown_command"],
                "startCommand": base["start_command"], "guestBoots": guests}
    return {"observations": observations,
            "shutdown_command": base["shutdown_command"],
            "start_command": base["start_command"], "guest_boots": guests,
            "operator_review": {"operator": "independent-reviewer-2", "approved": True,
                                "evidenceSha256": _digest(evidence),
                                "reviewReceiptSha256": "f" * 64}}


def test_dual_observer_outage_is_candidate_only():
    result = assess_dual_observer_epoch(**_dual_fixture())
    assert result["candidateOnly"] is True and result["reviewed"] is False
    assert result["stoppedAt"] == 117 and result["startedAt"] == 120


@pytest.mark.parametrize("fault", [
    lambda r: r["observations"]["observerB"]["outage"]["processes"].append(
        {"name": "vmmemWSL", "pid": 201, "createdAt": 50}),
    lambda r: r["observations"]["observerB"]["post"]["processes"][0].update(pid=201),
    lambda r: r["observations"]["observerB"].update(source="observerA-windows-cim/v1",
                                                     binarySha256="1" * 64),
    lambda r: r["observations"]["observerA"]["outage"].update(wallBefore=110),
    lambda r: r["observations"]["observerA"]["outage"].update(monoAfter=1028),
    lambda r: r["guest_boots"]["cv5g-cp"].update(bootId="cv5g-cp-old"),
    lambda r: r["guest_boots"]["cv5g-ran"].pop("priorBootId"),
    lambda r: r["operator_review"].update(operator="operator-1"),
])
def test_dual_observer_missing_proof_blocks(fault):
    receipt = copy.deepcopy(_dual_fixture())
    fault(receipt)
    with pytest.raises(EvidenceUnavailable):
        assess_dual_observer_epoch(**receipt)


def test_dual_observer_collection_is_not_production_configured():
    with pytest.raises(EvidenceUnavailable, match="not configured"):
        collect_dual_observer_epoch(**_dual_fixture())
