"""Synthetic pinned-iperf accounting fixtures, not live calibration evidence."""
from copy import deepcopy
from dataclasses import FrozenInstanceError

import pytest

from backend.onprem.policy.capacity_performance import audit_capacity, criteria_metadata
from backend.onprem.scenarios.round_workload import workload_metadata
from backend.onprem.tests.test_onprem_calibration_manifest import trial


def sides(report):
    return ((report["server"], report["client"]) if report["direction"] == "ul"
            else (report["client"], report["server"]))


def revise_receiver(report, *, packets=None, lost=0, out_of_order=0, datagrams=None, seconds=None):
    receiver, sender = sides(report)
    sent = sender["end"]["sum_sent"]
    packets = sent["packets"] if packets is None else packets
    datagrams = packets - lost if datagrams is None else datagrams
    seconds = sent["seconds"] if seconds is None else seconds
    denominator = receiver["end"]["sum_sent"]["packets"] or packets
    summary = dict(sender=False, seconds=seconds, bytes=datagrams * 1200,
        bits_per_second=datagrams * 1200 * 8 / seconds, packets=packets,
        lost_packets=lost, lost_percent=100 * lost / denominator)
    receiver["end"]["sum_received"] = summary
    receiver["end"]["streams"] = [{"udp": {"sender": False, "out_of_order": out_of_order}}]
    report.update(receivedBytes=summary["bytes"], packets=packets, lostPackets=lost,
                  receivedMbps=summary["bits_per_second"] / 1e6)


def snapshot(count=1):
    result, _, _, _ = trial(["baseline"] * count, "synthetic-capacity-round")
    return complete_capacity_fixture(result)


def complete_capacity_fixture(result):
    """Add synthetic pinned accounting to a native-contract fixture."""
    window = result["actions"][0]
    window["workload"] = workload_metadata(result["perUe"])
    for report in window["reports"]:
        bps = report["offeredTargetMbps"] * 1e6
        packets = int(bps * 5 / 9600)
        seconds = packets * 9600 / bps
        sent = dict(sender=True, seconds=seconds, bytes=packets * 1200, bits_per_second=bps,
                    packets=packets, lost_packets=0, lost_percent=0)
        for raw in (report["client"], report["server"]):
            raw["start"]["version"] = "iperf 3.21"
            raw["start"].setdefault("test_start", {}).update(protocol="UDP", num_streams=1, blksize=1200, omit=0,
                duration=5, reverse=int(report["direction"] == "dl"), bidir=0, gso=0, gro=0)
        receiver, sender = sides(report)
        sender["end"]["sum_sent"] = sent
        receiver["end"]["sum_sent"] = deepcopy(sent) if report["direction"] == "dl" else {
            "sender": True, "packets": 0, "seconds": seconds, "bytes": 0, "bits_per_second": 0}
        report["offeredObservedMbps"] = bps / 1e6
        revise_receiver(report)
        public = next(m for m in result["measurements"] if m["supi"] == report["binding"]["supi"])
        public["receivedUplinkMbps" if report["direction"] == "ul" else "receivedDownlinkMbps"] = report["receivedMbps"]
    baseline = deepcopy(window)
    baseline["stage"] = "measuring_baseline"
    result["actions"].insert(0, baseline)
    return result


def report(snapshot, direction="ul", stage=0):
    return next(r for r in snapshot["actions"][stage]["reports"] if r["direction"] == direction)


def individual_snapshot():
    """Represent the production one-UE traffic action without batch metadata."""
    value = snapshot()
    value["fleetLease"] = {"fleetDigest": "synthetic-lease"}
    identities = [{key: row.get(key) for key in ("supi", "slice", "podUid", "sessionId", "ueIp", "tun", "upf")}
                  for row in value["perUe"]]
    fence = {"roundId": value["roundId"], "generation": value["generation"],
             "fleetDigest": "synthetic-lease", "supis": sorted(row["supi"] for row in value["perUe"]),
             "identities": identities}
    for index, action in enumerate(value["actions"]):
        reports = action["reports"]
        jobs = []
        for old in action["jobs"]:
            owner = next(row for row in value["perUe"] if row["supi"] == old["supi"])
            jobs.append({"binding": {**owner, "ip": owner["ueIp"], "generation": value["generation"]},
                         "ue_pod": old["ue_pod"], "receiver_pod": old["receiver_pod"],
                         "receiver_uid": old["receiver_uid"], "endpoint": old["endpoint"],
                         "port": old["port"], "direction": old["direction"],
                         "offered_mbps": old["offered_kbps"] / 1000, "duration": 5,
                         "roundFence": deepcopy(fence)})
        action.clear()
        action.update(kind="traffic_window", stage="measuring_baseline" if index == 0 else "measuring_result",
                      accepted=True, installed=True, effectVerified=True, jobs=jobs, reports=reports)
    return value


def test_individual_native_windows_receive_historical_delivery_verdict():
    value = individual_snapshot()
    original = deepcopy(value)
    audit = audit_capacity(value)
    assert audit.passed and len(audit.flows) == 4 and value == original
    assert not audit.promotion_eligible and not audit.qos_effect_claimed


@pytest.mark.parametrize("fault", ["fence", "binding", "missing", "raw", "loss"])
def test_individual_receipt_fails_closed_on_incomplete_or_bad_delivery(fault):
    value = individual_snapshot()
    window = value["actions"][0]
    if fault == "fence":
        window["jobs"][0]["roundFence"]["generation"] += 1
    elif fault == "binding":
        window["reports"][0]["binding"]["podUid"] = "foreign"
    elif fault == "missing":
        window["reports"].pop()
    elif fault == "raw":
        window["reports"][0]["client"].pop("start")
    else:
        flow = window["reports"][0]
        _, sender = sides(flow)
        revise_receiver(flow, lost=int(sender["end"]["sum_sent"]["packets"] * .06))
    audit = audit_capacity(value)
    assert not audit.passed
    assert ("capacity_evidence_invalid_or_incomplete" in audit.errors) is (fault != "loss")


def test_all_flows_both_stages_and_immutable_nonpromoting_result():
    value = snapshot(5)
    original = deepcopy(value)
    audit = audit_capacity(value)
    assert audit.passed and len(audit.flows) == 20 and value == original
    assert not audit.qos_effect_claimed and not audit.promotion_eligible
    assert not audit.protocol_predeclaration_verified
    assert {f.stage for f in audit.flows} == {"measuring_baseline", "measuring_result"}
    with pytest.raises(FrozenInstanceError):
        audit.passed = False
    assert criteria_metadata()["deliveryBasis"] == "raw-and-conservative-unique-minus-all-out-of-order"


@pytest.mark.parametrize("direction", ["ul", "dl"])
@pytest.mark.parametrize("stage", [0, 1])
def test_one_bad_ue_or_direction_cannot_hide_in_average(direction, stage):
    value = snapshot(5)
    r = report(value, direction, stage)
    receiver, sender = sides(r)
    n = sender["end"]["sum_sent"]["packets"]
    revise_receiver(r, lost=int(n * .06))
    audit = audit_capacity(value)
    assert not audit.passed and any(not flow.passed for flow in audit.flows)


@pytest.mark.parametrize("direction", ["ul", "dl"])
def test_positive_loss_at_boundary_and_correct_denominator(direction):
    value = snapshot()
    r = report(value, direction)
    receiver, sender = sides(r)
    # Exact 500 packets makes 25 lost exactly five percent.
    sender["end"]["sum_sent"].update(packets=500, bytes=600000, seconds=4.8, bits_per_second=1000000)
    receiver["end"]["sum_sent"]["packets"] = 500 if direction == "dl" else 0
    revise_receiver(r, packets=500, lost=25, seconds=4.8)
    assert audit_capacity(value).passed
    receiver["end"]["sum_received"]["lost_percent"] = 4.99
    assert not audit_capacity(value).passed


def test_reverse_receiver_loss_uses_known_peer_sender_not_local_sequence():
    value = snapshot()
    r = report(value, "dl")
    receiver, sender = sides(r)
    sent = sender["end"]["sum_sent"]["packets"]
    revise_receiver(r, packets=sent-1, lost=10)
    assert receiver["end"]["sum_received"]["lost_percent"] == 1000 / sent
    assert audit_capacity(value).passed
    receiver["end"]["sum_received"]["lost_percent"] = 1000 / (sent-1)
    assert not audit_capacity(value).passed


@pytest.mark.parametrize("ooo,extra,passed", [(3, 0, True), (3, 3, True), (3, 4, False), (150, 0, False), (150, 150, True)])
def test_reorder_and_duplicate_bounds_and_conservative_credit(ooo, extra, passed):
    value = snapshot()
    r = report(value)
    _, sender = sides(r)
    n = sender["end"]["sum_sent"]["packets"]
    revise_receiver(r, out_of_order=ooo, datagrams=n+extra)
    audit = audit_capacity(value)
    assert audit.passed is passed
    if passed and extra:
        flow = audit.flows[0]
        assert flow.received_applied_ratio > flow.conservative_unique_applied_ratio


def test_duplicate_inflation_cannot_turn_bad_unique_delivery_into_capacity():
    value = snapshot()
    r = report(value)
    _, sender = sides(r)
    n = sender["end"]["sum_sent"]["packets"]
    # Missing tail is not a sequence gap; duplicates inflate bytes but not unique lower bound.
    revise_receiver(r, packets=350, out_of_order=200, datagrams=550)
    audit = audit_capacity(value)
    assert not audit.passed
    flow = audit.flows[0]
    assert flow.received_applied_ratio > 1 and flow.conservative_unique_applied_ratio < .8


def test_delivery_exact_eighty_percent_boundary_has_no_tolerance_relaxation():
    value = snapshot()
    r = report(value)
    receiver, sender = sides(r)
    sender["end"]["sum_sent"].update(packets=500, bytes=600000, seconds=4.8, bits_per_second=1000000)
    revise_receiver(r, packets=500, seconds=6)
    assert audit_capacity(value).passed
    revise_receiver(r, packets=500, seconds=6.0000001)
    assert not audit_capacity(value).passed


@pytest.mark.parametrize("field,bad", [("bytes", True), ("bytes", 1.5), ("packets", 10.0),
    ("lost_packets", -1), ("lost_percent", float("nan")), ("seconds", float("inf")),
    ("bits_per_second", 123), ("bytes", 12345)])
def test_invalid_receiver_arithmetic_fails_closed(field, bad):
    value = snapshot()
    receiver, _ = sides(report(value))
    receiver["end"]["sum_received"][field] = bad
    assert not audit_capacity(value).passed


@pytest.mark.parametrize("mutation", ["one_stage", "missing_dl", "duplicate_ul", "wrong_pdu", "wrong_cookie", "missing_ooo", "nonpinned", "wrong_payload", "wrong_source"])
def test_missing_or_foreign_evidence_fails_closed(mutation):
    value = snapshot()
    r = report(value)
    receiver, _ = sides(r)
    if mutation == "one_stage": value["actions"].pop()
    if mutation == "missing_dl": value["actions"][0]["reports"].pop()
    if mutation == "duplicate_ul": value["actions"][0]["reports"][1] = deepcopy(r)
    if mutation == "wrong_pdu": r["binding"]["pfcpSeid"] = "999"
    if mutation == "wrong_cookie": r["server"]["start"]["cookie"] = "z" * 36
    if mutation == "missing_ooo": receiver["end"]["streams"][0]["udp"].pop("out_of_order")
    if mutation == "nonpinned": r["client"]["start"]["version"] = "other"
    if mutation == "wrong_payload": r["client"]["start"]["test_start"]["blksize"] = 1400
    if mutation == "wrong_source": receiver["end"]["sum_received"]["sender"] = True
    assert not audit_capacity(value).passed


def test_wrong_summary_not_used_even_if_it_would_pass():
    value = snapshot()
    r = report(value, "dl")
    receiver, sender = sides(r)
    revise_receiver(r, lost=100)
    sender["end"]["sum_received"] = deepcopy(receiver["end"]["sum_received"])
    sender["end"]["sum_received"].update(lost_packets=0, lost_percent=0)
    assert not audit_capacity(value).passed


@pytest.mark.parametrize("field,bad", [("source", "simulated"), ("durationSeconds", True), ("durationSeconds", 5.0)])
def test_native_public_profile_is_exact(field, bad):
    value = snapshot()
    report(value)[field] = bad
    assert not audit_capacity(value).passed


def test_boolean_allocation_is_not_integer_population():
    value = snapshot()
    value["allocation"]["total"] = True
    assert not audit_capacity(value).passed


@pytest.mark.parametrize("scenario,packets,sent_bytes,sent_seconds,received_packets,received_seconds", [
    ("concert", 2093, 2510400, 5.027462, 2093, 5.00126),
    ("iot_surge", 522, 625200, 5.022, 521, 5.001291),
])
def test_captured_gen64_sender_accounting_discrepancy_is_explicit_and_conservative(
        scenario, packets, sent_bytes, sent_seconds, received_packets, received_seconds):
    # Numeric counters copied from gen64 observation-00792, baseline DL.
    # Remaining identity fixture is synthetic; this is not live provenance.
    value = complete_capacity_fixture(trial([scenario], "captured-counter-repro")[0])
    r = report(value, "dl")
    receiver, sender = sides(r)
    sender["end"]["sum_sent"].update(packets=packets, bytes=sent_bytes,
        seconds=sent_seconds, bits_per_second=sent_bytes * 8 / sent_seconds)
    receiver["end"]["sum_sent"]["packets"] = packets
    r["offeredObservedMbps"] = sent_bytes * 8 / sent_seconds / 1e6
    revise_receiver(r, packets=received_packets, seconds=received_seconds)
    original = deepcopy(value)
    result = audit_capacity(value)
    assert result.passed and value == original
    flow = next(f for f in result.flows if f.stage == "measuring_baseline" and f.direction == "dl")
    assert flow.sender_accounting_gap_packets == 1
    assert flow.conservative_unique_applied_ratio <= sent_bytes * 8 / received_seconds / (flow.applied_kbps * 1000)


@pytest.mark.parametrize("gap", [-1, 2])
def test_sender_gap_outside_zero_or_one_fails(gap):
    value = snapshot()
    r = report(value)
    _, sender = sides(r)
    sender["end"]["sum_sent"]["packets"] += gap
    assert not audit_capacity(value).passed


def test_fractional_payload_sender_bytes_fail_even_with_consistent_rate():
    value = snapshot()
    r = report(value)
    _, sender = sides(r)
    summary = sender["end"]["sum_sent"]
    summary["bytes"] -= 1
    summary["bits_per_second"] = summary["bytes"] * 8 / summary["seconds"]
    r["offeredObservedMbps"] = summary["bits_per_second"] / 1e6
    assert not audit_capacity(value).passed


@pytest.mark.parametrize("field,bad", [("num_streams", 2), ("omit", 1), ("gso", 1), ("gro", 1), ("blksize", 1400)])
def test_sender_gap_cannot_relax_fixed_profile(field, bad):
    value = snapshot()
    r = report(value)
    _, sender = sides(r)
    sender["end"]["sum_sent"]["packets"] += 1
    sender["start"]["test_start"][field] = bad
    assert not audit_capacity(value).passed
