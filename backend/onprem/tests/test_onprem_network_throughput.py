"""Offline synthetic fixtures for the isolated network-throughput comparator."""
from dataclasses import FrozenInstanceError, replace

import pytest

from backend.onprem.scenarios.network_throughput import (
    CLAIM_BENCHMARK_COMPLETE,
    CLAIM_CONFIGURED,
    CLAIM_IMPROVEMENT_PROVEN,
    CLAIM_READ_BACK,
    EvidenceIdentity,
    PROFILE_ID,
    RESULT_INVALID,
    RESULT_NO_IMPROVEMENT,
    RESULT_REGRESSION,
    ThroughputRun,
    build_manifest,
    compare_ab,
    validate_manifest,
    validate_run,
)


def manifest(queues=1, **changes):
    values = dict(
        image="free5gc-upf@sha256:" + "a" * 64,
        kernel="6.8.0-test", qemu="8.2.2", vcpus=2, memory_mib=2048,
        cni="flannel+multus:fixture", mtu=1500,
        offload={"gro": False, "gso": False, "tso": False},
        workload="fixture-workload-v1", flow_count=8, packet_bytes=1200,
        offered_rate_bps=2_000_000_000, duration_seconds=30,
        warmup_seconds=5, window_seconds=20, queue_count=queues)
    values.update(changes)
    return build_manifest(**values)


IDENTITY = EvidenceIdentity(
    workload_id="fixture-workload-v1", supi="imsi-208930000000001",
    pdu_session_id="pdu-01", ue_ip="10.101.0.2", tun="uesimtun0",
    receiver_id="n6-receiver-uid-01")


def run(case_manifest, index, *, goodput=1_000_000_000,
        cpu_per_packet=0.000001, loss=0.1, p99=2.0, drops=0, **changes):
    packets = 1_000_000
    values = dict(
        run_id=f"q{case_manifest.queue_count}-run-{index}", profile=PROFILE_ID,
        manifest_hash=case_manifest.manifest_hash,
        frozen_inputs_hash=case_manifest.frozen_inputs_hash,
        capability_state=CLAIM_READ_BACK,
        vm_epoch=f"vm-q{case_manifest.queue_count}",
        interface_epoch=f"if-q{case_manifest.queue_count}", identity=IDENTITY,
        sender_bps=max(goodput, 1_500_000_000),
        receiver_goodput_bps=goodput, delivered_packets=packets,
        cpu_seconds=cpu_per_packet * packets, loss_percent=loss,
        p99_latency_ms=p99, kernel_drops=drops, pdu_healthy=True,
        session_healthy=True, cleanup_verified=True, residual_resources=(),
        functional_acceptance_passed=True,
        raw_artifact_refs=(f"raw/q{case_manifest.queue_count}/{index}/receiver.json",))
    values.update(changes)
    return ThroughputRun(**values)


def cases(*, candidate_goodput=1_160_000_000, candidate_cpu=0.000001,
          candidate_loss=0.1, candidate_p99=2.0, candidate_drops=0):
    baseline, candidate = manifest(1), manifest(2)
    a = [run(baseline, i) for i in range(3)]
    b = [run(candidate, i, goodput=candidate_goodput,
             cpu_per_packet=candidate_cpu, loss=candidate_loss,
             p99=candidate_p99, drops=candidate_drops) for i in range(3)]
    return baseline, candidate, a, b


def test_manifest_freezes_every_nonqueue_input_and_hashes_queue_separately():
    baseline, candidate = manifest(1), manifest(2)
    assert baseline.profile == PROFILE_ID
    assert baseline.claim_level == CLAIM_CONFIGURED
    assert baseline.frozen_inputs_hash == candidate.frozen_inputs_hash
    assert baseline.manifest_hash != candidate.manifest_hash
    assert baseline.offload == (("gro", False), ("gso", False), ("tso", False))
    with pytest.raises(FrozenInstanceError):
        baseline.queue_count = 2


@pytest.mark.parametrize("field,value", [
    ("image", "tampered"), ("frozen_inputs_hash", "0" * 64),
    ("manifest_hash", "0" * 64), ("claim_level", CLAIM_READ_BACK),
])
def test_manifest_fields_and_hashes_are_recomputed(field, value):
    tampered = replace(manifest(), **{field: value})
    with pytest.raises(ValueError, match="inconsistent"):
        validate_manifest(tampered)


@pytest.mark.parametrize("field,value", [
    ("image", "other-image"), ("kernel", "other-kernel"),
    ("qemu", "other-qemu"), ("vcpus", 3), ("memory_mib", 4096),
    ("cni", "other-cni"), ("mtu", 1400),
    ("offload", {"gro": True, "gso": False, "tso": False}),
    ("workload", "other-workload"), ("flow_count", 9),
    ("packet_bytes", 512), ("offered_rate_bps", 1_000_000_000),
    ("duration_seconds", 31), ("warmup_seconds", 6),
    ("window_seconds", 19),
])
def test_any_nonqueue_input_change_invalidates_ab(field, value):
    baseline, candidate, a, _ = cases()
    candidate = manifest(2, **{field: value})
    b = [run(candidate, i, goodput=1_200_000_000) for i in range(3)]
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_INVALID
    assert "nonqueue_inputs_differ" in result.errors


def test_functional_profile_is_rejected_at_manifest_and_run_boundaries():
    with pytest.raises(ValueError, match="network-throughput"):
        manifest(profile="functional-traffic")
    baseline = manifest()
    functional = replace(run(baseline, 0), profile="functional-traffic")
    with pytest.raises(ValueError, match="profile"):
        validate_run(functional, baseline)


@pytest.mark.parametrize("which", ["baseline", "candidate"])
def test_fewer_than_three_complete_runs_is_invalid(which):
    baseline, candidate, a, b = cases()
    if which == "baseline":
        a.pop()
    else:
        b.pop()
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_INVALID
    assert "at_least_three_complete_runs_per_case_required" in result.errors


@pytest.mark.parametrize("duplicate", ["run_id", "artifact_ref"])
def test_run_and_raw_artifact_ownership_must_be_unique(duplicate):
    baseline, candidate, a, b = cases()
    if duplicate == "run_id":
        b[1] = replace(b[1], run_id=a[0].run_id)
        expected = "duplicate_run_id"
    else:
        b[1] = replace(b[1], raw_artifact_refs=a[0].raw_artifact_refs)
        expected = "duplicate_raw_artifact_reference"
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_INVALID
    assert expected in result.errors


@pytest.mark.parametrize("mutation", [
    "mixed_vm_epoch", "mixed_interface_epoch", "mixed_identity", "sender_only",
    "missing_cleanup", "missing_residual", "foreign_manifest", "not_read_back",
    "missing_raw_refs",
    "zero_cpu", "foreign_workload",
])
def test_incomplete_mixed_or_sender_only_evidence_is_invalid(mutation):
    baseline, candidate, a, b = cases()
    target = b[1]
    if mutation == "mixed_vm_epoch":
        b[1] = replace(target, vm_epoch="foreign-vm")
    elif mutation == "mixed_interface_epoch":
        b[1] = replace(target, interface_epoch="foreign-if")
    elif mutation == "mixed_identity":
        b[1] = replace(target, identity=replace(IDENTITY, pdu_session_id="foreign-pdu"))
    elif mutation == "sender_only":
        b[1] = replace(target, receiver_goodput_bps=0, delivered_packets=1)
    elif mutation == "missing_cleanup":
        b[1] = replace(target, cleanup_verified=None)
    elif mutation == "missing_residual":
        b[1] = replace(target, residual_resources=None)
    elif mutation == "foreign_manifest":
        b[1] = replace(target, manifest_hash="0" * 64)
    elif mutation == "not_read_back":
        b[1] = replace(target, capability_state=CLAIM_CONFIGURED)
    elif mutation == "missing_raw_refs":
        b[1] = replace(target, raw_artifact_refs=None)
    elif mutation == "zero_cpu":
        b[1] = replace(target, cpu_seconds=0)
    else:
        b[1] = replace(target, identity=replace(IDENTITY, workload_id="foreign-workload"))
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_INVALID
    assert not result.improvement_proven


def test_exact_fifteen_percent_goodput_is_improvement_with_full_evidence():
    baseline, candidate, a, b = cases(candidate_goodput=1_150_000_000)
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == CLAIM_IMPROVEMENT_PROVEN
    assert result.claim_level == CLAIM_IMPROVEMENT_PROVEN
    assert result.improvement_proven
    assert result.baseline_samples == result.candidate_samples == 3
    assert result.baseline_medians.receiver_goodput_bps == 1_000_000_000
    assert result.candidate_medians.receiver_goodput_bps == 1_150_000_000
    assert result.deltas.receiver_goodput_ratio == pytest.approx(0.15)
    assert len(result.raw_artifact_refs) == 6
    assert result.frozen_inputs_hash == baseline.frozen_inputs_hash
    assert result.baseline_manifest_hash == baseline.manifest_hash
    assert result.candidate_manifest_hash == candidate.manifest_hash


def test_goodput_gain_at_offered_rate_cap_is_not_proven():
    baseline = manifest(1, offered_rate_bps=1_150_000_000)
    candidate = manifest(2, offered_rate_bps=1_150_000_000)
    a = [run(baseline, i) for i in range(3)]
    b = [run(candidate, i, goodput=1_150_000_000) for i in range(3)]
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_NO_IMPROVEMENT


def test_cpu_gain_requires_equivalent_goodput():
    baseline, candidate, a, b = cases(
        candidate_goodput=1_100_000_000, candidate_cpu=0.00000080)
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_NO_IMPROVEMENT


def test_exact_fifteen_percent_cpu_reduction_is_improvement():
    baseline, candidate, a, b = cases(
        candidate_goodput=1_000_000_000, candidate_cpu=0.00000085)
    result = compare_ab(baseline, candidate, a, b)
    assert result.improvement_proven
    assert result.deltas.cpu_per_delivered_packet_reduction == pytest.approx(0.15)


def test_below_threshold_is_explicit_no_improvement():
    baseline, candidate, a, b = cases(candidate_goodput=1_149_000_000)
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_NO_IMPROVEMENT
    assert result.claim_level == CLAIM_BENCHMARK_COMPLETE
    assert not result.improvement_proven
    assert result.baseline_medians and result.candidate_medians and result.deltas
    assert len(result.raw_artifact_refs) == 6


@pytest.mark.parametrize("field,value", [
    ("loss", 0.2), ("p99", 2.1), ("drops", 1),
])
def test_loss_latency_or_kernel_drop_regression_blocks_improvement(field, value):
    changes = {"candidate_goodput": 1_300_000_000,
               "candidate_loss": 0.1, "candidate_p99": 2.0,
               "candidate_drops": 0}
    changes[{"loss": "candidate_loss", "p99": "candidate_p99", "drops": "candidate_drops"}[field]] = value
    result = compare_ab(*cases(**changes))
    assert result.status == RESULT_REGRESSION
    assert result.claim_level == CLAIM_BENCHMARK_COMPLETE
    assert not result.improvement_proven


@pytest.mark.parametrize("changes", [
    {"pdu_healthy": False}, {"session_healthy": False},
    {"cleanup_verified": False}, {"residual_resources": ("job/leftover",)},
    {"functional_acceptance_passed": False},
])
def test_health_cleanup_or_functional_regression_blocks_improvement(changes):
    baseline, candidate, a, b = cases(candidate_goodput=1_300_000_000)
    b[1] = replace(b[1], **changes)
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_REGRESSION
    assert not result.improvement_proven


@pytest.mark.parametrize("goodput,cpu", [
    (999_000_000, 0.000001), (1_000_000_000, 0.00000101),
])
def test_primary_metric_regression_is_explicit(goodput, cpu):
    baseline, candidate, a, b = cases(
        candidate_goodput=goodput, candidate_cpu=cpu)
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_REGRESSION
    assert not result.improvement_proven


def test_unhealthy_baseline_is_invalid_even_when_candidate_is_fast():
    baseline, candidate, a, b = cases(candidate_goodput=1_300_000_000)
    a[0] = replace(a[0], functional_acceptance_passed=False)
    result = compare_ab(baseline, candidate, a, b)
    assert result.status == RESULT_INVALID
    assert result.claim_level == CLAIM_BENCHMARK_COMPLETE
    assert result.errors == ("unhealthy_baseline_gate",)

