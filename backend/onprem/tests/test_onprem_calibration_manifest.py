"""Synthetic contract tests only: no fixture authenticates a live calibration."""
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json

import pytest

from backend.onprem.scenarios.batch_traffic import build_jobs
from backend.onprem.scenarios.calibration_manifest import inspect_manifest
from backend.onprem.scenarios.workload_plan import PROFILE_ID, plan_workload
from backend.onprem.tests.test_onprem_batch_traffic import binding, evidence


PROFILES = {"baseline": ("embb", 1, "000001", 101), "concert": ("embb", 1, "000001", 101),
            "typhoon": ("urllc", 2, "000002", 102), "medical": ("urllc", 2, "000002", 102),
            "accident": ("v2x", 4, "000005", 104), "iot_surge": ("mmtc", 3, "000004", 103)}
RELEASE = ("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent")


def stamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def encode(value):
    return json.dumps(value, sort_keys=True, allow_nan=False).encode()


def trial(groups, round_id):
    bindings, owners = [], []
    for index, scenario in enumerate(groups):
        slice_name, sst, sd, pool = PROFILES[scenario]
        b = binding(index)
        b.update(slice=slice_name, ip=f"10.{pool}.0.{index+1}", sst=sst, sd=sd, upf="upf-"+slice_name,
                 receiverPod=f"n6-{slice_name}-abcde-abcde",
                 receiverUid=f"00000000-0000-0000-0000-{pool:012d}")
        bindings.append(b)
        owners.append({"supi": b["supi"], "scenario": scenario, "slice": slice_name,
                       "ueIp": b["ip"], "tun": b["tun"], **{k: b[k] for k in
                       ("sessionId", "podUid", "upf", "pfcpSeid", "smContextRef", "dnn", "sst", "sd", "upfEpoch")}})
    plan = plan_workload(owners)
    rates = {r.supi: r.applied_kbps for r in plan.per_ue}
    jobs = build_jobs(bindings, aggregate_kbps=plan.applied_ul_kbps, offered_by_supi=rates)
    reports, measurements = [], []
    for job in jobs:
        raw = evidence(job)
        owner = next(row for row in owners if row["supi"] == job.supi)
        reports.append({**{k: raw[k] for k in ("startedAt", "finishedAt", "receiverStartedAt", "receiverFinishedAt", "client", "server")},
            "binding": {**owner, "ip": job.ue_ip, "generation": 18}, "direction": job.direction,
            "receiverPodUid": job.receiver_uid, "endpoint": job.endpoint, "port": job.port,
            "durationSeconds": 5, "offeredTargetMbps": job.offered_kbps / 1000,
            "source": "native-iperf3-receiver", "receivedMbps": job.offered_kbps / 1000,
            "offeredObservedMbps": job.offered_kbps / 1000, "receivedBytes": 125000,
            "packets": 100, "lostPackets": 0})
    for owner in owners:
        measurements.append({**owner, "roundId": round_id, "generation": 18, "policyRevision": 0,
            "source": "receiver", "observedAt": stamp(105),
            "receivedUplinkMbps": rates[owner["supi"]] / 1000, "receivedDownlinkMbps": rates[owner["supi"]] / 1000})
    result = {"roundId": round_id, "generation": 18, "policyRevision": 0, "sequence": 10,
        "stage": "results_ready", "executionOutcome": "passed", "strategy": "none", "errors": [],
        "observedAt": stamp(105), "perUe": owners, "measurements": measurements,
        "allocation": {"baselineUes": groups.count("baseline"), "events": {k: groups.count(k) for k in PROFILES if k != "baseline"}, "total": len(groups)},
        "counts": dict.fromkeys(("allocated", "registered", "pduEstablished", "trafficVerified"), len(groups)),
        "connectivityEvidence": {"source": "native-ue-controller", "roundId": round_id, "generation": 18,
            "stableSince": stamp(39), "observedAt": stamp(99), "verifiedAt": stamp(99), "identities": deepcopy(owners)},
        "actions": [{"kind": "traffic_window", "stage": "measuring_result", "mode": "batch",
            **dict.fromkeys(("accepted", "installed", "effectVerified", "cleanupVerified"), True),
            "offeredBySupi": rates, "aggregateKbps": plan.applied_ul_kbps, "bindings": bindings,
            "jobs": [asdict(j) for j in jobs], "reports": reports}]}
    ui = {"alerts": [], "evidence": [{**{k: str(result[k]) for k in ("roundId", "generation", "policyRevision", "sequence")},
          "observedAt": stamp(105), "stage": "results_ready", "fresh": "true"}]}
    cleanup = {"roundId": round_id, "generation": 18, "sequence": 11, "executionOutcome": "passed",
        "stage": "completed", "cleanupStatus": "verified", "releaseProof": {**dict.fromkeys(RELEASE, True),
        "observedAt": stamp(108), "scope": "known-round-and-managed-runtime", "globalSmfInventoryComplete": False}}
    return result, ui, cleanup, plan.comparison_fingerprint


def bundle(candidate=5, complete=True):
    groups = [[scenario] * candidate for scenario in ("baseline", "typhoon", "accident", "iot_surge")]
    if candidate > 1:
        mixed = ["baseline", "typhoon", "accident", "iot_surge", "concert", "medical"]
        groups.append([mixed[i % 6] for i in range(candidate)])
    if not complete:
        groups = groups[:1]
    manifest = {"version": 1, "profileId": PROFILE_ID, "candidateCeiling": candidate,
        "priorCeiling": {1: 0, 5: 1, 10: 5, 25: 10, 50: 25}[candidate],
        "runtime": {"mode": "kubeadm", "context": "test-context", "namespace": "test-namespace",
                    "images": {k: k+"@sha256:"+"a"*64 for k in ("ue", "init", "traffic", "upf")}}, "receipts": []}
    artifacts = {}
    for index, selected in enumerate(groups):
        result, ui, cleanup, fingerprint = trial(selected, f"test-round-{index}")
        entry = {"resultCapturedAt": stamp(106), "uiCapturedAt": stamp(106), "cleanupCapturedAt": stamp(109),
                 "workloadFingerprint": fingerprint}
        for name, value in (("result", result), ("rendered", ui), ("cleanup", cleanup)):
            ref = f"trial-{index}/{name}.json"
            artifacts[ref] = encode(value)
            entry[name] = {"ref": ref, "sha256": hashlib.sha256(artifacts[ref]).hexdigest()}
        manifest["receipts"].append(entry)
    return manifest, artifacts


def rewrite(manifest, artifacts, name, mutate):
    descriptor = manifest["receipts"][0][name]
    value = json.loads(artifacts[descriptor["ref"]])
    mutate(value)
    artifacts[descriptor["ref"]] = encode(value)
    descriptor["sha256"] = hashlib.sha256(artifacts[descriptor["ref"]]).hexdigest()


@pytest.mark.parametrize("candidate", [1, 5, 10, 25, 50])
def test_complete_synthetic_coverage_never_authenticates_or_promotes(candidate):
    manifest, artifacts = bundle(candidate)
    inspected = inspect_manifest(encode(manifest), artifacts.__getitem__)
    assert inspected.integrity_verified and inspected.coverage_complete, inspected.errors
    assert not inspected.promotion_eligible and inspected.authenticity == "not-established-by-file-inspection"
    assert inspected.declared_prior_ceiling == manifest["priorCeiling"]


def test_missing_coverage_stays_incomplete_without_changing_integrity():
    manifest, artifacts = bundle(complete=False)
    inspected = inspect_manifest(encode(manifest), artifacts.__getitem__)
    assert inspected.integrity_verified and not inspected.coverage_complete


def capacity_bundle():
    from backend.onprem.policy.capacity_performance import criteria_metadata
    from backend.onprem.tests.test_onprem_capacity_performance import complete_capacity_fixture
    manifest, artifacts = bundle()
    manifest.update(version=2, capacityCriteria=criteria_metadata())
    for entry in manifest["receipts"]:
        descriptor = entry["result"]
        result = complete_capacity_fixture(json.loads(artifacts[descriptor["ref"]]))
        artifacts[descriptor["ref"]] = encode(result)
        descriptor["sha256"] = hashlib.sha256(artifacts[descriptor["ref"]]).hexdigest()
    return manifest, artifacts


def test_version_two_capacity_never_authenticates_predeclaration_or_promotes():
    manifest, artifacts = capacity_bundle()
    value = inspect_manifest(encode(manifest), artifacts.__getitem__)
    assert value.coverage_complete and value.capacity_criteria_checked, value.errors
    assert not value.protocol_predeclaration_verified and not value.promotion_eligible
    legacy, old = bundle()
    assert not inspect_manifest(encode(legacy), old.__getitem__).capacity_criteria_checked


@pytest.mark.parametrize("stage", [0, 1])
def test_version_two_rehashed_bad_capacity_cannot_establish_coverage(stage):
    from backend.onprem.tests.test_onprem_capacity_performance import revise_receiver
    manifest, artifacts = capacity_bundle()
    rewrite(manifest, artifacts, "result", lambda result: revise_receiver(result["actions"][stage]["reports"][0], lost=100))
    value = inspect_manifest(encode(manifest), artifacts.__getitem__)
    assert value.integrity_verified and not value.coverage_complete and value.errors


@pytest.mark.parametrize("criteria", [None, {}, {"criteriaId": "capacity-delivery-v1"}])
def test_version_two_requires_exact_criteria(criteria):
    manifest, artifacts = capacity_bundle()
    manifest["capacityCriteria"] = criteria
    with pytest.raises(ValueError, match="criteria"):
        inspect_manifest(encode(manifest), artifacts.__getitem__)


def test_self_declared_approval_boolean_never_promotes():
    manifest, artifacts = bundle()
    manifest.update(approved=True, verifiedMaxUes=50, promotionEligible=True)
    inspected = inspect_manifest(encode(manifest), artifacts.__getitem__)
    assert inspected.coverage_complete and not inspected.promotion_eligible
    assert inspected.authenticity == "not-established-by-file-inspection"


@pytest.mark.parametrize("name,mutate", [
    ("result", lambda r: r["connectivityEvidence"].update(stableSince=stamp(40))),
    ("result", lambda r: r["connectivityEvidence"].update(generation=19)),
    ("result", lambda r: r["connectivityEvidence"]["identities"][0].update(pfcpSeid="999")),
    ("result", lambda r: r["perUe"][0].update(pfcpSeid="999")),
    ("result", lambda r: r["actions"][0]["reports"].pop()),
    ("result", lambda r: r["actions"][0]["reports"][0].update(finishedAt=107)),
    ("result", lambda r: r["actions"][0]["reports"][0]["server"]["start"].update(cookie="a"*36)),
    ("result", lambda r: r["measurements"][0].update(receivedUplinkMbps=999)),
    ("result", lambda r: r["measurements"][0].update(observedAt=stamp(106))),
    ("rendered", lambda r: r["evidence"][0].update(sequence="9")),
    ("rendered", lambda r: r["evidence"][0].update(roundId="foreign")),
    ("rendered", lambda r: r.update(alerts=["arbitrary-secret-text"])),
    ("cleanup", lambda r: r["releaseProof"].update(trafficStopped=False)),
    ("cleanup", lambda r: r["releaseProof"].update(observedAt=stamp(80))),
    ("cleanup", lambda r: r.update(roundId="foreign")),
])
def test_rehashed_malformed_evidence_does_not_establish_coverage(name, mutate):
    manifest, artifacts = bundle()
    rewrite(manifest, artifacts, name, mutate)
    inspected = inspect_manifest(encode(manifest), artifacts.__getitem__)
    assert inspected.integrity_verified and not inspected.coverage_complete and inspected.errors
    assert "arbitrary-secret" not in str(inspected)


def test_digest_tampering_rejected_before_evidence_validation():
    manifest, artifacts = bundle()
    artifacts[next(iter(artifacts))] += b" "
    with pytest.raises(ValueError, match="integrity"):
        inspect_manifest(encode(manifest), artifacts.__getitem__)


@pytest.mark.parametrize("check", RELEASE)
def test_every_release_check_mandatory(check):
    manifest, artifacts = bundle()
    rewrite(manifest, artifacts, "cleanup", lambda r: r["releaseProof"].pop(check))
    inspected = inspect_manifest(encode(manifest), artifacts.__getitem__)
    assert not inspected.coverage_complete and inspected.errors


@pytest.mark.parametrize("change", [lambda m: m.update(version=True), lambda m: m.update(candidateCeiling=50),
    lambda m: m.update(priorCeiling=5), lambda m: m.update(profileId="invented"),
    lambda m: m["runtime"]["images"].update(traffic="floating:latest"),
    lambda m: m["receipts"][0]["result"].update(ref="../escape"),
    lambda m: m["receipts"][0]["result"].update(ref="https://remote/receipt"),
    lambda m: m.update(receipts=[None])])
def test_bad_manifest_cannot_establish_authority(change):
    manifest, artifacts = bundle()
    change(manifest)
    with pytest.raises(ValueError):
        inspect_manifest(encode(manifest), artifacts.__getitem__)


@pytest.mark.parametrize("raw", [b'{"version":1,"version":1}', b'{"x":NaN}', b'{"x":Infinity}', b'{"x":1e999}'])
def test_ambiguous_json_rejected(raw):
    with pytest.raises(ValueError):
        inspect_manifest(raw, lambda _: b"{}")
