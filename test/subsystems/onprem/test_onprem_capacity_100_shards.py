"""Synthetic 100-UE shard contracts; these fixtures are not live capacity evidence."""
from copy import deepcopy
from dataclasses import asdict
import hashlib
import json
from uuid import NAMESPACE_DNS, uuid5

import pytest

from backend.onprem.capacity.performance import audit_capacity, sharded_capacity_windows
from backend.onprem.capacity.performance import criteria_metadata
from backend.onprem.traffic.protocol import build_shards
from backend.onprem.traffic.workload import workload_metadata
from backend.onprem.traffic.planning import plan_workload
from backend.onprem.traffic.planning import PROFILE_ID
from backend.onprem.capacity.receipts import inspect_manifest
from test.subsystems.onprem.test_onprem_batch_traffic import binding, evidence
from test.subsystems.onprem.test_onprem_calibration_manifest import PROFILES, stamp


ROUND = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"


def shard_snapshot(scenarios=None, round_id=ROUND, *, plan_builder=plan_workload, metadata_builder=workload_metadata,
                   scenario_pods=False):
    scenarios = ["baseline"] * 100 if scenarios is None else scenarios
    assert 1 <= len(scenarios) <= 100
    count = len(scenarios)
    bindings = []
    for index in range(count):
        row = binding(index)
        slice_name, sst, sd, pool = PROFILES[scenarios[index]]
        row.update(slice=slice_name, sst=sst, sd=sd, ip=f"10.{pool}.0.{index + 1}",
                   upf="upf-" + slice_name,
                   receiverPod=f"n6-{slice_name}-abcde-abcde",
                   receiverUid=f"00000000-0000-0000-0000-{pool:012d}")
        if index >= 50:
            row.update(pod="cv-ue-g18-1", podUid="00000000-0000-0000-0000-000000000003")
        if scenario_pods:
            local_index = scenarios[:index].count(scenarios[index])
            slot = sorted(set(scenarios)).index(scenarios[index]) * 2 + local_index // 50
            row.update(pod=f"cv-ue-g18-{slot}",
                       podUid=str(uuid5(NAMESPACE_DNS, f"{scenarios[index]}-{local_index // 50}")))
        bindings.append(row)
    owners = [{"supi": row["supi"], "scenario": scenarios[index], "slice": row["slice"],
               "ueIp": row["ip"], "tun": row["tun"], **{key: row[key] for key in
               ("sessionId", "podUid", "upf", "pfcpSeid", "smContextRef", "dnn", "sst", "sd", "upfEpoch")}}
              for index, row in enumerate(bindings)]
    plan = plan_builder(owners)
    rates = {row.supi: row.applied_kbps for row in plan.per_ue}
    shards = build_shards(bindings, round_id=round_id, generation=18,
                          aggregate_kbps=plan.applied_ul_kbps, offered_by_supi=rates)
    from backend.onprem.traffic.planning import shard_supis
    assert len(shards) == len(shard_supis(owners))
    assert sum(len(shard) for shard in shards) == 2 * count
    snapshot = {"roundId": round_id, "generation": 18, "policyRevision": 0, "sequence": 10,
                "stage": "results_ready", "executionOutcome": "passed", "errors": [],
                "strategy": "none", "allocation": {"baselineUes": scenarios.count("baseline"),
                    "events": {key: scenarios.count(key) for key in
                               ("concert", "typhoon", "accident", "medical", "iot_surge")},
                    "total": count}, "perUe": owners,
                "counts": {key: count for key in ("allocated", "registered", "pduEstablished", "trafficVerified")},
                "connectivityEvidence": {"source": "native-ue-controller", "roundId": round_id,
                    "generation": 18, "stableSince": stamp(39), "observedAt": stamp(99),
                    "verifiedAt": stamp(99), "identities": deepcopy(owners)},
                "observedAt": stamp(171), "actions": [], "measurements": []}
    metadata = metadata_builder(owners)
    result_reports = {}
    for stage, start in (("measuring_baseline", 100), ("measuring_result", 150)):
        stage_windows = []
        for shard_index, jobs in enumerate(shards):
            rows = [row for row in bindings if row["supi"] in {job.supi for job in jobs}]
            shard_rates = {row["supi"]: rates[row["supi"]] for row in rows}
            reports = []
            for job in jobs:
                raw = evidence(job)
                client, server = raw["client"], raw["server"]
                client["start"]["timestamp"] = {"timesecs": start, "timemillisecs": start * 1000}
                packets = round(job.offered_kbps * 1000 * 18 / 9600)
                seconds = packets * 9600 / (job.offered_kbps * 1000)
                sent = {"sender": True, "seconds": seconds, "bytes": packets * 1200,
                        "bits_per_second": job.offered_kbps * 1000, "packets": packets,
                        "lost_packets": 0, "lost_percent": 0}
                received = {**sent, "sender": False}
                for side in (client, server):
                    side["start"]["version"] = "iperf 3.21"
                    side["start"]["test_start"] = {"protocol": "UDP", "num_streams": 1,
                        "blksize": 1200, "omit": 0, "duration": 18,
                        "reverse": int(job.direction == "dl"), "bidir": 0, "gso": 0, "gro": 0}
                sender = client if job.direction == "ul" else server
                receiver = server if job.direction == "ul" else client
                sender["end"]["sum_sent"] = sent
                receiver["end"]["sum_received"] = received
                receiver["end"]["sum_sent"] = deepcopy(sent) if job.direction == "dl" else {
                    "sender": True, "packets": 0, "seconds": seconds, "bytes": 0,
                    "bits_per_second": 0}
                receiver["end"]["streams"] = [{"udp": {"sender": False, "out_of_order": 0}}]
                owner = next(row for row in owners if row["supi"] == job.supi)
                report = {"binding": {**owner, "ip": owner["ueIp"], "generation": 18},
                    "direction": job.direction, "receiverPodUid": job.receiver_uid,
                    "endpoint": job.endpoint, "port": job.port, "durationSeconds": 18,
                    "offeredTargetMbps": job.offered_kbps / 1000,
                    "offeredObservedMbps": job.offered_kbps / 1000,
                    "receivedMbps": job.offered_kbps / 1000,
                    "receivedBytes": packets * 1200, "packets": packets, "lostPackets": 0,
                    "source": "native-iperf3-receiver", "startedAt": start,
                    "finishedAt": start + 19, "receiverStartedAt": start - .5,
                    "receiverFinishedAt": start + 19.1,
                    "effectiveStartedAt": start, "effectiveFinishedAt": start + seconds,
                    "client": client, "server": server}
                reports.append(report)
                if stage == "measuring_result":
                    result_reports[(job.supi, job.direction)] = report
            action = {"id": f"{stage}-{shard_index}", "token": f"{(stage == 'measuring_result') * len(shards) + shard_index + 1:032x}",
                "kind": "traffic_window", "stage": stage, "mode": "batch",
                "shardIndex": shard_index, "shardCount": len(shards), "bindings": rows,
                "offeredBySupi": shard_rates, "aggregateKbps": sum(shard_rates.values()),
                "workload": metadata, "jobs": [asdict(job) for job in jobs], "reports": reports,
                "accepted": True, "installed": True, "effectVerified": True,
                "cleanupVerified": True}
            stage_windows.append(action)
        snapshot["actions"].extend(stage_windows)
        snapshot["actions"].append({"kind": "traffic_aggregate", "stage": stage,
                      "shardActionIds": [row["id"] for row in stage_windows], "flowCount": 2 * count,
            "source": "native-iperf3-receiver", "effectiveStartedAt": start,
            "effectiveFinishedAt": min(row["effectiveFinishedAt"] for action in stage_windows
                                       for row in action["reports"]), "finishedAt": start + 20,
            "accepted": True, "effectVerified": True, "cleanupVerified": True})
    snapshot["measurements"] = [{**owner, "roundId": round_id, "generation": 18,
        "policyRevision": 0, "source": "receiver", "observedAt": stamp(171),
        "receivedUplinkMbps": result_reports[(owner["supi"], "ul")]["receivedMbps"],
        "receivedDownlinkMbps": result_reports[(owner["supi"], "dl")]["receivedMbps"]}
        for owner in owners]
    return snapshot


def test_full_100_ue_two_stage_shards_pass_capacity():
    value = shard_snapshot()
    original = deepcopy(value)
    assert set(sharded_capacity_windows(value)) == {"measuring_baseline", "measuring_result"}
    audit = audit_capacity(value)
    assert audit.passed, audit.errors
    assert len(audit.flows) == 400 and value == original


def manifest_bundle(groups):
    manifest = {"version": 2, "profileId": PROFILE_ID, "candidateCeiling": 100,
                "priorCeiling": 50, "capacityCriteria": criteria_metadata(),
                "runtime": {"mode": "kubeadm", "context": "test-context",
                    "namespace": "test-namespace", "images": {key: key + "@sha256:" + "a" * 64
                    for key in ("ue", "init", "traffic", "upf")}},
                "receipts": []}
    artifacts = {}
    for index, scenarios in enumerate(groups):
        result = shard_snapshot(scenarios, round_id=f"aaaaaaaa-aaaa-aaaa-aaaa-{index + 1:012x}")
        rendered = {"alerts": [], "evidence": [{"roundId": result["roundId"], "generation": "18",
            "policyRevision": "0", "sequence": "10", "observedAt": stamp(171),
            "stage": "results_ready", "fresh": "true"}]}
        cleanup = {"roundId": result["roundId"], "generation": 18, "sequence": 11,
            "executionOutcome": "passed", "stage": "completed", "cleanupStatus": "verified",
            "releaseProof": {**{key: True for key in ("trafficStopped", "policiesAbsent",
                "rulesRestored", "uesReleased", "podsAbsent")},
                "scope": "known-round-and-managed-runtime", "observedAt": stamp(173)}}
        descriptor = {"resultCapturedAt": stamp(172), "uiCapturedAt": stamp(172),
                      "cleanupCapturedAt": stamp(174),
                      "workloadFingerprint": plan_workload(result["perUe"]).comparison_fingerprint}
        for name, value in (("result", result), ("rendered", rendered), ("cleanup", cleanup)):
            raw = json.dumps(value, sort_keys=True).encode()
            ref = f"trial-{index}/{name}.json"
            descriptor[name] = {"ref": ref, "sha256": hashlib.sha256(raw).hexdigest()}
            artifacts[ref] = raw
        manifest["receipts"].append(descriptor)
    return manifest, artifacts


def test_100_ue_manifest_accepts_exact_shard_receipt_and_rejects_changed_bytes():
    manifest, artifacts = manifest_bundle([["baseline"] * 100])
    inspected = inspect_manifest(json.dumps(manifest).encode(), artifacts.__getitem__)
    assert not inspected.errors and inspected.covered == ("concentrated:embb",)
    assert not inspected.coverage_complete  # The other three slices and mixed trial are absent.
    artifacts[manifest["receipts"][0]["result"]["ref"]] += b" "
    with pytest.raises(ValueError, match="integrity"):
        inspect_manifest(json.dumps(manifest).encode(), artifacts.__getitem__)


def test_complete_100_ue_five_trial_coverage_passes_without_claiming_live_provenance():
    mixed = ["baseline", "concert", "typhoon", "accident", "medical", "iot_surge"]
    groups = [[scenario] * 100 for scenario in ("baseline", "typhoon", "accident", "iot_surge")]
    groups.append([mixed[index % len(mixed)] for index in range(100)])
    manifest, artifacts = manifest_bundle(groups)
    inspected = inspect_manifest(json.dumps(manifest).encode(), artifacts.__getitem__)
    assert inspected.coverage_complete, inspected.errors
    assert len(inspected.covered) == 5 and inspected.capacity_criteria_checked
    assert not inspected.promotion_eligible


@pytest.mark.parametrize("fault", ["missing_shard", "duplicate_job", "cross_round", "no_overlap",
                                    "stale", "changed_aggregate", "changed_workload"])
def test_100_ue_shard_faults_fail_closed(fault):
    value = shard_snapshot()
    windows = [a for a in value["actions"] if a["kind"] == "traffic_window"]
    aggregate = [a for a in value["actions"] if a["kind"] == "traffic_aggregate"][-1]
    if fault == "missing_shard":
        value["actions"].remove(windows[-1])
    elif fault == "duplicate_job":
        windows[-1]["jobs"][1] = deepcopy(windows[-1]["jobs"][0])
    elif fault == "cross_round":
        windows[-1]["reports"][0]["binding"]["generation"] += 1
    elif fault == "no_overlap":
        windows[-1]["reports"][0]["effectiveStartedAt"] += 20
    elif fault == "stale":
        aggregate["finishedAt"] += 35
    elif fault == "changed_aggregate":
        aggregate["effectiveFinishedAt"] += 1
    else:
        windows[-1]["offeredBySupi"][windows[-1]["bindings"][0]["supi"]] += 1
    assert not audit_capacity(value).passed
