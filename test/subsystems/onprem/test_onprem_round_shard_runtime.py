"""Coordinator-to-ledger tests for the 50+ UE shard publication path."""
import asyncio
from copy import deepcopy
import math
from pathlib import Path
import sys
import time

import pytest

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.onprem.scenarios.coordinator import NativeRoundCoordinator
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.scenarios.contracts import EVENT_SLICES
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.runtime.ue import timestamp


def request(count):
    return {"requestId": f"shards-{count}", "baselineUes": count,
            "events": dict.fromkeys(EVENT_SLICES, 0), "strategy": "none"}


def owners(count, generation=7):
    return [{"supi": f"imsi-{index + 1:015d}", "scenario": "baseline", "slice": "embb",
             "sessionId": str(index + 1), "podUid": f"ue-{index}", "ueIp": f"10.10.{index // 250}.{index % 250 + 1}",
             "tun": "uesimtun0", "upf": "upf-embb", "smContextRef": f"sm-{index}",
             "pfcpSeid": f"seid-{index}", "upfEpoch": "epoch-7", "dnn": "internet",
             "sst": 1, "sd": "010203", "generation": generation} for index in range(count)]


def job(owner, direction, index):
    return {"key": f"u{index % 100 // 2:02d}-{direction}", "round_id": "unused",
            "generation": owner["generation"], "supi": owner["supi"],
            "ue_uid": owner["podUid"], "ue_ip": owner["ueIp"], "session_id": owner["sessionId"],
            "tun": owner["tun"], "upf_name": owner["upf"], "sm_context_ref": owner["smContextRef"],
            "pfcp_seid": owner["pfcpSeid"], "upf_epoch": owner["upfEpoch"], "dnn": owner["dnn"],
            "sst": owner["sst"], "sd": owner["sd"], "direction": direction,
            "receiver_uid": "n6-uid", "endpoint": "10.20.0.1", "port": 5200 + index,
            "duration": 10, "offered_kbps": 200}


def report(owner, item, started, finished):
    binding = {**owner, "ip": owner["ueIp"]}
    return {"binding": binding, "direction": item["direction"], "receiverPodUid": item["receiver_uid"],
            "endpoint": item["endpoint"], "port": item["port"], "durationSeconds": 10,
            "offeredTargetMbps": .2, "source": "native-iperf3-receiver", "receivedMbps": .19,
            "offeredObservedMbps": .2, "receivedBytes": 237500, "packets": 200, "lostPackets": 0,
            "startedAt": started, "finishedAt": finished,
            "effectiveStartedAt": started, "effectiveFinishedAt": finished}


class ShardProvider:
    enabled = True

    def __init__(self, ledger, rows, *, fail_after_first=False):
        self.ledger, self.rows, self.fail_after_first = ledger, rows, fail_after_first
        self.calls = 0

    async def sample_shards(self, snapshot, reserve_shard, **_kwargs):
        shard_size = 10 if len(self.rows) == 50 else 50
        shard_count = math.ceil(len(self.rows) / shard_size)
        workload = {"profileId": "commissioning-500-v1", "durationSeconds": 10}
        all_jobs, all_reports, receipts = [], [], []
        finished, started = time.time() - .25, time.time() - 9.25
        for shard_index in range(shard_count):
            chunk = self.rows[shard_index * shard_size:(shard_index + 1) * shard_size]
            pairs = [(row, direction) for row in chunk for direction in ("ul", "dl")]
            jobs = [job(row, direction, len(all_jobs) + offset)
                    for offset, (row, direction) in enumerate(pairs)]
            token = f"{self.calls + 1:032x}"
            reserve_shard(token, chunk, jobs, {row["supi"]: 400 for row in chunk},
                          len(chunk) * 400, workload=workload,
                          shard_index=shard_index, shard_count=shard_count)
            self.calls += 1
            if self.fail_after_first:
                raise RoundRuntimeBlocked("synthetic partial shard failure")
            timing = {"observerNow": time.time(), **{name + suffix: None for name in
                ("startedAt", "finishedAt", "receiverStartedAt", "receiverFinishedAt")
                for suffix in ("Min", "Max")}}
            self.ledger.batch_checkpoint(snapshot["roundId"], snapshot["generation"], token, jobs,
                                         "native_postflight", timing, raw={})
            action_id = [row for row in self.ledger.current()["actions"]
                         if row.get("kind") == "traffic_window"][-1]["id"]
            receipts.append({"actionId": action_id, "token": token,
                             "shardIndex": shard_index, "cleanupVerified": True})
            all_reports.extend(report(owner, item, started, finished)
                               for owner, item in zip((row for row, _ in pairs), jobs))
            all_jobs.extend(jobs)
        actions = [row for row in self.ledger.current()["actions"]
                   if row.get("kind") == "traffic_window"][-shard_count:]
        return {"shardActionIds": [row["id"] for row in actions], "shardReceipts": receipts,
                "aggregate": {"effectiveStartedAt": started, "effectiveFinishedAt": finished,
                              "flowCount": len(all_jobs), "source": "native-iperf3-receiver"},
                "reports": all_reports, "jobs": all_jobs, "workload": workload,
                "cleanupVerified": True}


class Resources:
    def __init__(self, provider, *, cleanup=True):
        self.batch, self.cleanup = provider, cleanup

    async def prepare_cleanup(self, _snapshot):
        return self.cleanup

    def current_generation(self):
        return {"generation": 7}


def worker(tmp_path, count, *, fail=False):
    ledger = RoundLedger(tmp_path / f"rounds-{count}-{fail}.db")
    initial = ledger.reserve(request(count), baseline_verified=True, capabilities={"start": True})
    rows = owners(count)
    ledger.update(initial["roundId"], initial["sequence"],
                  {"generation": 7, "stage": "verifying_connectivity", "perUe": rows})
    provider = ShardProvider(ledger, rows, fail_after_first=fail)
    resources = Resources(provider, cleanup=not fail)
    coordinator = NativeRoundCoordinator(ledger, resources, cleanup_timeout=.001,
                                         poll_seconds=.001, result_seconds=0)
    return coordinator, provider


@pytest.mark.parametrize("count,expected_shards", [(50, 5), (100, 2), (500, 10)])
def test_runtime_shards_publish_complete_atomic_measurement(count, expected_shards, tmp_path):
    coordinator, provider = worker(tmp_path, count)
    cursor = asyncio.run(coordinator._measure("measuring_baseline"))
    snapshot = coordinator.ledger.current()
    windows = [row for row in snapshot["actions"] if row.get("kind") == "traffic_window"]
    aggregate = [row for row in snapshot["actions"] if row.get("kind") == "traffic_aggregate"]
    assert provider.calls == expected_shards
    assert len(windows) == expected_shards and len(aggregate) == 1
    assert all(row["accepted"] is row["cleanupVerified"] is True for row in windows)
    assert aggregate[0]["flowCount"] == count * 2
    assert len(snapshot["measurements"]) == count
    assert cursor["controlOnly"] is True


def test_repeated_result_windows_publish_only_latest_complete_shards(tmp_path):
    coordinator, provider = worker(tmp_path, 100)
    asyncio.run(coordinator._measure("measuring_baseline"))
    asyncio.run(coordinator._measure("measuring_result"))
    cursor = asyncio.run(coordinator._measure("measuring_result"))
    snapshot = coordinator.ledger.current()
    result_aggregates = [a for a in snapshot["actions"]
                         if a.get("kind") == "traffic_aggregate"
                         and a.get("stage") == "measuring_result"]
    assert len(result_aggregates) == 2
    assert result_aggregates[0]["shardActionIds"] != result_aggregates[1]["shardActionIds"]
    published = coordinator.ledger.publish_batch_results(cursor)
    assert published["stage"] == "results_ready"
    assert coordinator.ledger.current()["executionOutcome"] == "passed"


def test_partial_shard_failure_never_publishes_and_cleanup_is_quarantined(tmp_path):
    coordinator, provider = worker(tmp_path, 100, fail=True)
    with pytest.raises(RoundRuntimeBlocked, match="partial shard"):
        asyncio.run(coordinator._measure("measuring_baseline"))
    coordinator._record_execution_failure(RoundRuntimeBlocked("partial shard failure"))
    asyncio.run(coordinator._cleanup())
    snapshot = coordinator.ledger.current()
    windows = [row for row in snapshot["actions"] if row.get("kind") == "traffic_window"]
    assert provider.calls == 1 and len(windows) == 1
    assert windows[0]["cleanupVerified"] is False and windows[0].get("accepted") is not True
    assert snapshot["measurements"] == []
    assert not any(row.get("kind") == "traffic_aggregate" for row in snapshot["actions"])
    assert snapshot["executionOutcome"] == "failed"
    assert snapshot["stage"] == "cleaning" and snapshot["cleanupStatus"] == "blocked"
