"""Real compiler topology: four event Pods of 25 UEs require ten shards."""
from copy import deepcopy
import importlib.util
from pathlib import Path

import pytest

from backend.onprem.capacity.performance import sharded_capacity_windows, audit_capacity
from backend.onprem.traffic.planning import shard_supis
from backend.onprem.traffic.protocol import build_shards
from test.subsystems.onprem.test_onprem_capacity_100_shards import shard_snapshot


def mixed_snapshot():
    return shard_snapshot([event for event in ("concert", "typhoon", "accident", "iot_surge") for _ in range(25)],
                          scenario_pods=True)


def test_actual_four_by_25_compiler_requires_ten_shards_and_all_200_flows():
    value = mixed_snapshot()
    owners = value["perUe"]
    assert sorted(sum(row["podUid"] == uid for row in owners) for uid in {r["podUid"] for r in owners}) == [25] * 4
    assert len(shard_supis(owners)) == 10
    baseline = [a for a in value["actions"] if a.get("kind") == "traffic_window" and a["stage"] == "measuring_baseline"]
    bindings = [r for a in baseline for r in a["bindings"]]
    rates = {r["supi"]: a["offeredBySupi"][r["supi"]] for a in baseline for r in a["bindings"]}
    assert len(build_shards(bindings, round_id=value["roundId"], generation=value["generation"],
                            aggregate_kbps=sum(rates.values()), offered_by_supi=rates)) == 10
    parsed = sharded_capacity_windows(value)
    assert all(len(windows) == 10 and len(reports) == 200 for windows, _, reports in parsed.values())
    assert audit_capacity(value).passed


@pytest.mark.parametrize("fault", ["missing", "count", "index", "duplicate_direction", "uid", "counter", "common_clock", "profile", "low_delivery"])
def test_actual_mixed_topology_retains_all_native_and_delivery_gates(fault):
    value = mixed_snapshot()
    windows = [a for a in value["actions"] if a.get("kind") == "traffic_window"]
    window = windows[0]
    if fault == "missing": value["actions"].remove(window)
    elif fault == "count": window["shardCount"] = 5
    elif fault == "index": window["shardIndex"] = 1
    elif fault == "duplicate_direction": window["reports"][1] = deepcopy(window["reports"][0])
    elif fault == "uid": window["reports"][0]["binding"]["podUid"] = "foreign"
    elif fault == "counter": window["reports"][0]["receivedBytes"] += 1200
    elif fault == "common_clock":
        next(a for a in value["actions"] if a.get("kind") == "traffic_aggregate")["effectiveFinishedAt"] += 1
    elif fault == "profile": window["workload"]["profileId"] = "foreign"
    else:
        report = window["reports"][0]
        receiver = report["server"] if report["direction"] == "ul" else report["client"]
        summary = receiver["end"]["sum_received"]
        lost = summary["packets"] // 2
        summary.update(bytes=(summary["packets"] - lost) * 1200, lost_packets=lost, lost_percent=lost * 100 / summary["packets"])
        summary["bits_per_second"] = summary["bytes"] * 8 / summary["seconds"]
        report.update(receivedBytes=summary["bytes"], lostPackets=lost, receivedMbps=summary["bits_per_second"] / 1e6)
    assert not audit_capacity(value).passed


def test_historical_two_by_50_partition_still_uses_five_shards():
    parsed = sharded_capacity_windows(shard_snapshot(["concert"] * 100))
    assert all(len(windows) == 5 and len(reports) == 200 for windows, _, reports in parsed.values())
