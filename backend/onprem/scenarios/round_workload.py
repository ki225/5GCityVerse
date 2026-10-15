"""Pure journal contract for the fixed offered-load profile, not QoS evidence.

No I/O or admission changes. Transient PDU identities remain the provider's
responsibility; this contract freezes only exact SUPI/scenario/slice/rates.
"""
import json
import math

from backend.onprem.scenarios.workload_plan import PROFILE_ID, plan_workload


SCHEMA = "cityverse.round-workload/v1"
BUDGET_KBPS = 10_000


class WorkloadContractError(ValueError):
    pass


def _equal(left, right):
    # JSON-type equality avoids accepting True in place of an integer rate.
    try:
        return json.dumps(left, sort_keys=True, allow_nan=False) == json.dumps(right, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError):
        return False


def workload_metadata(owners):
    """Return only safe, fixed-profile allocation metadata (including zero UE)."""
    plan = plan_workload(owners, budget_kbps=BUDGET_KBPS)
    return {
        "schemaVersion": SCHEMA,
        "profileId": PROFILE_ID,
        "budgetKbpsPerDirection": plan.budget_kbps_per_direction,
        "perUe": [{"supi": row.supi, "scenario": row.scenario, "slice": row.slice,
                   "requestedKbps": row.requested_kbps, "appliedKbps": row.applied_kbps}
                  for row in plan.per_ue],
        "requestedUplinkKbps": plan.requested_ul_kbps,
        "requestedDownlinkKbps": plan.requested_dl_kbps,
        "requestedCombinedKbps": plan.requested_combined_kbps,
        "appliedUplinkKbps": plan.applied_ul_kbps,
        "appliedDownlinkKbps": plan.applied_dl_kbps,
        "appliedCombinedKbps": plan.applied_combined_kbps,
        "capReason": plan.cap_reason,
        "comparisonFingerprint": plan.comparison_fingerprint,
        "qosEffectClaimed": False,
    }


def applied_rates(metadata):
    return {row["supi"]: row["appliedKbps"] for row in metadata["perUe"]}


def _windows(snapshot):
    return [a for a in snapshot.get("actions", [])
            if a.get("kind") == "traffic_window" and a.get("mode") == "batch"]


def _candidate_100_shards(snapshot):
    """Return the exact partition for any 100-UE Pod topology."""
    rows = snapshot.get("perUe", [])
    if len(rows) != 100:
        return None
    from backend.onprem.scenarios.shard_plan import shard_supis
    try:
        return shard_supis(rows)
    except (ValueError, AttributeError) as exc:
        raise WorkloadContractError(str(exc)) from None


def _expected_shard_count(snapshot, population):
    if population == 100:
        return len(_candidate_100_shards(snapshot))
    return min(10, (population + 9) // 10)


def plan_for_stage(snapshot):
    """Freeze at baseline and demand exactly that plan at result measurement."""
    stage = snapshot.get("stage")
    if stage not in {"measuring_baseline", "measuring_result"}:
        raise WorkloadContractError("Workload planning requires a measurement stage")
    metadata = workload_metadata(snapshot["perUe"])
    if len(metadata["perUe"]) == 100:
        _candidate_100_shards(snapshot)
    windows = _windows(snapshot)
    if stage == "measuring_baseline":
        if windows:
            raise WorkloadContractError("Baseline workload intent already exists")
    else:
        aggregate = [a for a in snapshot.get('actions', []) if a.get('kind') == 'traffic_aggregate'
                     and a.get('stage') == 'measuring_baseline']
        if aggregate:
            if (len(aggregate) != 1 or any(a.get('stage') != 'measuring_baseline' for a in windows)
                    or any(a.get(k) is not True for k in ('accepted', 'cleanupVerified', 'effectVerified')
                           for a in windows)
                    or aggregate[0].get('shardActionIds') != [a.get('id') for a in windows]
                    or aggregate[0].get('flowCount') != 2 * len(metadata['perUe'])
                    or aggregate[0].get('source') != 'native-iperf3-receiver'
                    or any(aggregate[0].get(k) is not True for k in
                           ('accepted', 'cleanupVerified', 'effectVerified'))
                    or any(type(aggregate[0].get(k)) not in (int, float)
                           or not math.isfinite(aggregate[0][k]) for k in
                           ('effectiveStartedAt', 'effectiveFinishedAt'))
                    or aggregate[0]['effectiveFinishedAt'] - aggregate[0]['effectiveStartedAt'] < 8
                    or len(windows) != _expected_shard_count(snapshot, len(metadata['perUe']))):
                raise WorkloadContractError('Incomplete baseline shard aggregation')
            ids = [row.get('supi') for window in windows for row in window.get('bindings', [])]
            if (len(ids) != len(set(ids)) or set(ids) != {row['supi'] for row in metadata['perUe']}
                    or [a.get('shardIndex') for a in windows] != list(range(len(windows)))
                    or any(a.get('shardCount') != len(windows) for a in windows)):
                raise WorkloadContractError('Baseline shard population differs from round')
            for window in windows:
                validate_record_workload(window, snapshot, allow_legacy=False)
        else:
            if (len(windows) != 1 or windows[0].get("stage") != "measuring_baseline"
                    or any(windows[0].get(k) is not True for k in ('cleanupVerified','accepted','installed','effectVerified'))):
                raise WorkloadContractError("Result workload requires one completed baseline intent")
            validate_record_workload(windows[0], snapshot, allow_legacy=False)
            if not _equal(windows[0].get("workload"), metadata):
                raise WorkloadContractError("Result workload differs from the frozen baseline")
    return metadata


def validate_record_workload(record, snapshot, *, allow_legacy):
    """Validate before replay or recovery; legacy means cleanup only, not upgrade.

    Returning None permits callers to drain an old exact-token/job reservation;
    it does not permit launching it or manufacture a missing historical plan.
    """
    if "workload" not in record:
        if allow_legacy:
            return None
        raise WorkloadContractError("Durable workload metadata is missing")
    metadata = workload_metadata(snapshot["perUe"])
    if not _equal(record["workload"], metadata):
        raise WorkloadContractError("Durable workload profile, assignment or rates changed")
    expected = applied_rates(metadata)
    if record.get('shardIndex') is not None:
        rows = record.get('bindings', [])
        selected = {row.get('supi'): row.get('slice') for row in rows if isinstance(row, dict)}
        population = {row['supi']: row['slice'] for row in metadata['perUe']}
        count, index = record.get('shardCount'), record.get('shardIndex')
        if (type(count) is not int or type(index) is not int or not 2 <= count <= 10
                or not 0 <= index < count or not 1 <= len(rows) <= 50
                or len(selected) != len(rows) or any(population.get(supi) != slice_name
                                                     for supi, slice_name in selected.items())
                or not _equal(record.get('offeredBySupi'), {supi: expected[supi] for supi in selected})
                or type(record.get('aggregateKbps')) is not int
                or record['aggregateKbps'] != sum(expected[supi] for supi in selected)):
            raise WorkloadContractError('Durable shard workload differs from round plan')
        candidate = _candidate_100_shards(snapshot)
        if candidate is not None and (count != len(candidate)
                                      or frozenset(selected) != candidate[index]):
            raise WorkloadContractError('Durable 100-UE shard pairing differs from candidate plan')
        for prior in _windows(snapshot):
            if 'workload' in prior and not _equal(prior['workload'], metadata):
                raise WorkloadContractError('Round contains conflicting workload plans')
        return metadata
    if (not _equal(record.get("offeredBySupi"), expected)
            or type(record.get("aggregateKbps")) is not int
            or record["aggregateKbps"] != metadata["appliedUplinkKbps"]):
        raise WorkloadContractError("Durable worker rates differ from the workload plan")
    rows = record.get("bindings", [])
    if (len(rows) != len(expected) or len({r.get("supi") for r in rows}) != len(rows)
            or {r.get("supi"): r.get("slice") for r in rows}
            != {r["supi"]: r["slice"] for r in metadata["perUe"]}):
        raise WorkloadContractError("Durable native assignments differ from workload ownership")
    for prior in _windows(snapshot):
        if "workload" in prior and not _equal(prior["workload"], metadata):
            raise WorkloadContractError("Round contains conflicting workload plans")
    return metadata
