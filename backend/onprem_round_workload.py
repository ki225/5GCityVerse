"""Pure journal contract for the fixed offered-load profile, not QoS evidence.

No I/O or admission changes. Transient PDU identities remain the provider's
responsibility; this contract freezes only exact SUPI/scenario/slice/rates.
"""
import json

from backend.onprem_workload_plan import PROFILE_ID, plan_workload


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


def plan_for_stage(snapshot):
    """Freeze at baseline and demand exactly that plan at result measurement."""
    stage = snapshot.get("stage")
    if stage not in {"measuring_baseline", "measuring_result"}:
        raise WorkloadContractError("Workload planning requires a measurement stage")
    metadata = workload_metadata(snapshot["perUe"])
    windows = _windows(snapshot)
    if stage == "measuring_baseline":
        if windows:
            raise WorkloadContractError("Baseline workload intent already exists")
    else:
        if (len(windows) != 1 or windows[0].get("stage") != "measuring_baseline"
                or windows[0].get("cleanupVerified") is not True
                or windows[0].get("accepted") is not True
                or windows[0].get("installed") is not True
                or windows[0].get("effectVerified") is not True):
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
