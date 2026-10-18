"""Explicit diagnostic load is distinct from application traffic and grants no write authority."""
from copy import deepcopy
from uuid import uuid4

import pytest

from backend.onprem.agents.contracts import _digest
from backend.onprem.validation.normal import cohort_digest
from backend.onprem.validation.constrained import probe_workload_contract_digest
from backend.onprem.traffic.workload import (
    WorkloadContractError, probe_workload_metadata, workload_metadata, workload_metadata_for_snapshot, plan_for_stage,
)
from backend.onprem.traffic.planning import plan_probe_workload
from test.subsystems.onprem.test_scenario_fixture_normal import _snapshot


def owned_probe(events=None):
    events = events or dict(concert=100, typhoon=0, accident=0, medical=0, iot_surge=0)
    state = _snapshot(str(uuid4()), events)
    assignments = [event for event, count in events.items() for _ in range(count)]
    slices = dict(concert="embb", typhoon="urllc", accident="v2x", iot_surge="mmtc")
    for row, event in zip(state["perUe"], assignments):
        row.update(scenario=event, slice=slices[event])
    metadata = probe_workload_metadata(state["perUe"])
    claim = dict(schema="cityverse.scenario-constrained-fixture/v1", purpose="controlled_qer_fixture", track="constrained",
        requestId=state["requestId"], events=events, configSha256="a" * 64, manifestDigest="b" * 64,
        workloadContractDigest=probe_workload_contract_digest(events), roundId=state["roundId"], generation=state["generation"],
        fleetLeaseDigest=_digest(state["fleetLease"]), comparisonFingerprint=metadata["comparisonFingerprint"],
        cohortSha256=cohort_digest(state["perUe"]), profileId="controlled_qer_probe_v1", fixtureCapKbps=50,
        probeKbpsPerDirection=100)
    state["actions"] = [dict(kind="scenario_validation_track", accepted=True, fixtureClaim=claim)]
    return state, metadata


@pytest.mark.parametrize("case", ["concert", "typhoon", "accident", "iot_surge", "mixed"])
def test_uniform_probe_all_five_cases_is_explicit_and_frozen(case):
    events = dict.fromkeys(("concert", "typhoon", "accident", "medical", "iot_surge"), 0)
    if case == "mixed": events.update(concert=25, typhoon=25, accident=25, iot_surge=25)
    else: events[case] = 100
    state, expected = owned_probe(events)
    original = deepcopy(state)
    assert workload_metadata_for_snapshot(state) == expected
    state["stage"] = "measuring_baseline"
    assert plan_for_stage(state) == expected
    state.pop("stage")
    assert state == original and expected["workloadKind"] == "diagnostic_probe"
    assert expected["requestedUplinkKbps"] == expected["appliedUplinkKbps"] == 10000
    assert expected["appliedDownlinkKbps"] == 10000 and expected["appliedCombinedKbps"] == 20000
    assert expected["capReason"] is None and expected["qosEffectClaimed"] is False
    assert all(r["requestedKbps"] == r["appliedKbps"] == 100 for r in expected["perUe"])
    state["perUe"].reverse()
    assert workload_metadata_for_snapshot(state) == expected


@pytest.mark.parametrize("fault", ["owner", "round", "generation", "lease", "cohort", "events", "fingerprint",
    "contract", "cap_bool", "cap_float", "cap_equal", "probe_bool", "probe_float", "extra", "unaccepted", "duplicate"])
def test_probe_requires_exact_accepted_owner_claim(fault):
    state, _ = owned_probe()
    claim = state["actions"][0]["fixtureClaim"]
    fields = dict(owner="requestId", round="roundId", lease="fleetLeaseDigest", cohort="cohortSha256",
                  fingerprint="comparisonFingerprint", contract="workloadContractDigest")
    if fault in fields: claim[fields[fault]] = "foreign"
    elif fault == "generation": claim["generation"] += 1
    elif fault == "events": claim["events"] = {}
    elif fault.startswith("cap_"): claim["fixtureCapKbps"] = dict(cap_bool=True, cap_float=50.0, cap_equal=100)[fault]
    elif fault.startswith("probe_"): claim["probeKbpsPerDirection"] = True if fault == "probe_bool" else 100.0
    elif fault == "extra": claim["untrusted"] = True
    elif fault == "unaccepted": state["actions"][0]["accepted"] = False
    else: state["actions"].append(deepcopy(state["actions"][0]))
    with pytest.raises((ValueError, WorkloadContractError)):
        workload_metadata_for_snapshot(state)


@pytest.mark.parametrize("probe", [0, 101, True, 100.0, -1])
def test_probe_rate_cannot_exceed_original_budget_or_use_noninteger(probe):
    state, _ = owned_probe()
    with pytest.raises(ValueError): plan_probe_workload(state["perUe"], probe_kbps=probe)


def test_no_claim_uses_unchanged_application_plan_and_never_infers_probe():
    state, diagnostic = owned_probe()
    state["actions"] = []
    normal = workload_metadata_for_snapshot(state)
    assert normal == workload_metadata(state["perUe"])
    assert normal["profileId"] == "scenario-offered-load-v1"
    assert normal["comparisonFingerprint"] != diagnostic["comparisonFingerprint"]


def test_summary_preserves_explicit_probe_fields_without_private_keys():
    from backend.onprem.scenarios.presentation import project_round_summary
    state, metadata = owned_probe()
    state["workload"] = {**metadata, "rawSecret": "do-not-publish"}
    shown = project_round_summary(state)["workload"]
    assert shown == metadata and "rawSecret" not in shown
    state["workload"] = {**workload_metadata(state["perUe"]), "workloadKind": "diagnostic_probe", "probeKbpsPerDirection": 100}
    assert "workloadKind" not in project_round_summary(state)["workload"]


@pytest.mark.parametrize("field,value", [("workloadKind", "application"), ("probeKbpsPerDirection", True),
    ("probeKbpsPerDirection", 100.0), ("probeKbpsPerDirection", 101), ("probeKbpsPerDirection", None)])
def test_summary_never_repairs_invalid_diagnostic_metadata(field, value):
    from backend.onprem.scenarios.presentation import project_round_summary
    state, metadata = owned_probe()
    state["workload"] = {**metadata, field: value}
    assert project_round_summary(state)["workload"] is None


def control_probe():
    import sqlite3
    from backend.onprem.evidence import batch_receipts as raw
    from backend.onprem.traffic.planning import plan_probe_workload
    from test.subsystems.onprem.test_onprem_capacity_100_shards import shard_snapshot
    snapshot = shard_snapshot(["concert"] * 100, plan_builder=plan_probe_workload, metadata_builder=probe_workload_metadata)
    db = sqlite3.connect(":memory:")
    db.execute(raw.TABLE)
    for window in snapshot["actions"]:
        if window.get("kind") != "traffic_window": continue
        archive = raw.encoded({"synthetic": "owned immutable fixture"})
        sha = raw.digest(archive)
        window["workerDiagnostics"] = {"rawRecordsRef": {"schema": "cityverse.batch-raw/v1", "sha256": sha}}
        db.execute("INSERT INTO batch_raw_receipts VALUES (?,?,?,?,?)",
                   (snapshot["roundId"], window["id"], raw.binding(snapshot, window), sha, archive))
    return db, snapshot


def test_actual_readonly_control_projection_replays_probe_without_claim_or_raw_hydration():
    from backend.onprem.evidence import batch_receipts as raw
    from backend.onprem.traffic.workload import validate_record_workload
    db, snapshot = control_probe()
    try:
        db.set_authorizer(lambda action, a, b, *rest: 1 if action == 20 and a == "batch_raw_receipts" and b == "raw_json" else 0)
        control = raw.control_projection(db, snapshot)
        assert control["controlOnly"] is True and "strategy" not in control and "requestId" not in control
        assert set(control["perUe"][0]) == {"supi", "scenario", "slice", "podUid"}
        windows = [a for a in control["actions"] if a.get("kind") == "traffic_window"]
        for window in windows:
            assert validate_record_workload(window, control, allow_legacy=False) == window["workload"]
        with pytest.raises(WorkloadContractError): plan_for_stage({**control, "stage": "measuring_baseline"})
        with pytest.raises(WorkloadContractError):
            validate_record_workload(windows[0], {**control, "controlOnly": False}, allow_legacy=False)
    finally: db.close()


@pytest.mark.parametrize("fault", ["owner", "token", "jobs", "rates", "fingerprint", "probe", "conflicting", "missing"])
def test_control_probe_cannot_change_owned_frozen_plan(fault):
    from backend.onprem.evidence import batch_receipts as raw
    from backend.onprem.traffic.workload import validate_record_workload
    db, snapshot = control_probe()
    try:
        control = raw.control_projection(db, snapshot)
        window = next(a for a in control["actions"] if a.get("kind") == "traffic_window")
        candidate = deepcopy(window)
        if fault == "owner": control["perUe"][0]["supi"] = "imsi-999999999999999"
        elif fault == "token": candidate["token"] = "f" * 32
        elif fault == "jobs": candidate["jobs"][0]["offered_kbps"] += 1
        elif fault == "rates": candidate["aggregateKbps"] -= 1
        elif fault == "fingerprint": candidate["workload"]["comparisonFingerprint"] = "0" * 64
        elif fault == "probe": candidate["workload"]["probeKbpsPerDirection"] = True
        elif fault == "missing": window.pop("workload")
        else:
            next(a for a in control["actions"] if a.get("kind") == "traffic_window" and a is not window)["workload"] = {}
        with pytest.raises(WorkloadContractError): validate_record_workload(candidate, control, allow_legacy=False)
        if fault == "jobs":
            next(a for a in snapshot["actions"] if a.get("kind") == "traffic_window")["jobs"][0]["offered_kbps"] += 1
            with pytest.raises(ValueError): raw.control_projection(db, snapshot)
    finally: db.close()
