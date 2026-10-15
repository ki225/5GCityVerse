"""Admission contract tests, not live capacity or traffic calibration evidence."""
from dataclasses import FrozenInstanceError

import pytest

from backend.onprem.scenarios.calibration import CalibrationAdmission, CalibrationBlocked, PROFILE_ID
from backend.onprem.scenarios.calibration import calibration_from_environment
from backend.onprem.scenarios.workload_plan import PROFILE_ID as PLANNER_PROFILE_ID


def admit(gate, count, **changes):
    return gate.admit(**{"total_ues": count, "strategy": "none", "profile_id": PROFILE_ID, **changes})


def test_profile_uses_canonical_fixed_planner_contract():
    assert PROFILE_ID == PLANNER_PROFILE_ID
    assert admit(CalibrationAdmission(True, 5), 5)["profileId"] == PLANNER_PROFILE_ID


@pytest.mark.parametrize('env', [
    {'CITYVERSE_ONPREM_COMMISSIONING_ENABLED': '1'},
    {'CITYVERSE_ONPREM_COMMISSIONING_ENABLED': 'TRUE'},
    {'CITYVERSE_ONPREM_CANDIDATE_MAX_UES': '5'},
    {'CITYVERSE_ONPREM_COMMISSIONING_ENABLED': 'true'},
    {'CITYVERSE_ONPREM_COMMISSIONING_ENABLED': 'true', 'CITYVERSE_ONPREM_CANDIDATE_MAX_UES': '51'},
])
def test_bad_startup_operator_configuration_fails_closed(env):
    with pytest.raises(CalibrationBlocked):
        calibration_from_environment(env)


def test_startup_defaults_and_explicit_operator_configuration():
    assert calibration_from_environment({}) == CalibrationAdmission()
    gate = calibration_from_environment({'CITYVERSE_ONPREM_COMMISSIONING_ENABLED': 'true',
                                         'CITYVERSE_ONPREM_CANDIDATE_MAX_UES': '5'})
    assert gate == CalibrationAdmission(True, 5)
    assert gate.capabilities()['verifiedMaxUes'] == 0


def test_coordinator_admits_only_explicit_candidate_without_promoting_verification(tmp_path):
    import asyncio
    from backend.onprem.tests.test_onprem_round_runtime import coordinator, request
    from backend.onprem.scenarios.rounds import RoundConflict
    async def run():
        worker = coordinator(tmp_path, calibration=CalibrationAdmission(True, 5))
        async def no_execution(_):
            pass
        worker._execute = no_execution  # Admission test: never start a resource.
        with pytest.raises(RoundConflict):
            await worker.start(request(6))
        with pytest.raises(RoundConflict):
            await worker.start(request(5, strategy='ai'))
        accepted = await worker.start(request(5))
        await worker.wait()
        assert accepted['allocation']['total'] == 5
        assert accepted['capabilities']['verifiedMaxUes'] == 0
        assert accepted['capabilities']['candidateMaxUes'] == 5
        assert worker.resources.requests == []
    asyncio.run(run())


def test_coordinator_accepts_500_only_in_explicit_none_strategy_commissioning(tmp_path):
    import asyncio
    from backend.onprem.tests.test_onprem_round_runtime import coordinator, request
    from backend.onprem.scenarios.rounds import RoundConflict

    async def run():
        worker = coordinator(tmp_path, calibration=CalibrationAdmission(True, 500))
        async def no_execution(_):
            pass
        worker._execute = no_execution  # Admission only; do not claim 500-UE runtime traffic.
        with pytest.raises(RoundConflict):
            await worker.start(request(500, strategy='ai'))
        accepted = await worker.start(request(500))
        await worker.wait()
        assert accepted['allocation']['total'] == 500
        assert accepted['capabilities']['admissionMaxUes'] == 500
        assert accepted['capabilities']['verifiedMaxUes'] == 0
        assert worker.resources.requests == []

    asyncio.run(run())


@pytest.mark.parametrize('injected', ['commissioningEnabled', 'candidateMaxUes', 'verifiedMaxUes', 'profileId'])
def test_http_request_cannot_supply_operator_capabilities(monkeypatch, injected):
    from starlette.testclient import TestClient
    from backend.onprem.api import server as onprem_server
    from backend.onprem.tests.test_onprem_round_runtime import request
    monkeypatch.setattr(onprem_server, 'round_coordinator', None)
    body = request(5)
    body[injected] = True if injected == 'commissioningEnabled' else 50
    response = TestClient(onprem_server.app).post('/api/onprem/scenario-rounds', json=body)
    assert response.status_code == 400


def test_default_does_not_raise_verified_or_admission_capacity():
    gate = CalibrationAdmission()
    assert gate.capabilities() == {
        "applicationMaxUes": 500,
        "verifiedMaxUes": 1, "verifiedMaxUesScope": "scenario-offered-load-v1",
        "commissioningEnabled": False, "candidateMaxUes": None,
        "admissionMaxUes": 1, "commissioningProfile": None, "commissioningLabel": None,
        "staticPolicy": False, "aiPolicy": False,
    }
    for count in (0, 1):
        assert admit(gate, count)["capacityStatus"] == "within_verified_limit"
    with pytest.raises(CalibrationBlocked):
        admit(gate, 2)


@pytest.mark.parametrize("candidate", [5, 10, 25, 50, 100, 250, 500])
def test_explicit_operator_candidates_never_promote_verified_capacity(candidate):
    gate = CalibrationAdmission(enabled=True, candidate_max_ues=candidate)
    receipt = admit(gate, candidate)
    assert receipt["capacityStatus"] == "unverified_commissioning"
    assert receipt["nativeEvidenceRequired"] is True
    assert receipt["verifiedMaxUes"] == gate.capabilities()["verifiedMaxUes"] == 0
    assert receipt["admissionMaxUes"] == candidate
    assert gate.capabilities()["commissioningLabel"] == "Unverified commissioning"
    with pytest.raises(CalibrationBlocked):
        admit(gate, candidate + 1)
    # Mutating the serialized receipt is not operator configuration.
    receipt["verifiedMaxUes"] = 50
    receipt["admissionMaxUes"] = 1000
    assert gate.capabilities()["verifiedMaxUes"] == 0
    assert gate.capabilities()["admissionMaxUes"] == candidate


@pytest.mark.parametrize("flag", [1, 0, "true", "false", None, [], {}])
def test_truthy_values_are_not_operator_authorization(flag):
    with pytest.raises(CalibrationBlocked):
        CalibrationAdmission(enabled=flag, candidate_max_ues=5)


@pytest.mark.parametrize("candidate", [None, True, False, 1, 2, 4, 6, 51, 1000, 5.0, "5", float("nan")])
def test_only_declared_candidate_limits_are_configurable(candidate):
    with pytest.raises(CalibrationBlocked):
        CalibrationAdmission(enabled=True, candidate_max_ues=candidate)


def test_flag_is_required_and_configuration_is_immutable():
    with pytest.raises(CalibrationBlocked):
        CalibrationAdmission(candidate_max_ues=5)
    gate = CalibrationAdmission()
    with pytest.raises(FrozenInstanceError):
        gate.enabled = True
    with pytest.raises(FrozenInstanceError):
        gate.verified_max_ues = 50
    with pytest.raises(TypeError):
        CalibrationAdmission(verified_max_ues=50)


@pytest.mark.parametrize("count", [True, False, -1, 501, 1000, 1.5, float("nan"), float("inf"), "5", None])
def test_invalid_or_over_application_budget_demand_never_admitted(count):
    with pytest.raises(CalibrationBlocked):
        admit(CalibrationAdmission(True, 500), count)


@pytest.mark.parametrize("change", [{"strategy": "static"}, {"strategy": "ai"}, {"strategy": None},
                                   {"profile_id": "custom"}, {"profile_id": None}])
def test_no_policy_or_arbitrary_workload_under_commissioning(change):
    with pytest.raises(CalibrationBlocked):
        admit(CalibrationAdmission(True, 5), 5, **change)
