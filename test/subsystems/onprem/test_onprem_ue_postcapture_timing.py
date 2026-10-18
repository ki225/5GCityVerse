"""Post-capture diagnostics preserve the existing freshness and zero-mutation contract."""
import asyncio
from copy import deepcopy
from datetime import datetime, timezone
import json
from types import SimpleNamespace

import pytest

from backend.onprem.runtime import ue, kubeadm


def stamp(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def run_zero(monkeypatch, *, slow=True, logger_fails=False, bad_namespace=False):
    now = [1000.0]
    captured = []
    calls = []
    class Sink:
        def warning(self, template, text):
            if logger_fails: raise OSError("private-log-sink-failure")
            captured.append(json.loads(text))
    monkeypatch.setattr(ue, "logger", Sink())
    monkeypatch.setattr(ue, "time", SimpleNamespace(time=lambda: now[0], monotonic=lambda: now[0]))
    monkeypatch.setattr(kubeadm, "time", SimpleNamespace(time=lambda: now[0]))
    desired = dict.fromkeys(ue.SLICES, 0)
    generation = dict(generation=7, desired=desired, allocation=[], created=0, result={"status": "stopped"})
    saved = []
    store = SimpleNamespace(current=lambda: deepcopy(generation), assert_no_active_exceptional=lambda: None,
                            save=lambda value: saved.append(deepcopy(value)))
    evidence = dict(generation=7, observedAt=stamp(1000), sources={
        name: dict(available=True, source="native", observedAt=stamp(995 if name == "amf" else 1000))
        for name in ue.SOURCES}, ues=[], gnb={})
    evidence["sources"]["smf"]["inventoryComplete"] = True
    driver = kubeadm.KubeadmDriver("test-kubeadm", "test-namespace")
    def kubectl(*args, **kwargs):
        assert args[0] == "get" and not kwargs
        calls.append(args)
        if len(calls) > 1 and slow: now[0] += 5.5
        return {"metadata": {"labels": {} if bad_namespace else {"cityverse.io/platform": "kubeadm"}}} if args[1] == "namespace" else {"items": []}
    driver.kubectl = kubectl
    controller = ue.UEController(store, adapter=SimpleNamespace(observe=lambda _: deepcopy(evidence)), driver=driver)
    controller._assert_startup_not_quarantined = lambda: None
    result = asyncio.run(controller.reconcile())
    return result, captured, calls, evidence, saved


def test_actual_zero_path_has_three_metadata_gets_and_exposes_postcapture_amf_staleness(monkeypatch):
    result, logs, calls, evidence, saved = run_zero(monkeypatch)
    assert [row[:2] for row in calls] == [("get", "pods"), ("get", "namespace"), ("get", "pods")]
    assert result["status"] == "verification_unavailable"
    assert result["errors"] == ["amf identity evidence is unavailable or stale"]
    assert evidence["observedAt"] == stamp(1000) and evidence["sources"]["amf"]["observedAt"] == stamp(995)
    assert logs == [dict(phase="before_evaluate", driverReconcileElapsedMs=11000, captureEndAgeMs=11000,
        sourceAgeMs=dict(ue=11000, amf=16000, smf=11000, upf=11000, traffic=11000), maximumSourceAgeMs=16000)]
    assert saved[-1]["errors"] == result["errors"]


def test_logging_failure_does_not_hide_original_stale_source_failure(monkeypatch):
    result, logs, calls, _, _ = run_zero(monkeypatch, logger_fails=True)
    assert not logs and len(calls) == 3
    assert result["errors"] == ["amf identity evidence is unavailable or stale"]


def test_timing_uses_only_fixed_numeric_whitelist_and_never_private_payload(monkeypatch):
    logged = []
    monkeypatch.setattr(ue, "logger", SimpleNamespace(warning=lambda template, text: logged.append(json.loads(text))))
    monkeypatch.setattr(ue, "time", SimpleNamespace(time=lambda: 1000))
    evidence = dict(observedAt=stamp(999), secret="private-body", sources={
        "amf": dict(observedAt=stamp(998), source="secret-url", token="secret-token"),
        "foreign-private-source": dict(observedAt=1), "smf": dict(observedAt="malformed-private-body")})
    ue._postcapture_timing(evidence, 12.4, "before_evaluate")
    assert logged[0]["sourceAgeMs"]["amf"] == 2000 and logged[0]["sourceAgeMs"]["smf"] is None
    assert set(logged[0]["sourceAgeMs"]) == set(ue.SOURCES)
    assert "private" not in json.dumps(logged) and "secret" not in json.dumps(logged)


def test_unknown_phase_and_invalid_numeric_values_cannot_escape_diagnostic_sink(monkeypatch):
    logged = []
    monkeypatch.setattr(ue, "logger", SimpleNamespace(warning=lambda template, text: logged.append(json.loads(text))))
    monkeypatch.setattr(ue, "time", SimpleNamespace(time=lambda: 1000))
    ue._postcapture_timing({}, float("nan"), "before_evaluate")
    ue._postcapture_timing({}, 0, "private-phase")
    assert len(logged) == 1 and logged[0]["driverReconcileElapsedMs"] is None


def test_reconcile_exception_is_preserved_when_timing_logger_also_fails(monkeypatch):
    result, logs, calls, _, _ = run_zero(monkeypatch, slow=False, logger_fails=True, bad_namespace=True)
    assert len(calls) == 2 and logs == []
    assert result["errors"] == ["Namespace has not passed kubeadm platform preflight"]
