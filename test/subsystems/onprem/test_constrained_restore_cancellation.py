"""A cancelled forward loop must still finish exact owned QER restitution."""
from types import SimpleNamespace

import pytest

from backend.onprem.agents.native_runtime import NativeAdaptiveRuntime
from backend.onprem.agents.contracts import AgentLoopBlocked
from backend.onprem.validation import constrained as fixture
from backend.onprem.validation import controller as controller


@pytest.mark.parametrize('owner_changed', [False, True])
def test_restore_after_forward_cancellation_keeps_owner_fence(monkeypatch, owner_changed):
    claim = dict(requestId='owned-request', roundId='owned-round', generation=96)
    current = {**claim, 'actions': [dict(kind='adaptive_qer_cleanup', cleanupVerified=True,
               reconciliationRequired=False, policyActionIds=['model-action'])]}
    monkeypatch.setattr(fixture, 'constrained_claim_for_snapshot', lambda *_a, **_kw: claim)
    monkeypatch.setattr(fixture, 'read_constrained_receipt', lambda *_: {
        'state': 'inner_restored', 'modelPolicyActionIds': ['model-action']})
    calls = []
    def restore(*_args, check_cancel, **_kwargs):
        check_cancel()
        calls.append('first-owned-fence')
        if owner_changed: current['generation'] = 97
        check_cancel()
        calls.append('second-owned-fence')
        return {'originalRestored': True}
    monkeypatch.setattr(controller, 'restore_constrained_fixture', restore)
    runtime = NativeAdaptiveRuntime.__new__(NativeAdaptiveRuntime)
    runtime.journal_path = '/private/journal.db'
    runtime.fixture_quarantine_registry = '/private/quarantine.json'
    runtime.fixture_config_sha256 = 'a' * 64
    runtime.qer_provider = object()
    def cancelled_forward():
        raise AssertionError('forward loop already cancelled')
    coordinator = SimpleNamespace(ledger=SimpleNamespace(current=lambda: current),
                                  _check_cancel=cancelled_forward)
    if owner_changed:
        with pytest.raises(AgentLoopBlocked, match='owner changed'):
            runtime.restore_constrained(coordinator, claim)
        assert calls == ['first-owned-fence']
    else:
        assert runtime.restore_constrained(coordinator, claim) == {'originalRestored': True}
        assert calls == ['first-owned-fence', 'second-owned-fence']
