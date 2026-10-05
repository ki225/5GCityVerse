"""Display projection routes never replace full evidence or mutate its journal."""
from copy import deepcopy
from types import SimpleNamespace

from starlette.testclient import TestClient

from backend.onprem.api import server as onprem_server
from backend.onprem.scenarios.calibration import CalibrationAdmission
from backend.onprem.scenarios.rounds import idle_snapshot


def test_explicit_summary_preserves_truth_and_full_endpoint(monkeypatch):
    full = idle_snapshot()
    full['capabilities'] = {'start': True, **CalibrationAdmission(True, 5).capabilities()}
    full['observedAt'] = '2026-09-27T23:43:42+00:00'
    full['actions'] = [{'id': 'a', 'kind': 'traffic_window', 'requested': True, 'accepted': False,
                        'installed': False, 'effectVerified': False, 'token': 'private-worker-token',
                        'jobs': [{'private': True}], 'bindings': [{'private': True}],
                        'reports': [{'direction': 'ul', 'receivedMbps': 1.0,
                                     'client': {'raw': True}, 'server': {'raw': True}}]}]
    original = deepcopy(full)
    async def snapshot():
        return deepcopy(full)
    monkeypatch.setattr(onprem_server, 'round_coordinator', SimpleNamespace(snapshot=snapshot))
    monkeypatch.setattr(onprem_server, 'runtime_policy_clear', lambda: True)
    monkeypatch.setattr(onprem_server, 'application_shutting_down', False)
    client = TestClient(onprem_server.app)
    assert client.get('/api/onprem/scenario-rounds/current').json() == original
    assert client.get('/api/onprem/scenario-rounds/current?view=full').json() == original
    summary = client.get('/api/onprem/scenario-rounds/current?view=summary').json()
    assert summary['viewSchema'] == 'cityverse.round-summary/v1'
    for key in ('sequence', 'observedAt', 'capabilities', 'stage', 'executionOutcome'):
        assert summary[key] == original[key]
    assert not {'token', 'jobs', 'bindings'} & summary['actions'][0].keys()
    assert summary['actions'][0]['reports'] == [{'direction': 'ul', 'receivedMbps': 1.0}]
    assert full == original
    assert client.get('/api/onprem/scenario-rounds/current?view=unknown').status_code == 400
