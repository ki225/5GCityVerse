"""Delivery quality is distinct from execution and never changes admission."""
import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest
from starlette.requests import Request

from backend.onprem_capacity_verdict import capacity_verdict
from backend.onprem_round_summary import project_round_summary
from backend.tests.test_onprem_capacity_performance import snapshot, report, revise_receiver, sides


def completed():
    value = snapshot(2)
    value.update(stage='completed', executionOutcome='passed', cleanupStatus='verified')
    return value


def lossy():
    value = completed()
    flow = report(value, 'dl', 1)
    _, sender = sides(flow)
    revise_receiver(flow, lost=int(sender['end']['sum_sent']['packets'] * .06))
    return value


def test_lifecycle_success_can_have_failed_delivery_without_mutating_evidence():
    value = lossy()
    original = deepcopy(value)
    verdict = capacity_verdict(value)
    assert value == original and value['executionOutcome'] == 'passed'
    assert verdict['status'] == 'failed' and verdict['failedFlowCount'] == 1
    assert verdict['flowCount'] == 8 and verdict['failedFlows'][0]['receiverLossPercent'] > 5
    assert not verdict['promotionEligible'] and not verdict['qosEffectClaimed']
    assert verdict['provenance']['sequence'] == value['sequence']
    assert verdict['provenance']['observedAt'] == value.get('observedAt')
    assert verdict['provenance']['historical'] and not verdict['provenance']['currentNetworkStateClaimed']


def test_valid_delivery_passes_separately():
    verdict = capacity_verdict(completed())
    assert verdict['status'] == 'passed' and verdict['failedFlows'] == []


@pytest.mark.parametrize('mutation', [
    lambda s: s.update(stage='measuring_result'),
    lambda s: s.update(strategy='static'),
    lambda s: s.update(actions=[]),
    lambda s: s['actions'][0]['reports'][0].pop('client'),
])
def test_unfinished_unsupported_or_invalid_is_unavailable(mutation):
    value = completed()
    mutation(value)
    verdict = capacity_verdict(value)
    assert verdict['status'] == 'unavailable'
    assert verdict['flowCount'] == verdict['failedFlowCount'] == 0


def test_summary_recomputes_raw_evidence_not_supplied_verdict():
    value = lossy()
    value['performance'] = {'status': 'passed'}
    assert project_round_summary(value)['performance'] == capacity_verdict(value)
    assert project_round_summary(value)['performance']['status'] == 'failed'


def test_summary_api_derives_verdict_without_mutating_full_snapshot(monkeypatch):
    import backend.onprem_server as server
    value = lossy()
    monkeypatch.setattr(server, 'round_coordinator', None)
    monkeypatch.setattr(server, 'round_ledger', SimpleNamespace(current=lambda: deepcopy(value)))
    async def request(view):
        return await server.scenario_round_current(Request({'type': 'http', 'query_string': ('view=' + view).encode()}))
    full = json.loads(asyncio.run(request('full')).body)
    summary = json.loads(asyncio.run(request('summary')).body)
    assert 'performance' not in full
    assert summary['performance'] == capacity_verdict(value)
    assert full['executionOutcome'] == summary['executionOutcome'] == 'passed'
