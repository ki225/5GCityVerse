"""Delivery quality is distinct from execution and never changes admission."""
import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest
from starlette.requests import Request

from backend.onprem.policy.capacity_verdict import capacity_verdict
from backend.onprem.scenarios.round_summary import project_round_summary
from backend.onprem.tests.test_onprem_capacity_performance import snapshot, report, revise_receiver, sides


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


@pytest.mark.parametrize('stage,cleanup', [('results_ready','not_started'),('cleaning','pending'),('cleaning','blocked'),('completed','verified')])
def test_complete_historical_quality_independent_of_cleanup_and_wall_age(stage,cleanup):
    value=completed();value.update(stage=stage,cleanupStatus=cleanup,observedAt='2000-01-01T00:00:00Z')
    before=deepcopy(value);verdict=capacity_verdict(value)
    assert verdict['status']=='passed' and verdict['flowCount']==8
    assert verdict['provenance']['observedAt']=='2000-01-01T00:00:00Z'
    assert verdict['provenance']['currentNetworkStateClaimed'] is False
    assert verdict['promotionEligible'] is verdict['qosEffectClaimed'] is False
    assert value==before


def test_failed_execution_and_blocked_cleanup_not_reclassified_by_quality():
    value=lossy();value.update(stage='cleaning',executionOutcome='failed',cleanupStatus='blocked',
                             errors=['original failed probe'])
    before=deepcopy(value)
    assert capacity_verdict(value)['status']=='failed'
    assert value==before


def test_pending_is_distinct_from_invalid_missing_result():
    value=completed();value['stage']='measuring_result'
    assert capacity_verdict(value)['reason']=='measurements_not_ready'
    value['stage']='results_ready';value['actions']=value['actions'][:1]
    verdict=capacity_verdict(value)
    assert verdict['status']=='unavailable' and verdict['reason']=='evidence_invalid_or_incomplete'


@pytest.mark.parametrize('fault',['unaccepted','wrong_binding','wrong_job','missing_raw','forged_verdict'])
def test_results_ready_uses_existing_raw_audit_not_stage_or_supplied_pass(fault):
    value=lossy();value.update(stage='results_ready',cleanupStatus='not_started')
    if fault=='unaccepted':value['actions'][0]['accepted']=False
    elif fault=='wrong_binding':value['actions'][0]['reports'][0]['binding']['supi']='foreign'
    elif fault=='wrong_job':value['actions'][0]['jobs'][0]['port']+=10
    elif fault=='missing_raw':value['actions'][0]['reports'][0].pop('client')
    else:value['performance']={'status':'passed'}
    verdict=capacity_verdict(value)
    assert verdict['status']==('failed' if fault=='forged_verdict' else 'unavailable')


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
    import backend.onprem.api.server as server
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
