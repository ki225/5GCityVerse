"""Pure journal-plan tests: no new runtime capability or live resources."""
from copy import deepcopy

import pytest

from backend.onprem.scenarios.round_workload import (
    WorkloadContractError, applied_rates, plan_for_stage, validate_record_workload, workload_metadata,
)
from backend.onprem.tests.test_onprem_workload_plan import binding, SCENARIOS


def snapshot(count=5):
    rows=[binding(i,list(SCENARIOS)[i%len(SCENARIOS)]) for i in range(count)]
    return {"stage":"measuring_baseline", "perUe":rows, "actions":[], "strategy":"none"}


def record(state):
    plan=plan_for_stage(state)
    return {"id":"window", "kind":"traffic_window", "mode":"batch", "stage":"measuring_baseline",
            "workload":plan, "bindings":[{"supi":r["supi"],"slice":r["slice"]} for r in state["perUe"]],
            "offeredBySupi":applied_rates(plan), "aggregateKbps":plan["appliedUplinkKbps"],
            "accepted":True, "installed":True, "cleanupVerified":True, "effectVerified":True}


@pytest.mark.parametrize('count',[0,5,10,25,50])
def test_bounded_integer_mixed_plan_and_explicit_cap(count):
    state=snapshot(count); original=deepcopy(state)
    plan=plan_for_stage(state)
    assert state==original
    assert len(plan['perUe'])==count
    assert plan['appliedUplinkKbps']==plan['appliedDownlinkKbps']<=10000
    assert plan['requestedCombinedKbps']==2*plan['requestedUplinkKbps']
    assert plan['appliedCombinedKbps']==2*plan['appliedUplinkKbps']
    assert plan['qosEffectClaimed'] is False
    assert bool(plan['capReason'])==(plan['requestedUplinkKbps']>10000)
    assert all(type(r['appliedKbps']) is int and 0<r['appliedKbps']<=r['requestedKbps'] for r in plan['perUe'])
    item=record(state);state['actions']=[item];state['stage']='measuring_result'
    assert plan_for_stage(state)==plan


def test_comparison_plan_ignores_strategy_native_transients_but_not_assignment():
    state=snapshot();plan=plan_for_stage(state)
    for strategy in ('none','static','ai'):
        other=deepcopy(state);other.update(strategy=strategy,roundId='different',generation=999)
        for row in other['perUe']:row.update(podUid='different',sessionId='7')
        assert plan_for_stage(other)==plan
    other=deepcopy(state);other['perUe'][0].update(scenario='concert')
    assert plan_for_stage(other)['comparisonFingerprint']!=plan['comparisonFingerprint']


def test_population_reordering_is_canonical_but_frozen_metadata_reordering_rejected():
    state=snapshot();item=record(state)
    state['perUe'].reverse()
    assert workload_metadata(state['perUe'])==item['workload']
    item['workload']['perUe'].reverse()
    with pytest.raises(WorkloadContractError):validate_record_workload(item,state,allow_legacy=False)


@pytest.mark.parametrize('field,value',[
    ('profileId','untrusted'),('schemaVersion','other'),('budgetKbpsPerDirection',9999),
    ('comparisonFingerprint','0'*64),('requestedUplinkKbps',1),('appliedDownlinkKbps',1),
    ('capReason',None),('qosEffectClaimed',True),('extra','untrusted')])
def test_mutated_metadata_rejected_before_recovery(field,value):
    state=snapshot();item=record(state);item['workload'][field]=value
    with pytest.raises(WorkloadContractError):validate_record_workload(item,state,allow_legacy=False)


@pytest.mark.parametrize('mutation',['rate','rate_bool','total','binding','duplicate','owner','secondplan','missing'])
def test_worker_or_round_mutations_rejected(mutation):
    state=snapshot();item=record(state)
    if mutation=='rate':item['offeredBySupi'][state['perUe'][0]['supi']]+=1
    if mutation=='rate_bool':item['offeredBySupi'][state['perUe'][0]['supi']]=True
    if mutation=='total':item['aggregateKbps']+=1
    if mutation=='binding':item['bindings'][0]['slice']='v2x'
    if mutation=='duplicate':item['bindings'][1]=item['bindings'][0]
    if mutation=='owner':state['perUe'][0]['scenario']='concert'
    if mutation=='missing':del item['workload']
    if mutation=='secondplan':
        prior=deepcopy(item);prior['workload']['profileId']='old';state['actions']=[prior]
    with pytest.raises(WorkloadContractError):validate_record_workload(item,state,allow_legacy=False)


def test_missing_legacy_plan_is_cleanup_only_and_not_backfilled():
    state=snapshot();item=record(state);del item['workload'];before=deepcopy(item)
    assert validate_record_workload(item,state,allow_legacy=True) is None
    assert item==before
    state.update(stage='measuring_result',actions=[item])
    with pytest.raises(WorkloadContractError):plan_for_stage(state)


@pytest.mark.parametrize('mutation',['no_baseline','duplicate','pending','unaccepted','uninstalled','unverified','restage','rebaseline'])
def test_result_requires_one_completed_frozen_baseline(mutation):
    state=snapshot();item=record(state);state.update(stage='measuring_result',actions=[item])
    if mutation=='no_baseline':state['actions']=[]
    if mutation=='duplicate':state['actions']+=[deepcopy(item)]
    if mutation=='pending':item['cleanupVerified']=False
    if mutation=='unaccepted':item['accepted']=False
    if mutation=='uninstalled':item['installed']=False
    if mutation=='unverified':item['effectVerified']=False
    if mutation=='restage':item['stage']='measuring_result'
    if mutation=='rebaseline':state['stage']='measuring_baseline'
    with pytest.raises(WorkloadContractError):plan_for_stage(state)


@pytest.mark.parametrize('count', [100, 500])
def test_result_requires_exact_completed_shard_union(count):
    state = snapshot(count)
    plan = plan_for_stage(state)
    rates = applied_rates(plan)
    windows = []
    for index, start in enumerate(range(0, count, 50)):
        rows = state['perUe'][start:start+50]
        selected = {row['supi']: rates[row['supi']] for row in rows}
        windows.append({'id': f'shard-{index}', 'kind': 'traffic_window', 'mode': 'batch',
                        'stage': 'measuring_baseline', 'workload': deepcopy(plan),
                        'bindings': [{'supi': row['supi'], 'slice': row['slice']} for row in rows],
                        'offeredBySupi': selected, 'aggregateKbps': sum(selected.values()),
                        'shardIndex': index, 'shardCount': count // 50,
                        'accepted': True, 'installed': True, 'cleanupVerified': True,
                        'effectVerified': True})
    aggregate = {'kind': 'traffic_aggregate', 'stage': 'measuring_baseline',
                 'shardActionIds': [w['id'] for w in windows], 'flowCount': 2 * count,
                 'source': 'native-iperf3-receiver', 'effectiveStartedAt': 100,
                 'effectiveFinishedAt': 110, 'accepted': True,
                 'cleanupVerified': True, 'effectVerified': True}
    state.update(stage='measuring_result', actions=[*windows, aggregate])
    assert plan_for_stage(state) == plan
    for fault in ('missing', 'duplicate', 'wrong_index', 'unaccepted'):
        broken = deepcopy(state)
        if fault == 'missing': broken['actions'][1]['bindings'].pop()
        elif fault == 'duplicate': broken['actions'][1]['bindings'][0] = broken['actions'][0]['bindings'][0]
        elif fault == 'wrong_index': broken['actions'][1]['shardIndex'] = 0
        else: broken['actions'][1]['accepted'] = False
        with pytest.raises(WorkloadContractError): plan_for_stage(broken)
