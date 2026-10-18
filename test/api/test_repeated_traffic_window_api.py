from copy import deepcopy
import pytest

from backend.onprem.traffic.workload import WorkloadContractError,plan_for_stage,workload_metadata
from test.api.native_shard_receipts import publish_clocked_round


@pytest.mark.parametrize('fault',[None,'pending','orphan','reused_shard','changed_rate','baseline_incomplete'])
def test_next_ai_measurement_preserves_all_completed_windows_via_api(api,fault):
    ledger=api.context.round_ledger
    rid=publish_clocked_round(ledger,result_windows=2)
    snapshot=api.client.get('/api/onprem/scenario-rounds/current').json()
    assert snapshot['roundId']==rid
    assert len([a for a in snapshot['actions'] if a['kind']=='traffic_aggregate'])==3
    if fault is None:
        assert plan_for_stage(snapshot)==workload_metadata(snapshot['perUe'])
        return
    actions=deepcopy(snapshot['actions'])
    windows=[a for a in actions if a['kind']=='traffic_window' and a['stage']=='measuring_result']
    aggregates=[a for a in actions if a['kind']=='traffic_aggregate' and a['stage']=='measuring_result']
    if fault=='pending':windows[-1]['accepted']=False
    elif fault=='orphan':aggregates[-1]['shardActionIds'].pop()
    elif fault=='reused_shard':aggregates[-1]['shardActionIds'][0]=aggregates[0]['shardActionIds'][0]
    elif fault=='changed_rate':windows[-1]['offeredBySupi'][windows[-1]['bindings'][0]['supi']]+=1
    elif fault=='baseline_incomplete':next(a for a in actions if a['kind']=='traffic_window')['accepted']=False
    ledger.update(rid,snapshot['sequence'],{'actions':actions})
    observed=api.client.get('/api/onprem/scenario-rounds/current')
    assert observed.status_code==200
    with pytest.raises(WorkloadContractError):plan_for_stage(observed.json())
