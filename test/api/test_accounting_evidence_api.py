import pytest

from backend.onprem.capacity.performance import sharded_capacity_windows
from backend.onprem.scenarios.contracts import RoundConflict
from test.api.native_shard_receipts import publish_clocked_round


@pytest.mark.parametrize('fault',[None,'missing_pair','foreign_boot','raw_exit','altered_projection','no_closure'])
def test_kernel_accounting_round_receipts_via_api(api,fault):
    ledger=api.context.round_ledger
    if fault in ('missing_pair','foreign_boot'):
        with pytest.raises(RoundConflict,match='accounting observation'):
            publish_clocked_round(ledger,fault=fault)
        response=api.client.get('/api/onprem/scenario-rounds/current')
        assert response.status_code==200
        assert response.json()['executionOutcome'] is None
        assert not any(a.get('accepted') for a in response.json()['actions'] if a['kind']=='traffic_window')
        return
    rid=publish_clocked_round(ledger,fault=fault)
    response=api.client.get('/api/onprem/scenario-rounds/current')
    assert response.status_code==200
    snapshot=response.json();assert snapshot['roundId']==rid
    if fault:
        with pytest.raises(ValueError):sharded_capacity_windows(snapshot,expected_ues=50)
    else:
        windows=sharded_capacity_windows(snapshot,expected_ues=50)
        assert set(windows)=={'measuring_baseline','measuring_result'}
        assert all(len(w[2])==100 for w in windows.values())
        assert all(w[1]['accountingObservation']['clockSource']=='CLOCK_BOOTTIME' for w in windows.values())


@pytest.mark.parametrize('fault',[None,'different_cleanup','unverified_cleanup','stale_traffic_visible'])
def test_terminal_http_capture_retains_native_and_private_evidence_gates(api,fault):
    """A stable API result is usable; it still cannot stand in for real AI/QER evidence."""
    from copy import deepcopy
    from backend.onprem.traffic.workload import workload_metadata
    from scripts.onprem.verify_ai100_e2e import verify
    ledger=api.context.round_ledger
    rid=publish_clocked_round(ledger)
    current=ledger.current()
    current=ledger.update(rid,current['sequence'],dict(stage='cleaning',executionOutcome='passed'))
    ledger.complete(rid,current['sequence'],dict.fromkeys(
        ('trafficStopped','policiesAbsent','rulesRestored','uesReleased','podsAbsent'),True))
    result=api.client.get('/api/onprem/scenario-rounds/current').json()
    cleanup=api.client.get('/api/onprem/scenario-rounds/current').json()
    assert result==cleanup and result['cleanupStatus']=='verified'
    rendered={'alerts':[],'evidence':[dict(roundId=rid,generation=str(result['generation']),
        sequence=str(result['sequence']),policyRevision='0',observedAt=result['observedAt'],stage='completed',
        fresh='false',visibleMeasurements='0',trafficVisible='false',
        **dict.fromkeys(('allocated','registered','pduEstablished','trafficVerified'),'50'))],
        'outcome':[dict(executionOutcome='passed',cleanupStatus='verified')]}
    if fault=='different_cleanup':cleanup['sequence']+=1
    if fault=='unverified_cleanup':cleanup['cleanupStatus']='pending'
    if fault=='stale_traffic_visible':rendered['evidence'][0]['trafficVisible']='true'
    request=dict(requestId=result['requestId'],strategy='ai',baselineUes=0,events=result['allocation']['events'])
    intent={'request':request,'status':202,'response':{'roundId':rid}}
    metadata=workload_metadata(result['perUe'])
    fields=('profileId','comparisonFingerprint','budgetKbpsPerDirection','requestedUplinkKbps','requestedDownlinkKbps',
            'requestedCombinedKbps','appliedUplinkKbps','appliedDownlinkKbps','appliedCombinedKbps')
    workload={'workload':[{**{k:str(metadata[k]) for k in fields},'qosEffectClaimed':'false'}]}
    expected=('Adaptive commissioning' if fault is None else 'Rendered AI result' if fault=='stale_traffic_visible'
              else 'AI result or submitted intent')
    with pytest.raises(ValueError,match=expected):
        verify(result,rendered,cleanup,intent,[],[],workload,expected_ues=50)
