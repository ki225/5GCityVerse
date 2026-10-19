"""Real HTTP/repository coverage; only external Pod reads and clocks are substituted."""
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from backend.onprem.application.topology import TopologyHistory, TopologyMonitor
from backend.onprem.evidence.topology import PodTopologyCollector
from test.api.native_shard_receipts import publish_clocked_round


def pods():
    names = ['amf','smf','pcf','nssf','nrf','udm','ausf']
    names += [f'{prefix}-{slice_id}' for prefix in ('gnb','upf','n6')
              for slice_id in ('embb','urllc','mmtc','v2x')]
    return {'items':[{'metadata':{'name':name+'-fixture','uid':name+'-uid',
        'labels':{'app.kubernetes.io/name':name}},
        'status':{'phase':'Running','conditions':[{'type':'Ready','status':'True'}]}} for name in names]}


def monitor(api, tmp_path, *, scoped=False):
    rid = publish_clocked_round(api.context.round_ledger) if scoped else None
    state = {'time':1_900_000_000.,'calls':0,'fail':False,'pods':pods()}
    def read():
        state['calls']+=1
        if state['fail']:
            raise ConnectionError('external-adapter-fixture')
        return deepcopy(state['pods'])
    instance=TopologyMonitor(PodTopologyCollector(read),TopologyHistory(tmp_path/'health.db'),
        api.context.round_ledger.summary_snapshot,clock=lambda:state['time'],monotonic=lambda:state['time'])
    api.context.topology_monitor=instance
    return instance,state,rid


def test_gets_share_one_15_second_sample_without_triggering_network_reads(api,tmp_path):
    m,state,_=monitor(api,tmp_path)
    assert m.poll_due() is True
    initial=api.client.get('/api/onprem/topology')
    assert initial.status_code==200 and initial.headers['cache-control']=='no-store'
    first=initial.json()
    assert first['intervalSeconds']==15 and first['fresh'] is True
    assert len(first['nodeStates'])==18 and all(n['status']=='running' for n in first['nodeStates'])
    for _ in range(10):
        assert api.client.get('/api/onprem/topology').json()['observedAt']==first['observedAt']
    assert state['calls']==1
    state['time']+=14.99
    assert m.poll_due() is False and state['calls']==1
    state['time']+=.01
    assert m.poll_due() is True and state['calls']==2
    assert api.client.get('/api/onprem/topology').json()['observedAt']!=first['observedAt']
    assert api.ue.requests==[] and api.coordinator.starts==[]


def test_unavailable_and_overdue_source_never_keep_green_or_renew_source_time(api,tmp_path):
    m,state,_=monitor(api,tmp_path);m.poll_due()
    original=api.client.get('/api/onprem/topology').json()['observedAt']
    state['time']+=30
    stale=api.client.get('/api/onprem/topology').json()
    assert stale['observedAt']==original and stale['fresh'] is False
    assert all(n['status']=='unknown' for n in stale['nodeStates']) and state['calls']==1
    state['fail']=True;m.poll_due()
    unavailable=api.client.get('/api/onprem/topology').json()
    assert unavailable['status']=='unavailable' and unavailable['fresh'] is False
    assert all(n['status']=='unknown' and n['observedAt'] is None for n in unavailable['nodeStates'])
    state['time']+=15;state['fail']=False;m.poll_due()
    assert all(n['status']=='running' for n in api.client.get('/api/onprem/topology').json()['nodeStates'])


def test_slice_and_combined_nf_health_are_based_on_each_actual_pod(api,tmp_path):
    m,state,_=monitor(api,tmp_path)
    state['pods']['items']=[p for p in state['pods']['items'] if p['metadata']['name']!='ausf-fixture']
    next(p for p in state['pods']['items'] if p['metadata']['name']=='upf-embb-fixture')['status']['conditions'][0]['status']='False'
    m.poll_due()
    rows=api.client.get('/api/onprem/topology').json()['nodeStates']
    assert next(n for n in rows if n['mapNodeId']=='upf' and n['slice']=='embb')['status']=='error'
    assert next(n for n in rows if n['mapNodeId']=='upf' and n['slice']=='urllc')['status']=='running'
    assert next(n for n in rows if n['mapNodeId']=='udm-ausf')['status']=='unknown'
    assert all(n['source']=='kubernetes-pod-readiness' and n['pods'] for n in rows)


def test_round_history_survives_restart_and_never_borrows_current_or_foreign_health(api,tmp_path):
    m,state,rid=monitor(api,tmp_path,scoped=True);m.poll_due()
    original=api.client.get('/api/onprem/topology').json()
    when=datetime.fromtimestamp(state['time']+1,timezone.utc).isoformat()
    query={'at':when,'roundId':rid,'generation':'18'}
    historical=api.client.get('/api/onprem/topology',params=query)
    assert historical.status_code==200 and historical.json()['mode']=='historical'
    assert historical.json()['nodeStates']==original['nodeStates']
    state['time']+=15;state['pods']['items']=[];m.poll_due()
    assert all(n['status']=='unknown' for n in api.client.get('/api/onprem/topology').json()['nodeStates'])
    assert api.client.get('/api/onprem/topology',params=query).json()['nodeStates']==original['nodeStates']
    api.context.topology_monitor=TopologyMonitor(None,m.history,api.context.round_ledger.summary_snapshot)
    assert api.client.get('/api/onprem/topology',params=query).json()['nodeStates']==original['nodeStates']
    before={**query,'at':datetime.fromtimestamp(state['time']-100,timezone.utc).isoformat()}
    assert api.client.get('/api/onprem/topology',params=before).json()['status']=='not_captured'
    assert api.client.get('/api/onprem/topology',params={**query,'generation':'19'}).status_code==400
    # Original round observation predates the new observer: never backfill it.
    obs=api.client.get(f'/api/onprem/scenario-rounds/{rid}/observability').json()
    assert 'nodeStates' in obs and all(n['status']=='unknown' for n in obs['nodeStates'])


@pytest.mark.parametrize('query',[{'at':'bad'}, {'force':'true'},
    {'at':'2026-10-19T00:00:00','roundId':'foreign','generation':'1'},
    {'at':'2026-10-19T00:00:00Z','roundId':'foreign','generation':'1'}])
def test_topology_endpoint_rejects_bad_or_foreign_history_and_all_writes(api,query):
    assert api.client.get('/api/onprem/topology',params=query).status_code==400
    assert api.client.post('/api/onprem/topology',json={}).status_code==405
