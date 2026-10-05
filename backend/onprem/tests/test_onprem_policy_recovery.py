from copy import deepcopy
from datetime import datetime
import json

import pytest

from backend.onprem.policy.policy import OfficialN5Adapter, PolicyBlocked
from backend.onprem.policy.policy_recovery import validate_official_log_chain, finalize_official_log_cleanup


def fixture():
    epoch=lambda s:datetime.fromisoformat('2026-09-27T21:34:'+s+'+00:00').timestamp()
    callback='http://af:9082/notifications/action/'+'f'*64
    record={'id':'action','state':'outcome_unknown','uri':None,'createdAt':epoch('20'),
            'binding':{'supi':'imsi-001','ip':'10.1.0.1'},'request':{'ascReqData':{'notifUri':callback}},
            'baseline':{'native':{'smf':{'Supi':'imsi-001','PDUSessionID':'1'}}}}
    lines=['2026-09-27T20:00:00Z startup',
           '2026-09-27T21:34:21Z Session Binding Success - UeIpv4[10.1.0.1], UeIpv6[]',
           '2026-09-27T21:34:22Z App Session Id[imsi-001-17] Create',
           '2026-09-27T21:34:23Z | 201 | 127.0.0.1 | POST    | /npcf-policyauthorization/v1/app-sessions | |',
           '2026-09-27T21:34:24Z Send App Session Termination Failed[Post "'+callback+'": http2: frame too large]',
           '2026-09-27T21:34:25Z | 204 | 10.0.0.1 | POST    | /npcf-smpolicycontrol/v1/sm-policies/imsi-001-1/delete | |']
    return record,'\n'.join(lines),epoch


@pytest.mark.parametrize('change',['coverage','callback','binding','duplicate','order','missing','supi'])
def test_incomplete_mismatched_or_ambiguous_logs_rejected(change):
    record,logs,_=fixture()
    if change=='coverage':logs='\n'.join(logs.splitlines()[1:])
    if change=='callback':logs=logs.replace('f'*64,'e'*64)
    if change=='binding':logs=logs.replace('10.1.0.1','10.1.0.2')
    if change=='duplicate':logs+='\n'+logs.splitlines()[2]
    if change=='order':logs=logs.replace('21:34:22','21:34:29')
    if change=='missing':logs='\n'.join(logs.splitlines()[:-1])
    if change=='supi':logs=logs.replace('imsi-001-17','imsi-002-17')
    with pytest.raises(PolicyBlocked):validate_official_log_chain(record,logs)


class Journal:
    def __init__(self,record):self.record=deepcopy(record)
    def get(self,_):return deepcopy(self.record)
    def transition(self,action,expected,state,**fields):
        assert self.record['state'] in expected
        self.record.update(state=state,**fields)
        return self.record


@pytest.mark.parametrize('fault',[None,'epoch','native','app404','sm404','truncated'])
def test_finalization_only_after_actual_collectors_and_dual_absence(fault):
    record,logs,epoch=fixture()
    identity={'podUid':'original','imageId':'sha256:fixed','startedAt':'2026-09-27T20:00:00Z'}
    current={**identity,'restartCount':0,'logs':logs,'completeCurrentContainerLogs':True}
    if fault=='epoch':current['podUid']='replacement'
    if fault=='truncated':current['completeCurrentContainerLogs']=False
    calls=[]
    def transport(method,url,body,token):
        calls.append((method,url))
        is_app='/app-sessions/' in url
        if fault==('app404' if is_app else 'sm404'):return 200,{},b'{}'
        return 404,{},json.dumps({'cause':'APPLICATION_SESSION_CONTEXT_NOT_FOUND' if is_app else 'CONTEXT_NOT_FOUND'}).encode()
    journal=Journal(record)
    adapter=OfficialN5Adapter(journal,'http://pcf:8080/npcf-policyauthorization/v1','http://af:9082',transport=transport,clock=lambda:epoch('30'))
    def native(value,started):
        assert value['id']=='action' and started==epoch('30')
        return fault!='native'
    if fault:
        with pytest.raises(PolicyBlocked):finalize_official_log_cleanup(adapter,'action',identity,lambda:deepcopy(current),native)
        assert journal.record['state']=='outcome_unknown' and journal.record['uri'] is None
    else:
        value=finalize_official_log_cleanup(adapter,'action',identity,lambda:deepcopy(current),native)
        assert value['state']=='released' and value['uri'].endswith('/imsi-001-17')
        assert value['callbackRecoveryPassed'] is False
        assert len(calls)==2 and all(method=='GET' for method,_ in calls)
        assert 'f'*64 not in json.dumps(value['recoveryEvidence'])
