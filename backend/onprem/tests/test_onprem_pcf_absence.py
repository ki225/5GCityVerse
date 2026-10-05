from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from backend.onprem.policy.pcf_absence import PcfRoundAbsence, scope_for_round
from backend.onprem.scenarios.rounds import idle_snapshot


def snapshot():
    row = {'supi':'imsi-208930100000006', 'sessionId':'7', 'podUid':'ue-pod', 'smContextRef':'urn:uuid:actual-context'}
    return {'roundId':'test-round', 'generation':8, 'allocation':{'total':1}, 'perUe':[row],
            'actions':[{'kind':'ue_allocation','accepted':True,'generation':8}],
            'connectivityEvidence':{'source':'native-ue-controller','roundId':'test-round',
                                    'generation':8,'identities':[deepcopy(row)]}}


def pod(container, app):
    return {'metadata':{'name':app+'-test','namespace':'test-onprem','uid':container+'-uid',
                        'labels':{'app.kubernetes.io/name':app,'nf':container}},
            'status':{'phase':'Running','podIP':'10.0.0.8' if container=='pcf' else '10.0.0.9',
                      'containerStatuses':[{'name':container,'ready':True,'containerID':'containerd://'+container,
                      'imageID':'test/image@sha256:'+'a'*64,'restartCount':0,
                      'state':{'running':{'startedAt':'1970-01-01T00:00:01Z'}}}]}}


class Transport:
    def __init__(self):
        self.pods = [pod('pcf','free5gc-pcf'), pod('callback','cityverse-af-callback')]
        self.calls = []
        self.change = lambda p: None
        self.change_rows = lambda rows: None
        self.clock = 100.

    def run(self, args, **kwargs):
        self.calls.append((args,kwargs))
        assert 0 < kwargs['timeout'] <= 10
        if 'exec' not in args:
            if len(self.calls)>1: self.change(self.pods)
            return SimpleNamespace(returncode=0,stdout=json.dumps({'items':deepcopy(self.pods)}))
        code = args[-1]
        prefix = code.split('import concurrent.futures',1)[0]
        env = {}
        exec(prefix,{},env)  # Test-only fixed literal assignments, no network code.
        assert env['BASE']=='http://10.0.0.8:8080'
        rows = [{'path':p,'status':200 if '/npcf-oam/' in p else 404,
                 'body':[] if '/npcf-oam/' in p else {'cause':'CONTEXT_NOT_FOUND'},
                 'observedAt':100.} for p in env['PATHS']]
        self.change_rows(rows)
        return SimpleNamespace(returncode=0,stdout=json.dumps(rows))

    def reader(self):
        return PcfRoundAbsence(SimpleNamespace(namespace='test-onprem',context='kubeadm-test',runner=self.run),
                               snapshot,clock=lambda:self.clock,monotonic=lambda:100.)


def test_actual_id_routes_and_incarnation_bound_get_only():
    t=Transport(); result=t.reader()()
    assert result['available'] and result['knownRoundAbsent'] and result['nativeAbsenceObserved']
    assert result['globalSmInventoryComplete'] is False
    assert result['knownSmQueries']==result['amQueries']==1
    assert result['observations'][1]['path'].endswith('imsi-208930100000006-7')
    assert len(t.calls)==3
    assert all(not set(args)&{'patch','delete','apply','POST','DELETE'} for args,_ in t.calls)


@pytest.mark.parametrize('index',[0,1])
def test_residual_is_not_absence(index):
    t=Transport()
    def change(rows):
        rows[index]['status']=200
        rows[index]['body']=[{'PolicyAssociationID':'actual'}] if index==0 else {'context':{}}
    t.change_rows=change
    result=t.reader()()
    assert result['available'] is True and result['knownRoundAbsent'] is False


@pytest.mark.parametrize('fault',['wrong404','html404','missing','duplicate','foreignpath','stale','future','boolstatus','nonfinite'])
def test_bad_response_fails_closed(fault):
    t=Transport()
    def change(rows):
        if fault=='wrong404': rows[1]['body']={'cause':'OTHER'}
        elif fault=='html404': rows[1]['body']='Not Found'
        elif fault=='missing': rows.pop()
        elif fault=='duplicate': rows[1]=deepcopy(rows[0])
        elif fault=='foreignpath': rows[1]['path']+='1'
        elif fault=='stale': rows[1]['observedAt']=84.
        elif fault=='future': rows[1]['observedAt']=102.
        elif fault=='boolstatus': rows[1]['status']=True
        else: rows[1]['observedAt']=float('nan')
    t.change_rows=change
    assert t.reader()()['available'] is False


@pytest.mark.parametrize('owner',[0,1])
@pytest.mark.parametrize('fault',['uid','ip','restart','image','start','container','unready','duplicate'])
def test_epoch_or_singleton_change_rejected(owner,fault):
    t=Transport()
    def change(pods):
        p=pods[owner]; c=p['status']['containerStatuses'][0]
        if fault=='uid':p['metadata']['uid']='replaced'
        elif fault=='ip':p['status']['podIP']='10.0.0.10'
        elif fault=='restart':c['restartCount']=1
        elif fault=='image':c['imageID']='test@sha256:'+'b'*64
        elif fault=='start':c['state']['running']['startedAt']='1970-01-01T00:00:02Z'
        elif fault=='container':c['containerID']='containerd://new'
        elif fault=='unready':c['ready']=False
        else:pods.append(deepcopy(p))
    t.change=change
    assert t.reader()()['available'] is False


@pytest.mark.parametrize('fault',['session_missing','session_bool','session_default','pod','ref','duplicate','wronggeneration','wronground','wrongsource','missingproof','allocationunknown'])
def test_scope_cannot_infer_native_session(fault):
    value=snapshot()
    if fault.startswith('session'):value['perUe'][0]['sessionId']={'session_missing':None,'session_bool':True,'session_default':'0'}[fault]
    elif fault=='pod':value['perUe'][0]['podUid']=''
    elif fault=='ref':value['perUe'][0]['smContextRef']=''
    elif fault=='duplicate':value['perUe']*=2;value['allocation']['total']=2
    elif fault=='wronggeneration':value['connectivityEvidence']['generation']=True
    elif fault=='wronground':value['connectivityEvidence']['roundId']='foreign'
    elif fault=='wrongsource':value['connectivityEvidence']['source']='fixture-client'
    elif fault=='missingproof':value.pop('connectivityEvidence')
    else:value['actions'][0]['accepted']=False
    if fault in {'session_missing','session_bool','session_default','pod','ref','duplicate'}:
        value['connectivityEvidence']['identities']=deepcopy(value['perUe'])
    with pytest.raises(ValueError):scope_for_round(value)


def test_zero_or_preallocation_is_not_native_absence_and_never_calls_transport():
    t=Transport(); reader=t.reader()
    for value in (idle_snapshot(), {**idle_snapshot(),'roundId':'zero-round',
                 'actions':[{'kind':'zero_workload','requested':False}]}):
        result=reader(value)
        assert result['available'] and result['knownRoundAbsent']
        assert result['nativeAbsenceObserved'] is False and result['scope']['kind']=='not_created'
    assert t.calls==[]
    unknown={**idle_snapshot(),'roundId':'unknown','actions':[{'kind':'ue_allocation','requested':True}]}
    assert reader(unknown)['available'] is False


def test_timeout_transport_and_deadline_unavailable():
    t=Transport(); r=t.reader()
    def fail(*a,**k):raise TimeoutError('private remote text')
    r.driver.runner=fail
    assert r()['available'] is False
    t=Transport();r=t.reader();ticks=iter([100.,111.]);r.monotonic=lambda:next(ticks)
    assert r()['available'] is False and t.calls==[]


@pytest.mark.parametrize('fault',['generation_missing','nonzero_count','bool_count','proof_present','intent','requested_zero'])
def test_not_created_requires_absence_of_durable_side_effects(fault):
    value=idle_snapshot()
    if fault=='generation_missing':value.pop('generation')
    elif fault=='nonzero_count':value['counts']['registered']=1
    elif fault=='bool_count':value['counts']['registered']=False
    elif fault=='proof_present':value['connectivityEvidence']={}
    elif fault=='intent':value['actions']=[{'kind':'ue_allocation','requested':True}]
    else:value['actions']=[{'kind':'zero_workload','requested':True}]
    with pytest.raises(ValueError):scope_for_round(value)


@pytest.mark.parametrize('owner',[0,1])
def test_wrong_labels_unpinned_or_bool_restart_unavailable(owner):
    for field in ('label','image','restart'):
        t=Transport();p=t.pods[owner];c=p['status']['containerStatuses'][0]
        if field=='label':p['metadata']['labels']['app.kubernetes.io/name']='foreign'
        elif field=='image':c['imageID']='test:latest'
        else:c['restartCount']=False
        assert t.reader()()['available'] is False


def test_remote_script_has_hard_process_budget_and_valid_syntax():
    from backend.onprem.policy.pcf_absence import READ_SCRIPT
    compile(READ_SCRIPT,'readonly-pcf-http','exec')
    assert 'signal.alarm(8)' in READ_SCRIPT and 'max_workers=4' in READ_SCRIPT
