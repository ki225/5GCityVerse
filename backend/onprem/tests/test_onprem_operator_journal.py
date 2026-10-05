"""Real SQLite/API transactions with explicitly synthetic native transports.

Exact production pins are not weakened: test-only monkeypatches bind the
synthetic original record hashes/foreign inventory to private temporary files.
No live journal, process, key, Kubernetes or network is accessed.
"""
import hashlib
import json
from copy import deepcopy
from dataclasses import asdict
from types import SimpleNamespace
import pytest
from backend.onprem.policy import policy as policy
from backend.onprem.policy import operator_physical as physical
from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal, digest
from backend.onprem.scenarios.batch_traffic import build_jobs, COMMISSIONING_PROFILE
from backend.onprem.tests.test_onprem_batch_traffic import binding
from backend.onprem.tests import test_onprem_operator_physical as fx


@pytest.fixture
def rig(tmp_path,monkeypatch):
    journal=policy.PolicyJournal(tmp_path/'owned.db')
    other=policy.PolicyJournal(tmp_path/'other.db')
    history={'id':'prior','state':'released','fingerprint':'old-reviewed-fixture','roundId':'historical',
             'binding':{'supi':'prior'}}
    other.reserve(history)
    inventory=tmp_path/'inventory.json'
    inventory.write_text(json.dumps({'version':1,'journals':[str(journal.path),str(other.path)]}))
    monkeypatch.setattr(policy,'OPERATOR_OWNER',journal.path)
    monkeypatch.setattr(policy,'OPERATOR_FOREIGN',{(other.path,'prior'):
        hashlib.sha256(policy.canonical(history).encode()).hexdigest()})
    bindings=[binding(i) for i in range(2)]
    ue=next(n for n in physical.PINS if n.startswith('cv-ue'))
    receiver=next(n for n in physical.PINS if n.startswith('n6-'))
    for b in bindings:b.update(generation=174,pod=ue,podUid=physical.PINS[ue][0],
        receiverPod=receiver,receiverUid=physical.PINS[receiver][0])
    jobs=build_jobs(bindings,aggregate_kbps=8000,profile=COMMISSIONING_PROFILE)
    native={'upf':{'epoch':jobs[0].upf_epoch}}
    for role,b in zip(('target','control'),bindings):
        native[role]={'binding':{**b,'ueIp':b['ip']},'session':{'pfcpSeid':b['pfcpSeid']}}
    parent={'id':physical.ACTION,'roundId':physical.ROUND,'state':'create_inflight','createdAt':10.,
        'binding':bindings[0],'snapshot':{'generation':174,'sequence':1,'policyRevision':0},
        'profile':policy.BIDIRECTIONAL_PROFILE,'baseline':{'native':native},'uri':None,'request':{},
        'commissioningOnly':True,'maintenanceBaselineArm':True}
    parent['fingerprint']=digest({k:parent[k] for k in ('roundId','binding','profile','baseline','snapshot','request')})
    journal.reserve(parent)
    pins=[{'pod':name,'podUid':uid,'container':'traffic','containerID':'containerd://'+cid,
           'imageID':physical.IMAGE,'restartCount':0,'startedAt':1.}
          for name,(uid,cid,_) in physical.PINS.items()]
    now=[10.]
    store=CommissioningTrafficJournal(journal,inventory,enabled=True,operator_enabled=True,clock=lambda:now[0])
    store.reserve(physical.ACTION,token=physical.TOKEN,jobs=jobs,execution_pins=pins,deadline=48.)
    store.claim(physical.ACTION);now[0]=10.2;store.unknown(physical.ACTION,reason='worker_unknown')
    monkeypatch.setattr(policy.time,'time',lambda:10.3)
    journal.transition(physical.ACTION,{'create_inflight'},'guard_rejected',
        reason='Maintenance baseline/arm only; N5 never dispatched',
        maintenanceArm=dict.fromkeys(('armed','captureClosed','effectVerified','completeCapabilityPassed'),False))
    with journal.connect() as db:
        originals=tuple(db.execute('SELECT record FROM policy_actions WHERE id=?',(i,)).fetchone()[0]
                        for i in (physical.ACTION,'traffic:'+physical.ACTION))
    monkeypatch.setattr(policy,'OPERATOR_ORIGINAL_SHA',tuple(hashlib.sha256(t.encode()).hexdigest() for t in originals))
    parent,traffic=map(json.loads,originals)
    monkeypatch.setattr(physical,'PARENT',parent['fingerprint']);monkeypatch.setattr(physical,'TRAFFIC',traffic['fingerprint'])
    scope=physical.Scope('1'*64,digest(traffic['jobs']),hashlib.sha256(inventory.read_bytes()).hexdigest(),
        parent_fingerprint=parent['fingerprint'],traffic_fingerprint=traffic['fingerprint'])
    monkeypatch.setattr(fx,'scope',lambda:scope)
    pp,observations=fx.paired()
    owner,handoff=fx.handoff();owner['startedAt']=1.;handoff['exit']['startedAt']=1.
    acks={name:fx.synthetic_ack(pin,owner) for name,pin in pp.items()}
    held=[True];handoff['fence']=physical.HeldFence(scope,lambda:held[0])
    now[0]=101.
    prepared=physical.PreparedOperatorClosure(scope,pp,observations,owner,handoff,acks,now=now[0])
    return SimpleNamespace(store=store,journal=journal,other=other,inventory=inventory,now=now,
        prepared=prepared,scope=scope,originals=originals,held=held,owner=owner,handoff=handoff)


def texts(rig):
    with rig.journal.connect() as db:
        return tuple(db.execute('SELECT record FROM policy_actions WHERE id=?',(i,)).fetchone()[0]
                     for i in (physical.ACTION,'traffic:'+physical.ACTION))


def test_atomic_pair_preserves_originals_and_no_success_claim(rig):
    result=rig.store._operator_release_from_producer(rig.prepared)
    parent,traffic=result['parent'],result['traffic'];closure=parent['operatorClosure']
    assert (closure['originalParent'],closure['originalTraffic'])==rig.originals
    assert traffic['rawReceipt'] is None and traffic['checkpoints']==[]
    assert traffic['reason']=='worker_unknown' and not parent['maintenanceArm']['armed']
    assert parent['operatorReleased'] is True and parent['releasedAt']==traffic['releasedAt']==101.
    for key in ('maintenanceFailure','recoveryClosure','closure','workersJoinedAt'):assert key not in traffic and key not in parent
    assert all(closure[k] is False for k in ('measurementAccepted','baselineVerified','effectVerified','workersJoinedClaimed'))
    assert rig.journal.public(physical.ACTION)['operatorReleased'] is True
    CommissioningTrafficJournal.validate_released(traffic,parent)
    original_after=texts(rig);rig.now[0]=10000.;rig.held[0]=False
    assert rig.store.operator_readback(rig.scope.plan_sha256)['historicalOnly'] is True
    assert texts(rig)==original_after
    with pytest.raises(Exception):rig.store._operator_release_from_producer(rig.prepared)


def test_second_write_failure_rolls_back_both(rig,monkeypatch):
    original=CommissioningTrafficJournal._operator_cas;calls=[]
    def failing(db,ident,before,after):
        calls.append(ident)
        if len(calls)==2:raise RuntimeError('fixture second CAS failure')
        return original(db,ident,before,after)
    monkeypatch.setattr(CommissioningTrafficJournal,'_operator_cas',staticmethod(failing))
    with pytest.raises(RuntimeError):rig.store._operator_release_from_producer(rig.prepared)
    assert len(calls)==2 and texts(rig)==rig.originals


def test_operator_terminal_is_not_baseline_or_restoration_proof(rig):
    from backend.onprem.scenarios.commissioning_traffic_adapter import FixedCommissioningBaseline
    from backend.onprem.policy.policy import OfficialN5Adapter
    result=rig.store._operator_release_from_producer(rig.prepared)
    baseline=object.__new__(FixedCommissioningBaseline)
    baseline.enabled=True;baseline.journal=rig.store
    with pytest.raises(Exception):baseline.verified_receipt(physical.ACTION)
    adapter=object.__new__(OfficialN5Adapter);adapter.journal=rig.journal
    def forbidden(*args,**kwargs):raise AssertionError('No transport or restoration observation allowed')
    adapter.transport=forbidden
    record=adapter.verify_deleted(physical.ACTION,forbidden)
    assert record==result['parent']
    assert record['operatorClosure']['policyRestorationClaimed'] is False
    assert 'recovery' not in record and record['maintenanceArm']['armed'] is False


@pytest.mark.parametrize('fault',['disabled','dictionary','lost_fence','expired','inventory','orphan_raw',
    'foreign_row','foreign_tamper','capture','trigger','byte_only','rehash_original','wrong_kind'])
def test_current_transition_faults_rollback(rig,fault):
    prepared=rig.prepared
    if fault=='disabled':rig.store.operator_enabled=False
    elif fault=='dictionary':prepared=rig.prepared.current(101.)
    elif fault=='lost_fence':rig.held[0]=False
    elif fault=='expired':rig.now[0]=116.
    elif fault=='inventory':rig.inventory.write_text(rig.inventory.read_text()+' ')
    else:
        with rig.journal.connect() as db:
            if fault=='orphan_raw':db.execute('INSERT INTO commissioning_traffic_raw VALUES (?,?,?,?)',('orphan','a','b','{}'))
            elif fault=='trigger':db.execute('CREATE TRIGGER extraneous AFTER UPDATE ON policy_actions BEGIN SELECT 1; END')
            elif fault in ('foreign_row','capture'):
                ident='capture:'+physical.ACTION if fault=='capture' else 'foreign'
                db.execute('INSERT INTO policy_actions VALUES (?,?)',(ident,json.dumps({'id':ident,'state':'released'})))
            elif fault=='byte_only':db.execute('UPDATE policy_actions SET record=record||? WHERE id=?',(' ',physical.ACTION))
            elif fault=='rehash_original':
                row=json.loads(rig.originals[0]);row['baseline']['extra']='mutated'
                row['fingerprint']=digest({k:row[k] for k in ('roundId','binding','profile','baseline','snapshot','request')})
                db.execute('UPDATE policy_actions SET record=? WHERE id=?',(policy.canonical(row),physical.ACTION))
            elif fault=='wrong_kind':
                row=json.loads(rig.originals[1]);row['kind']='foreign'
                db.execute('UPDATE policy_actions SET record=? WHERE id=?',(policy.canonical(row),row['id']))
        if fault=='foreign_tamper':
            with rig.other.connect() as db:db.execute('UPDATE policy_actions SET record=record||?',(' ',))
    before=texts(rig)
    with pytest.raises(Exception):rig.store._operator_release_from_producer(prepared)
    assert texts(rig)==before


@pytest.mark.parametrize('fault',['partial_parent','partial_child','different_plan','successflag','joined',
    'fake_failure','original_byte','samehash_newscope','storedtime_future'])
def test_historical_pair_tamper_rejected(rig,fault):
    result=rig.store._operator_release_from_producer(rig.prepared)
    p,t=deepcopy(result['parent']),deepcopy(result['traffic'])
    if fault=='partial_parent':p.pop('operatorClosure')
    elif fault=='partial_child':t.pop('operatorClosure')
    elif fault=='different_plan':t['operatorClosure']['planSha256']='0'*64
    elif fault=='successflag':p['operatorClosure']['measurementAccepted']=True;t['operatorClosure']['measurementAccepted']=True
    elif fault=='joined':t['workersJoinedAt']=101.
    elif fault=='fake_failure':p['maintenanceFailure']={'outcome':'failed'}
    elif fault=='original_byte':
        for row in (p,t):row['operatorClosure']['originalTraffic']+=' '
    elif fault=='samehash_newscope':
        for row in (p,t):
            receipt=row['operatorClosure']['physical'];receipt['evidence']['scope']['generation']=174.
            receipt['evidenceSha256']=digest(receipt['evidence'])
    elif fault=='storedtime_future':p['releasedAt']=10000.;t['releasedAt']=10000.
    with pytest.raises(Exception):policy.PolicyJournal.validate_operator_pair(p,t)


def test_all_registered_dbs_are_locked_and_unchanged(rig,monkeypatch):
    import sqlite3
    original=CommissioningTrafficJournal._operator_cas;checked=[]
    def inspect(db,ident,before,after):
        other=sqlite3.connect(rig.other.path,timeout=.01)
        try:
            with pytest.raises(sqlite3.OperationalError):other.execute('BEGIN IMMEDIATE')
            checked.append(ident)
        finally:other.close()
        return original(db,ident,before,after)
    before=rig.other.path.read_bytes()
    monkeypatch.setattr(CommissioningTrafficJournal,'_operator_cas',staticmethod(inspect))
    rig.store._operator_release_from_producer(rig.prepared)
    assert len(checked)==2 and rig.other.path.read_bytes()==before


def test_stale_or_lost_fence_after_writes_rolls_back(rig,monkeypatch):
    original=CommissioningTrafficJournal._operator_cas
    def inspect(db,ident,before,after):
        result=original(db,ident,before,after)
        if ident.startswith('traffic:'):rig.held[0]=False
        return result
    monkeypatch.setattr(CommissioningTrafficJournal,'_operator_cas',staticmethod(inspect))
    with pytest.raises(Exception):rig.store._operator_release_from_producer(rig.prepared)
    assert texts(rig)==rig.originals
