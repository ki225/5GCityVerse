"""Default-OFF typed durability core, NOT a Kubernetes observation producer.

Only trusted internal adapters may submit execution/closure receipts. This
module validates their contract; it cannot authenticate caller-supplied JSON.
No HTTP/server wiring, policy promotion or physical closure claim by itself.
"""
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict
import hashlib,json,math,re,time
from pathlib import Path
from backend.onprem.policy.policy import PolicyJournal,PolicyBlocked,canonical,BIDIRECTIONAL_PROFILE
from backend.onprem.scenarios.batch_traffic import BatchJob,worker_command
from backend.onprem.scenarios.commissioning_traffic import validate_jobs

TABLE='''CREATE TABLE IF NOT EXISTS commissioning_traffic_raw (
traffic_id TEXT PRIMARY KEY,binding_sha TEXT NOT NULL,raw_sha TEXT NOT NULL,raw_json TEXT NOT NULL)'''
FENCE=('fingerprint','roundId','binding','snapshot','profile','baseline')
IMMUTABLE=('parentId','parentFence','token','jobs','executionPins','createdAt','deadline')

def need(ok):
    if not ok:raise PolicyBlocked('commissioning.traffic_journal_fence')

def digest(value):return hashlib.sha256(canonical(value).encode()).hexdigest()
def finite(value):return type(value) in (int,float) and math.isfinite(value)

class CommissioningTrafficJournal:
    def __init__(self,journal,inventory,*,enabled=False,clock=time.time,operator_enabled=False):
        need(isinstance(journal,PolicyJournal))
        self.journal,self.inventory,self.enabled,self.clock=journal,Path(inventory),enabled is True,clock
        self.inventory_bytes=self.inventory.read_bytes()
        self._budget=None  # only a trusted fixed adapter supplies shared remaining time
        self.operator_enabled=operator_enabled is True  # separate trusted maintenance admission

    @staticmethod
    def _operator_cas(db,ident,original,replacement):
        changed=db.execute('UPDATE policy_actions SET record=? WHERE id=? AND record=?',
                           (canonical(replacement),ident,original)).rowcount
        need(changed==1)

    def operator_readback(self,plan_sha256):
        """Read-only exact-plan historical receipt; not fresh physical release."""
        from backend.onprem.policy.operator_physical import sha,exact
        sha(plan_sha256)
        with self._transaction() as (db,others):
            ptext,ttext=PolicyJournal._operator_inventory(db,others)
            parent=PolicyJournal._operator_decode(ptext);traffic=self._read(db,parent['id'])
            result=PolicyJournal.validate_operator_pair(parent,traffic)
            exact(result['planSha256'],plan_sha256)
            return deepcopy(result)

    def _operator_release_from_producer(self,prepared):
        """One same-owner-DB atomic pair CAS; no remote I/O or replay of work.

        Exact existing148 only, defaultOFF, process-local trusted producer with
        real held fence. Historical JSON cannot enter this mutation boundary.
        """
        from backend.onprem.policy.operator_physical import PreparedOperatorClosure,exact
        need(self.operator_enabled and type(prepared) is PreparedOperatorClosure)
        with self._transaction() as (db,others):
            ptext,ttext=PolicyJournal._operator_inventory(db,others)
            parent,traffic=PolicyJournal._operator_originals(ptext,ttext)
            need(canonical(self._read(db,parent['id']))==canonical(traffic))
            now=self.clock();physical=prepared.current(now)
            scope=prepared._scope
            exact(scope.inventory_sha256,hashlib.sha256(self.inventory_bytes).hexdigest())
            closure={'source':'operator-parent-traffic-aborted/v1',
                'operationId':'operator-abort-maintenance-baseline-arm148','planSha256':scope.plan_sha256,
                'originalParent':ptext,'originalTraffic':ttext,
                'originalParentSha256':hashlib.sha256(ptext.encode()).hexdigest(),
                'originalTrafficSha256':hashlib.sha256(ttext.encode()).hexdigest(),
                'releasedAt':now,'physical':physical,'historicalDispatch':'unknown',
                **dict.fromkeys(('workersJoinedClaimed','measurementAccepted','baselineVerified',
                                'effectVerified','policyRestorationClaimed','capabilityEnabled'),False)}
            new_parent={**parent,'state':'released','releasedAt':now,'operatorReleased':True,'operatorClosure':closure}
            new_traffic={**traffic,'state':'released','releasedAt':now,'cleanupVerified':True,
                         'operatorReleased':True,'operatorClosure':closure}
            need(len(canonical(closure).encode())<=4*1024*1024)
            PolicyJournal.validate_operator_pair(new_parent,new_traffic)
            self._operator_cas(db,parent['id'],ptext,new_parent)
            self._operator_cas(db,traffic['id'],ttext,new_traffic)
            # Revalidate original freshness/fence after writes, before commit.
            # Any error rolls back BOTH rows through the existing transaction.
            finished=self.clock();need(finite(finished) and now<=finished)
            prepared.current(finished)
            return deepcopy({'parent':new_parent,'traffic':new_traffic})

    @contextmanager
    def _transaction(self):
        need(self.enabled and self.inventory.read_bytes()==self.inventory_bytes)
        timeout=min(2,self._budget()) if self._budget is not None else 2
        with self.journal._capture_transaction(self.inventory,timeout=timeout) as (db,all_dbs):
            need(self.inventory.read_bytes()==self.inventory_bytes)
            yield db,all_dbs
            if self._budget is not None:need(self._budget()>0)
            need(self.inventory.read_bytes()==self.inventory_bytes)

    @staticmethod
    def _parent(db,action_id):
        row=db.execute('SELECT record FROM policy_actions WHERE id=?',(action_id,)).fetchone()
        need(row is not None);parent=json.loads(row[0])
        need(parent.get('id')==action_id and parent.get('kind') not in ('capture_ownership','commissioning_traffic')
             and isinstance(parent.get('fingerprint'),str) and re.fullmatch('[a-f0-9]{64}',parent['fingerprint']))
        return parent

    @staticmethod
    def _all(db,databases,parent_id,traffic_id=None):
        for other in databases:
            for identifier,raw in other.execute('SELECT id,record FROM policy_actions'):
                row=json.loads(raw);need(row.get('id')==identifier and isinstance(row.get('state'),str))
                terminal=(row['state']=='released' if row.get('kind') in ('capture_ownership','commissioning_traffic')
                          else row['state'] in ('released','rejected','guard_rejected'))
                if not terminal:need(other is db and identifier in (parent_id,traffic_id))

    @staticmethod
    def _read(db,action_id):
        row=db.execute('SELECT record FROM policy_actions WHERE id=?',('traffic:'+action_id,)).fetchone()
        need(row is not None);value=json.loads(row[0])
        need(value.get('kind')=='commissioning_traffic' and value.get('parentId')==action_id
             and value.get('id')=='traffic:'+action_id
             and value.get('fingerprint')==digest({k:value[k] for k in IMMUTABLE}))
        ref=value.get('rawReceipt')
        stored=db.execute('SELECT binding_sha,raw_sha,raw_json FROM commissioning_traffic_raw WHERE traffic_id=?',(value['id'],)).fetchone()
        if stored is not None or ref is not None:
            need(stored is not None and ref=={'bindingSha256':value['fingerprint'],'sha256':stored[1]}
                 and stored[0]==value['fingerprint'] and hashlib.sha256(stored[2].encode()).hexdigest()==stored[1])
        return value

    def reserve(self,action_id,*,token,jobs,execution_pins,deadline):
        need(isinstance(action_id,str) and re.fullmatch('[A-Za-z0-9_-]{1,100}',action_id)
             and isinstance(token,str) and re.fullmatch('[a-f0-9]{32}',token))
        validate_jobs(jobs);now=self.clock();need(finite(now) and finite(deadline) and now<deadline<=now+38)
        manifest=[asdict(j) for j in jobs]
        identities={(j.ue_pod,j.ue_uid) for j in jobs}|{(j.receiver_pod,j.receiver_uid) for j in jobs}
        need(isinstance(execution_pins,list) and len(execution_pins)==len(identities))
        need({(p.get('pod'),p.get('podUid')) for p in execution_pins}==identities)
        for p in execution_pins:
            need(set(p)=={'pod','podUid','container','containerID','imageID','restartCount','startedAt'}
                 and p['container']=='traffic' and isinstance(p['containerID'],str)
                 and re.fullmatch('containerd://[a-f0-9]{64}',p['containerID'])
                 and isinstance(p['imageID'],str) and re.fullmatch(r'\S+@sha256:[a-f0-9]{64}',p['imageID'])
                 and type(p['restartCount']) is int and p['restartCount']>=0
                 and finite(p['startedAt']) and p['startedAt']<=now)
        with self._transaction() as (db,others):
            parent=self._parent(db,action_id)
            need(parent.get('state')=='create_inflight' and canonical(parent.get('profile'))==canonical(BIDIRECTIONAL_PROFILE))
            target=next(j for j in jobs if j.key=='u00-ul');b=parent['binding'];snapshot=parent['snapshot']
            expected_binding={'supi':target.supi,'generation':target.generation,'ip':target.ue_ip,
                'podUid':target.ue_uid,'tun':target.tun,'smContextRef':target.sm_context_ref}
            need(canonical({k:b.get(k) for k in expected_binding})==canonical(expected_binding)
                and type(snapshot.get('generation')) is int and snapshot['generation']==target.generation)
            for role,prefix in (('target','u00'),('control','u01')):
                j=next(j for j in jobs if j.key==prefix+'-ul');row=parent['baseline']['native'][role]['binding']
                expected_row={'supi':j.supi,'podUid':j.ue_uid,'ueIp':j.ue_ip,
                    'tun':j.tun,'sessionId':j.session_id,'smContextRef':j.sm_context_ref,
                    'dnn':j.dnn,'sst':j.sst,'sd':j.sd,'upf':j.upf_name}
                need(canonical({k:row.get(k) for k in expected_row})==canonical(expected_row))
                session=parent['baseline']['native'][role]['session']
                need(session.get('pfcpSeid')==j.pfcp_seid and parent['baseline']['native']['upf']['epoch']==j.upf_epoch)
            immutable={'parentId':action_id,'parentFence':{k:deepcopy(parent.get(k)) for k in FENCE},
                'token':token,'jobs':manifest,'executionPins':deepcopy(execution_pins),'createdAt':now,'deadline':deadline}
            prior=db.execute('SELECT record FROM policy_actions WHERE id=?',('traffic:'+action_id,)).fetchone()
            if prior:
                record=self._read(db,action_id)
                need(all(canonical(record[k])==canonical(immutable[k]) for k in IMMUTABLE if k!='createdAt'))
                return record,False
            self._all(db,others,action_id)
            db.execute(TABLE)
            record={'id':'traffic:'+action_id,'kind':'commissioning_traffic','roundId':parent['roundId'],
                'binding':deepcopy(b),**immutable,'fingerprint':digest(immutable),'state':'traffic_reserved',
                'rawReceipt':None,'checkpoints':[],'cleanupVerified':False}
            db.execute('INSERT INTO policy_actions VALUES (?,?)',(record['id'],canonical(record)))
            return deepcopy(record),True

    def _active(self,db,others,action_id):
        record=self._read(db,action_id);parent=self._parent(db,action_id)
        need(parent.get('state')=='create_inflight' and canonical({k:parent.get(k) for k in FENCE})==canonical(record['parentFence']))
        self._all(db,others,action_id,record['id'])
        now=self.clock();need(finite(now) and record['createdAt']<=now<record['deadline'])
        return record

    def claim(self,action_id):
        with self._transaction() as (db,others):
            record=self._active(db,others,action_id)
            need(record['state']=='traffic_reserved')
            record.update(state='traffic_claimed',claimedAt=self.clock())
            self.journal._capture_save(db,record);return deepcopy(record)

    def check(self,action_id):
        with self._transaction() as (db,others):
            record=self._active(db,others,action_id);need(record['state']=='traffic_claimed')
            return deepcopy(record)

    def receipt(self,action_id,*,token,jobs,raw,phase):
        """Once-only immutable raw bytes BEFORE cancellation; not validated rates."""
        need(phase in ('native_postflight','evidence_reduce','cleanup','final_freshness','failure'))
        with self._transaction() as (db,others):
            record=self._read(db,action_id)
            need(record['state'] in ('traffic_claimed','traffic_unknown') and token==record['token']
                 and canonical([asdict(j) for j in jobs])==canonical(record['jobs']))
            need(isinstance(raw,dict) and set(raw)<= {j['key'] for j in record['jobs']})
            normalized={}
            for key,row in raw.items():
                need(isinstance(row,dict) and row.get('job')==next(j for j in jobs if j.key==key))
                need(set(row)<= {'job','client','server','clientExit','serverExit','startedAt','finishedAt','receiverStartedAt','receiverFinishedAt'})
                normalized[key]={k:v for k,v in row.items() if k!='job'}
            text=canonical(normalized);need(len(text.encode())<=2*1024*1024)
            sha=hashlib.sha256(text.encode()).hexdigest();ref={'bindingSha256':record['fingerprint'],'sha256':sha}
            if record['rawReceipt'] is None:
                db.execute('INSERT INTO commissioning_traffic_raw VALUES (?,?,?,?)',(record['id'],record['fingerprint'],sha,text))
                record['rawReceipt']=ref
            else:need(record['rawReceipt']==ref)
            need(len(record['checkpoints'])<32)
            record['checkpoints'].append({'phase':phase,'observedAt':self.clock(),'rawSha256':sha})
            self.journal._capture_save(db,record);return deepcopy(ref)

    def unknown(self,action_id,*,reason):
        need(reason in ('worker_unknown','receipt_unavailable','cleanup_unverified','native_changed'))
        with self._transaction() as (db,others):
            record=self._read(db,action_id);need(record['state'] in ('traffic_reserved','traffic_claimed','traffic_unknown'))
            record.update(state='traffic_unknown',reason=reason,unknownAt=self.clock())
            self.journal._capture_save(db,record);return deepcopy(record)

    def _cleanup_owner(self,action_id):
        """Exact immutable cancellation owner, never permission to start work.

        Expiry/parent rejection/foreign activity cannot prevent own cancellation.
        Stored raw integrity and inventory membership are still mandatory.
        """
        with self._transaction() as (db,others):
            record=self._read(db,action_id)
            need(record['state'] in ('traffic_claimed','traffic_unknown'))
            return deepcopy(record)

    @staticmethod
    def _operation_lifecycle(record, *, ended=False):
        """Typed historical lifecycle; no authentication of public proof JSON."""
        from backend.onprem.scenarios.batch_traffic import BATCH_ERROR_CODES
        value=record.get('operationLifecycle')
        common={'source','actionId','token','trafficFingerprint','jobsSha256','ownerRunNonce','started'}
        need(type(value) is dict and set(value) in (common,common|{'dispatchPossible'},common|{'endedNoDispatch'})
             and value['source']=='fixed-batch-operation/v1' and value['actionId']==record['parentId']
             and value['token']==record['token'] and value['trafficFingerprint']==record['fingerprint']
             and value['jobsSha256']==digest(record['jobs'])
             and type(value['ownerRunNonce']) is str and re.fullmatch('[a-f0-9]{32}',value['ownerRunNonce']))
        start=value['started'];need(type(start) is dict and set(start)=={'wall','monotonic'}
            and finite(start['wall']) and finite(start['monotonic']) and start['monotonic']>=0
            and record['createdAt']<=start['wall']<record['deadline'])
        for key in ('dispatchPossible','endedNoDispatch'):
            if key not in value:continue
            event=value[key];keys={'wall','monotonic'}|({'failureCode'} if key=='endedNoDispatch' else set())
            need(type(event) is dict and set(event)==keys and finite(event['wall']) and finite(event['monotonic'])
                and event['wall']>=start['wall'] and event['monotonic']>=start['monotonic'])
            if key=='endedNoDispatch':
                need(type(event['failureCode']) is str and event['failureCode'] in BATCH_ERROR_CODES)
        if ended:need('endedNoDispatch' in value and 'dispatchPossible' not in value)
        return value

    def _operation_from_transport(self,action_id,*,event,token,jobs,owner_nonce,wall,monotonic,code=None):
        """Private synchronous Batch callback; never retrofit legacy records."""
        need(event in ('started','dispatch_possible','ended_no_dispatch') and finite(wall)
             and finite(monotonic) and monotonic>=0 and type(owner_nonce) is str
             and re.fullmatch('[a-f0-9]{32}',owner_nonce))
        with self._transaction() as (db,others):
            record=self._read(db,action_id);parent=self._parent(db,action_id)
            need(record['state']=='traffic_claimed' and token==record['token']
                and canonical([asdict(j) for j in jobs])==canonical(record['jobs'])
                and parent['state']=='create_inflight'
                and canonical({k:parent.get(k) for k in FENCE})==canonical(record['parentFence']))
            self._all(db,others,action_id,record['id'])
            now=self.clock();need(finite(now) and record['createdAt']<=wall<=now)
            if event=='started':
                need('operationLifecycle' not in record and record['rawReceipt'] is None
                     and record['checkpoints']==[] and code is None and now<record['deadline'])
                record['operationLifecycle']={'source':'fixed-batch-operation/v1','actionId':action_id,
                    'token':token,'trafficFingerprint':record['fingerprint'],'jobsSha256':digest(record['jobs']),
                    'ownerRunNonce':owner_nonce,'started':{'wall':wall,'monotonic':monotonic}}
            else:
                life=self._operation_lifecycle(record)
                need(life['ownerRunNonce']==owner_nonce and 'dispatchPossible' not in life
                     and 'endedNoDispatch' not in life and record['rawReceipt'] is None and record['checkpoints']==[])
                stamp={'wall':wall,'monotonic':monotonic}
                if event=='dispatch_possible':
                    need(code is None and now<record['deadline']);life['dispatchPossible']=stamp
                else:
                    stamp['failureCode']=code;life['endedNoDispatch']=stamp
                    failure={'phase':'native_preflight','code':code,'observedAt':wall}
                    need('failure' not in record or canonical(record['failure'])==canonical(failure))
                    record['failure']=failure
            self._operation_lifecycle(record,ended=event=='ended_no_dispatch')
            self.journal._capture_save(db,record)
            return deepcopy(record['operationLifecycle'])

    @staticmethod
    def _no_dispatch_parent(parent):
        allowed={'id','roundId','binding','profile','baseline','snapshot','request','fingerprint','state',
            'createdAt','updatedAt','uri','commissioningOnly','maintenanceBaselineArm','armPreparation',
            'reason','maintenanceArm','maintenanceFailure','maintenanceClosure','releasedAt'}
        need(set(parent)<=allowed and parent.get('maintenanceBaselineArm') is True
             and parent.get('commissioningOnly') is True and parent.get('uri') is None
             and parent.get('reason')=='Maintenance baseline/arm only; N5 never dispatched'
             and parent.get('state') in ('guard_rejected','released')
             and canonical(parent.get('profile'))==canonical(BIDIRECTIONAL_PROFILE))

    @staticmethod
    def _no_dispatch_record(db,others,action_id,*,recovery):
        record=CommissioningTrafficJournal._read(db,action_id)
        parent=CommissioningTrafficJournal._parent(db,action_id)
        need(record['state'] in ('traffic_claimed','traffic_unknown','released')
            and canonical(record['parentFence'])==canonical({k:parent.get(k) for k in FENCE})
            and record['rawReceipt'] is None and record['checkpoints']==[]
            and not any(k in record for k in ('closure','recoveryClosure','operatorClosure','operatorReleased')))
        life=CommissioningTrafficJournal._operation_lifecycle(record,ended=True)
        need(canonical(record.get('failure'))==canonical({'phase':'native_preflight',
             'code':life['endedNoDispatch']['failureCode'],'observedAt':life['endedNoDispatch']['wall']}))
        if recovery:
            CommissioningTrafficJournal._no_dispatch_parent(parent)
            need(parent['state']=='guard_rejected')
            # ALL registered journals must be quiet except this exact parent/child.
            for other in others:
                for ident,text in other.execute('SELECT id,record FROM policy_actions'):
                    row=json.loads(text);need(row.get('id')==ident)
                    need(row.get('state')=='released' or (other is db and ident in (action_id,record['id'])))
        else:
            need(parent['state']=='create_inflight')
            CommissioningTrafficJournal._all(db,others,action_id,record['id'])
        return record,parent

    def _no_dispatch_owner(self,action_id,*,recovery=False):
        with self._transaction() as (db,others):
            row,parent=self._no_dispatch_record(db,others,action_id,recovery=recovery)
            return deepcopy(row),deepcopy(parent)

    @staticmethod
    def validate_no_dispatch_closure(record,closure,*,now):
        life=CommissioningTrafficJournal._operation_lifecycle(record,ended=True)
        need(type(closure) is dict and set(closure)=={'source','actionId','token','trafficFingerprint',
            'ownerRunNonce','lifecycleSha256','returnedAt','returnedMonotonic','measurementAccepted',
            'workersJoinedClaimed','remoteAbsenceClaimed'}
            and closure['source']=='fixed-batch-never-dispatched/v1'
            and closure['actionId']==record['parentId'] and closure['token']==record['token']
            and closure['trafficFingerprint']==record['fingerprint']
            and closure['ownerRunNonce']==life['ownerRunNonce'] and closure['lifecycleSha256']==digest(life)
            and finite(now) and finite(closure['returnedAt']) and finite(closure['returnedMonotonic'])
            and life['endedNoDispatch']['wall']<=closure['returnedAt']<=now
            and life['endedNoDispatch']['monotonic']<=closure['returnedMonotonic']
            and all(closure[k] is False for k in ('measurementAccepted','workersJoinedClaimed','remoteAbsenceClaimed'))
            and record.get('rawReceipt') is None and record.get('checkpoints')==[]
            and not any(k in record for k in ('closure','recoveryClosure','operatorClosure','operatorReleased'))
            and canonical(record.get('failure'))==canonical({'phase':'native_preflight',
                'code':life['endedNoDispatch']['failureCode'],'observedAt':life['endedNoDispatch']['wall']}))

    def _release_no_dispatch_from_transport(self,action_id,closure):
        """Physical ownership-only release; caller holds actual returned fence."""
        with self._transaction() as (db,others):
            record,parent=self._no_dispatch_record(db,others,action_id,recovery=True)
            now=self.clock();self.validate_no_dispatch_closure(record,closure,now=now)
            if record['state']=='released':
                need(canonical(record.get('noDispatchClosure'))==canonical(closure))
                self.validate_released(record,parent)
                return deepcopy(record)
            record.update(state='released',cleanupVerified=True,noDispatchClosure=deepcopy(closure),
                          releasedAt=now,baselineVerified=False,effectVerified=False)
            self.validate_released(record,parent)
            self.journal._capture_save(db,record)
            finished=self.clock();need(finite(finished) and 0<=finished-now<15)
            return deepcopy(record)

    @staticmethod
    def _recovery_record(db,others,action_id):
        """Maintenance-only ownership; no new work or foreign active owner."""
        record=CommissioningTrafficJournal._read(db,action_id)
        parent=CommissioningTrafficJournal._parent(db,action_id)
        need(record['state'] in ('traffic_unknown','released')
             and parent.get('state')=='guard_rejected' and parent.get('maintenanceBaselineArm') is True
             and canonical({k:parent.get(k) for k in FENCE})==canonical(record['parentFence']))
        for other in others:
            for ident,text in other.execute('SELECT id,record FROM policy_actions'):
                row=json.loads(text);need(row.get('id')==ident)
                need(row.get('state')=='released' or (other is db and ident in (action_id,record['id'])))
        return record,parent

    def _recovery_owner(self,action_id):
        with self._transaction() as (db,others):
            record,parent=self._recovery_record(db,others,action_id)
            return deepcopy(record),deepcopy(parent)

    @staticmethod
    def validate_recovery_closure(record,closure,*,now):
        """Durable physical-only consistency, not authentication of public JSON."""
        need(isinstance(closure,dict) and finite(now)
             and closure.get('source')=='fixed-kubectl-traffic-recovery/v1'
             and closure.get('token')==record['token'] and closure.get('bindingSha256')==record['fingerprint']
             and closure.get('measurementReplayed') is False and closure.get('measurementAccepted') is False)
        joined=closure.get('joined');need(isinstance(joined,dict)
            and joined.get('source')=='same-owner-batch-returned-and-workers-joined/v1'
            and joined.get('actionId')==record['parentId'] and joined.get('token')==record['token']
            and joined.get('fingerprint')==record['fingerprint'] and finite(joined.get('observedAt'))
            and finite(joined.get('workersJoinedAt'))
            and record['createdAt']<=joined['workersJoinedAt']<=joined['observedAt']<=now)
        cancels=closure.get('cancels');pins=record['executionPins']
        need(isinstance(cancels,list) and len(cancels)==len(pins)
            and {canonical(r.get('before')) for r in cancels}=={canonical(p) for p in pins})
        for row in cancels:
            need(canonical(row.get('before'))==canonical(row.get('after')) and row.get('commandSha256')==digest(worker_command('cancel',record['token']))
                and type(row.get('exitCode')) is int and row['exitCode']==0 and row.get('stdout')==''
                and finite(row.get('startedAt')) and finite(row.get('finishedAt'))
                and record['createdAt']<=joined['observedAt']<=row['startedAt']<=row['finishedAt']<=now)
        absence=closure.get('absence');need(isinstance(absence,dict)
            and absence.get('source')=='fixed-kubectl-token-absence/v1' and absence.get('actionId')==record['parentId']
            and absence.get('token')==record['token'] and absence.get('trafficFingerprint')==record['fingerprint']
            and absence.get('commandsReadOnly') is True and absence.get('workersRelaunched') is False)
        proofs=absence.get('proofs');need(isinstance(proofs,list) and len(proofs)==len(pins)
            and {canonical(p.get('before')) for p in proofs}=={canonical(p) for p in pins})
        jobs=tuple(BatchJob(**j) for j in record['jobs']);validate_jobs(jobs)
        cancel_end=max(r['finishedAt'] for r in cancels)
        for proof in proofs:
            pin=proof['before'];name,uid=pin['pod'],pin['podUid']
            group=tuple(j for j in jobs if (j.receiver_pod,j.receiver_uid)==(name,uid)) or tuple(j for j in jobs if (j.ue_pod,j.ue_uid)==(name,uid))
            need(canonical(proof.get('after'))==canonical(pin) and proof.get('commandSha256')==digest(worker_command('status',record['token'],group,profile='audio-1mbps-embb-bidir10s-v2'))
                and isinstance(proof.get('auditSha256'),str) and re.fullmatch('[a-f0-9]{64}',proof['auditSha256'])
                and all(proof.get(k) is True for k in ('processGroupsAbsent','flowSocketTupleSpaceAbsent','observedSocketInodesAbsent'))
                and finite(proof.get('observedAt')) and cancel_end<=proof['observedAt']<=now and now-proof['observedAt']<15)
        need(finite(absence.get('observedAt')) and absence['observedAt']==min(p['observedAt'] for p in proofs))

    def _recovery_release_from_transport(self,action_id,closure):
        """Only fixed same-owner transport supplies this physical-only receipt."""
        with self._transaction() as (db,others):
            record,parent=self._recovery_record(db,others,action_id);need(record['state']=='traffic_unknown')
            now=self.clock();self.validate_recovery_closure(record,closure,now=now)
            record.update(state='released',cleanupVerified=True,recoveryClosure=deepcopy(closure),releasedAt=now,
                effectVerified=False,baselineVerified=False)
            self.validate_released(record,parent)
            self.journal._capture_save(db,record);return deepcopy(record)

    @staticmethod
    def _released_binding(record,parent):
        """Pure durable consistency; caller must _read raw integrity under ALL lock.

        Does not provide fresh physical absence or accept untrusted client JSON.
        Validates at actual historical releasedAt, never refreshes timestamps.
        """
        need(record.get('state')=='released' and record.get('cleanupVerified') is True
             and record.get('parentId')==parent.get('id') and finite(record.get('releasedAt'))
             and finite(record.get('createdAt')) and finite(record.get('deadline'))
             and record['createdAt']<record['deadline']<=record['createdAt']+38
             and isinstance(record.get('token'),str) and re.fullmatch('[a-f0-9]{32}',record['token'])
             and record.get('fingerprint')==digest({k:record[k] for k in IMMUTABLE})
             and canonical(record['parentFence'])==canonical({k:parent.get(k) for k in FENCE}))
        jobs=tuple(BatchJob(**j) for j in record['jobs']);validate_jobs(jobs)
        need(record.get('roundId')==parent.get('roundId') and canonical(record.get('binding'))==canonical(parent['binding']))
        target=next(j for j in jobs if j.key=='u00-ul')
        target_binding={'supi':target.supi,'generation':target.generation,'ip':target.ue_ip,
            'podUid':target.ue_uid,'tun':target.tun,'smContextRef':target.sm_context_ref}
        need(canonical({k:parent['binding'].get(k) for k in target_binding})==canonical(target_binding)
            and type(parent['snapshot'].get('generation')) is int and parent['snapshot']['generation']==target.generation)
        for role,prefix in (('target','u00'),('control','u01')):
            job=next(j for j in jobs if j.key==prefix+'-ul');native=parent['baseline']['native']
            expected={'supi':job.supi,'podUid':job.ue_uid,'ueIp':job.ue_ip,'tun':job.tun,
                'sessionId':job.session_id,'smContextRef':job.sm_context_ref,'dnn':job.dnn,
                'sst':job.sst,'sd':job.sd,'upf':job.upf_name}
            need(canonical({k:native[role]['binding'].get(k) for k in expected})==canonical(expected)
                and native[role]['session'].get('pfcpSeid')==job.pfcp_seid and native['upf']['epoch']==job.upf_epoch)
        pins=record['executionPins'];identities={(j.ue_pod,j.ue_uid) for j in jobs}|{(j.receiver_pod,j.receiver_uid) for j in jobs}
        need(len(pins)==len(identities) and {(p['pod'],p['podUid']) for p in pins}==identities)
        for pin in pins:
            need(set(pin)=={'pod','podUid','container','containerID','imageID','restartCount','startedAt'}
                and pin.get('container')=='traffic' and isinstance(pin.get('containerID'),str)
                and re.fullmatch('containerd://[a-f0-9]{64}',pin['containerID'])
                and isinstance(pin.get('imageID'),str) and re.fullmatch(r'\S+@sha256:[a-f0-9]{64}',pin['imageID'])
                and type(pin.get('restartCount')) is int and pin['restartCount']>=0
                and finite(pin.get('startedAt')) and pin['startedAt']<=record['createdAt'])
        return jobs

    @staticmethod
    def validate_released(record,parent):
        """Historical typed terminal only; never refreshes physical evidence."""
        CommissioningTrafficJournal._released_binding(record,parent)
        pins=record['executionPins']
        if 'operatorClosure' in record or 'operatorClosure' in parent:
            PolicyJournal.validate_operator_pair(parent,record)
            return
        now=record['releasedAt']
        if 'noDispatchClosure' in record:
            CommissioningTrafficJournal.validate_no_dispatch_closure(record,record['noDispatchClosure'],now=now)
            CommissioningTrafficJournal._no_dispatch_parent(parent)
            need(record.get('baselineVerified') is False and record.get('effectVerified') is False)
            return
        if 'recoveryClosure' in record:
            CommissioningTrafficJournal.validate_recovery_closure(record,record['recoveryClosure'],now=now)
            need(record.get('baselineVerified') is False and record.get('effectVerified') is False)
            return
        closure=record.get('closure');need(isinstance(closure,dict)
            and closure.get('source')=='fixed-kubectl-batch-closure/v1' and closure.get('token')==record['token']
            and closure.get('bindingSha256')==record['fingerprint'] and record.get('rawReceipt') is not None)
        sweeps=closure.get('sweeps');joined=closure.get('workersJoinedAt')
        need(isinstance(sweeps,list) and len(sweeps)==2 and finite(joined));bounds=[]
        for sweep in sweeps:
            need(len(sweep)==len(pins) and {canonical(r.get('before')) for r in sweep}=={canonical(p) for p in pins})
            for row in sweep:
                need(canonical(row.get('before'))==canonical(row.get('after')) and row.get('commandSha256')==digest(worker_command('cancel',record['token']))
                    and type(row.get('exitCode')) is int and row['exitCode']==0 and row.get('stdout')==''
                    and finite(row.get('startedAt')) and finite(row.get('finishedAt'))
                    and record['createdAt']<=row['startedAt']<=row['finishedAt']<=now and now-row['finishedAt']<15)
            bounds.append((min(r['startedAt'] for r in sweep),max(r['finishedAt'] for r in sweep)))
        need(bounds[0][1]<=joined<=bounds[1][0]<=now)

    def _unstarted_parent(self,action_id):
        with self._transaction() as (db,others):
            parent=self._parent(db,action_id)
            need(parent.get('state')=='create_inflight' and db.execute(
                'SELECT id FROM policy_actions WHERE id=?',('traffic:'+action_id,)).fetchone() is None)
            self._all(db,others,action_id)
            return deepcopy(parent)

    def _failure_from_transport(self,action_id,*,token,phase,code):
        """Low-sensitive durable causal category, not raw output or success."""
        from backend.onprem.scenarios.batch_traffic import BATCH_ERROR_CODES
        need(code in BATCH_ERROR_CODES and phase in ('native_preflight','receiver_prepare','client_measurement',
            'native_postflight','evidence_reduce','cleanup','final_freshness'))
        with self._transaction() as (db,others):
            record=self._read(db,action_id)
            need(record['state'] in ('traffic_claimed','traffic_unknown') and token==record['token'])
            if 'failure' not in record:
                record['failure']={'phase':phase,'code':code,'observedAt':self.clock()}
                self.journal._capture_save(db,record)
            return True

    def _parent_after_release(self,action_id):
        with self._transaction() as (db,others):
            record=self._read(db,action_id);parent=self._parent(db,action_id)
            need(record['state']=='released' and record.get('cleanupVerified') is True
                 and parent.get('state')=='create_inflight'
                 and canonical({k:parent.get(k) for k in FENCE})==canonical(record['parentFence']))
            self._all(db,others,action_id)
            return True

    def _release_from_transport(self,action_id,closure):
        """Trusted fixed transport contract, NOT client JSON/ACK authentication.

        Each cancel must return exit0/empty stdout after unchanged Bash proves
        recorded PID/start and all PGIDs absent. Two ordered sweeps must bracket
        joined worker futures. Producer not wired in this module.
        """
        with self._transaction() as (db,others):
            record=self._read(db,action_id)
            need(record['state'] in ('traffic_claimed','traffic_unknown'))
            now=self.clock();need(finite(now) and isinstance(closure,dict)
                and closure.get('source')=='fixed-kubectl-batch-closure/v1' and closure.get('token')==record['token']
                and closure.get('bindingSha256')==record['fingerprint'])
            joined=closure.get('workersJoinedAt');sweeps=closure.get('sweeps')
            need(finite(joined) and isinstance(sweeps,list) and len(sweeps)==2)
            expected=digest(worker_command('cancel',record['token']))
            pins=record['executionPins'];bounds=[]
            for sweep in sweeps:
                need(isinstance(sweep,list) and len(sweep)==len(pins))
                need({canonical(r.get('before')) for r in sweep}=={canonical(p) for p in pins})
                for row in sweep:
                    need(canonical(row.get('before'))==canonical(row.get('after')) and row.get('commandSha256')==expected
                         and type(row.get('exitCode')) is int and row['exitCode']==0 and row.get('stdout')==''
                         and finite(row.get('startedAt')) and finite(row.get('finishedAt'))
                         and record['createdAt']<=row['startedAt']<=row['finishedAt']<=now
                         and now-row['finishedAt']<15)
                bounds.append((min(r['startedAt'] for r in sweep),max(r['finishedAt'] for r in sweep)))
            need(bounds[0][1]<=joined<=bounds[1][0]<=now and record['rawReceipt'] is not None)
            record.update(state='released',cleanupVerified=True,closure=deepcopy(closure),releasedAt=now,
                effectVerified=False,baselineVerified=False)
            self.journal._capture_save(db,record);return deepcopy(record)
