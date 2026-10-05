"""Default-OFF fixed Kubernetes baseline producer; no N5/server wiring.

38s is the shared preflight/work/postflight budget, NOT total elapsed time.
An additional bounded 80s cancellation grace never permits late launches.
Successful baseline return still requires the original 38s work deadline;
grace can only close ownership after a failed/expired measurement.
Only this producer builds closure from actual GET/exec/GET and joined futures.
It measures baseline delivery, not a policy effect or commissioning capability.
"""
from copy import copy, deepcopy
from dataclasses import asdict
import json, math, re, secrets, threading, time
from backend.onprem.policy.amf_binding_provider import seconds
from backend.onprem.scenarios.batch_traffic import BatchTraffic, build_jobs, worker_command, COMMISSIONING_PROFILE
from backend.onprem.evidence.commissioning_snapshot import CommissioningSnapshot
from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal, need, digest, finite
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
from backend.onprem.policy.policy import PolicyBlocked, canonical


class _BudgetSnapshot(CommissioningSnapshot):
    def _remaining(self):
        return min(super()._remaining(), self.outer_remaining())


class FixedCommissioningBaseline:
    _BINDING_PHASES=frozenset(('initial_bindings','first_native_guard','postflight_native_guard','final_freshness','unspecified'))
    _BINDING_REASONS=frozenset(('valid','clock_invalid','native_stamp_invalid','native_future',
        'native_expired','native_nonfinite','receiver_stamp_missing','receiver_type',
        'receiver_future','receiver_expired','receiver_nonfinite'))

    def __init__(self, snapshot, journal, *, enabled=False):
        need(isinstance(snapshot, CommissioningSnapshot) and isinstance(journal, CommissioningTrafficJournal))
        self.snapshot, self.journal, self.enabled = snapshot, journal, enabled is True
        self.clock, self.monotonic = snapshot.clock, snapshot.monotonic
        self.lock = threading.Lock()
        self.local = threading.local()
        self._joined_recovery=None
        self._no_dispatch_return=None

    def verified_receipt(self, action_id):
        """Re-derive baseline from durable raw, never trust run()'s returned JSON.

        Closure and successful measurement are separate. Missing/failed/crashed
        observations cannot become accepted solely because worker cleanup passed.
        """
        from backend.onprem.scenarios.batch_traffic import BatchJob
        from backend.onprem.scenarios.commissioning_traffic import reduce_baseline
        need(self.enabled and self.journal.enabled)
        with self.journal._transaction() as (db,others):
            row=self.journal._read(db,action_id);parent=self.journal._parent(db,action_id)
            need(row['state']=='released' and row.get('cleanupVerified') is True and not row.get('failure')
                 and parent['state']=='create_inflight'
                 and canonical({k:parent.get(k) for k in row['parentFence']})==canonical(row['parentFence'])
                 and any(c['phase']=='final_freshness' for c in row['checkpoints']))
            self.journal._all(db,others,action_id)
            stored=db.execute('SELECT raw_json FROM commissioning_traffic_raw WHERE traffic_id=?',(row['id'],)).fetchone()
            need(stored is not None)
            raw=json.loads(stored[0]);jobs=tuple(BatchJob(**j) for j in row['jobs'])
            for job in jobs:
                need(job.key in raw);raw[job.key]['job']=job
            windows=reduce_baseline(jobs,raw,now=self.clock())
            return {'source':'durable-fixed-baseline/v1','trafficId':row['id'],
                'parentFingerprint':parent['fingerprint'],'bindingSha256':row['fingerprint'],
                'rawSha256':row['rawReceipt']['sha256'],
                'windows':[{'job':w['job'].key,'startedAt':w['startedAt'],'finishedAt':w['finishedAt'],
                    'receiverFinishedAt':w['receiverFinishedAt']} for w in windows],
                'baselineVerified':True,'effectVerified':False,'completeCapabilityPassed':False}

    def current_absence(self, action_id):
        """Fresh exact-token read-only status; never reruns workers or cancel.

        Old tokens without the new retained manifest are unavailable. The v2
        status proves current fixed-flow TCP/UDP tuple-space absence in the
        original netns (excluding inode-zero TCP TIME_WAIT), plus absence of
        any additionally observed inodes; it never claims historical inode
        inventory completeness. A foreign process using a flow port blocks.
        This
        producer is deliberately separate from historical baseline validation.
        """
        return self._observe_absence(action_id)

    def _observe_absence(self,action_id,*,recovery=False,lock_held=False,outer_deadline=None):
        need(self.enabled and self.journal.enabled and (lock_held or self.lock.acquire(blocking=False)))
        try:
            deadline=self.monotonic()+15
            if outer_deadline is not None:deadline=min(deadline,outer_deadline)
            def remaining():
                value=deadline-self.monotonic();need(value>0);return value
            store=copy(self.journal);store._budget=remaining
            expected=None
            def owner():
                nonlocal expected
                with store._transaction() as (db,others):
                    if recovery:row,parent=store._recovery_record(db,others,action_id)
                    else:row=store._read(db,action_id);parent=store._parent(db,action_id)
                    need((row['state']=='traffic_unknown' if recovery else row['state']=='released' and row.get('cleanupVerified') is True)
                        and parent['state']=='guard_rejected' and parent.get('maintenanceBaselineArm') is True
                        and 'noDispatchClosure' not in row
                        and canonical({k:parent.get(k) for k in row['parentFence']})==canonical(row['parentFence']))
                    if not recovery:store._all(db,others,action_id)
                    identity={k:row[k] for k in ('fingerprint','token','executionPins','jobs','parentFence')}
                    if expected is None:expected=deepcopy(identity)
                    else:need(canonical(identity)==canonical(expected))
                    return row,parent
            record,parent=owner();self.native=parent['baseline']['native']
            from backend.onprem.scenarios.batch_traffic import BatchJob
            jobs=tuple(BatchJob(**j) for j in record['jobs']);proofs=[]
            def run(args):
                owner();budget=min(5,remaining())
                result=self.snapshot.driver.runner(self.snapshot.prefix+args,text=True,capture_output=True,
                    timeout=budget,check=False)
                remaining();owner()
                need(type(result.returncode) is int and result.returncode==0 and isinstance(result.stdout,str)
                     and len(result.stdout.encode())<=8*1024*1024)
                return result.stdout
            for pin in record['executionPins']:
                name,uid=pin['pod'],pin['podUid'];namespace=self.snapshot.driver.namespace
                started=self.clock()
                before=self._pin(json.loads(run(['get','pod',name,'-n',namespace,'-o','json'])),expected_name=name,expected_uid=uid)
                need(canonical(before)==canonical(pin))
                receiver=name==self.native['receiver']['podName']
                group=tuple(j for j in jobs if (j.receiver_pod,j.receiver_uid)==(name,uid)) if receiver else \
                      tuple(j for j in jobs if (j.ue_pod,j.ue_uid)==(name,uid))
                argv=worker_command('status',record['token'],group,profile=COMMISSIONING_PROFILE)
                output=run(['exec',name,'-n',namespace,'-c','traffic','--',*argv])
                match=re.fullmatch('ABSENTv2 '+re.escape(record['token'])+r' ([a-f0-9]{64})\n',output)
                need(match is not None)
                after=self._pin(json.loads(run(['get','pod',name,'-n',namespace,'-o','json'])),expected_name=name,expected_uid=uid)
                need(canonical(after)==canonical(before))
                proofs.append({'before':before,'after':after,'commandSha256':digest(argv),
                    'auditSha256':match.group(1),'observedAt':started,'processGroupsAbsent':True,
                    'flowSocketTupleSpaceAbsent':True,'observedSocketInodesAbsent':True})
            owner();remaining();now=self.clock()
            need(all(0<=now-proof['observedAt']<15 for proof in proofs))
            return {'source':'fixed-kubectl-token-absence/v1','actionId':action_id,'token':record['token'],
                'trafficFingerprint':record['fingerprint'],'observedAt':min(p['observedAt'] for p in proofs),
                'proofs':proofs,'commandsReadOnly':True,'workersRelaunched':False}
        finally:
            if not lock_held:self.lock.release()

    def recover_cleanup(self,action_id):
        """Same-owner exact-token physical recovery; NEVER rerun measurements.

        Unknown rows need this instance's actual Batch return/join fence. A new
        process cannot invent proof that another owner's command futures ended.
        Old/missing remote audit stays unknown even after cancel acknowledges.
        """
        need(self.enabled and self.journal.enabled and self.lock.acquire(blocking=False))
        try:
            deadline=self.monotonic()+80
            def remaining():
                value=deadline-self.monotonic();need(value>0);return value
            store=copy(self.journal);store._budget=remaining
            record,parent=store._recovery_owner(action_id)
            if record.get('operationLifecycle',{}).get('endedNoDispatch') is not None:
                # Never use status/cancel to invent a remote audit for workers
                # which were not started. The same actual returning owner is
                # mandatory even if this durable row survived a restart.
                proof=deepcopy(self._no_dispatch_return)
                need(type(proof) is dict and proof.get('ownerRunNonce')==getattr(self,'_operation_nonce',None))
                return store._release_no_dispatch_from_transport(action_id,proof)
            if record['state']=='released':
                proof=self._observe_absence(action_id,lock_held=True,outer_deadline=deadline)
                current,_=store._recovery_owner(action_id);need(canonical(current)==canonical(record))
                return proof
            joined=deepcopy(self._joined_recovery)
            need(isinstance(joined,dict) and joined.get('actionId')==action_id and joined.get('token')==record['token']
                and joined.get('fingerprint')==record['fingerprint'])
            self.native=parent['baseline']['native'];cancels=[]
            def run(args):
                current,_=store._recovery_owner(action_id)
                need(canonical(current)==canonical(record))
                result=self.snapshot.driver.runner(self.snapshot.prefix+args,text=True,capture_output=True,
                    timeout=min(5,remaining()),check=False)
                remaining();current,_=store._recovery_owner(action_id);need(canonical(current)==canonical(record))
                need(type(result.returncode) is int and result.returncode==0 and isinstance(result.stdout,str)
                    and len(result.stdout.encode())<=8*1024*1024)
                return result
            for pin in record['executionPins']:
                name,uid=pin['pod'],pin['podUid'];ns=self.snapshot.driver.namespace;started=self.clock()
                before=self._pin(json.loads(run(['get','pod',name,'-n',ns,'-o','json']).stdout),expected_name=name,expected_uid=uid)
                need(canonical(before)==canonical(pin));argv=worker_command('cancel',record['token'])
                result=run(['exec',name,'-n',ns,'-c','traffic','--',*argv]);need(result.stdout=='')
                after=self._pin(json.loads(run(['get','pod',name,'-n',ns,'-o','json']).stdout),expected_name=name,expected_uid=uid)
                need(canonical(after)==canonical(before))
                cancels.append({'before':before,'after':after,'commandSha256':digest(argv),
                    'exitCode':result.returncode,'stdout':result.stdout,'startedAt':started,'finishedAt':self.clock()})
            absence=self._observe_absence(action_id,recovery=True,lock_held=True,outer_deadline=deadline)
            remaining()
            return store._recovery_release_from_transport(action_id,{'source':'fixed-kubectl-traffic-recovery/v1',
                'token':record['token'],'bindingSha256':record['fingerprint'],'joined':joined,'cancels':cancels,
                'absence':absence,'measurementReplayed':False,'measurementAccepted':False})
        finally:self.lock.release()

    def operation_finished(self,action_id):
        """Same-instance actual return: joined OR separately typed no-executor."""
        returned=(isinstance(self._joined_recovery,dict) and self._joined_recovery.get('actionId')==action_id)
        no_dispatch=(type(self._no_dispatch_return) is dict
            and self._no_dispatch_return.get('actionId')==action_id
            and self._no_dispatch_return.get('ownerRunNonce')==getattr(self,'_operation_nonce',None))
        return not self.lock.locked() and (returned or no_dispatch)

    def current_no_dispatch(self,action_id):
        """Current ALL-journal ownership check, NOT remote process/socket absence.

        Separate future parent-consumer contract; current_absence remains the
        actual remote ABSENTv2 producer and must not consume this proof.
        """
        need(self.enabled and self.journal.enabled and self.lock.acquire(blocking=False))
        try:
            started=self.clock();deadline=self.monotonic()+15
            def remaining():
                value=deadline-self.monotonic();need(value>0);return value
            store=copy(self.journal);store._budget=remaining
            with store._transaction() as (db,others):
                row,parent=store._no_dispatch_record(db,others,action_id,recovery=True)
                need(row['state']=='released' and type(self._no_dispatch_return) is dict
                    and self._no_dispatch_return.get('ownerRunNonce')==getattr(self,'_operation_nonce',None)
                    and canonical(row.get('noDispatchClosure'))==canonical(self._no_dispatch_return))
                store.validate_released(row,parent)
                now=self.clock();remaining();need(finite(now) and finite(started) and 0<=now-started<15)
                return {'source':'same-owner-current-no-dispatch/v1','actionId':action_id,
                    'token':row['token'],'trafficFingerprint':row['fingerprint'],
                    'lifecycleSha256':digest(row['operationLifecycle']),
                    'closureSha256':digest(row['noDispatchClosure']),'observedAt':started,
                    'remoteAbsenceClaimed':False,'workersJoinedClaimed':False,'measurementAccepted':False}
        finally:self.lock.release()

    def _operation_event(self,event,token,jobs,wall,monotonic,code):
        if event=='ended_no_dispatch':
            # Ownership persistence after work expiry gets cleanup grace only;
            # no executor/work can start from this terminal branch.
            self.cleaning=True;self.cleanup_deadline=self.monotonic()+80
        life=self.journal._operation_from_transport(self.action,event=event,token=token,jobs=jobs,
            owner_nonce=self._operation_nonce,wall=wall,monotonic=monotonic,code=code)
        self._operation_events.append(event)
        if event=='ended_no_dispatch':self._operation_end=deepcopy(life)
        return True

    def _remaining(self, cleanup=False):
        end = self.cleanup_deadline if cleanup else self.deadline
        end=min(end,getattr(self.local,'deadline',end))
        value = end-self.monotonic(); need(value > 0)
        return value

    def _run(self, args, *, cleanup=False, timeout=5):
        budget = min(timeout, self._remaining(cleanup))
        result = self.snapshot.driver.runner(self.snapshot.prefix+args, text=True,
            capture_output=True, timeout=budget, check=False)
        self._remaining(cleanup)
        need(type(result.returncode) is int and isinstance(result.stdout,str)
             and len(result.stdout.encode()) <= 8*1024*1024)
        return result

    def _pod(self, name, cleanup=False):
        need(isinstance(name,str) and re.fullmatch('[a-z0-9][a-z0-9-]{0,252}',name))
        result=self._run(['get','pod',name,'-n',self.snapshot.driver.namespace,'-o','json'],cleanup=cleanup)
        need(result.returncode==0); return json.loads(result.stdout)

    def _pin(self, pod, *, expected_name, expected_uid):
        m,s=pod['metadata'],pod['status']; labels=m.get('labels',{})
        need(m['name']==expected_name and m['uid']==expected_uid and m['namespace']==self.snapshot.driver.namespace
             and not m.get('deletionTimestamp') and s.get('phase')=='Running')
        if expected_name==self.native['receiver']['podName']:
            need(labels.get('app.kubernetes.io/name')=='n6-embb' and labels.get('cityverse.io/runtime')=='kubeadm'
                 and labels.get('cityverse.io/role')=='upf')
        else:
            need(labels.get('cityverse.io/managed-by')=='onprem-ue-controller'
                 and labels.get('cityverse.io/generation')==str(self.native['round']['generation'])
                 and labels.get('cityverse.io/slice')=='embb')
            supis=json.loads(m.get('annotations',{}).get('cityverse.io/supis','null'))
            expected={self.native[r]['binding']['supi'] for r in ('target','control')
                      if self.native[r]['binding']['podUid']==expected_uid}
            need(isinstance(supis,list) and len(supis)==len(expected) and set(supis)==expected)
        specs=[c for c in pod['spec']['containers'] if c.get('name')=='traffic']
        statuses=[c for c in s['containerStatuses'] if c.get('name')=='traffic']
        need(len(specs)==len(statuses)==1 and specs[0].get('image')==TRAFFIC_IMAGE)
        c=statuses[0];started=seconds(c['state']['running']['startedAt'])
        need(c.get('ready') is True and c.get('imageID','').endswith('@'+TRAFFIC_IMAGE.split('@',1)[1])
             and re.fullmatch('containerd://[a-f0-9]{64}',c.get('containerID',''))
             and type(c.get('restartCount')) is int and c['restartCount']>=0 and started<=self.clock())
        return {'pod':expected_name,'podUid':expected_uid,'container':'traffic',
            'containerID':c['containerID'],'imageID':c['imageID'],'restartCount':c['restartCount'],'startedAt':started}

    def binding_diagnostic(self):
        """Bounded age-only projection, never raw identities or exception text."""
        value=getattr(self,'_binding_age_diagnostic',None)
        if type(value) is not dict or set(value)!={'phase','reason','nativeAgeSeconds','receiverAgeSeconds','receiverType'}:
            return None
        if (any(type(value[k]) is not str for k in ('phase','reason','receiverType'))
                or value['phase'] not in self._BINDING_PHASES or value['reason'] not in self._BINDING_REASONS
                or value['receiverType'] not in ('not_evaluated','number','invalid')):
            return None
        try:
            if any(v is not None and (type(v) not in (int,float) or not math.isfinite(v))
                   for v in (value['nativeAgeSeconds'],value['receiverAgeSeconds'])):
                return None
        except (TypeError,ValueError,OverflowError):
            return None
        return dict(value)

    def _binding_freshness(self,native,phase):
        # Same one clock read, short-circuit order, and original 0 <= age < 15.
        # Capture the failed latest observation, not the initial reservation.
        diagnostic={'phase':phase if phase in self._BINDING_PHASES else 'unspecified',
            'reason':'clock_invalid','nativeAgeSeconds':None,'receiverAgeSeconds':None,
            'receiverType':'not_evaluated'}
        native_age=receiver_age=None
        try:
            now=self.clock();diagnostic['reason']='native_stamp_invalid'
            native_age=now-seconds(native['observedAt'])
            native_ok=0<=native_age<15
            diagnostic['reason']=('native_nonfinite' if not math.isfinite(native_age) else
                'native_future' if native_age<0 else 'native_expired' if native_age>=15 else 'receiver_stamp_missing')
            receiver_ok=False
            if native_ok:
                stamp=native['receiver']['observedAt']
                typed=type(stamp) in (int,float)
                diagnostic['receiverType']='number' if typed else 'invalid'
                diagnostic['reason']='receiver_type'
                if typed:
                    receiver_age=now-stamp;receiver_ok=0<=receiver_age<15
                    diagnostic['reason']=('receiver_nonfinite' if not math.isfinite(receiver_age) else
                        'receiver_future' if receiver_age<0 else 'receiver_expired' if receiver_age>=15 else 'valid')
            need(native_ok and receiver_ok)
        finally:
            # Instrumentation failure must not replace any original exception.
            try:
                for key,value in (('nativeAgeSeconds',native_age),('receiverAgeSeconds',receiver_age)):
                    if type(value) in (int,float) and math.isfinite(value):diagnostic[key]=value
                self._binding_age_diagnostic=diagnostic
            except BaseException:
                self._binding_age_diagnostic=None

    def _bindings(self, native, *, phase='initial_bindings'):
        self._binding_age_diagnostic=None
        need(native.get('available') is True and native.get('qosReadback')=='QoS Enable: 1')
        self._binding_freshness(native,phase)
        scope=native['round'];parent=self.parent
        need(scope['roundId']==parent['roundId'] and all(type(scope[k]) is int
             and scope[k]==parent['snapshot'][k] for k in ('generation','sequence','policyRevision')))
        previous=parent['baseline']['native']
        need(canonical(native['podIncarnations'])==canonical(previous['podIncarnations']))
        need(canonical({k:native['receiver'][k] for k in ('podName','podUid','ip','trafficContainer')})==
             canonical({k:previous['receiver'][k] for k in ('podName','podUid','ip','trafficContainer')}))
        receiver=native['receiver']; need(receiver['ip']=='172.22.61.20')
        result=[]
        for role in ('target','control'):
            b=native[role]['binding'];old=parent['baseline']['native'][role]['binding']
            keys=('supi','podUid','ueIp','tun','sessionId','smContextRef','dnn','sst','sd','upf')
            need(canonical({k:b[k] for k in keys})==canonical({k:old[k] for k in keys}))
            session=native[role]['session']; prior=parent['baseline']['native'][role]['session']
            need(session['pfcpSeid']==prior['pfcpSeid'] and native['upf']['epoch']==parent['baseline']['native']['upf']['epoch'])
            pod=self.ue_names[b['podUid']]
            result.append({'supi':b['supi'],'pod':pod,'podUid':b['podUid'],'ip':b['ueIp'],'tun':b['tun'],
                'generation':scope['generation'],'slice':'embb','receiverPod':receiver['podName'],
                'receiverUid':receiver['podUid'],'sessionId':b['sessionId'],'pfcpSeid':session['pfcpSeid'],
                'smContextRef':b['smContextRef'],'dnn':b['dnn'],'sst':b['sst'],'sd':b['sd'],
                'upf':b['upf'],'upfEpoch':native['upf']['epoch']})
        return result

    def _owner(self, cleanup=False):
        row=(self.journal._cleanup_owner(self.action) if cleanup else self.journal.check(self.action))
        need(row['fingerprint']==self.record['fingerprint']);self._remaining(cleanup)
        return True

    def _execute(self, pod, uid, argv, timeout):
        # A release's short per-call budget includes ALL ownership/GET/exec/GET
        # work. Thread-local because parallel worker and control calls overlap.
        need(finite(timeout) and 0<timeout<=38)
        self.local.deadline=self.monotonic()+timeout
        try:return self._execute_inner(pod,uid,argv,timeout)
        finally:del self.local.deadline

    def _execute_inner(self, pod, uid, argv, timeout):
        need(isinstance(argv,list) and len(argv)==8);role=argv[4]
        cleanup=role=='cancel';need(not self.cleaning or cleanup)
        need((pod,uid) in self.pins)
        need(cleanup or ((role in ('server','ready'))==any((j.receiver_pod,j.receiver_uid)==(pod,uid) for j in self.jobs)))
        group=tuple(j for j in self.jobs if (j.receiver_pod,j.receiver_uid)==(pod,uid)) if role=='server' else \
              tuple(j for j in self.jobs if (j.ue_pod,j.ue_uid)==(pod,uid))
        if role in ('ready','cancel'):group=()
        need(isinstance(argv[6],str) and re.fullmatch('[0-9]+',argv[6]))
        epoch=int(argv[6]); need((role=='release' and self.clock()+1<epoch<=self.clock()+7) or (role!='release' and epoch==0))
        expected=worker_command(role,self.token,group,epoch=epoch,
            **({} if cleanup else {'profile':COMMISSIONING_PROFILE}))
        need(argv==expected)
        self._owner(cleanup)
        before=self._pin(self._pod(pod,cleanup),expected_name=pod,expected_uid=uid)
        need(canonical(before)==canonical(self.pins[(pod,uid)]))
        self._owner(cleanup);started=self.clock()
        result=self._run(['exec',pod,'-n',self.snapshot.driver.namespace,'-c','traffic','--',*argv],
            cleanup=cleanup,timeout=timeout)
        after=self._pin(self._pod(pod,cleanup),expected_name=pod,expected_uid=uid)
        self._owner(cleanup);finished=self.clock()
        need(canonical(after)==canonical(before))
        if cleanup:
            need(self.sweep in (0,1))
            with self.receipt_lock:
                self.sweeps[self.sweep].append({'before':before,'after':after,'commandSha256':digest(argv),
                    'exitCode':result.returncode,'stdout':result.stdout,'startedAt':started,'finishedAt':finished})
        need(result.returncode==0 and (not cleanup or result.stdout==''))
        return result.stdout

    def _cleanup_event(self,event,at):
        self.events.append(event)
        if event=='sweep1_begin':
            self.cleaning=True;self.cleanup_deadline=self.monotonic()+80;self.sweep=0
        elif event=='workers_joined': self.joined=at
        elif event=='sweep2_begin':self.sweep=1

    def _receipt(self,token,phase,raw,diagnostics):
        need(all(type(row.get('startedAt')) in (int,float) and row['startedAt']>=self.record['createdAt'] for row in raw.values()))
        need(all('receiverStartedAt' not in row or row['receiverStartedAt']>=self.record['createdAt'] for row in raw.values()))
        self.journal.receipt(self.action,token=token,jobs=self.jobs,raw=raw,
            phase=phase if phase in ('native_postflight','evidence_reduce','cleanup','final_freshness') else 'failure')
        return True

    def _native_guard(self,jobs):
        self._binding_age_diagnostic=None
        self._native_guard_count=getattr(self,'_native_guard_count',0)+1
        phase='first_native_guard' if self._native_guard_count==1 else 'postflight_native_guard'
        self._owner();latest=self.observer.observe(self.parent['binding']['supi'])
        need(canonical([asdict(j) for j in build_jobs(self._bindings(latest,phase=phase),aggregate_kbps=8000,
            profile=COMMISSIONING_PROFILE)])==canonical([asdict(j) for j in jobs]))
        need(canonical(latest['podIncarnations'])==canonical(self.native['podIncarnations'])
             and canonical(latest['receiver']['trafficContainer'])==canonical(self.native['receiver']['trafficContainer']))
        need(all(canonical({k:latest[r]['session'][k] for k in ('pfcpSeid','uplinkTeid','downlinkTeid')})==
                 canonical({k:self.native[r]['session'][k] for k in ('pfcpSeid','uplinkTeid','downlinkTeid')})
                 for r in ('target','control')))
        self._remaining();self.latest_native=latest;return True

    def run(self, action_id):
        """Actual reserved-parent path; never accepts client jobs or closure JSON."""
        need(self.enabled and self.journal.enabled and self.lock.acquire(blocking=False))
        reserved=False;released=False;error=None;result=None
        try:
            self._binding_age_diagnostic=None;self._native_guard_count=0
            self.deadline=self.monotonic()+38;self.action=action_id;self.cleaning=False
            self.journal=copy(self.journal)
            self.journal._budget=lambda:self._remaining(self.cleaning)
            self.parent=self.journal._unstarted_parent(action_id)
            self._joined_recovery=None
            self._no_dispatch_return=None;self._operation_nonce=secrets.token_hex(16)
            self._operation_events=[];self._operation_end=None
            self.observer=object.__new__(_BudgetSnapshot);self.observer.__dict__.update(self.snapshot.__dict__)
            self.observer.pins=None;self.observer.ambr=None;self.observer.lock=threading.Lock()
            self.observer.outer_remaining=self._remaining
            self.native=self.observer.observe(self.parent['binding']['supi']);need(self.native.get('available') is True)
            r=self._run(['get','pods','-n',self.snapshot.driver.namespace,'-o','json']);need(r.returncode==0)
            pods=json.loads(r.stdout)['items'];self.ue_names={}
            for role in ('target','control'):
                uid=self.native[role]['binding']['podUid'];matches=[p for p in pods if p['metadata']['uid']==uid]
                need(len(matches)==1);self.ue_names[uid]=matches[0]['metadata']['name']
            bindings=self._bindings(self.native);self.jobs=build_jobs(bindings,aggregate_kbps=8000,profile=COMMISSIONING_PROFILE)
            identities={(j.ue_pod,j.ue_uid) for j in self.jobs}|{(j.receiver_pod,j.receiver_uid) for j in self.jobs}
            self.pins={(name,uid):self._pin(self._pod(name),expected_name=name,expected_uid=uid) for name,uid in sorted(identities)}
            receiver=self.native['receiver'];pin=self.pins[(receiver['podName'],receiver['podUid'])];c=receiver['trafficContainer']
            need(all(pin[k]==c[k] for k in ('containerID','imageID','restartCount')) and pin['startedAt']==seconds(c['state']['running']['startedAt']))
            self.token=secrets.token_hex(16);self.cleaning=False;self.cleanup_deadline=0;self.sweep=None
            self.sweeps=[[],[]];self.events=[];self.joined=None;self.receipt_lock=threading.Lock()
            def reserve(token,jobs):
                nonlocal reserved
                need(token==self.token and jobs==self.jobs)
                self.record,fresh=self.journal.reserve(action_id,token=token,jobs=jobs,
                    execution_pins=list(self.pins.values()),deadline=self.clock()+self._remaining())
                need(fresh);reserved=True;self.journal.claim(action_id);return True
            # Reserve before sample so any subsequent exception is quarantined.
            reserve(self.token,self.jobs);reserved=True
            batch=BatchTraffic(execute=self._execute,fence=lambda:self._owner(self.cleaning),native_guard=self._native_guard,
                diagnostic_reporter=self._receipt,failure_reporter=lambda token,phase,code,exits:
                    self.journal._failure_from_transport(action_id,token=token,phase=phase,code=code),
                clock=self.clock,monotonic=self.monotonic,cleanup_observer=self._cleanup_event,
                operation_observer=self._operation_event)
            try:
                result=batch.sample(bindings,token=self.token,reserve=lambda token,jobs:
                    token==self.token and jobs==self.jobs and self._owner(),aggregate_kbps=8000,profile=COMMISSIONING_PROFILE)
            except Exception as exc:error=exc
            if self._operation_events==['started','ended_no_dispatch']:
                # This line runs only AFTER actual synchronous sample unwind.
                # Durable callback return alone is not the same-owner fence.
                try:
                    row,_=self.journal._no_dispatch_owner(action_id)
                    need(error is not None and canonical(row['operationLifecycle'])==canonical(self._operation_end))
                    returned={'source':'fixed-batch-never-dispatched/v1','actionId':action_id,
                        'token':self.token,'trafficFingerprint':self.record['fingerprint'],
                        'ownerRunNonce':self._operation_nonce,'lifecycleSha256':digest(row['operationLifecycle']),
                        'returnedAt':self.clock(),'returnedMonotonic':self.monotonic(),
                        'measurementAccepted':False,'workersJoinedClaimed':False,'remoteAbsenceClaimed':False}
                    self.journal.validate_no_dispatch_closure(row,returned,now=self.clock())
                    self._no_dispatch_return=returned
                except Exception:
                    if error is not None:error.diagnostic_persistence_failed=True
                    else:raise
                raise error  # Original failure remains; no success/two-sweep/raw invention.
            if 'workers_joined' in self.events and finite(self.joined):
                self._joined_recovery={'source':'same-owner-batch-returned-and-workers-joined/v1',
                    'actionId':action_id,'token':self.token,'fingerprint':self.record['fingerprint'],
                    'workersJoinedAt':self.joined,'observedAt':self.clock()}
            try:
                need(self.events==['sweep1_begin','sweep1_end','workers_joined','sweep2_begin','sweep2_end'])
                self.journal._release_from_transport(action_id,{'source':'fixed-kubectl-batch-closure/v1',
                    'token':self.token,'bindingSha256':self.record['fingerprint'],'workersJoinedAt':self.joined,'sweeps':self.sweeps})
                released=True
            except Exception as exc:
                try:self.journal.unknown(action_id,reason='cleanup_unverified')
                except Exception:
                    (error if error is not None else exc).diagnostic_persistence_failed=True
                if error is None:error=exc
            if error is not None:raise error
            self._remaining()
            self._bindings(self.latest_native,phase='final_freshness')  # original native stamps must still be fresh after cleanup
            self.journal._parent_after_release(action_id);self._remaining()
            return {**result,'source':'fixed-kubectl-commissioning-baseline/v1','baselineVerified':True,
                'effectVerified':False,'completeCapabilityPassed':False,'executionBudgetSeconds':38,'cleanupGraceSeconds':80}
        except Exception as exc:
            if reserved:
                try:
                    if not released:
                        self.journal.unknown(action_id,reason='worker_unknown')
                except Exception:exc.diagnostic_persistence_failed=True
            raise
        finally:self.lock.release()
