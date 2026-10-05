"""Default-OFF real capture phase; never issues N5 or creates a policy parent.

Trusted startup injects actual snapshot, OfficialN5Adapter, CaptureResources and
protected HMAC key. There is deliberately no HTTP route or client envelope input.
"""
from copy import deepcopy
import re,time
from urllib.parse import urlsplit
from backend.onprem.policy.policy import OfficialN5Adapter,PolicyBlocked,canonical
from backend.onprem.policy.policy_resources import CaptureResources
from backend.onprem.evidence.commissioning_ownership import CommissioningCaptureOwnership
from backend.onprem.evidence.capture_contract import SCHEMA_BIDIR,PROFILE_BIDIR,PORTS_BIDIR,sign_intent,target_flow_descriptions
from backend.onprem.policy.amf_binding_provider import seconds


class CommissioningCapturePhase:
    def __init__(self,snapshot,adapter,resources,*,key,key_id,enabled=False,clock=time.time):
        if not isinstance(adapter,OfficialN5Adapter) or not isinstance(resources,CaptureResources):
            raise PolicyBlocked('capture.trusted_dependencies_required')
        if adapter.journal.path.resolve()!=resources.journal.path.resolve():
            raise PolicyBlocked('capture.journal_mismatch')
        if type(key) is not bytes or len(key)!=32 or resources.keys.get(key_id)!=key:
            raise PolicyBlocked('capture.key_configuration')
        self.snapshot,self.adapter,self.resources=snapshot,adapter,resources
        self.key,self.key_id,self.enabled,self.clock=key,key_id,enabled is True,clock
        self.ownership=CommissioningCaptureOwnership(adapter.journal,resources.inventory)

    @staticmethod
    def _need(ok):
        if not ok:raise PolicyBlocked('capture.commissioning_fence')

    def _current(self,parent):
        native=self.snapshot.observe(parent['binding']['supi'])
        validation=parent['snapshot']
        if parent.get('maintenanceBaselineArm') is True:
            prepared=parent.get('armPreparation',{})
            self._need(prepared.get('source')=='durable-baseline-native-prearm/v1'
                and prepared.get('parentFingerprint')==parent['fingerprint'])
            windows=prepared['baselineReceipt']['windows']
            self._need(len(windows)==4 and all(0<=self.clock()-w[k]<15 for w in windows
                for k in ('finishedAt','receiverFinishedAt')))
            self._same_native(parent['baseline']['native'],native)
            self._same_native(prepared['native'],native)
            validation=self._fresh_snapshot(parent,native)
        body=self.adapter.build_bidirectional_request(parent['binding'],parent['profile'],validation,native,round_id=parent['roundId'])
        request=parent['request'];callback=request['ascReqData']['notifUri']
        if callback!=self.adapter.callback:
            parsed,fixed=urlsplit(callback),urlsplit(self.adapter.callback)
            self._need((parsed.scheme,parsed.netloc)==(fixed.scheme,fixed.netloc) and not parsed.query and not parsed.fragment
                and not parsed.username and not parsed.password and re.fullmatch('/notifications/'+re.escape(parent['id'])+'/[a-f0-9]{64}',parsed.path))
            registered=parent.get('callbackRegistration',{})
            self._need(registered.get('source')=='owned-af-callback-registrar' and registered.get('actionId')==parent['id']
                and registered.get('fingerprint')==parent['fingerprint'] and registered.get('uri')==callback
                and type(registered.get('registeredAt')) in (int,float)
                and parent['createdAt']<=registered['registeredAt']<=self.clock())
            # Exact registrar result is frozen in the durable actual parent;
            # no caller-selected callback overrides the prepared request.
            body['ascReqData']['notifUri']=callback
        self._need(canonical(body)==canonical(request))
        return native

    def _same_native(self, original, current):
        self._need(current.get('available') is True and canonical(original['round'])==canonical(current['round'])
            and canonical(original['podIncarnations'])==canonical(current['podIncarnations'])
            and original['netns']==current['netns'] and original['upf']['epoch']==current['upf']['epoch'])
        for role in ('target','control'):
            keys=('supi','podUid','ueIp','tun','sessionId','smContextRef','dnn','sst','sd','upf')
            self._need(canonical({k:original[role]['binding'][k] for k in keys})==
                canonical({k:current[role]['binding'][k] for k in keys}))
            keys=('pfcpSeid','uplinkTeid','downlinkTeid')
            self._need(canonical({k:original[role]['session'][k] for k in keys})==
                canonical({k:current[role]['session'][k] for k in keys}))
        keys=('podName','podUid','ip','trafficContainer')
        self._need(canonical({k:original['receiver'][k] for k in keys})==
            canonical({k:current['receiver'][k] for k in keys}))

    def _fresh_snapshot(self,parent,native):
        self._need(all(native['round'][k]==parent['snapshot'][k] and type(native['round'][k]) is int
            for k in ('generation','sequence','policyRevision')) and native['round']['roundId']==parent['roundId'])
        # A DISTINCT authoritative observation, not a re-date of the decision.
        return {**parent['snapshot'],'observedAt':native['observedAt']}

    def baseline_then_arm(self,action_id,round_id,binding,profile,snapshot,baseline):
        """Typed maintenance experiment; always cancels capture, NEVER calls N5.

        Replay is refused, not reported as a newly successful experiment. Unknown
        worker/capture ownership is left durable and blocks any blind retry.
        """
        from backend.onprem.scenarios.commissioning_traffic_adapter import FixedCommissioningBaseline
        self._need(type(baseline) is FixedCommissioningBaseline and baseline.snapshot is self.snapshot
            and baseline.journal.journal.path.resolve()==self.adapter.journal.path.resolve()
            and baseline.journal.inventory.resolve()==self.resources.inventory.resolve()
            and self.key_id=='capture-v2')
        parent,fresh=self.adapter.reserve_baseline_capture(action_id,round_id,binding,profile,snapshot,self)
        self._need(fresh)
        error=None;armed=False;closure=None
        try:
            self.ownership.check(parent)
            baseline.run(action_id)
            proof=baseline.verified_receipt(action_id)
            native=self.snapshot.observe(binding['supi']);self._same_native(parent['baseline']['native'],native)
            validation=self._fresh_snapshot(parent,native)
            body=self.adapter.build_bidirectional_request(binding,profile,validation,native,round_id=round_id)
            self._need(canonical(body)==canonical(parent['request']))
            self.ownership.check(self.adapter.journal.get(action_id))
            # Recheck actual original raw timestamps AFTER the native observation.
            self._need(canonical(baseline.verified_receipt(action_id))==canonical(proof))
            # This is an actual validation instant, NOT capture ready.receivedAt.
            # Recheck original window ends at this instant before persisting it.
            import hashlib,math
            validated_at=self.clock()
            self._need(type(validated_at) in (int,float) and math.isfinite(validated_at)
                and len(proof['windows'])==4 and all(0<=validated_at-w[k]<15
                    for w in proof['windows'] for k in ('finishedAt','receiverFinishedAt')))
            acceptance={'source':'baseline-validation/v1','validatedAt':validated_at,
                'parentFingerprint':parent['fingerprint'],'receiptSha256':hashlib.sha256(canonical(proof).encode()).hexdigest()}
            self.adapter.journal.transition(action_id,{'create_inflight'},'create_inflight',
                armPreparation={'source':'durable-baseline-native-prearm/v1','parentFingerprint':parent['fingerprint'],
                    'baselineReceipt':proof,'baselineAcceptance':acceptance,
                    'acceptanceSha256':hashlib.sha256(canonical(acceptance).encode()).hexdigest(),
                    'validationSnapshot':validation,'native':deepcopy(native)})
            self.prepare(action_id);armed=True
        except Exception as exc:error=exc
        finally:
            try:
                with self.adapter.journal.connect() as db:
                    exists=db.execute('SELECT id FROM policy_actions WHERE id=?',('capture:'+action_id,)).fetchone()
                if exists:closure=self.reconcile(action_id,cancel=True)
            except Exception as exc:
                if error is None:error=exc
                else:error.capture_cleanup_unverified=True
            # Rejecting a NO-POST parent never releases unknown child ownership.
            try:
                self.adapter.journal.transition(action_id,{'create_inflight'},'guard_rejected',
                    reason='Maintenance baseline/arm only; N5 never dispatched',
                    maintenanceArm={'armed':armed,'captureClosed':bool(closure and closure.get('state')=='released'),
                        'effectVerified':False,'completeCapabilityPassed':False})
            except Exception as exc:
                if error is None:error=exc
                else:error.diagnostic_persistence_failed=True
        if error is not None:
            try:self._record_failed_operation_end(action_id,error,baseline)
            except Exception:error.diagnostic_persistence_failed=True
            raise error
        self._need(armed and closure and closure['state']=='released')
        self.adapter.close_baseline_capture(action_id,self,baseline)
        return {'baselineVerified':True,'captureArmed':True,'captureClosed':True,'n5Dispatched':False,
            'effectVerified':False,'completeCapabilityPassed':False}

    def _record_failed_operation_end(self,action_id,error,baseline):
        """Durable end of this one-shot producer, never a cleanup assertion."""
        import math
        parent=self.adapter.journal.get(action_id);ended=self.clock()
        self._need(parent['state']=='guard_rejected' and parent.get('maintenanceBaselineArm') is True
            and type(ended) in (int,float) and math.isfinite(ended) and ended>=parent['createdAt'])
        # Fixed bounded class name only; no remote stderr, key or exception text.
        kind=type(error).__name__
        self._need(re.fullmatch('[A-Za-z_][A-Za-z0-9_]{0,79}',kind) is not None)
        import json
        with self.adapter.journal._capture_transaction(self.resources.inventory) as (db,databases):
            actual=json.loads(db.execute('SELECT record FROM policy_actions WHERE id=?',(action_id,)).fetchone()[0])
            self._need(canonical(actual)==canonical(parent))
            children={}
            for kind in ('traffic','capture'):
                row=db.execute('SELECT record FROM policy_actions WHERE id=?',(kind+':'+action_id,)).fetchone()
                children[kind]=json.loads(row[0])['fingerprint'] if row else None
            self._need(children['traffic'] is None or baseline.operation_finished(action_id))
            parent['maintenanceFailure']={'source':'maintenance-operation-ended/v1','parentFingerprint':parent['fingerprint'],
                'actionId':action_id,'roundId':parent['roundId'],'generation':parent['binding']['generation'],
                'endedAt':ended,'errorType':type(error).__name__,'outcome':'failed','n5Dispatched':False,
                'childReservations':children}
            self.adapter.journal._capture_save(db,parent)

    def reconcile_failed(self,action_id,baseline):
        """Explicit failed-pilot reconciliation; no traffic rerun or N5.

        Unknown traffic must first be recovered by its exact owned producer.
        Capture unknown is only observed, never rearmed or blindly recancelled.
        """
        parent=self.adapter.journal.get(action_id)
        self._need(parent['state']=='guard_rejected' and parent.get('maintenanceFailure',{}).get('source')
            =='maintenance-operation-ended/v1')
        with self.adapter.journal.connect() as db:
            exists=db.execute('SELECT id FROM policy_actions WHERE id=?',('capture:'+action_id,)).fetchone()
        if exists:self.reconcile(action_id,cancel=True)
        return self.adapter.close_failed_baseline_capture(action_id,self,baseline)

    def _intent(self,parent,native):
        now=self.clock();upf=native['upf'];receiver=native['receiver']
        pins=[p for p in native['podIncarnations'].values() if p['labels'].get('app.kubernetes.io/name')=='upf-embb']
        self._need(len(pins)==1 and 0<=now-receiver['observedAt']<=15)
        intent={'schemaVersion':SCHEMA_BIDIR,'profileId':PROFILE_BIDIR,'actionId':parent['id'],'roundId':parent['roundId'],
            'generation':native['round']['generation'],'sourcePolicyRevision':native['round']['policyRevision'],
            'targetPolicyRevision':native['round']['policyRevision']+1,'sourceSequence':native['round']['sequence'],
            'issuedAt':now,'expiresAt':now+45,'nativeObservedAt':seconds(native['observedAt']),
            'upfPodUid':pins[0]['uid'],'upfEpoch':upf['epoch'],'netns':native['netns'],'receiverPodUid':receiver['podUid']}
        for role in ('target','control'):
            binding,session=native[role]['binding'],native[role]['session']
            intent[role]={'supi':binding['supi'],'ip':binding['ueIp'],'sessionId':binding['sessionId'],
                'smContextRef':binding['smContextRef'],'uePodUid':binding['podUid'],'tun':binding['tun'],
                'seid':session['pfcpSeid'],'ulTeid':session['uplinkTeid'],'dlTeid':session['downlinkTeid'],
                'receiverPorts':deepcopy(PORTS_BIDIR[role])}
        intent['targetFlowDescriptions']=target_flow_descriptions(intent['target']['ip'])
        return intent

    def prepare(self,action_id):
        self._need(self.enabled and self.resources.enabled)
        parent=self.adapter.journal.get(action_id)  # Never reserve/fabricate parent.
        self.ownership.check(parent)
        native=self._current(parent);intent=self._intent(parent,native)
        envelope=sign_intent(intent,key=self.key,key_id=self.key_id,now=self.clock())
        capture=self.resources.prepare(envelope)  # Durable claim before actual exec.
        try:
            return self.validate_ready(action_id,capture['id'])
        except Exception:
            # No POST exists here. Keep physical ownership quarantined until
            # exact cancel/status/process-absence reconciliation succeeds.
            self.adapter.journal.mark_capture_unknown(self.resources.inventory,capture['id'],now=self.clock())
            raise

    def validate_ready(self,action_id,capture_id):
        self._need(self.enabled and self.resources.enabled)
        parent=self.adapter.journal.get(action_id)
        owned=self.ownership.check(parent,capture_id=capture_id);capture=owned['capture']
        native=self._current(parent);current=self._intent(parent,native);original=capture['intent']
        for key in ('roundId','generation','sourcePolicyRevision','targetPolicyRevision','sourceSequence',
                    'upfPodUid','upfEpoch','netns','receiverPodUid','target','control','targetFlowDescriptions'):
            self._need(canonical(current[key])==canonical(original[key]))
        pod=self.resources._fence(original,baseline=True)
        self._need(all(pod[k]==capture['executionFence'][k] for k in ('podUid','containerID','image')))
        process=self.resources.transport.process(capture['process'])
        self._need(process.get('present') is True and process.get('workerMatch') is True
            and all(process.get(k)==capture['process'][k] for k in ('startTicks','bootId')))
        self.ownership.check(parent,capture_id=capture_id)
        now=self.clock()
        self._need(0<=now-seconds(native['observedAt'])<=15 and 0<=now-native['receiver']['observedAt']<=15
            and 0<=now-process['observedAt']<=15 and now<original['expiresAt'])
        return {'captureId':capture_id,'state':'capture_ready','roundId':parent['roundId'],
                'source':'registered-owned-native-capture','observedAt':native['observedAt'],
                'freshnessDeadline':min(seconds(native['observedAt'])+15,
                    native['receiver']['observedAt']+15,process['observedAt']+15,original['expiresAt'],
                    *(seconds(native[role]['amf'][field])+15 for role in ('target','control')
                      for field in ('observedAt','bindingObservedAt','nativeBindingObservedAt'))),
                'postAuthorized':False,'completeCapabilityPassed':False}

    def reconcile(self,action_id,*,cancel=False):
        """Exact cleanup remains possible with foreign owners or rejected parent.

        Unknown arm never resends cancel; historical status proves actual closure.
        Captured evidence remains invalid after failed/cancelled protocol.
        """
        self._need(self.enabled and self.resources.enabled)
        parent=self.adapter.journal.get(action_id);capture=self.adapter.journal.get('capture:'+action_id)
        self._need(capture.get('kind')=='capture_ownership' and capture.get('policyActionId')==action_id
            and capture.get('roundId')==parent['roundId'] and capture.get('parentFence',{}).get('fingerprint')==parent.get('fingerprint'))
        if cancel and capture['state'] in ('capture_ready','capture_pfcp_accepted'):
            self.resources.cancel(capture['id'])
        return self.resources.reconcile_closed(capture['id'])

    def current_capture_absence(self,action_id):
        """Read-only current physical proof, distinct from old sealed/closed data."""
        import hashlib,hmac,math
        from backend.onprem.evidence.capture_contract import canonical as wire
        self._need(self.enabled and self.resources.enabled and self.key_id=='capture-v2')
        started=time.monotonic()
        def budget():self._need(time.monotonic()-started<15)
        parent=self.adapter.journal.get(action_id);record=self.adapter.journal.get('capture:'+action_id)
        self._need(parent['state']=='guard_rejected' and parent.get('maintenanceBaselineArm') is True
            and record['state']=='released' and record['policyActionId']==action_id
            and record['parentFence']['fingerprint']==parent['fingerprint'])
        body={'keyId':self.key_id,'intent':record['intent']}
        envelope={**body,'signature':hmac.new(self.key,wire(body),hashlib.sha256).hexdigest()}
        self._need(hashlib.sha256(wire(envelope)).hexdigest()==record['envelopeDigest']);budget()
        before=self.resources._fence(record['intent']);budget()
        expected=record['executionFence']
        self._need(all(before[k]==expected[k] for k in ('podUid','containerID','image')))
        status=self.resources.transport.status(envelope);budget()
        self._need(status.get('schema')=='cityverse.capture-status/v1' and status.get('actionId')==action_id
            and status.get('roundId')==parent['roundId'] and status.get('token')==record['envelopeDigest']
            and status.get('intentSha256')==hashlib.sha256(wire(record['intent'])).hexdigest()
            and status.get('process')==record['process'] and status.get('policyEffectClaimed') is False
            and status.get('state') in ('claimed','sealed','unknown'))
        actual=self.resources.transport.process(record['process']);budget()
        self._need(actual.get('present') is False and actual.get('bootId')==record['process']['bootId'])
        after=self.resources._fence(record['intent']);budget()
        self._need(all(after[k]==expected[k] for k in ('podUid','containerID','image')))
        now=self.clock();stamps=[before['observedAt'],status['observedAt'],actual['observedAt'],after['observedAt']]
        self._need(all(type(v) in (int,float) and math.isfinite(v) and 0<=now-v<15 for v in stamps))
        self._need(self.adapter.journal.get(action_id)==parent and self.adapter.journal.get(record['id'])==record)
        budget()
        return {'source':'fixed-capture-current-absence/v1','actionId':action_id,'captureId':record['id'],
            'fingerprint':record['fingerprint'],'observedAt':min(stamps),'executionFence':deepcopy(expected),
            'process':deepcopy(record['process']),'processAbsent':True,'commandsReadOnly':True}
