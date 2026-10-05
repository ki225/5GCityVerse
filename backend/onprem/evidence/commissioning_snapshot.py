"""Read-only two-UE commissioning observation, never a policy actuator.

Factory dependencies are actual trusted startup controller/ledger/driver objects.
Pod names are discovered from Kubernetes, not request JSON. First identities stay
pinned for this instance. Capture/measurement/effect remain explicitly unavailable.
"""
from copy import copy,deepcopy
from contextlib import contextmanager
from pathlib import Path
import ipaddress,json,math,re,sqlite3,threading,time
from backend.onprem.policy.amf_binding_provider import SameAuthorityAmfProvider,need,strict,seconds
from backend.onprem.policy.pcf_absence import scope_for_round
from backend.onprem.scenarios.rounds import RoundLedger
from backend.onprem.runtime.ue import UEController,GenerationStore
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE

SLICES=('embb','urllc','mmtc','v2x')
FAILURE_STAGES=('lock','ledger','bindings','pods','amf','upf','receiver','final_identity','freshness')
FRESHNESS_GATES=('parse_timestamps','initial_window','maturity_budget','maturity_deadline',
                 'final_clock','clock_continuity','final_window','observation_deadline')
FRESHNESS_SOURCES=('upf','qos','target_amf','target_binding','target_native_binding',
                   'control_amf','control_binding','control_native_binding','target_session','control_session')

def safe_freshness_diagnostic(value):
    """Bounded numeric projection only; no source data or exception strings."""
    try:
        keys={'gate','sourceAgesSeconds','receiverAgeSeconds','remainingSeconds','clockDeltaSeconds'}
        if type(value) is not dict or set(value)!=keys or value['gate'] not in FRESHNESS_GATES:return None
        ages=value['sourceAgesSeconds']
        if type(ages) is not dict or set(ages)!=set(FRESHNESS_SOURCES):return None
        numbers=list(ages.values())+[value[k] for k in ('receiverAgeSeconds','remainingSeconds','clockDeltaSeconds')]
        if any(v is not None and (type(v) not in (int,float) or not math.isfinite(v)) for v in numbers):return None
        return deepcopy(value)
    except BaseException:return None

def receiver_address(output):
    """Strict observed BusyBox1.36 one-line IPv4 contract; no JSON fallback."""
    rows=output.splitlines();need(len(rows)==1)
    match=re.fullmatch(r'[1-9][0-9]*: n6\s+inet ([0-9.]+/[0-9]+) brd ([0-9.]+) scope global n6\\\s+valid_lft forever preferred_lft forever',rows[0])
    need(match is not None)
    interface=ipaddress.IPv4Interface(match[1]);broadcast=ipaddress.IPv4Address(match[2])
    need(str(interface.ip)=='172.22.61.20' and interface.network.prefixlen==24
         and broadcast==interface.network.broadcast_address)
    return str(interface.ip)

class CommissioningSnapshot:
    def __init__(self,controller,ledger,*,kubectl,kubeconfig,clock=time.time,monotonic=time.monotonic,sleeper=time.sleep):
        driver=controller.driver
        need(isinstance(controller,UEController) and isinstance(controller.store,GenerationStore) and isinstance(ledger,RoundLedger))
        need(driver is not None and callable(getattr(driver,'runner',None)) and callable(ledger.current) and callable(controller.status))
        need(Path(kubectl).is_absolute() and Path(kubeconfig).is_absolute() and Path(kubeconfig).is_file())
        need(isinstance(driver.context,str) and driver.context and not any(x in driver.context.lower() for x in ('eks','arn:','kind','minikube')))
        need(driver.namespace=='free5gc-onprem')
        self.controller,self.ledger,self.driver=controller,ledger,driver
        self.prefix=[str(kubectl),'--kubeconfig',str(kubeconfig),'--context',driver.context]
        self.clock,self.monotonic=clock,monotonic;self.pins=None;self.ambr=None;self.deadline=0
        self.sleeper=sleeper
        self.lock=threading.Lock()

    def _remaining(self):
        remaining=self.deadline-self.monotonic();need(remaining>0);return min(5,remaining)

    def _run(self,args,timeout=5):
        # Only internal constants and observed safe Kubernetes names enter args.
        need(args[0] in ('get','exec'))
        result=self.driver.runner(self.prefix+args,text=True,capture_output=True,timeout=min(timeout,self._remaining()),check=False)
        self._remaining();need(result.returncode==0 and isinstance(result.stdout,str) and len(result.stdout.encode())<=8*1024*1024)
        if args[:2]==['get','pod'] and self.pins is not None:
            pod=json.loads(result.stdout);name=pod['metadata']['name']
            need(name in self.pins and strict(self._identity(pod),self.pins[name]))
        return result.stdout

    def _identity(self,pod):
        m,s=pod['metadata'],pod['status'];need(m['namespace']==self.driver.namespace and not m.get('deletionTimestamp') and s['phase']=='Running')
        need(isinstance(m['uid'],str) and m['uid'] and s['containerStatuses'])
        result={'uid':m['uid'],'labels':m.get('labels',{}),'containers':[]}
        for c in s['containerStatuses']:
            need(c.get('ready') is True and type(c.get('restartCount')) is int and c['restartCount']>=0
                 and re.fullmatch(r'.+@sha256:[0-9a-f]{64}',c.get('imageID','')))
            need(isinstance(c.get('containerID'),str) and c['containerID'] and seconds(c['state']['running']['startedAt'])<=self.clock()+1)
            result['containers'].append({k:deepcopy(c[k]) for k in ('name','containerID','imageID','restartCount','state')})
        return result

    def _discover(self):
        items=json.loads(self._run(['get','pods','-n',self.driver.namespace,'-o','json']))['items']
        selected={}
        for app in ('free5gc-amf',*('gnb-'+s for s in SLICES),'upf-embb','n6-embb'):
            rows=[p for p in items if p['metadata'].get('labels',{}).get('app.kubernetes.io/name')==app];need(len(rows)==1)
            p=rows[0];labels=p['metadata']['labels']
            if app=='free5gc-amf':need(labels.get('nf')=='amf');required={'amf'}
            else:
                need(labels.get('cityverse.io/runtime')=='kubeadm' and labels.get('cityverse.io/role')==('ran' if app.startswith('gnb-') else 'upf'))
                required={app} if app.startswith('gnb-') else {'n6-embb','traffic'} if app=='n6-embb' else {'upf-embb','upf-evidence'}
                if app=='n6-embb':
                    need(len([c for c in p['spec']['containers'] if c.get('name')=='traffic' and c.get('image')==TRAFFIC_IMAGE])==1)
                    need(len([c for c in p['status']['containerStatuses'] if c.get('name')=='traffic'
                              and c.get('imageID','').endswith('@'+TRAFFIC_IMAGE.split('@',1)[1])])==1)
            need(required<={c['name'] for c in p['status']['containerStatuses']})
            selected[app]=p
        callbacks=[p for p in items if p['metadata'].get('name','').startswith('cityverse-af-callback-')
                   and not p['metadata'].get('deletionTimestamp')]
        need(len(callbacks)==1)
        callback=callbacks[0]
        need('callback' in {c['name'] for c in callback['status']['containerStatuses']})
        selected['callback']=callback
        identities={p['metadata']['name']:self._identity(p) for p in selected.values()}
        if self.pins is None:
            self.pins=identities
            self.ambr=SameAuthorityAmfProvider(self._run,self._ledger,self._native,self.driver.namespace,
                selected['free5gc-amf']['metadata']['name'],{s:selected['gnb-'+s]['metadata']['name'] for s in SLICES},clock=self.clock,monotonic=self.monotonic,
                ran_backend=getattr(self.driver,'backend','ueransim'))
        else:need(strict(identities,self.pins))
        return selected

    @contextmanager
    def _readonly(self,path,timeout):
        # Original stores wait 10/30s; round read even BEGIN IMMEDIATEs. Use
        # bounded read-only transactions while retaining their original decoders.
        budget=min(timeout,self._remaining());end=self.monotonic()+budget
        db=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=budget)
        try:
            db.set_progress_handler(lambda:int(self.monotonic()>=end),100)
            db.execute('BEGIN')
            yield db
            need(self.monotonic()<end);self._remaining()
        finally:db.close()

    def _ledger(self,timeout):
        detached=copy(self.ledger)
        detached.connection=lambda:self._readonly(self.ledger.path,timeout)
        # Full existing hydrate/hash verification, not a compact evidence shortcut.
        result=RoundLedger.current(detached);self._remaining();return result
    def _native(self,timeout):
        # status() only reads cached GenerationStore state: no native poll. Keep
        # restart/expiry semantics and original timestamps, without changing the
        # live controller's bootstrap or verifier on an expired observation.
        detached=copy(self.controller);detached.store=copy(self.controller.store)
        detached.verifier=deepcopy(self.controller.verifier)
        detached._bootstrap_result=deepcopy(self.controller._bootstrap_result)
        detached.store.connect=lambda:self._readonly(self.controller.store.path,timeout)
        result=UEController.status(detached);self._remaining();return result

    def observe(self,target_supi):
        unavailable={'available':False,'source':'native-two-ue-commissioning-preflight','reason':'commissioning_observation_unavailable',
          'failureStage':'lock',
          'capabilities':{'staticPolicy':False,'aiPolicy':False},'completeCapabilityPassed':False,
          'captureEvidence':{'available':False,'reason':'capture_not_armed'},'effectEvidence':{'available':False,'reason':'not_measured'}}
        if not self.lock.acquire(blocking=False):return unavailable
        try:
            self.deadline=self.monotonic()+12
            unavailable['failureStage']='ledger'
            snapshot=self._ledger(5);scope=scope_for_round(snapshot)
            unavailable['failureStage']='bindings'
            need(scope['kind']=='known_native_bindings' and snapshot['allocation']['total']==2 and len(scope['bindings'])==2)
            need(snapshot['stage'] in ('verifying_connectivity','measuring_baseline','applying_policy','verifying_policy','measuring_result','results_ready'))
            owned=snapshot['perUe'];need(all(x['slice']=='embb' and x['upf']=='upf-embb' for x in owned))
            target=[x for x in owned if x['supi']==target_supi];need(len(target)==1);control=next(x for x in owned if x['supi']!=target_supi)
            fence={k:snapshot[k] for k in ('roundId','generation','policyRevision','sequence','stage')}
            unavailable['failureStage']='pods';pods=self._discover()
            observations={}
            unavailable['failureStage']='amf'
            for role,row in (('target',target[0]),('control',control)):
                value=(self.ambr.read_observation(row['supi']) if getattr(self.driver,'backend','ueransim')=='free-ran-ue'
                       else self.ambr.read(row['supi']))
                need(value.get('available') is True)
                need(all(type(value['ueAmbrMbps'].get(d)) in (int,float) and value['ueAmbrMbps'][d]>4 for d in ('ul','dl')))
                observations[role]={'binding':deepcopy(row),'amf':value}
            unavailable['failureStage']='upf'
            # Accepted Service route, from the instance-pinned callback container.
            probe="import json,urllib.request; r=urllib.request.urlopen('http://upf-embb-evidence:9081/v1/upf-state',timeout=4); print(json.dumps(json.load(r)))"
            upf=json.loads(self._run(['exec',pods['callback']['metadata']['name'],'-n',self.driver.namespace,
                '-c','callback','--','python','-c',probe]))
            need(upf.get('schemaVersion')=='cityverse.upf/v1' and upf.get('source')=='gtp5g-netlink' and upf.get('upf')=='upf-embb'
                 and upf.get('available') is True and upf.get('errors')==[] and upf.get('residuals')==[] and upf.get('moduleVersion')=='0.10.1')
            need(isinstance(upf.get('epoch'),str) and upf['epoch'] and all(x.get('upfEpoch')==upf['epoch'] for x in owned))
            netns=re.fullmatch(r'net:\[([1-9][0-9]*)\]',upf.get('netns',''));need(netns is not None)
            need(':'+upf['netns']+':' in upf['epoch'])
            for key in ('sessions','pdrs','qers'):need(isinstance(upf.get(key),list))
            need(len(upf['sessions'])==2)
            qers={}
            for q in upf['qers']:
                need(type(q.get('seid')) is int and type(q.get('id')) is int and (q['seid'],q['id']) not in qers)
                qers[(q['seid'],q['id'])]=q
            linked=set();pdr_keys=set()
            for row in owned:
                matches=[s for s in upf['sessions'] if s.get('ip')==row['ueIp'] and s.get('pfcpSeid')==row['pfcpSeid']];need(len(matches)==1)
                session=matches[0]
                need(session.get('evidence')=='kernel-installed-pdr-far' and session.get('upf')=='upf-embb')
                need(all(type(session.get(k)) is int and 0<session[k]<2**32 for k in ('uplinkTeid','downlinkTeid')))
                for role in ('target','control'):
                    if observations[role]['binding']['supi']==row['supi']:
                        observations[role]['session']=deepcopy(session)
                need(isinstance(row['pfcpSeid'],str) and re.fullmatch(r'[1-9][0-9]*',row['pfcpSeid']))
                pair=[p for p in upf['pdrs'] if type(p.get('seid')) is int and p['seid']==int(row['pfcpSeid']) and p.get('ip')==row['ueIp']]
                need(len(pair)==2 and sum(p.get('ulTeid') is not None for p in pair)==1)
                need(next(p['ulTeid'] for p in pair if p.get('ulTeid') is not None)==session['uplinkTeid'])
                for p in pair:
                    need(type(p.get('id')) is int and (p['seid'],p['id']) not in pdr_keys);pdr_keys.add((p['seid'],p['id']))
                    need(isinstance(p.get('qerIds'),list) and p['qerIds'] and all(type(qid) is int for qid in p['qerIds']))
                    for qid in p['qerIds']:
                        key=(p['seid'],qid);need(key in qers);linked.add(key)
            need(len(pdr_keys)==len(upf['pdrs']) and linked==set(qers))
            need(all(len({v['session'][k] for v in observations.values()})==2 for k in ('uplinkTeid','downlinkTeid')))
            qos=upf.get('qosObservation');need(isinstance(qos,dict) and qos.get('available') is True and qos.get('enabled') is True
                 and qos.get('errors')==[] and qos.get('source')=='/proc/gtp5g/qos' and qos.get('scope')=='kernel-module'
                 and qos.get('readback')=='QoS Enable: 1' and qos.get('epoch')==upf['epoch'])
            unavailable['failureStage']='receiver'
            receiver=pods['n6-embb'];receiver_start=self.clock()
            address=receiver_address(self._run(['exec',receiver['metadata']['name'],'-n',self.driver.namespace,'-c','n6-embb',
                '--','ip','-o','-4','address','show','dev','n6']))
            receiver_proof={'podName':receiver['metadata']['name'],'podUid':receiver['metadata']['uid'],
                'ip':address,'interface':'n6','observedAt':receiver_start,'source':'owned-n6-ip-address',
                'trafficContainer':deepcopy(next(c for c in self.pins[receiver['metadata']['name']]['containers'] if c['name']=='traffic'))}
            unavailable['failureStage']='freshness'
            def note(gate, values=None, wall=None, mono=None, delta=None):
                # No clock reads, I/O or retries: retain the original failed check.
                try:
                    finite_value=lambda v:v if type(v) in (int,float) and math.isfinite(v) else None
                    ages=[finite_value(wall-t) for t in values] if values is not None and wall is not None else [None]*10
                    unavailable['freshnessDiagnostic']=safe_freshness_diagnostic({
                        'gate':gate,'sourceAgesSeconds':dict(zip(FRESHNESS_SOURCES,ages)),
                        'receiverAgeSeconds':finite_value(wall-receiver_start) if wall is not None else None,
                        'remainingSeconds':finite_value(self.deadline-mono) if mono is not None else None,
                        'clockDeltaSeconds':finite_value(delta)})
                except BaseException:unavailable['freshnessDiagnostic']=None
            note('parse_timestamps')
            times=[upf['observedAt'],qos['observedAt']]+[v['amf'][k] for v in observations.values() for k in ('observedAt','bindingObservedAt','nativeBindingObservedAt')]
            times += [v['session']['observedAt'] for v in observations.values()]
            original_seconds=[seconds(t)for t in times]
            wall_before,mono_before=self.clock(),self.monotonic()
            note('initial_window',original_seconds,wall_before,mono_before)
            need(all(math.isfinite(v)for v in (*original_seconds,wall_before,mono_before)))
            need(all(-1<=wall_before-t<=15 for t in original_seconds))
            delay=max(0.,max(original_seconds)-wall_before)
            if delay:
                # One bounded wait for already-permitted future observations.
                # No timestamp rewriting or deadline renewal, even on oversleep.
                note('maturity_budget',original_seconds,wall_before,mono_before)
                need(delay<=1 and self.deadline-mono_before>delay)
                self.sleeper(delay);note('maturity_deadline',original_seconds,wall_before,mono_before);self._remaining()
            unavailable['failureStage']='final_identity';self._discover()
            latest=self._ledger(5);need(strict({k:latest[k] for k in fence},fence) and strict(latest['perUe'],owned))
            unavailable['failureStage']='freshness'
            wall_after,mono_after=self.clock(),self.monotonic()
            note('final_clock',original_seconds,wall_after,mono_after)
            need(math.isfinite(wall_after)and math.isfinite(mono_after))
            if delay:
                # 50ms permits sampling/scheduling jitter, not freshness skew.
                note('clock_continuity',original_seconds,wall_after,mono_after,
                     (wall_after-wall_before)-(mono_after-mono_before))
                need(mono_after>=mono_before and wall_after>=wall_before
                     and abs((wall_after-wall_before)-(mono_after-mono_before))<=.05)
            note('final_window',original_seconds,wall_after,mono_after)
            need(all(0<=wall_after-t<=15 for t in original_seconds)and 0<=wall_after-receiver_start<=15)
            note('observation_deadline',original_seconds,wall_after,mono_after);self._remaining()
            unavailable.pop('freshnessDiagnostic',None)
            lower_trust=getattr(self.driver,'backend','ueransim')=='free-ran-ue'
            provenance=([{'source':'amf+smf-pdu-native+free-ran-ue-imsi-sctp/v1','observedAt':observations[r]['amf']['observedAt'],'role':r} for r in ('target','control')]
                        +[{'source':upf['source'],'observedAt':upf['observedAt']},
                          {'source':receiver_proof['source'],'observedAt':receiver_proof['observedAt']}]) if lower_trust else []
            return {**unavailable,'source':('layered-native-ue-observation/v1' if lower_trust else unavailable['source']),
                    'available':True,'reason':None,'failureStage':None,'round':fence,'target':observations['target'],'control':observations['control'],
                    'upf':upf,'qosReadback':qos['readback'],'observedAt':min(times,key=seconds),'podIncarnations':deepcopy(self.pins),
                    'receiver':receiver_proof,'netns':int(netns[1]),
                    'evidenceTrust':('observation-only-no-per-ue-ngap-binding' if lower_trust else 'strong-per-ue-ngap-binding'),
                    'evidenceProvenance':provenance,'criticalOperationEligible':not lower_trust,
                    'mutationsPerformed':False,'commissioningReady':False}
        except Exception:return unavailable
        finally:self.lock.release()
