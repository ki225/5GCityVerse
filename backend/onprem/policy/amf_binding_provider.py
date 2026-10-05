"""Unwired trusted-startup provider: same-AMF repeatability + native crosschecks.

ledger_reader(timeout=...), native_reader(timeout=...) and kubectl(args,timeout)
are bounded trusted dependencies, never supplied by HTTP/AI. Native input is
the real UE controller status contract; durable input is the round snapshot.
Three distinct AMF requests are used: first binding, then the existing reader's
two AMBR reads. No independent NGAP-mapping or enforcement claim is made.
"""
from copy import deepcopy
from datetime import datetime
import ipaddress,json,re,threading,time
import yaml
from backend.onprem.policy.amf_ambr import AmfIncarnation,ExpectedUe
from backend.onprem.evidence.amf_ambr_reader import PodBoundAmfReader
from backend.onprem.evidence.collector import canonical_fru_imsi,sctp_associations
from backend.onprem.policy.pcf_absence import scope_for_round

def need(value):
    if not value:raise ValueError('Binding unavailable')

def strict(a,b):return json.dumps(a,sort_keys=True,allow_nan=False)==json.dumps(b,sort_keys=True,allow_nan=False)

def seconds(value):
    need(isinstance(value,str))
    t=datetime.fromisoformat(value.replace('Z','+00:00'));need(t.tzinfo is not None)
    return t.timestamp()

class SameAuthorityAmfProvider:
    def __init__(self,kubectl,ledger_reader,native_reader,namespace,amf_pod,gnb_pods,*,clock=time.time,monotonic=time.monotonic,ran_backend='ueransim'):
        need(all(callable(x) for x in (kubectl,ledger_reader,native_reader)))
        need(set(gnb_pods)=={'embb','urllc','mmtc','v2x'})
        need(all(isinstance(x,str) and re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}',x) for x in [namespace,amf_pod,*gnb_pods.values()]))
        self.kubectl,self.ledger_reader,self.native_reader=kubectl,ledger_reader,native_reader
        self.namespace,self.amf_pod,self.gnb_pods=namespace,amf_pod,dict(gnb_pods)
        self.clock,self.monotonic=clock,monotonic
        need(ran_backend in {'ueransim','free-ran-ue'})
        self.ran_backend=ran_backend
        self._lock=threading.Lock();self._seen={};self._nf={}

    def read(self,supi):
        if self.ran_backend=='free-ran-ue':
            # /api/gnb/info exposes IMSI but not the RAN/AMF NGAP ID pair.
            # Never weaken the same-authority binding to an IMSI-only match.
            return {'available':False,'source':'amf-active-ue-context',
                    'reason':'free_ran_ngap_binding_unavailable','enforcementVerified':False}
        unavailable={'available':False,'source':'amf-active-ue-context','reason':'trusted_binding_unavailable','enforcementVerified':False}
        if not self._lock.acquire(blocking=False):return unavailable
        try:return self._read(supi)
        except Exception:return unavailable
        finally:self._lock.release()

    def read_observation(self,supi):
        """Read trend-only FRU evidence; this can never authorize a UE mutation."""
        if self.ran_backend!='free-ran-ue':return self.read(supi)
        unavailable={'available':False,'source':'amf+smf-pdu-native+free-ran-ue-imsi-sctp/v1',
                     'reason':'lower_trust_observation_unavailable','enforcementVerified':False,
                     'bindingTrust':'observation-only-no-per-ue-ngap-binding','strongBinding':False}
        if not self._lock.acquire(blocking=False):return unavailable
        try:return self._read_free_ran_observation(supi)
        except Exception:return unavailable
        finally:self._lock.release()

    def _read_free_ran_observation(self,supi):
        need(isinstance(supi,str) and re.fullmatch(r'imsi-[0-9]{15}',supi))
        end=self.monotonic()+10
        def remaining():
            left=end-self.monotonic();need(left>0);return min(5,left)
        def fresh(stamp):need(-1<=self.clock()-seconds(stamp)<=15)
        def run(args):
            raw=self.kubectl(args,timeout=remaining());remaining()
            need(isinstance(raw,str) and len(raw.encode())<=8*1024*1024);return raw
        def get(args):return json.loads(run(args))
        def pod(name,container):
            value=get(['get','pod',name,'-n',self.namespace,'-o','json']);m,s=value['metadata'],value['status']
            rows=[x for x in s['containerStatuses'] if x['name']==container]
            need(m['name']==name and m['namespace']==self.namespace and not m.get('deletionTimestamp')
                 and s['phase']=='Running' and len(rows)==1 and rows[0].get('ready') is True)
            c=rows[0];identity=(m['uid'],c['containerID'],c['imageID'],c['restartCount'],c['state']['running']['startedAt'])
            need(all(isinstance(identity[i],str) and identity[i] for i in (0,1,2,4)) and type(identity[3]) is int)
            need(re.fullmatch(r'.+@sha256:[0-9a-f]{64}',identity[2]) and seconds(identity[4])<=self.clock()+1)
            return identity
        def owned():
            ledger=self.ledger_reader(timeout=remaining());scope=scope_for_round(ledger)
            need(scope['kind']=='known_native_bindings')
            rows=[x for x in ledger['perUe'] if x.get('supi')==supi];need(len(rows)==1);row=rows[0]
            native=self.native_reader(timeout=remaining());fresh(native['observedAt'])
            need(native.get('runtime')=='kubeadm' and native.get('errors')==[] and native.get('generation')==ledger.get('generation'))
            current=[x for x in native['perUe'] if x.get('supi')==supi];need(len(current)==1);current=current[0];fresh(current['observedAt'])
            need(current.get('registered') is True and current.get('pduEstablished') is True and current.get('trafficVerified') is True)
            for a,b in (('sessionId','sessionId'),('smContextRef','smContextRef'),('ueIp','ip'),('tun','interface'),('dnn','dnn'),('sst','sst'),('sd','sd'),('slice','slice'),('upf','upf')):need(strict(row[a],current[b]))
            fence={k:ledger[k] for k in ('roundId','generation','policyRevision','stage')}
            return deepcopy(row),fence,[native['observedAt'],current['observedAt']]
        row,fence,stamps=owned();gnb_name=self.gnb_pods[row['slice']];gnb_container='gnb-'+row['slice']
        amf_before=pod(self.amf_pod,'amf');gnb_before=pod(gnb_name,gnb_container)
        rows=get(['get','--raw','/api/v1/namespaces/'+self.namespace+'/pods/'+self.amf_pod+':8080/proxy/namf-oam/v1/registered-ue-context'])
        selected=[x for x in rows if isinstance(x,dict) and x.get('Supi')==supi];need(len(selected)==1);top=selected[0]
        session={'Dnn':row['dnn'],'PduSessionId':row['sessionId'],'Sd':row['sd'],'SmContextRef':row['smContextRef'],'Sst':str(row['sst'])}
        need(top.get('AccessType')=='3GPP_ACCESS' and top.get('CmState')=='CONNECTED' and strict(top.get('PduSessions'),[session]))
        observation=top.get('ueAmbrObservation');need(isinstance(observation,dict) and observation.get('available') is True)
        need(observation.get('source')=='amf-active-ue-context' and observation.get('supi')==supi);fresh(observation['observedAt'])
        def mbps(value):
            match=re.fullmatch(r'([1-9][0-9]*(?:\.[0-9]+)?) Mbps',value);need(match);return float(match[1])
        config=get(['exec',gnb_name,'-n',self.namespace,'-c',gnb_container,'--','cat','/etc/cityverse/gnb.json'])['gnb']
        script="import json,urllib.request;info=json.load(urllib.request.urlopen('http://127.0.0.1:40104/api/gnb/info',timeout=3));print(json.dumps({'info':info,'sctp':open('/proc/net/sctp/assocs').read()}))"
        observed=get(['exec',gnb_name,'-n',self.namespace,'-c','gnb-evidence','--','python','-c',script])
        info=observed['info']['gnbInfo']
        need(info.get('gnbName')==config['gnbName'] and info.get('plmnId')=='20893'
             and info.get('snssai')=={'sst':str(row['sst']),'sd':row['sd']})
        imsis=[canonical_fru_imsi(x.get('imsi')) for x in info.get('ranUeList',[])]
        need(len(imsis)==len(set(imsis)))
        need(imsis.count(supi.removeprefix('imsi-'))==1)
        local,remote=str(ipaddress.IPv4Address(config['ranN2Ip'])),str(ipaddress.IPv4Address(config['amfN2Ip']));port=config['amfN2Port']
        gm=[x for x in sctp_associations(observed['sctp']) if x['state']==3 and x['local']==[local] and x['remote']==[remote] and x['remotePort']==port];need(len(gm)==1)
        amf_sctp=run(['exec',self.amf_pod,'-n',self.namespace,'-c','amf','--','cat','/proc/net/sctp/assocs'])
        am=[x for x in sctp_associations(amf_sctp) if x['state']==3 and x['local']==[remote] and x['remote']==[local] and x['localPort']==port and x['remotePort']==gm[0]['localPort']];need(len(am)==1)
        row2,fence2,stamps2=owned();need(strict(row2,row) and strict(fence2,fence))
        need(pod(self.amf_pod,'amf')==amf_before and pod(gnb_name,gnb_container)==gnb_before)
        for stamp in [*stamps,*stamps2,observation['observedAt']]:fresh(stamp)
        return {'available':True,'source':'amf+smf-pdu-native+free-ran-ue-imsi-sctp/v1','reason':None,
                'observedAt':min([*stamps,*stamps2,observation['observedAt']],key=seconds),
                'supi':supi,'accessType':'3GPP_ACCESS','ueAmbrMbps':{'ul':mbps(observation['uplink']),'dl':mbps(observation['downlink'])},
                'bindingScope':fence,'nativeBindingObservedAt':min([*stamps,*stamps2],key=seconds),
                'podUid':amf_before[0],'containerId':amf_before[1],'gnbIncarnation':list(gnb_before),
                'bindingTrust':'observation-only-no-per-ue-ngap-binding','strongBinding':False,
                'independentNgapProvenance':False,'enforcementVerified':False}

    def _read(self,supi):
        end=self.monotonic()+10
        def remaining():
            left=end-self.monotonic();need(left>0);return min(5,left)
        def fresh(stamp):need(-1<=self.clock()-seconds(stamp)<=15)
        def run(args):
            raw=self.kubectl(args,timeout=remaining());remaining()
            need(isinstance(raw,str) and len(raw.encode())<=8*1024*1024);return raw
        def get(args):return json.loads(run(args))
        def pod(name,container):
            p=get(['get','pod',name,'-n',self.namespace,'-o','json']);meta,status=p['metadata'],p['status']
            need(meta['name']==name and meta['namespace']==self.namespace and not meta.get('deletionTimestamp') and status['phase']=='Running')
            if container=='amf':need(meta.get('labels',{}).get('app.kubernetes.io/name')=='free5gc-amf' and meta.get('labels',{}).get('nf')=='amf')
            else:need(name.startswith(container+'-'))
            rows=[c for c in status['containerStatuses'] if c['name']==container];need(len(rows)==1 and rows[0].get('ready') is True)
            c=rows[0];identity=(meta['uid'],c['containerID'],c['imageID'],c['restartCount'],c['state']['running']['startedAt'])
            need(all(isinstance(identity[i],str) and identity[i] for i in (0,1,2,4)) and type(identity[3]) is int and identity[3]>=0)
            need(re.fullmatch(r'.+@sha256:[0-9a-f]{64}',identity[2]) and seconds(identity[4])<=self.clock()+1)
            return identity
        def bindings():
            r=self.ledger_reader(timeout=remaining());remaining()
            scope=scope_for_round(r);need(scope['kind']=='known_native_bindings')
            need(type(r.get('policyRevision')) is int and r['policyRevision']>=0 and r.get('stage') in
                 ('verifying_connectivity','measuring_baseline','applying_policy','verifying_policy','measuring_result','results_ready'))
            rows=[x for x in r['perUe'] if x['supi']==supi];need(len(rows)==1);owned=rows[0]
            need(isinstance(owned.get('dnn'),str) and re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,99}',owned['dnn'])
                 and type(owned.get('sst')) is int and 1<=owned['sst']<=255
                 and isinstance(owned.get('sd'),str) and re.fullmatch(r'[0-9a-fA-F]{6}',owned['sd']))
            n=self.native_reader(timeout=remaining());remaining()
            need(n.get('runtime')=='kubeadm' and n.get('errors')==[] and type(n.get('generation')) is int and n['generation']==r['generation'])
            fresh(n['observedAt'])
            nr=[x for x in n['perUe'] if x.get('supi')==supi];need(len(nr)==1);current=nr[0]
            need(current.get('registered') is True and current.get('pduEstablished') is True and current.get('trafficVerified') is True)
            need(type(current.get('generation')) is int and current['generation']==r['generation']);fresh(current['observedAt'])
            for a,b in (('podUid','podUid'),('sessionId','sessionId'),('smContextRef','smContextRef'),('ueIp','ip'),('tun','interface'),('dnn','dnn'),('sst','sst'),('sd','sd'),('slice','slice'),('upf','upf')):
                need(a in owned and b in current and strict(owned[a],current[b]))
            need(str(ipaddress.IPv4Address(owned['ueIp']))==owned['ueIp'] and owned['slice'] in self.gnb_pods)
            return r,deepcopy(owned),[n['observedAt'],current['observedAt']]
        r,owned,stamps=bindings()
        fence={k:r[k] for k in ('roundId','generation','policyRevision','stage')}
        amf_before=pod(self.amf_pod,'amf');gnb_name=self.gnb_pods[owned['slice']];gnb_container='gnb-'+owned['slice'];gnb_before=pod(gnb_name,gnb_container)
        request=self.clock()
        rows=get(['get','--raw','/api/v1/namespaces/'+self.namespace+'/pods/'+self.amf_pod+':8080/proxy/namf-oam/v1/registered-ue-context'])
        received=self.clock();need(isinstance(rows,list))
        selected=[x for x in rows if isinstance(x,dict) and x.get('Supi')==supi];need(len(selected)==1);top=selected[0]
        need(top.get('AccessType')=='3GPP_ACCESS' and top.get('CmState')=='CONNECTED')
        session={'Dnn':owned['dnn'],'PduSessionId':owned['sessionId'],'Sd':owned['sd'],'SmContextRef':owned['smContextRef'],'Sst':str(owned['sst'])}
        need(strict(top.get('PduSessions'),[session]))
        first=top.get('ueAmbrObservation');need(isinstance(first,dict) and first.get('available') is True and first.get('source')=='amf-active-ue-context')
        need(first.get('supi')==supi and first.get('accessType')=='3GPP_ACCESS');fresh(first['observedAt'])
        need(request-1<=seconds(first['observedAt'])<=received+1 and seconds(first['observedAt'])>=seconds(amf_before[4]))
        nf=first.get('nfInstanceId');need(isinstance(nf,str) and re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}',nf))
        ids=[]
        for field,limit in (('amfUeNgapId',2**40-1),('ranUeNgapId',2**32-2)):
            v=first.get(field);need(isinstance(v,str) and re.fullmatch(r'0|[1-9][0-9]{0,12}',v) and int(v)<=limit);ids.append(v)
        # Validate all available AMF tuples, not just a selected matching row.
        amf_ids=set()
        for x in rows:
            need(isinstance(x,dict));ob=x.get('ueAmbrObservation');need(isinstance(ob,dict))
            if ob.get('available') is not True:continue
            need(ob.get('supi')==x.get('Supi') and ob.get('accessType')==x.get('AccessType') and ob.get('nfInstanceId')==nf)
            for field,limit in (('amfUeNgapId',2**40-1),('ranUeNgapId',2**32-2)):
                v=ob.get(field);need(isinstance(v,str) and re.fullmatch(r'0|[1-9][0-9]{0,12}',v) and int(v)<=limit)
            need(ob['amfUeNgapId'] not in amf_ids);amf_ids.add(ob['amfUeNgapId'])
        base=['exec',gnb_name,'-n',self.namespace,'-c',gnb_container,'--','timeout','3','/ueransim/nr-cli']
        def ran():
            started=self.clock();node=run(base+['--dump']).strip();need(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}',node))
            values=yaml.safe_load(run(base+[node,'--exec','ue-list']));need(isinstance(values,list))
            seen=set();amfs=set();ueids=set();matches=0
            for x in values:
                need(isinstance(x,dict) and set(x)=={'ue-id','ran-ngap-id','amf-ngap-id'} and all(type(v) is int and v>=0 for v in x.values()))
                need(x['ran-ngap-id']<=2**32-2 and x['amf-ngap-id']<=2**40-1)
                need(x['ran-ngap-id'] not in seen and x['amf-ngap-id'] not in amfs and x['ue-id'] not in ueids)
                seen.add(x['ran-ngap-id']);amfs.add(x['amf-ngap-id']);ueids.add(x['ue-id'])
                matches+=int((x['amf-ngap-id'],x['ran-ngap-id'])==(int(ids[0]),int(ids[1])))
            need(matches==1);return started
        ran_before=ran();need(pod(self.amf_pod,'amf')==amf_before and pod(gnb_name,gnb_container)==gnb_before)
        key=(*amf_before,nf,ids[0]);owner=(r['roundId'],r['generation'],supi,owned['sessionId'],owned['smContextRef'],*gnb_before,ids[1])
        need(amf_before not in self._nf or self._nf[amf_before]==nf)
        need(key not in self._seen or self._seen[key]==owner)
        self._nf[amf_before]=nf;self._seen[key]=owner
        expected=ExpectedUe(supi,'3GPP_ACCESS',ids[0],ids[1],first['observedAt'],AmfIncarnation(*amf_before,nf))
        # The reader retains its own two distinct payload/three incarnation reads.
        reader=PodBoundAmfReader(lambda args,timeout:run(args),self.namespace,self.amf_pod,clock=self.clock,monotonic=self.monotonic)
        result=reader.read(expected);need(result['available'] is True)
        ran_after=ran();need(pod(self.amf_pod,'amf')==amf_before and pod(gnb_name,gnb_container)==gnb_before)
        final,new_owned,new_stamps=bindings();need(strict({k:final[k] for k in fence},fence) and strict(new_owned,owned))
        for stamp in [*stamps,*new_stamps,first['observedAt'],result['observedAt']]:fresh(stamp)
        need(all(-1<=self.clock()-v<=15 for v in (request,received,ran_before,ran_after)));remaining()
        # Preserve original cached native timestamps across composed multi-UE reads.
        result['nativeBindingObservedAt']=min([*stamps,*new_stamps],key=seconds)
        return {**result,'bindingTrust':'same-amf-authority-distinct-observations-with-owned-pdu-and-gnb-checks','independentNgapProvenance':False,'bindingObservedAt':first['observedAt'],'bindingScope':fence,'gnbIncarnation':list(gnb_before)}
