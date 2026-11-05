#!/usr/bin/env python3
"""Initialize only the canonical zero-UE baseline; never replace a running fleet."""
import argparse,datetime,json,pathlib,time,urllib.error,urllib.request

def initialize(origin, *, timeout=100, output=None):
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    def get():
        with opener.open(origin+'/api/onprem/ue',timeout=10) as response:return json.load(response)
    status=get()
    if status.get('generation',0)>0 and any(status.get(key)!=0 for key in ('requested','allocated','registered','pduEstablished','trafficVerified','failed')):
        return {'initialized':False,'reason':'existing_nonempty_generation_preserved','generation':status['generation']}
    if status.get('emptyInitializationSupported') is not True:
        raise RuntimeError('Server does not support atomic empty initialization')
    start=time.monotonic()
    initial_generation=status.get('generation')
    while True:
        if any(status.get(key)!=0 for key in ('requested','allocated','registered','pduEstablished','trafficVerified','failed')) or status.get('perUe')!=[] or status.get('errors'):
            raise RuntimeError('Nonempty or uncertain native fleet; initialization refused')
        if status.get('generation')!=initial_generation:
            return {'initialized':False,'reason':'concurrent_generation_preserved','generation':status.get('generation')}
        if status.get('status')=='stopped':
            observed=datetime.datetime.fromisoformat(status['observedAt'].replace('Z','+00:00'))
            if observed.tzinfo is None or not -1<=time.time()-observed.timestamp()<=15 or status.get('ranHealth',{}).get('connected') is not True:
                raise RuntimeError('Fresh core/RAN stopped proof is required')
            break
        if time.monotonic()-start>=timeout:raise RuntimeError('Native zero observation did not settle')
        time.sleep(2);status=get()
    request=urllib.request.Request(origin+'/api/onprem/ue',data=json.dumps(dict.fromkeys(('embb','urllc','mmtc','v2x'),0)).encode(),headers={'Content-Type':'application/json','X-CityVerse-Initialize-Empty':'true'},method='POST')
    try:
        with opener.open(request,timeout=35) as response:
            result=json.load(response)
            receipt={'initialized':result['generation']!=initial_generation,'generation':result['generation'],'http_status':response.status,'kind':'operator-zero-bootstrap','not_ai_resource_coverage':True,'observedAt':time.time()}
    except urllib.error.HTTPError as error:
        # Only the explicitly supplied operator receipt receives response detail.
        # Preserve the rejection: startup must still stop, never infer success.
        body=error.read(4097)
        receipt={'initialized':False,'generation':initial_generation,'http_status':error.code,
            'kind':'operator-zero-bootstrap-failed','not_ai_resource_coverage':True,
            'observedAt':time.time(),'response_body':body[:4096].decode('utf-8',errors='replace'),
            'response_body_truncated':len(body)>4096}
        if output:
            with pathlib.Path(output).open('x',encoding='utf-8') as handle:json.dump(receipt,handle,indent=2)
        raise RuntimeError(f'Atomic empty initialization rejected (HTTP {error.code}); see operator receipt') from None
    if output:
        output=pathlib.Path(output)
        with output.open('x',encoding='utf-8') as handle:json.dump(receipt,handle,indent=2)
    return receipt

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--origin',default='http://127.0.0.1:8000');p.add_argument('--receipt',type=pathlib.Path,required=True);a=p.parse_args()
    if a.origin!='http://127.0.0.1:8000':p.error('Only the local owned native backend is supported')
    print(json.dumps(initialize(a.origin,output=a.receipt)))
