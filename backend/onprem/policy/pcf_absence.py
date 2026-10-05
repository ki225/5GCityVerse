"""GET-only, exact-Pod PCF absence for durable known round bindings.

No global SM inventory, no policy mutation, and no inferred default session ID.
The ledger reader and Kubernetes runner are trusted startup dependencies, not
HTTP input. Unknown allocation outcomes deliberately remain unavailable.
"""
from copy import deepcopy
import ipaddress
import json
import math
import re
import time

from backend.onprem.runtime.ue import seconds, timestamp


def scope_for_round(snapshot):
    if not isinstance(snapshot, dict):
        raise ValueError('Missing durable round')
    rows, actions = snapshot.get('perUe'), snapshot.get('actions')
    if not isinstance(rows, list) or not isinstance(actions, list):
        raise ValueError('Missing durable ownership')
    if 'generation' not in snapshot or 'roundId' not in snapshot:
        raise ValueError('Missing durable scope identity')
    generation = snapshot['generation']
    if generation is None and rows == []:
        # This is only a statement about this round, never global PCF absence.
        counts = snapshot.get('counts')
        total = snapshot.get('allocation', {}).get('total')
        if (type(total) is not int or not 0 <= total <= 50
                or not isinstance(counts, dict)
                or set(counts) != {'allocated','registered','pduEstablished','trafficVerified'}
                or any(v is not None and (type(v) is not int or v != 0) for v in counts.values())
                or snapshot.get('connectivityEvidence') is not None):
            raise ValueError('Possible prior native resources')
        if any(not isinstance(a, dict) or a.get('kind') not in {'zero_workload', 'execution_failure'}
               or a.get('requested') is not False for a in actions):
            raise ValueError('Possible native or policy side effects')
        return {'kind': 'not_created', 'roundId': snapshot.get('roundId'), 'generation':None, 'bindings': []}
    total = snapshot.get('allocation', {}).get('total')
    proof = snapshot.get('connectivityEvidence', {})
    if (type(generation) is not int or generation <= 0 or type(total) is not int
            or not 1 <= total <= 50 or len(rows) != total or not snapshot.get('roundId')
            or not isinstance(proof, dict) or proof.get('source') != 'native-ue-controller'
            or proof.get('roundId') != snapshot['roundId'] or type(proof.get('generation')) is not int
            or proof['generation'] != generation or proof.get('identities') != rows):
        raise ValueError('Incomplete durable native binding')
    allocations = [a for a in actions if a.get('kind') == 'ue_allocation']
    if (len(allocations) != 1 or allocations[0].get('accepted') is not True
            or type(allocations[0].get('generation')) is not int
            or allocations[0]['generation'] != generation):
        raise ValueError('Missing native allocation receipt')
    result, seen = [], set()
    for row in rows:
        supi, sid = row.get('supi'), row.get('sessionId')
        if (not isinstance(supi, str) or not re.fullmatch(r'imsi-[0-9]{5,15}', supi)
                or supi in seen or not isinstance(sid, str) or not re.fullmatch(r'[1-9][0-9]{0,2}', sid)
                or int(sid) > 255 or any(not isinstance(row.get(k), str) or not row[k]
                                       for k in ('podUid', 'smContextRef'))):
            raise ValueError('Missing or ambiguous actual PDU identity')
        seen.add(supi)
        result.append({'supi': supi, 'sessionId': sid, 'podUid': row['podUid'],
                       'smContextRef': row['smContextRef']})
    return {'kind': 'known_native_bindings', 'roundId': snapshot['roundId'],
            'generation': generation, 'bindings': result}


# Remote reads use a fixed path list, no shell, proxy environment or redirects.
# Every task has the same absolute budget; queued tasks cannot gain extra time.
READ_SCRIPT = '''import concurrent.futures,json,time,urllib.request,urllib.error,sys,signal
# Process-wide hard limit also terminates worker threads if a peer trickles
# data indefinitely. No child process is created by these HTTP reads.
signal.alarm(8)
class NoRedirect(urllib.request.HTTPRedirectHandler):
 def redirect_request(self,*args,**kwargs): return None
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
deadline=time.monotonic()+7
def read(path):
 started=time.time(); remaining=deadline-time.monotonic()
 if remaining<=0: raise TimeoutError('expired')
 try:
  with opener.open(BASE+path,timeout=min(3,remaining)) as r: status,raw=r.status,r.read(65537)
 except urllib.error.HTTPError as e: status,raw=e.code,e.read(65537)
 if len(raw)>65536 or time.monotonic()>=deadline: raise ValueError('unbounded or expired')
 return {'path':path,'status':status,'body':json.loads(raw or b'null'),'observedAt':started}
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool: rows=list(pool.map(read,PATHS))
print(json.dumps(rows,allow_nan=False))
'''


class PcfRoundAbsence:
    def __init__(self, driver, ledger_reader, *, clock=time.time, monotonic=time.monotonic):
        self.driver, self.ledger_reader = driver, ledger_reader
        self.clock, self.monotonic = clock, monotonic

    def _identity(self, pod, name, container, app):
        meta, status = pod['metadata'], pod['status']
        labels = meta.get('labels', {})
        if (meta['name'] != name or meta['namespace'] != self.driver.namespace
                or labels.get('app.kubernetes.io/name') != app
                or (container == 'pcf' and labels.get('nf') != 'pcf')
                or meta.get('deletionTimestamp') or status.get('phase') != 'Running'):
            raise ValueError('Untrusted Pod')
        rows = [c for c in status['containerStatuses'] if c.get('name') == container]
        if len(rows) != 1 or rows[0].get('ready') is not True:
            raise ValueError('Not ready')
        c = rows[0]
        values = {'pod':name, 'uid':meta['uid'], 'ip':str(ipaddress.IPv4Address(status['podIP'])),
                  'containerID':c['containerID'], 'imageID':c['imageID'],
                  'restartCount':c['restartCount'], 'startedAt':c['state']['running']['startedAt']}
        if (type(values['restartCount']) is not int or values['restartCount'] < 0
                or any(not isinstance(values[k], str) or not values[k] for k in
                       ('uid', 'containerID', 'imageID', 'startedAt'))
                or not re.search(r'@sha256:[0-9a-f]{64}$', values['imageID'])
                or seconds(values['startedAt']) > self.clock()+1):
            raise ValueError('Incomplete incarnation')
        return values

    def __call__(self, snapshot=None):
        unavailable = {'source':'native-pcf-known-round', 'available':False,
                       'knownRoundAbsent':False, 'globalSmInventoryComplete':False,
                       'reason':'pcf_scope_or_observation_unavailable'}
        try:
            scope = scope_for_round(self.ledger_reader() if snapshot is None else snapshot)
            if scope['kind'] == 'not_created':
                return {**unavailable, 'available':True, 'knownRoundAbsent':True, 'reason':None,
                        'scope':scope, 'observedAt':timestamp(self.clock()),
                        'amQueries':0, 'knownSmQueries':0, 'nativeAbsenceObserved':False}
            deadline = self.monotonic()+10
            def run(args):
                remaining = deadline-self.monotonic()
                if remaining <= 0:
                    raise ValueError('Deadline expired')
                command = ['kubectl', '--context', self.driver.context, '--namespace', self.driver.namespace, *args]
                result = self.driver.runner(command, text=True, capture_output=True,
                                            timeout=remaining, check=False)
                if (result.returncode != 0 or self.monotonic() >= deadline
                        or len(result.stdout.encode()) > 8*1024*1024):
                    raise ValueError('Read unavailable')
                return json.loads(result.stdout)
            pods = run(['get','pods','-o','json'])['items']
            owners = {}
            for container, app in (('pcf','free5gc-pcf'), ('callback','cityverse-af-callback')):
                matches = [p for p in pods if p.get('metadata',{}).get('labels',{}).get('app.kubernetes.io/name') == app]
                if len(matches) != 1:
                    raise ValueError('Singleton owner required')
                owners[container] = self._identity(matches[0], matches[0]['metadata']['name'], container, app)
            paths = []
            for row in scope['bindings']:
                paths += ['/npcf-oam/v1/am-policy/'+row['supi'],
                          '/npcf-smpolicycontrol/v1/sm-policies/'+row['supi']+'-'+row['sessionId']]
            started = self.clock()
            code = 'BASE='+repr('http://'+owners['pcf']['ip']+':8080')+'\nPATHS='+repr(paths)+'\n'+READ_SCRIPT
            rows = run(['exec',owners['callback']['pod'],'-c','callback','--','python','-c',code])
            after_pods = run(['get','pods','-o','json'])['items']
            for container, app in (('pcf','free5gc-pcf'), ('callback','cityverse-af-callback')):
                matches = [p for p in after_pods if p.get('metadata',{}).get('labels',{}).get('app.kubernetes.io/name') == app]
                if len(matches) != 1 or self._identity(matches[0], owners[container]['pod'],container,app) != owners[container]:
                    raise ValueError('Owner changed')
            if not isinstance(rows,list) or len(rows) != len(paths) or [r.get('path') for r in rows] != paths:
                raise ValueError('Incomplete response coverage')
            observed = [started]
            absent = True
            for row in rows:
                stamp = row.get('observedAt')
                if (type(stamp) not in (int,float) or not math.isfinite(stamp)
                        or not -1 <= self.clock()-stamp <= 15 or stamp < started-1
                        or type(row.get('status')) is not int):
                    raise ValueError('Invalid source time or status')
                observed.append(stamp)
                is_am = row['path'].startswith('/npcf-oam/')
                missing = row['status']==404 and isinstance(row.get('body'),dict) and row['body'].get('cause')=='CONTEXT_NOT_FOUND'
                if is_am and row['status']==200 and isinstance(row.get('body'),list):
                    absent = absent and row['body']==[]
                elif missing:
                    pass
                elif not is_am and row['status']==200 and isinstance(row.get('body'),dict):
                    absent = False
                else:
                    raise ValueError('Unknown endpoint response')
            return {**unavailable, 'available':True, 'knownRoundAbsent':absent, 'reason':None if absent else 'pcf_policies_remain',
                    'scope':scope, 'observedAt':timestamp(min(observed)), 'nativeAbsenceObserved':True,
                    'amQueries':len(scope['bindings']), 'knownSmQueries':len(scope['bindings']),
                    'pcfIncarnation':owners['pcf'], 'callbackIncarnation':owners['callback'],
                    'observations':deepcopy(rows)}
        except Exception:
            return unavailable
