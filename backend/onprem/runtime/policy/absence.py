"""Read exact PCF policy absence for a commissioned round binding."""
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, is_fresh
from copy import deepcopy
import ipaddress
import json
import logging
import math
import re
import time

from backend.onprem.core.time_codec import seconds, timestamp

logger = logging.getLogger(__name__)


def pre_established_device_actions(snapshot):
    """True only for a never-connected round holding exactly the allowed actions."""
    actions = snapshot.get('actions')
    if not isinstance(actions, list):
        return False
    allowed = {'ue_allocation', 'execution_failure', 'ue_stop'}
    return all(isinstance(a, dict) and a.get('kind') in allowed for a in actions)


def scope_for_round(snapshot, *, released=False, allocation_record=None, held_allocation=None):
    if not isinstance(snapshot, dict):
        raise ValueError('Missing durable round')
    rows, actions = snapshot.get('perUe'), snapshot.get('actions')
    if not isinstance(rows, list) or not isinstance(actions, list):
        raise ValueError('Missing durable ownership')
    if 'generation' not in snapshot or 'roundId' not in snapshot:
        raise ValueError('Missing durable scope identity')
    generation = snapshot['generation']
    if snapshot.get('schemaVersion')=='cityverse.current-state/v2':
        from backend.onprem.domain.evidence.sessions import session_rows
        native_rows=session_rows(snapshot)
        proof=snapshot.get('connectivityEvidence')
        allocations=[a for a in actions if a.get('kind')=='ue_allocation']
        identity_matches = isinstance(proof, dict) and proof.get('identities') == snapshot.get('perSession')
        if isinstance(proof, dict) and not identity_matches:
            identity_matches = verify_spatial_device_scope(snapshot, native_rows, allocation_record, held_allocation)
        if (not isinstance(proof,dict) or proof.get('source')!='native-ue-controller'
                or proof.get('roundId')!=snapshot.get('roundId') or proof.get('generation')!=generation
                or not identity_matches or not native_rows
                or len(allocations)!=1 or allocations[0].get('accepted') is not True
                or allocations[0].get('generation')!=generation):
            raise ValueError('Incomplete durable native device/session binding')
        return {'kind':'known_native_bindings','roundId':snapshot['roundId'],'generation':generation,
                'bindings':[{'supi':r['supi'],'sessionId':str(r['pduSessionId']),
                    'podUid':r['podUid'],'smContextRef':r['smContextRef']} for r in native_rows]}
    if any(key in snapshot for key in ("gen17PartialRelease", "gen25PartialRelease", "gen34PartialRecovery")) or (
            isinstance(snapshot.get("releaseProof"), dict) and (
                "operatorAbandon" in snapshot["releaseProof"] or
                str(snapshot["releaseProof"].get("schema", "")).startswith("cityverse.gen25-"))):
        raise ValueError('Generation-specific incident scope has been retired')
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
        allocations = [a for a in actions if isinstance(a, dict) and a.get('kind') == 'ue_allocation']
        reconciled = allocations[0] if len(allocations) == 1 else None
        try:
            requested_at = seconds(reconciled.get('requestedAt')) if reconciled else None
            reconciled_at = seconds(reconciled.get('reconciledAt')) if reconciled else None
        except (TypeError, ValueError, OverflowError):
            requested_at = reconciled_at = None
        unwritten = (reconciled is not None
            and total > 0
            and reconciled.get('requested') is True
            and reconciled.get('accepted') is False
            and reconciled.get('installed') is False
            and reconciled.get('effectVerified') is False
            and reconciled.get('generation') is None
            and reconciled.get('reconciliation') == 'native_write_not_observed'
            and type(requested_at) in (int, float) and math.isfinite(requested_at)
            and type(reconciled_at) in (int, float) and math.isfinite(reconciled_at)
            and requested_at <= reconciled_at)
        allowed = ({'zero_workload', 'execution_failure'} if not allocations
                   else {'ue_allocation', 'execution_failure'} if unwritten else set())
        cleanup = [a for a in actions if isinstance(a, dict) and a.get('kind')=='adaptive_qer_cleanup']
        if (allowed and snapshot.get('strategy')=='ai' and len(cleanup)==1
                and cleanup[0].get('cleanupVerified') is True
                and cleanup[0].get('reconciliationRequired') is False
                and cleanup[0].get('policyActionIds')==[]
                and cleanup[0].get('installed') is False
                and cleanup[0].get('effectVerified') is False):
            allowed.add('adaptive_qer_cleanup')
        if (not allowed or any(not isinstance(a, dict) or a.get('kind') not in allowed
                or (a.get('kind') == 'execution_failure' and a.get('requested') is not False)
                or (a.get('kind') == 'zero_workload' and a.get('requested') is not False)
                for a in actions)):
            raise ValueError('Possible native or policy side effects')
        return {'kind': 'not_created', 'roundId': snapshot.get('roundId'), 'generation':None, 'bindings': []}
    total = snapshot.get('allocation', {}).get('total')
    proof = snapshot.get('connectivityEvidence', {})
    allocation = snapshot.get('allocation', {})
    events = allocation.get('events')
    adaptive100 = (type(total) is int and 1 <= total <= 100 and snapshot.get('strategy') == 'ai'
                   and type(allocation.get('baselineUes')) is int
                   and allocation['baselineUes'] >= 0 and isinstance(events, dict)
                   and all(type(count) is int and count >= 0 for count in events.values())
                   and allocation['baselineUes'] + sum(events.values()) == total)
    if (type(generation) is not int or generation <= 0 or type(total) is not int
            or not (1 <= total <= 50 or adaptive100)
            or len(rows) != total or not snapshot.get('roundId')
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
    def __init__(self, driver, ledger_reader, *, release_reader=None,
                 generation_reader=None, held_reader=None, query_reader=None,
                 clock=time.time, monotonic=time.monotonic):
        self.driver, self.ledger_reader = driver, ledger_reader
        self.release_reader = release_reader
        self.generation_reader = generation_reader
        self.held_reader = held_reader
        self.query_reader = query_reader
        self.clock, self.monotonic = clock, monotonic

    def _pre_established_scope(self, durable, released):
        """Query every valid PDU ID; never infer an unobserved session ID."""
        proof = durable.get('releaseProof', {})
        actions = durable.get('actions', [])
        total = durable.get('allocation', {}).get('total')
        allocations = [a for a in actions if a.get('kind') == 'ue_allocation']
        if (not released or not callable(self.generation_reader)
                or durable.get('stage') != 'completed' or durable.get('cleanupStatus') != 'verified'
                or durable.get('perUe') != [] or durable.get('fleetLease') is not None
                or durable.get('connectivityEvidence') is not None
                or proof.get('scope') != 'pre-established-round-resources-only'
                or any(proof.get(k) is not True for k in ('trafficStopped', 'policiesAbsent',
                       'rulesRestored', 'ueLeaseReleased', 'fleetPreserved'))
                or type(total) is not int or not 1 <= total <= 100
                or len(allocations) != 1 or allocations[0].get('accepted') is not True
                or allocations[0].get('reused') is not False
                or allocations[0].get('generation') != durable.get('generation')
                or any(a.get('kind') not in {'ue_allocation', 'execution_failure', 'adaptive_qer_cleanup'}
                       for a in actions)):
            raise ValueError('Missing pre-established allocation ownership')
        return self._allocation_scope(durable, released=released)

    def _allocation_scope(self, durable, *, released=False):
        from backend.onprem.domain.city.population import allocate
        from backend.onprem.domain.scenarios.demand import slice_counts
        if not callable(self.generation_reader):
            raise ValueError('Historical generation reader is unavailable')
        allocations = [a for a in durable['actions'] if a.get('kind') == 'ue_allocation']
        total = durable['allocation']['total']
        record = self.generation_reader(durable['generation'])
        allocation = durable['allocation']
        from backend.onprem.domain.scenarios.demand import EVENT_SLICES
        if set(allocation.get('events', {})) == set(EVENT_SLICES):
            counts = slice_counts(allocation)
        else:
            # Historical baseline-only contracts predate profile IDs. Do not
            # remap old event workloads or mutate their durable journals.
            counts = self._released_baseline_counts(durable, record, released=released)
        actual=record.get('allocation',[]) if record else []
        commissioned_devices=bool(actual) and all('device' in row for row in actual)
        allocation_matches=actual==allocate(counts)
        if durable.get('spatialDemand') and not commissioned_devices:
            from backend.onprem.domain.scenarios.spatial import assign_allocation
            resolution = durable['spatialDemand'].get('resolution')
            if not isinstance(resolution, dict) or not resolution.get('spatialRevision'):
                raise ValueError('Frozen spatial allocation resolution is unavailable')
            body = dict(durable['allocation'], requestId=durable['requestId'], strategy=durable['strategy'])
            allocation_matches = actual == assign_allocation(allocate(counts), body, resolution)
        if commissioned_devices:
            from backend.onprem.domain.intents.device_contracts import DeviceAllocation
            from backend.onprem.domain.intents.device_contracts import ReservedUE
            from backend.onprem.core.settings import BASE_IMSI
            devices=[DeviceAllocation.from_dict(row['device']) for row in actual]
            allocation_matches=(len({d.device_id for d in devices})==len(actual)
                and len({d.supi for d in devices})==len(actual)
                and {name:sum(d.access_slice==name for d in devices) for name in counts}==counts)
            for d,row in zip(devices,actual):
                sessions=[ReservedUE(**s) for s in row.get('reservedSessions',[])]
                offset=int(d.supi.removeprefix('imsi-'))-BASE_IMSI
                allocation_matches=allocation_matches and (0<=offset<1000 and offset//250==d.credential_group
                    and (d.supi,d.access_slice,d.credential_group)==(row['supi'],row['slice'],row['credentialGroup'])
                    and len(sessions)==len(d.sessions)
                    and {s.session_id for s in sessions}=={s.session_id for s in d.sessions}
                    and len({s.pdu_session_id for s in sessions})==len(sessions)
                    and all((s.supi,s.slice,s.credential_group)==(d.supi,d.access_slice,d.credential_group) for s in sessions))
        if (not record or record.get('generation') != durable['generation']
                or record.get('desired') != counts or allocations[0].get('counts') != counts
                or not allocation_matches or sum(counts.values()) != total):
            raise ValueError('Generation allocation changed')
        return {'kind': 'allocated_supi_pdu_inventory', 'roundId': durable['roundId'],
                'generation': durable['generation'], 'bindings': [
                    {'supi': row['supi'], 'sessionId': str(sid)}
                    for row in record['allocation'] for sid in range(1, 16)]}

    def _released_baseline_counts(self, durable, record, *, released):
        from backend.onprem.domain.evidence.sessions import V2, session_rows
        from backend.onprem.domain.intents.device_contracts import DeviceAllocation
        from backend.onprem.domain.intents.device_contracts import HeldUEAllocation, ReservedUE
        allocation = durable.get('allocation', {})
        events, total = allocation.get('events'), allocation.get('total')
        proof = durable.get('connectivityEvidence') or {}
        if (released is not True or durable.get('stage') != 'completed'
                or durable.get('cleanupStatus') != 'verified' or durable.get('schemaVersion') != V2
                or not isinstance(events, dict)
                or set(events) != {'concert','typhoon','accident','medical','iot_surge'}
                or any(type(v) is not int or v != 0 for v in events.values())
                or type(total) is not int or not 1 <= total <= 100
                or type(allocation.get('baselineUes')) is not int or allocation['baselineUes'] != total
                or proof.get('identities') != durable.get('perSession')
                or not callable(self.held_reader) or not isinstance(record, dict)):
            raise ValueError('Unsupported historical allocation contract')
        held = self.held_reader(durable['roundId'])
        counts = {'embb':total,'urllc':0,'mmtc':0,'v2x':0}
        rows = record.get('allocation', [])
        if (type(held) is not HeldUEAllocation or not held.devices
                or held.request_id != durable.get('requestId') or dict(held.counts) != counts
                or not held.baseline_generation < record.get('generation', -1)
                or len(rows) != total or len(held.devices) != total):
            raise ValueError('Historical baseline reservation is unavailable')
        expected = {d.device_id:d for d in held.devices}
        reserved = {(r.supi,r.session_id):r for r in held.allocation}
        actual_devices = [DeviceAllocation.from_dict(row['device']) for row in rows]
        if (len(rows) != total or len(expected) != total
                or any(expected.get(d.device_id) != d for d in actual_devices)
                or {(r.supi,r.session_id):r for row in rows
                    for r in (ReservedUE(**s) for s in row['reservedSessions'])} != reserved):
            raise ValueError('Historical baseline reservation changed')
        sessions = session_rows(durable)
        if (len(sessions) != len(reserved) or len(sessions) != total
                or {(r['deviceId'],r['supi'],r['pduSessionId']) for r in sessions}
                    != {(d.device_id,d.supi,r.pdu_session_id) for d in held.devices
                        for r in held.allocation if r.supi == d.supi}):
            raise ValueError('Historical baseline native membership changed')
        return counts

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
        phase, code, return_code = 'scope', 'validation', None
        began = self.monotonic()
        try:
            durable = self.ledger_reader() if snapshot is None else snapshot
            released = (callable(self.release_reader)
                        and durable.get('stage') == 'completed'
                        and self.release_reader(durable) is True)
            pre_established = ((durable.get('releaseProof') or {}).get('scope')
                               == 'pre-established-round-resources-only')
            allocations=[a for a in durable.get('actions',[]) if a.get('kind')=='ue_allocation']
            device_pre_established=((getattr(self.driver,'device_profile',None) is not None
                or bool(durable.get('spatialDemand')))
                and durable.get('perUe')==[] and durable.get('connectivityEvidence') is None
                and len(allocations)==1 and allocations[0].get('accepted') is True
                and allocations[0].get('reused') is False and allocations[0].get('generation')==durable.get('generation')
                and durable.get('strategy')=='none'
                and pre_established_device_actions(durable))
            legacy_device_proof = (durable.get('schemaVersion') == 'cityverse.current-state/v2'
                and (durable.get('connectivityEvidence') or {}).get('identities') != durable.get('perSession'))
            scope = (self._pre_established_scope(durable, released) if pre_established else
                     self._allocation_scope(durable, released=released) if device_pre_established else
                     scope_for_round(durable, released=released,
                        allocation_record=self.generation_reader(durable['generation'])
                            if legacy_device_proof and callable(self.generation_reader) else None,
                        held_allocation=self.held_reader(durable['roundId'])
                            if legacy_device_proof and callable(self.held_reader) else None))
            if durable.get('schemaVersion')=='cityverse.current-state/v2' and scope['kind']=='known_native_bindings':
                # Durable native keys must still belong to the exact server
                # commissioned device/PDU allocation, not merely share a SUPI.
                self._allocation_scope(durable, released=released)
                from backend.onprem.domain.intents.device_contracts import DeviceAllocation
                from backend.onprem.domain.intents.device_contracts import ReservedUE
                record=self.generation_reader(durable['generation'])
                expected=set()
                for row in record['allocation']:
                    device=DeviceAllocation.from_dict(row['device'])
                    expected.update((device.supi,session.pdu_session_id)
                        for session in (ReservedUE(**s) for s in row['reservedSessions']))
                if {(r['supi'],int(r['sessionId'])) for r in scope['bindings']}!=expected:
                    raise ValueError('Native PDU binding differs from commissioned reservation')
            if (not pre_established and scope['kind'] == 'allocated_supi_pdu_inventory'
                    and scope != self._allocation_scope(durable, released=released)):
                raise ValueError('Recovered allocation scope changed')
            if scope['kind'] == 'not_created':
                return {**unavailable, 'available':True, 'knownRoundAbsent':True, 'reason':None,
                        'scope':scope, 'observedAt':timestamp(self.clock()),
                        'amQueries':0, 'knownSmQueries':0, 'nativeAbsenceObserved':False}
            if scope['kind'] == 'verified_exceptional_release':
                return {**unavailable, 'available':True, 'knownRoundAbsent':True, 'reason':None,
                        'scope':scope, 'observedAt':timestamp(self.clock()),
                        'amQueries':0, 'knownSmQueries':0, 'nativeAbsenceObserved':False,
                        'terminalEvidenceAccepted':True}
            deadline = self.monotonic()+10
            def run(args):
                nonlocal code, return_code
                remaining = deadline-self.monotonic()
                if remaining <= 0:
                    code = 'deadline'
                    raise ValueError('Deadline expired')
                command = ['kubectl', '--context', self.driver.context, '--namespace', self.driver.namespace, *args]
                result = self.driver.runner(command, text=True, capture_output=True,
                                            timeout=remaining, check=False)
                return_code = result.returncode
                if (result.returncode != 0 or self.monotonic() >= deadline
                        or len(result.stdout.encode()) > 8*1024*1024):
                    code = ('command_nonzero' if result.returncode else
                            'output_bound' if len(result.stdout.encode()) > 8*1024*1024 else 'deadline')
                    raise ValueError('Read unavailable')
                code = 'decode_json'
                return json.loads(result.stdout)
            phase = 'list_pods'
            metadata_reader = getattr(self.driver, '_metadata_pod_reader', None)
            pods = (metadata_reader.pods(deadline=deadline) if metadata_reader is not None
                    else run(['get','pods','-o','json']))['items']
            phase, code = 'owner_identity', 'validation'
            owners = {}
            for container, app in (('pcf','free5gc-pcf'), ('callback','cityverse-af-callback')):
                matches = [p for p in pods if p.get('metadata',{}).get('labels',{}).get('app.kubernetes.io/name') == app]
                if len(matches) != 1:
                    raise ValueError('Singleton owner required')
                owners[container] = self._identity(matches[0], matches[0]['metadata']['name'], container, app)
            paths, am_supis = [], set()
            for row in scope['bindings']:
                if row['supi'] not in am_supis:
                    paths.append('/npcf-oam/v1/am-policy/'+row['supi'])
                    am_supis.add(row['supi'])
                paths.append('/npcf-smpolicycontrol/v1/sm-policies/'+row['supi']+'-'+row['sessionId'])
            started = self.clock()
            script = 'BASE='+repr('http://'+owners['pcf']['ip']+':8080')+'\nPATHS='+repr(paths)+'\n'+READ_SCRIPT
            phase, code = 'remote_query', 'transport'
            rows = (self.query_reader(owners['pcf'], paths, deadline=deadline)
                    if self.query_reader is not None else
                    run(['exec',owners['callback']['pod'],'-c','callback','--','python','-c',script]))
            if self.monotonic() >= deadline:
                raise TimeoutError('Read expired')
            phase, code = 'recheck_pods', 'transport'
            after_pods = (metadata_reader.pods(deadline=deadline) if metadata_reader is not None
                          else run(['get','pods','-o','json']))['items']
            phase, code = 'recheck_owner_identity', 'validation'
            for container, app in (('pcf','free5gc-pcf'), ('callback','cityverse-af-callback')):
                matches = [p for p in after_pods if p.get('metadata',{}).get('labels',{}).get('app.kubernetes.io/name') == app]
                if len(matches) != 1 or self._identity(matches[0], owners[container]['pod'],container,app) != owners[container]:
                    raise ValueError('Owner changed')
            phase = 'coverage'
            if not isinstance(rows,list) or len(rows) != len(paths) or [r.get('path') for r in rows] != paths:
                raise ValueError('Incomplete response coverage')
            observed = [started]
            absent = True
            phase = 'endpoint_evidence'
            for row in rows:
                stamp = row.get('observedAt')
                if (type(stamp) not in (int,float) or not math.isfinite(stamp)
                        or not is_fresh(stamp, self.clock(), EVIDENCE_WINDOW) or stamp < started-1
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
                    'amQueries':len(am_supis), 'knownSmQueries':len(scope['bindings']),
                    'pcfIncarnation':owners['pcf'], 'callbackIncarnation':owners['callback'],
                    'observations':deepcopy(rows)}
        except Exception as exc:
            # Never emit exception text, HTTP bodies, SUPIs, scripts or tokens.
            logger.warning('PCF absence read failed phase=%s reasonCode=%s errorType=%s '
                           'elapsedSeconds=%.3f returnCode=%s',
                           phase, code if code in {'validation','deadline','command_nonzero',
                           'output_bound','decode_json','transport'} else 'validation',
                           type(exc).__name__, self.monotonic()-began, return_code)
            return unavailable

import os
import subprocess
import sys


MAX_OUTPUT = 8 * 1024 * 1024
MAX_QUERY_PATHS = 100 * (15 + 1)  # Original historical scope: AM plus every valid PDU ID.
CHILD_SCRIPT = f'MAX_QUERY_PATHS={MAX_QUERY_PATHS}\n' + r'''
import concurrent.futures,http.client,ipaddress,json,math,os,signal,sys,threading,time
watchdog=None
if hasattr(signal,'alarm'): signal.alarm(8)
else:
 watchdog=threading.Timer(8,lambda:os._exit(124)); watchdog.daemon=True; watchdog.start()
data=json.loads(sys.stdin.buffer.read(1024*1024+1))
ip=str(ipaddress.IPv4Address(data['ip'])); paths=data['paths']; deadline=data['deadline']
assert type(paths) is list and 0<len(paths)<=MAX_QUERY_PATHS
assert type(deadline) in (int,float) and math.isfinite(deadline)
rows=[None]*len(paths); totals={k:0.0 for k in ('connect','headers','body','decode','close')}
maxima=dict(totals); lock=threading.Lock(); used=8192; connections=0
first_request=None
def lane(indices):
 global used,connections,first_request
 connection=http.client.HTTPConnection(ip,8080)
 def budget():
  remaining=deadline-time.monotonic()
  if remaining<=0: raise TimeoutError()
  connection.timeout=min(3,remaining)
  if connection.sock is not None: connection.sock.settimeout(connection.timeout)
 def measure(name,start):
  elapsed=time.monotonic()-start
  with lock:
   totals[name]+=elapsed; maxima[name]=max(maxima[name],elapsed)
 try:
  for index in indices:
   budget(); observed=time.time()
   with lock:
    if first_request is None: first_request=time.monotonic()
   if connection.sock is None:
    start=time.monotonic(); connection.connect(); measure('connect',start)
    with lock: connections+=1
   budget(); start=time.monotonic()
   connection.request('GET',paths[index],headers={'Accept':'application/json'})
   response=connection.getresponse(); measure('headers',start)
   start=time.monotonic(); raw=bytearray()
   while True:
    budget(); block=response.read1(min(8192,65537-len(raw))); raw.extend(block)
    if len(raw)>65536: raise ValueError()
    if not block: break
   measure('body',start); budget(); start=time.monotonic()
   row={'path':paths[index],'status':response.status,'body':json.loads(raw or b'null'),'observedAt':observed}
   encoded=json.dumps(row,allow_nan=False).encode(); measure('decode',start); budget()
   with lock:
    used+=len(encoded)+2
    if used>8*1024*1024: raise ValueError()
    rows[index]=row
 finally:
  start=time.monotonic(); connection.close(); measure('close',start)
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
 list(pool.map(lane,[range(i,len(paths),4) for i in range(min(4,len(paths)))]))
finished=time.monotonic()
if finished>=deadline: raise TimeoutError()
result={'rows':rows,'timings':{'sumSeconds':totals,'maxSeconds':maxima,'connectionCount':connections,'firstRequestMonotonic':first_request,'batchFinishedMonotonic':finished}}
encoded=json.dumps(result,allow_nan=False).encode()
if len(encoded)>8*1024*1024: raise ValueError()
sys.stdout.buffer.write(encoded)
sys.stdout.buffer.flush()
if watchdog is not None: watchdog.cancel()
'''


class PcfHttpQueryReader:
    """Trusted adapter port: fixed literal Pod IP, original paths, no retries."""

    def __call__(self, owner, paths, *, deadline):
        began = time.monotonic()
        if (type(deadline) not in (int, float) or not math.isfinite(deadline)
                or deadline <= began or type(paths) is not list or not 0 < len(paths) <= MAX_QUERY_PATHS
                or any(type(path) is not str or not re.fullmatch(
                    r'/npcf-(?:oam/v1/am-policy/imsi-[0-9]{5,15}|smpolicycontrol/v1/sm-policies/imsi-[0-9]{5,15}-[1-9][0-9]{0,2})', path)
                    for path in paths)):
            raise ValueError('Invalid PCF query batch')
        address = ipaddress.IPv4Address(owner['ip'])
        if (not address.is_private or address.is_loopback or address.is_link_local
                or address.is_multicast or address.is_unspecified):
            raise ValueError('Invalid PCF Pod address')
        common_deadline = min(deadline, began + 7)
        payload = json.dumps({'ip': str(address), 'paths': paths, 'deadline': common_deadline}).encode()
        if len(payload) > 1024 * 1024:
            raise ValueError('Invalid PCF query bound')
        child = None
        launch = time.monotonic()
        child_environment = {'PATH': os.defpath}
        if os.name == 'nt' and 'SystemRoot' in os.environ:
            child_environment['SystemRoot'] = os.environ['SystemRoot']
        try:
            child = subprocess.Popen([sys.executable, '-S', '-c', CHILD_SCRIPT],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                close_fds=True, env=child_environment)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('PCF query expired')
            raw, _ = child.communicate(payload, timeout=remaining)
            drained = time.monotonic()
            if child.returncode != 0 or drained >= deadline or len(raw) > MAX_OUTPUT:
                raise ValueError('PCF query unavailable')
            value = json.loads(raw)
            rows, timings = value['rows'], value['timings']
            if (type(rows) is not list or len(rows) != len(paths)
                    or [r.get('path') for r in rows] != paths):
                raise ValueError('Incomplete PCF query batch')
            # Only our child's fixed numeric transport fields reach the logger.
            first = timings['firstRequestMonotonic']
            finished = timings['batchFinishedMonotonic']
            numbers = [first, finished, timings['connectionCount'], *timings['sumSeconds'].values(),
                       *timings['maxSeconds'].values()]
            if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in numbers):
                raise ValueError('Invalid PCF transport timing')
            if not launch <= first <= finished <= drained:
                raise ValueError('Invalid PCF transport ordering')
            try:
                logging.getLogger('uvicorn.error').info(
                    'pcf.native_query queryCount=%d connections=%d launchSeconds=%.6f '
                    'connectSeconds=%.6f headersSeconds=%.6f bodySeconds=%.6f '
                    'decodeSeconds=%.6f closeSeconds=%.6f connectMaxSeconds=%.6f '
                    'headersMaxSeconds=%.6f bodyMaxSeconds=%.6f decodeMaxSeconds=%.6f '
                    'closeMaxSeconds=%.6f queryWallSeconds=%.6f serializationExitSeconds=%.6f elapsedSeconds=%.6f',
                    len(paths), timings['connectionCount'], first-launch,
                    timings['sumSeconds']['connect'], timings['sumSeconds']['headers'],
                    timings['sumSeconds']['body'], timings['sumSeconds']['decode'],
                    timings['sumSeconds']['close'], timings['maxSeconds']['connect'],
                    timings['maxSeconds']['headers'], timings['maxSeconds']['body'],
                    timings['maxSeconds']['decode'], timings['maxSeconds']['close'],
                    finished-first, drained-finished, drained-began)
            except Exception:
                pass  # Numeric diagnostics cannot change the evidence outcome.
            if time.monotonic() >= deadline:
                raise TimeoutError('PCF query expired')
            return rows
        finally:
            if child is not None:
                if child.poll() is None:
                    child.kill()
                child.communicate()


def configured_pcf_query_reader(environment):
    """Native WSL profile opts in; explicit legacy keeps the prior exec port."""
    mode = environment.get('CITYVERSE_ONPREM_PCF_QUERY_TRANSPORT')
    if mode is None:
        mode = ('native' if environment.get('CITYVERSE_ONPREM_PROFILE') == 'wsl-kubeadm'
                and environment.get('CITYVERSE_ONPREM_EVIDENCE_MODE') == 'native' else 'legacy')
    if mode not in {'native', 'legacy'}:
        raise ValueError('Invalid PCF query transport')
    return PcfHttpQueryReader() if mode == 'native' else None

from backend.onprem.domain.intents.device_contracts import DeviceAllocation
from backend.onprem.domain.intents.device_contracts import HeldUEAllocation, ReservedUE


def verify_spatial_device_scope(snapshot, sessions, record, held):
    def need(condition):
        if not condition:
            raise ValueError('Incomplete historical spatial device/session ownership')

    proof = snapshot.get('connectivityEvidence') or {}
    devices, summaries = snapshot.get('devices'), snapshot.get('perUe')
    need(type(held) is HeldUEAllocation and bool(held.devices) and isinstance(record, dict))
    need(held.request_id == snapshot.get('requestId')
         and record.get('generation') == snapshot.get('generation')
         and held.baseline_generation < record['generation']
         and record.get('desired') == dict(held.counts))
    need(isinstance(summaries, list) and summaries and proof.get('identities') == summaries)
    need(isinstance(devices, list) and len(devices) == len(summaries) == len(held.devices))
    actual = record.get('allocation')
    need(isinstance(actual, list) and len(actual) == len(held.devices))
    from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS, session_rows
    from backend.onprem.domain.evidence.ue import NATIVE_DEVICE_SOURCES
    archived = record.get('result') or {}
    need(archived.get('source') in NATIVE_DEVICE_SOURCES
         and archived.get('schemaVersion') == 'cityverse.current-state/v2'
         and archived.get('generation') == record['generation'] and archived.get('errors') == [])
    archived_sessions = {r['sessionKey']: r for r in session_rows(archived)}
    need(set(archived_sessions) == {r['sessionKey'] for r in sessions})
    allocations = [a for a in snapshot.get('actions', []) if a.get('kind') == 'ue_allocation']
    need(len(allocations) == 1 and allocations[0].get('accepted') is True
         and allocations[0].get('generation') == record['generation']
         and allocations[0].get('counts') == record['desired'])
    spatial = snapshot.get('spatialDemand') or {}
    from backend.onprem.domain.scenarios.spatial import validate_demand_groups
    requested_groups = spatial.get('requestedGroups')
    need(isinstance(requested_groups, list) and bool(requested_groups))
    need(type(spatial.get('topologyRevision')) is int and spatial['topologyRevision'] >= 1)
    allocation = snapshot['allocation']
    validate_demand_groups(requested_groups,
        expected_counts={'web_browsing': allocation['baselineUes'], **allocation['events']})
    groups = {r['groupId']: r for r in requested_groups}
    radio = proof.get('spatialRan') or {}
    need(radio.get('source') == 'native-free-ran-ue-context+reciprocal-ngap-sctp'
         and radio.get('generation') == record['generation']
         and radio.get('topologyRevision') == spatial.get('topologyRevision')
         and type(radio.get('topologyRevision')) is int)
    bindings = radio.get('bindings')
    need(isinstance(bindings, list) and len(bindings) == len(devices)
         and spatial.get('actualBindings') == bindings)
    need(len({d.get('deviceId') for d in summaries}) == len(summaries))
    expected_devices = {d.device_id: d for d in held.devices}
    expected_reserved = {(r.supi, r.session_id): r for r in held.allocation}
    need(len(expected_reserved) == len(held.allocation) == len(sessions))
    seen = set()
    for allocation in actual:
        device = DeviceAllocation.from_dict(allocation['device'])
        need(expected_devices.get(device.device_id) == device)
        reserved = [ReservedUE(**r) for r in allocation.get('reservedSessions', [])]
        need(len(reserved) == len(device.sessions)
             and all(expected_reserved.get((r.supi, r.session_id)) == r for r in reserved))
        summaries_for_device = [d for d in summaries if d.get('deviceId') == device.device_id]
        observed_devices = [d for d in devices if d.get('deviceId') == device.device_id]
        need(len(summaries_for_device) == len(observed_devices) == 1)
        summary, observed = summaries_for_device[0], observed_devices[0]
        identity_fields = ('deviceId', 'supi', 'podUid', 'containerId', 'processEpoch', 'generation')
        need(all(summary.get(k) == observed.get(k) for k in identity_fields)
             and summary.get('supi') == device.supi)
        cohort = [s for s in sessions if s['deviceId'] == device.device_id]
        need(len(cohort) == len(reserved) == summary.get('sessionCount')
             and set(summary.get('sessionKeys', [])) == {s['sessionKey'] for s in cohort}
             and all(summary.get(k) is True for k in ('registered', 'pduEstablished', 'trafficVerified')))
        access = allocation.get('spatialAccess') or {}
        matching_radio = [r for r in bindings if r.get('supi') == device.supi]
        need(len(matching_radio) == 1 and summary.get('ranBinding') == matching_radio[0])
        bound = matching_radio[0]
        need(all(isinstance(access.get(k), str) and access[k] for k in
                 ('gnbId', 'cellId', 'groupId', 'gnbPodUid', 'endpoint')))
        demand = groups.get(access['groupId'])
        need(isinstance(demand, dict) and demand['sourceLocation'] == allocation.get('sourceLocation')
             and allocation.get('scenario') == summary.get('scenario') == demand['profileId'])
        need(all(bound.get(k) == access[v] for k, v in
                 (('gnbId', 'gnbId'), ('servingCellId', 'cellId'),
                  ('demandGroupId', 'groupId'), ('gnbPodUid', 'gnbPodUid'))))
        need(summary.get('gnbPodUid') == access['gnbPodUid']
             and summary.get('gnbSearchEndpoint') == access['endpoint']
             and summary.get('servingCellId') == access['cellId']
             and summary.get('demandGroupId') == access['groupId']
             and summary.get('sourceLocation') == allocation.get('sourceLocation')
             and isinstance(allocation.get('sourceLocation'), dict))
        for session in cohort:
            matches = [r for r in reserved if r.session_id == session.get('logicalSessionId')]
            specs = [s for s in device.sessions if s.session_id == session.get('logicalSessionId')]
            need(len(matches) == len(specs) == 1)
            reserved_session, specification = matches[0], specs[0]
            original = archived_sessions[session['sessionKey']]
            native_proof = original.get('proof') or {}
            need(all(session.get(k) == original.get(k) for k in IDENTITY_FIELDS)
                 and native_proof.get('source') in NATIVE_DEVICE_SOURCES
                 and native_proof.get('sessionKey') == session['sessionKey']
                 and all(native_proof.get(k) == session.get(k) for k in ('podUid', 'containerId', 'processEpoch'))
                 and isinstance(native_proof.get('smfBootEpoch'), str) and bool(native_proof['smfBootEpoch'])
                 and all(original.get(k) is True for k in ('registered', 'pduEstablished', 'trafficVerified'))
                 and original.get('sourceLocation') == allocation['sourceLocation']
                 and original.get('demandGroupId') == access['groupId']
                 and original.get('servingCellId') == access['cellId'])
            need(reserved_session.pdu_session_id == session['pduSessionId']
                 and all(session.get(k) == summary.get(k) for k in identity_fields)
                 and (session['dnn'], session['snssai'], session.get('service_type'), session.get('region'))
                    == (specification.dnn, specification.snssai, specification.service_type, specification.region))
            need(session['sessionKey'] not in seen)
            seen.add(session['sessionKey'])
    need(seen == {s['sessionKey'] for s in sessions})
    return True
