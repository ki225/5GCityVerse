"""GET-only, exact-Pod PCF absence for durable known round bindings.

No global SM inventory, no policy mutation, and no inferred default session ID.
The ledger reader and Kubernetes runner are trusted startup dependencies, not
HTTP input. Unknown allocation outcomes deliberately remain unavailable.
"""
from copy import deepcopy
import ipaddress
import json
import logging
import math
import re
import time

from backend.onprem.runtime.ue import seconds, timestamp

logger = logging.getLogger(__name__)

GEN17_ROUND_ID = '42022d4e-6fc3-454e-b0b8-b739e46f1768'
GEN25_ROUND_ID = '1c39a5c6-81e4-42f7-8a02-1801004d3ea0'
GEN25_SOURCE_ARTIFACT_SHA256 = '5c843b0028abd402d0c8bead04bbf721a6bce0ec7ac61d50bc37c3cdc0290ddf'
GEN25_BEFORE_SHA256 = '0f14a2410bf5cfe0691493c566ec96134b45f582274d51c52b212fff6d02ca12'
GEN25_PHYSICAL_ZERO_SHA256 = 'ad02eb2c74e5b1d8b51a0585ac79ac7c79af64cf8c1223f0d6e217123005bb27'
GEN25_RAW_ROUND_SHA256 = '3a43067ce877e584a05d973719ac2558b6efbe12b0ac2b0e80b56fd322952810'


def _verified_gen32_100_lineage(snapshot, *, released=False):
    """Admit only the closed, durable gen32 shard lineage above the 50 UE limit."""
    from backend.onprem.policy.missing_pod_cleanup_operator import GEN32_ROUND_ID
    from backend.onprem.policy.missing_pod_zero_intent import _closed_lineage
    from backend.onprem.policy.missing_pod_shard_recovery import MissingPodRecoveryBlocked
    from backend.onprem.policy.operator_reconcile import _identity_rows, OperatorReconcileBlocked

    if (snapshot.get('roundId') != GEN32_ROUND_ID or snapshot.get('generation') != 32
            or snapshot.get('executionOutcome') != 'failed'):
        return False
    cleaning = snapshot.get('stage') == 'cleaning' and snapshot.get('cleanupStatus') == 'blocked'
    completed = (snapshot.get('stage') == 'completed'
                 and snapshot.get('cleanupStatus') == 'verified'
                 and snapshot.get('sequence') == 2194 and released is True)
    if not cleaning and not completed:
        return False
    try:
        if len(_identity_rows(snapshot)) != 100:
            return False
    except (OperatorReconcileBlocked, KeyError, TypeError, ValueError):
        return False
    source = snapshot
    if completed:
        proof = snapshot.get('releaseProof')
        actions = snapshot.get('actions')
        if not isinstance(proof, dict) or not isinstance(actions, list) or not actions:
            return False
        provenance = proof.get('operatorReconciliation')
        receipt = actions[-1]
        pcf = proof.get('pcfPolicyCoverage')
        ran = proof.get('ranContextProof')
        expected_bindings = [{key: row.get(key) for key in
                              ('supi','sessionId','podUid','smContextRef')}
                             for row in snapshot.get('perUe', [])
                             if isinstance(row, dict)]
        if (not isinstance(provenance, dict) or not isinstance(receipt, dict)
                or receipt.get('kind') != 'operator_reconciliation'
                or receipt.get('requested') is not False
                or receipt.get('accepted') is not True
                or receipt.get('installed') is not False
                or receipt.get('effectVerified') is not True
                or receipt.get('provenance') != provenance
                or receipt.get('observedAt') != proof.get('observedAt')
                or sum(a.get('kind') == 'operator_reconciliation' for a in actions
                       if isinstance(a, dict)) != 1
                or provenance.get('schema') != 'cityverse.operator-reconciliation/v1'
                or provenance.get('roundId') != GEN32_ROUND_ID
                or provenance.get('generation') != 32
                or provenance.get('currentIntentGeneration') != 33
                or provenance.get('operatorTeardown') is not True
                or provenance.get('normalGracefulTeardown') is not False
                or provenance.get('globalInventoryClaim') is not False
                or provenance.get('nativeCollector') != 'NativeRoundResources'
                or provenance.get('observedAt') != proof.get('observedAt')
                or not isinstance(provenance.get('bundleDigest'), str)
                or not re.fullmatch(r'[0-9a-f]{64}', provenance['bundleDigest'])
                or not isinstance(provenance.get('bundleIds'), list)
                or len(provenance['bundleIds']) != 3
                or len(set(provenance['bundleIds'])) != 3
                or proof.get('currentIntentGeneration') != 33
                or proof.get('scope') != 'operator-known-round-and-managed-runtime'
                or proof.get('normalGracefulTeardown') is not False
                or proof.get('globalInventoryClaim') is not False
                or proof.get('globalSmfInventoryComplete') is not True
                or not isinstance(pcf, dict)
                or pcf.get('source') != 'native-pcf-known-round'
                or pcf.get('available') is not True
                or pcf.get('knownRoundAbsent') is not True
                or pcf.get('nativeAbsenceObserved') is not True
                or pcf.get('amQueries') != 100 or pcf.get('knownSmQueries') != 100
                or not isinstance(pcf.get('scope'), dict)
                or pcf['scope'].get('kind') != 'known_native_bindings'
                or pcf['scope'].get('roundId') != GEN32_ROUND_ID
                or pcf['scope'].get('generation') != 32
                or pcf['scope'].get('bindings') != expected_bindings
                or not isinstance(ran, dict)
                or ran.get('source') != 'free-ran-ue-gnb-api-ue-count'
                or ran.get('scope') != 'four-kubeadm-gnb-pods'
                or ran.get('counts') != dict.fromkeys(('embb','urllc','mmtc','v2x'), 0)
                or any(proof.get(k) is not True for k in
                       ('trafficStopped','policiesAbsent','rulesRestored','uesReleased','podsAbsent'))
                or any(not isinstance(proof.get(k), str)
                       or not re.fullmatch(r'[0-9a-f]{64}', proof[k]) for k in
                       ('originalIdentityDigest','freshOriginalAbsenceDigest','externalReleaseDigest'))):
            return False
        source = deepcopy(snapshot)
        source['actions'] = source['actions'][:-1]
        source.pop('releaseProof')
        source.update(stage='cleaning', cleanupStatus='blocked', sequence=2193)
    try:
        _closed_lineage(source, round_id=GEN32_ROUND_ID, generation=32)
    except (MissingPodRecoveryBlocked, KeyError, TypeError, ValueError):
        return False
    return True


def _gen17_terminal_scope(snapshot):
    proof = snapshot.get('releaseProof')
    maintenance = snapshot.get('gen17PartialRelease')
    allocation = snapshot.get('allocation')
    receipt = maintenance.get('receipt') if isinstance(maintenance, dict) else None
    proof_fields = {'schema','roundId','generation','zeroGeneration','trafficStopped',
                    'policiesAbsent','rulesRestored','uesReleased','podsAbsent',
                    'normalGracefulTeardown','scope','beforeSha256','physicalZeroSha256',
                    'zeroReceiptSha256','observedAt'}
    receipt_fields = {'schema','roundId','sequence','beforeSha256','rawRoundSha256','state'}
    valid_sha = lambda value: isinstance(value,str) and re.fullmatch(r'[0-9a-f]{64}',value)
    if (snapshot.get('roundId') != GEN17_ROUND_ID or snapshot.get('sequence') != 539
            or snapshot.get('stage') != 'completed' or snapshot.get('executionOutcome') != 'cancelled'
            or snapshot.get('cleanupStatus') != 'verified' or snapshot.get('generation') != 17
            or not isinstance(allocation,dict) or allocation.get('total') != 50 or snapshot.get('perUe') != []
            or not isinstance(maintenance,dict) or maintenance.get('state') != 'acknowledged'
            or not isinstance(receipt,dict) or set(receipt) != receipt_fields
            or receipt != {'schema':'cityverse.gen17-partial-release-reservation/v1',
                            'roundId':GEN17_ROUND_ID,'sequence':538,
                            'beforeSha256':receipt.get('beforeSha256'),
                            'rawRoundSha256':receipt.get('rawRoundSha256'),'state':'reserved'}
            or not valid_sha(receipt.get('beforeSha256')) or not valid_sha(receipt.get('rawRoundSha256'))
            or not isinstance(proof,dict) or set(proof) != proof_fields
            or proof.get('schema') != 'cityverse.gen17-partial-failed-round-release/v1'
            or proof.get('roundId') != GEN17_ROUND_ID or proof.get('generation') != 17
            or proof.get('zeroGeneration') != 18 or proof.get('scope') != 'exact-partial-registration-round'
            or proof.get('normalGracefulTeardown') is not False
            or any(proof.get(key) is not True for key in
                   ('trafficStopped','policiesAbsent','rulesRestored','uesReleased','podsAbsent'))
            or proof.get('beforeSha256') != receipt.get('beforeSha256')
            or any(not valid_sha(proof.get(key)) for key in
                   ('beforeSha256','physicalZeroSha256','zeroReceiptSha256'))):
        return None
    return {'kind':'verified_exceptional_release','roundId':GEN17_ROUND_ID,
            'generation':17,'zeroGeneration':18,'bindings':[],
            'terminalEvidenceSha256':proof['physicalZeroSha256']}


def _gen25_terminal_scope(snapshot):
    """Accept only the one completed, physically-zero gen25 partial PDU round."""
    proof = snapshot.get('releaseProof')
    maintenance = snapshot.get('gen25PartialRelease')
    allocation = snapshot.get('allocation')
    counts = snapshot.get('counts')
    receipt = maintenance.get('receipt') if isinstance(maintenance, dict) else None
    proof_fields = {'schema','roundId','generation','zeroGeneration','beforeSha256',
                    'sourceArtifactSha256','physicalZeroSha256','scope','uesReleased',
                    'podsAbsent','normalGracefulTeardown','observedAt'}
    receipt_fields = {'roundId','sourceGeneration','sequence','rawRoundSha256','beforeSha256'}
    if (snapshot.get('roundId') != GEN25_ROUND_ID
            or type(snapshot.get('sequence')) is not int or snapshot.get('sequence') != 1004
            or snapshot.get('stage') != 'completed' or snapshot.get('executionOutcome') != 'cancelled'
            or snapshot.get('cleanupStatus') != 'verified'
            or type(snapshot.get('generation')) is not int or snapshot.get('generation') != 25
            or not isinstance(allocation,dict) or type(allocation.get('total')) is not int
            or allocation.get('total') != 50
            or counts != {'allocated':50,'registered':50,'pduEstablished':49,'trafficVerified':49}
            or any(type(value) is not int for value in counts.values())
            or snapshot.get('perUe') != []
            or not isinstance(maintenance,dict) or set(maintenance) != {'state','receipt'}
            or maintenance.get('state') != 'reserved'
            or not isinstance(receipt,dict) or set(receipt) != receipt_fields
            or any(type(receipt.get(key)) is not int for key in ('sourceGeneration','sequence'))
            or receipt != {'roundId':GEN25_ROUND_ID,'sourceGeneration':25,'sequence':1002,
                            'rawRoundSha256':GEN25_RAW_ROUND_SHA256,
                            'beforeSha256':GEN25_BEFORE_SHA256}
            or not isinstance(proof,dict) or set(proof) != proof_fields
            or any(type(proof.get(key)) is not int for key in ('generation','zeroGeneration'))
            or proof.get('uesReleased') is not True
            or proof.get('podsAbsent') is not True
            or proof.get('normalGracefulTeardown') is not False
            or proof != {'schema':'cityverse.gen25-partial-failed-round-release/v1',
                          'roundId':GEN25_ROUND_ID,'generation':25,'zeroGeneration':26,
                          'beforeSha256':GEN25_BEFORE_SHA256,
                          'sourceArtifactSha256':GEN25_SOURCE_ARTIFACT_SHA256,
                          'physicalZeroSha256':GEN25_PHYSICAL_ZERO_SHA256,
                          'scope':'exact-partial-pdu-round','uesReleased':True,
                          'podsAbsent':True,'normalGracefulTeardown':False,
                          'observedAt':proof.get('observedAt')}
            or type(proof.get('observedAt')) not in (int,float)
            or not math.isfinite(proof['observedAt'])):
        return None
    return {'kind':'verified_exceptional_release','roundId':GEN25_ROUND_ID,
            'generation':25,'zeroGeneration':26,'bindings':[],
            'terminalEvidenceSha256':GEN25_PHYSICAL_ZERO_SHA256}


def scope_for_round(snapshot, *, released=False):
    if not isinstance(snapshot, dict):
        raise ValueError('Missing durable round')
    rows, actions = snapshot.get('perUe'), snapshot.get('actions')
    if not isinstance(rows, list) or not isinstance(actions, list):
        raise ValueError('Missing durable ownership')
    if 'generation' not in snapshot or 'roundId' not in snapshot:
        raise ValueError('Missing durable scope identity')
    generation = snapshot['generation']
    if (released is True and snapshot.get('roundId') == '789c7095-c577-480b-acb9-02ed20455483'
            and generation == 36 and snapshot.get('sequence') == 2448
            and snapshot.get('stage') == 'completed'
            and snapshot.get('executionOutcome') == 'cancelled'
            and snapshot.get('cleanupStatus') == 'verified' and rows == []):
        proof = snapshot.get('releaseProof', {})
        operator = proof.get('operatorAbandon')
        last = actions[-1] if actions else None
        if (isinstance(operator, dict)
                and operator.get('schema') == 'cityverse.gen36-cancelled-ai-operator-release/v1'
                and operator.get('roundId') == snapshot['roundId']
                and operator.get('capacityPromoted') is False
                and operator.get('normalGracefulTeardown') is False
                and isinstance(operator.get('bundleDigest'), str)
                and re.fullmatch(r'[0-9a-f]{64}', operator['bundleDigest'])
                and proof.get('bundleDigest') == operator['bundleDigest']
                and proof.get('zeroGeneration') == 37
                and proof.get('sourceRoundRawSha256')
                    == '00449726446aa80a711c902b4f01726837a250efcbd13e497a007445c0fb8499'
                and proof.get('sourceUeStatusSha256')
                    == '128fc3ca5b5dcc597107abf0f3429aed1119047602ae0191d1bd72c4f27f2b1c'
                and proof.get('scope') == 'operator-known-round-and-managed-runtime'
                and proof.get('pcfPolicyCoverage', {}).get('knownRoundAbsent') is True
                and proof.get('globalSmfInventoryComplete') is True
                and all(proof.get(key) is True for key in
                        ('trafficStopped', 'policiesAbsent', 'rulesRestored', 'uesReleased', 'podsAbsent'))
                and isinstance(last, dict) and last.get('kind') == 'operator_abandonment'
                and last.get('accepted') is True and last.get('effectVerified') is True):
            return {'kind': 'verified_exceptional_release', 'roundId': snapshot['roundId'],
                    'generation': 36, 'zeroGeneration': 37, 'bindings': [],
                    'terminalEvidenceSha256': operator['bundleDigest']}
    if (released is True and snapshot.get('roundId') == 'bf65dfec-fc02-48df-b32a-22513e3e7c28'
            and generation == 34 and snapshot.get('sequence') == 2268
            and snapshot.get('stage') == 'completed'
            and snapshot.get('executionOutcome') == 'cancelled'
            and snapshot.get('cleanupStatus') == 'verified'
            and rows == [] and snapshot.get('gen34PartialRecovery', {}).get('state') == 'acknowledged'):
        proof = snapshot.get('releaseProof', {})
        acknowledgement = snapshot['gen34PartialRecovery'].get('acknowledgement')
        operator = proof.get('operatorAbandon')
        last = actions[-1] if actions else None
        if (isinstance(operator, dict) and operator == acknowledgement
                and operator.get('schema') == 'cityverse.gen34-cancelled-operator-release/v1'
                and operator.get('roundId') == snapshot['roundId']
                and operator.get('capacityPromoted') is False
                and operator.get('normalGracefulTeardown') is False
                and isinstance(operator.get('bundleDigest'), str)
                and re.fullmatch(r'[0-9a-f]{64}', operator['bundleDigest'])
                and proof.get('scope') == 'operator-known-round-and-managed-runtime'
                and proof.get('pcfPolicyCoverage', {}).get('knownRoundAbsent') is True
                and proof.get('globalSmfInventoryComplete') is True
                and all(proof.get(key) is True for key in
                        ('trafficStopped', 'policiesAbsent', 'rulesRestored', 'uesReleased', 'podsAbsent'))
                and isinstance(last, dict) and last.get('kind') == 'operator_abandonment'
                and last.get('accepted') is True and last.get('effectVerified') is True):
            return {'kind': 'verified_exceptional_release', 'roundId': snapshot['roundId'],
                    'generation': 34, 'zeroGeneration': 35, 'bindings': [],
                    'terminalEvidenceSha256': operator['bundleDigest']}
    terminal = _gen17_terminal_scope(snapshot)
    if terminal is not None:
        return terminal
    terminal = _gen25_terminal_scope(snapshot)
    if terminal is not None:
        return terminal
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
            or not (1 <= total <= 50 or adaptive100
                    or (total == 100 and _verified_gen32_100_lineage(snapshot, released=released)))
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
                 generation_reader=None, clock=time.time, monotonic=time.monotonic):
        self.driver, self.ledger_reader = driver, ledger_reader
        self.release_reader = release_reader
        self.generation_reader = generation_reader
        self.clock, self.monotonic = clock, monotonic

    def _pre_established_scope(self, durable, released):
        """Query every valid PDU ID; never infer an unobserved session ID."""
        from backend.onprem.runtime.ue import allocate
        from backend.onprem.scenarios.rounds import slice_counts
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
        record = self.generation_reader(durable['generation'])
        counts = slice_counts(durable['allocation'])
        if (not record or record.get('generation') != durable['generation']
                or record.get('desired') != counts or allocations[0].get('counts') != counts
                or record.get('allocation') != allocate(counts) or sum(counts.values()) != total):
            raise ValueError('Generation allocation changed')
        return {'kind': 'allocated_supi_pdu_inventory', 'roundId': durable['roundId'],
                'generation': durable['generation'], 'bindings': [
                    {'supi': row['supi'], 'sessionId': str(sid)}
                    for row in record['allocation'] for sid in range(1, 16)]}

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
            scope = (self._pre_established_scope(durable, released)
                     if (durable.get('releaseProof') or {}).get('scope') == 'pre-established-round-resources-only'
                     else scope_for_round(durable, released=released))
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
            pods = run(['get','pods','-o','json'])['items']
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
            rows = run(['exec',owners['callback']['pod'],'-c','callback','--','python','-c',script])
            phase, code = 'recheck_pods', 'transport'
            after_pods = run(['get','pods','-o','json'])['items']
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
