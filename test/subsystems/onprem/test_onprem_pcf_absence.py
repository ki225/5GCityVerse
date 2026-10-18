from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from backend.onprem.policy.absence import PcfRoundAbsence, scope_for_round
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.scenarios.contracts import idle_snapshot


def gen34_operator_released_scope():
    receipt = {
        'schema': 'cityverse.gen34-cancelled-operator-release/v1',
        'roundId': 'bf65dfec-fc02-48df-b32a-22513e3e7c28',
        'bundleDigest': 'a' * 64,
        'capacityPromoted': False,
        'normalGracefulTeardown': False,
    }
    return {
        'roundId': receipt['roundId'], 'generation': 34, 'sequence': 2268,
        'stage': 'completed', 'executionOutcome': 'cancelled',
        'cleanupStatus': 'verified', 'perUe': [],
        'actions': [{'kind': 'operator_abandonment', 'accepted': True,
                     'effectVerified': True}],
        'gen34PartialRecovery': {'state': 'acknowledged',
                                 'acknowledgement': deepcopy(receipt)},
        'releaseProof': {
            'operatorAbandon': receipt,
            'scope': 'operator-known-round-and-managed-runtime',
            'pcfPolicyCoverage': {'knownRoundAbsent': True},
            'globalSmfInventoryComplete': True,
            'trafficStopped': True, 'policiesAbsent': True,
            'rulesRestored': True, 'uesReleased': True, 'podsAbsent': True,
        },
    }


def gen36_operator_released_scope():
    value = gen34_operator_released_scope()
    value.update(roundId='789c7095-c577-480b-acb9-02ed20455483',
                 generation=36, sequence=2448)
    value.pop('gen34PartialRecovery')
    operator = value['releaseProof']['operatorAbandon']
    operator.update(schema='cityverse.gen36-cancelled-ai-operator-release/v1',
                    roundId=value['roundId'])
    value['releaseProof'].update(bundleDigest=operator['bundleDigest'],
        zeroGeneration=37,
        sourceRoundRawSha256='00449726446aa80a711c902b4f01726837a250efcbd13e497a007445c0fb8499',
        sourceUeStatusSha256='128fc3ca5b5dcc597107abf0f3429aed1119047602ae0191d1bd72c4f27f2b1c')
    return value


def test_gen36_operator_release_requires_exact_durable_authority():
    value = gen36_operator_released_scope()
    with pytest.raises(ValueError):
        scope_for_round(value, released=False)
    scope = scope_for_round(value, released=True)
    assert scope == {'kind': 'verified_exceptional_release',
                     'roundId': value['roundId'], 'generation': 36,
                     'zeroGeneration': 37, 'bindings': [],
                     'terminalEvidenceSha256': 'a' * 64}


@pytest.mark.parametrize('fault', ['round', 'sequence', 'source', 'status',
                                   'receipt', 'smf', 'pcf', 'action'])
def test_gen36_operator_release_rejects_changed_evidence(fault):
    value = gen36_operator_released_scope()
    proof = value['releaseProof']
    if fault == 'round': value['roundId'] = 'foreign'
    elif fault == 'sequence': value['sequence'] = 2449
    elif fault == 'source': proof['sourceRoundRawSha256'] = 'b' * 64
    elif fault == 'status': proof['sourceUeStatusSha256'] = 'b' * 64
    elif fault == 'receipt': proof['operatorAbandon']['bundleDigest'] = 'b' * 64
    elif fault == 'smf': proof['globalSmfInventoryComplete'] = False
    elif fault == 'pcf': proof['pcfPolicyCoverage']['knownRoundAbsent'] = False
    else: value['actions'][-1]['effectVerified'] = False
    with pytest.raises(ValueError):
        scope_for_round(value, released=True)


def test_gen34_operator_release_is_limited_to_exact_released_round():
    value = gen34_operator_released_scope()
    with pytest.raises(ValueError):
        scope_for_round(value, released=False)
    scope = scope_for_round(value, released=True)
    assert scope == {
        'kind': 'verified_exceptional_release',
        'roundId': value['roundId'], 'generation': 34,
        'zeroGeneration': 35, 'bindings': [],
        'terminalEvidenceSha256': 'a' * 64,
    }


@pytest.mark.parametrize('fault', [
    'round', 'sequence', 'rows', 'receipt', 'scope', 'pcf', 'smf', 'pods', 'action',
])
def test_gen34_operator_release_rejects_changed_evidence(fault):
    value = gen34_operator_released_scope()
    if fault == 'round': value['roundId'] = 'foreign'
    elif fault == 'sequence': value['sequence'] = 2269
    elif fault == 'rows': value['perUe'] = [{}]
    elif fault == 'receipt': value['releaseProof']['operatorAbandon']['bundleDigest'] = 'b' * 64
    elif fault == 'scope': value['releaseProof']['scope'] = 'global'
    elif fault == 'pcf': value['releaseProof']['pcfPolicyCoverage']['knownRoundAbsent'] = False
    elif fault == 'smf': value['releaseProof']['globalSmfInventoryComplete'] = False
    elif fault == 'pods': value['releaseProof']['podsAbsent'] = False
    else: value['actions'][0]['effectVerified'] = False
    with pytest.raises(ValueError):
        scope_for_round(value, released=True)


def closed_gen32_100_scope():
    from archive.legacy.operations.recovery.missing_pod_cleanup_operator import GEN32_ROUND_ID
    from archive.legacy.operations.recovery.missing_pod_retained_cleanup import METHOD
    from archive.legacy.operations.recovery.missing_pod_shard_recovery import lineage
    from archive.legacy.tests.test_missing_pod_shard_recovery import failed_five_shards

    value = failed_five_shards()
    value.update(roundId=GEN32_ROUND_ID, generation=32, sequence=2193)
    value['connectivityEvidence'].update(roundId=GEN32_ROUND_ID, generation=32)
    for action in value['actions']:
        action['detachedReservation'].update(roundId=GEN32_ROUND_ID, generation=32)
    plan = lineage(value)
    for action in value['actions']:
        shard = plan['shards'][action['shardIndex']]
        action['cleanupVerified'] = True
        action['cleanupMethod'] = METHOD
        action['exceptionalCleanup'] = {
            'schema': 'cityverse.missing-pod-retained-shard-cleanup/v1',
            'roundId': GEN32_ROUND_ID, 'generation': 32,
            'actionId': shard['actionId'], 'token': shard['token'],
            'reservationSha256': shard['reservationSha256'],
            'physicalBeforeSha256': 'a' * 64,
            'physicalAfterSha256': 'b' * 64,
            'retainedClosureSha256': 'c' * 64,
            'outOfScopeTargetSocketsBefore': [],
            'outOfScopeTargetSocketsAfter': [],
            'oldContainerId': 'containerd://' + '1' * 64,
            'currentContainerId': 'containerd://' + '2' * 64,
            'observedAt': 100., 'currentSpecImage': 'pinned-image',
            'currentImageId': 'pinned-digest', 'currentBootId': 'boot',
            'mutationAuthorized': False,
        }
    value['actions'].append({'kind': 'ue_allocation', 'accepted': True, 'generation': 32})
    assert len(value['perUe']) == 100
    assert value['connectivityEvidence']['identities'] == value['perUe']
    return value


def test_closed_gen32_100_scope_has_exact_native_bindings():
    value = closed_gen32_100_scope()
    scope = scope_for_round(value)
    assert scope['kind'] == 'known_native_bindings'
    assert scope['roundId'] == value['roundId'] and scope['generation'] == 32
    assert len(scope['bindings']) == 100
    assert len({row['supi'] for row in scope['bindings']}) == 100


def released_gen32_100_scope():
    value = closed_gen32_100_scope()
    bindings = scope_for_round(value)['bindings']
    provenance = {'schema': 'cityverse.operator-reconciliation/v1',
                  'roundId': value['roundId'], 'generation': 32,
                  'currentIntentGeneration': 33,
                  'bundleIds': ['release-gen32','nf-gen32','pcf-gen32'],
                  'bundleDigest': 'a' * 64, 'operatorTeardown': True,
                  'normalGracefulTeardown': False, 'globalInventoryClaim': False,
                  'nativeCollector': 'NativeRoundResources',
                  'observedAt': '2026-10-13T00:00:00+00:00'}
    value.update(stage='completed', cleanupStatus='verified', sequence=2194,
                 releaseProof={
                     'operatorReconciliation': provenance,
                     'observedAt': provenance['observedAt'],
                     'currentIntentGeneration': 33,
                     'scope': 'operator-known-round-and-managed-runtime',
                     'normalGracefulTeardown': False,
                     'globalInventoryClaim': False,
                     'globalSmfInventoryComplete': True,
                     'trafficStopped': True, 'policiesAbsent': True,
                     'rulesRestored': True, 'uesReleased': True, 'podsAbsent': True,
                     'originalIdentityDigest': 'b' * 64,
                     'freshOriginalAbsenceDigest': 'c' * 64,
                     'externalReleaseDigest': 'd' * 64,
                     'pcfPolicyCoverage': {
                         'source': 'native-pcf-known-round', 'available': True,
                         'knownRoundAbsent': True, 'nativeAbsenceObserved': True,
                         'amQueries': 100, 'knownSmQueries': 100,
                         'scope': {'kind': 'known_native_bindings',
                                   'roundId': value['roundId'], 'generation': 32,
                                   'bindings': bindings}},
                     'ranContextProof': {
                         'source': 'free-ran-ue-gnb-api-ue-count',
                         'scope': 'four-kubeadm-gnb-pods',
                         'counts': {'embb':0,'urllc':0,'mmtc':0,'v2x':0}}})
    value['actions'].append({'kind': 'operator_reconciliation',
                             'requested': False, 'accepted': True,
                             'installed': False, 'effectVerified': True,
                             'provenance': deepcopy(provenance),
                             'observedAt': provenance['observedAt']})
    return value


def test_released_gen32_100_scope_requires_durable_release_bit():
    value = released_gen32_100_scope()
    with pytest.raises(ValueError): scope_for_round(value)
    assert len(scope_for_round(value, released=True)['bindings']) == 100


def test_released_gen32_reader_binds_latest_exact_durable_row(tmp_path):
    value = released_gen32_100_scope()
    ledger = RoundLedger(tmp_path / 'rounds.sqlite3')
    with ledger.connection() as db:
        db.execute('INSERT INTO rounds(round_id,request_id,fingerprint,snapshot,released) '
                   'VALUES(?,?,?,?,1)',
                   (value['roundId'],'request','fingerprint',json.dumps(value)))
    assert ledger.released_snapshot_matches(ledger.current()) is True
    changed = deepcopy(ledger.current())
    changed['releaseProof']['operatorReconciliation']['bundleDigest'] = '0' * 64
    assert ledger.released_snapshot_matches(changed) is False
    with ledger.connection() as db:
        db.execute('UPDATE rounds SET released=0 WHERE round_id=?', (value['roundId'],))
    assert ledger.released_snapshot_matches(ledger.current()) is False


@pytest.mark.parametrize('fault', ['wrong_round','wrong_generation','wrong_sequence',
                                   'not_completed','not_verified','not_failed',
                                   'missing_proof','missing_receipt','forged_provenance',
                                   'missing_shard','bad_cleanup_receipt','missing_identity',
                                   'pcf_incomplete','ran_residual','duplicate_smf_ref'])
def test_released_gen32_scope_rejects_bad_official_or_original_proof(fault):
    value = released_gen32_100_scope()
    if fault == 'wrong_round': value['roundId'] = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'
    elif fault == 'wrong_generation': value['generation'] = 31
    elif fault == 'wrong_sequence': value['sequence'] = 2195
    elif fault == 'not_completed': value['stage'] = 'cleaning'
    elif fault == 'not_verified': value['cleanupStatus'] = 'blocked'
    elif fault == 'not_failed': value['executionOutcome'] = 'passed'
    elif fault == 'missing_proof': value.pop('releaseProof')
    elif fault == 'missing_receipt': value['actions'].pop()
    elif fault == 'forged_provenance': value['actions'][-1]['provenance']['bundleDigest'] = '0' * 64
    elif fault == 'missing_shard': value['actions'].pop(0)
    elif fault == 'bad_cleanup_receipt': value['actions'][0]['exceptionalCleanup']['token'] = '0' * 32
    elif fault == 'missing_identity': value['perUe'].pop()
    elif fault == 'pcf_incomplete': value['releaseProof']['pcfPolicyCoverage']['knownSmQueries'] = 99
    elif fault == 'ran_residual': value['releaseProof']['ranContextProof']['counts']['embb'] = 1
    else: value['perUe'][1]['smContextRef'] = value['perUe'][0]['smContextRef']
    with pytest.raises(ValueError): scope_for_round(value, released=True)


@pytest.mark.parametrize('fault', ['51', '99', 'wrong_round', 'wrong_evidence_round',
                                   'wrong_reservation_round', 'missing_shard',
                                   'unverified_cleanup', 'altered_receipt',
                                   'missing_identity', 'duplicate_supi', 'duplicate_smf_ref'])
def test_gen32_100_scope_rejects_partial_or_mixed_lineage(fault):
    value = closed_gen32_100_scope()
    if fault in {'51', '99'}:
        value['allocation']['total'] = int(fault)
        value['perUe'] = value['perUe'][:int(fault)]
        value['connectivityEvidence']['identities'] = deepcopy(value['perUe'])
    elif fault == 'wrong_round': value['roundId'] = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'
    elif fault == 'wrong_evidence_round': value['connectivityEvidence']['roundId'] = 'foreign'
    elif fault == 'wrong_reservation_round': value['actions'][0]['detachedReservation']['roundId'] = 'foreign'
    elif fault == 'missing_shard': value['actions'].pop(0)
    elif fault == 'unverified_cleanup': value['actions'][0]['cleanupVerified'] = False
    elif fault == 'altered_receipt': value['actions'][0]['exceptionalCleanup']['token'] = '0' * 32
    elif fault == 'missing_identity': value['perUe'].pop()
    elif fault == 'duplicate_supi':
        value['perUe'][1]['supi'] = value['perUe'][0]['supi']
        value['connectivityEvidence']['identities'] = deepcopy(value['perUe'])
    else:
        value['perUe'][1]['smContextRef'] = value['perUe'][0]['smContextRef']
        value['connectivityEvidence']['identities'] = deepcopy(value['perUe'])
    with pytest.raises(ValueError):
        scope_for_round(value)


def snapshot():
    row = {'supi':'imsi-208930100000006', 'sessionId':'7', 'podUid':'ue-pod', 'smContextRef':'urn:uuid:actual-context'}
    return {'roundId':'test-round', 'generation':8, 'allocation':{'total':1}, 'perUe':[row],
            'actions':[{'kind':'ue_allocation','accepted':True,'generation':8}],
            'connectivityEvidence':{'source':'native-ue-controller','roundId':'test-round',
                                    'generation':8,'identities':[deepcopy(row)]}}


def pod(container, app):
    return {'metadata':{'name':app+'-test','namespace':'test-onprem','uid':container+'-uid',
                        'labels':{'app.kubernetes.io/name':app,'nf':container}},
            'status':{'phase':'Running','podIP':'10.0.0.8' if container=='pcf' else '10.0.0.9',
                      'containerStatuses':[{'name':container,'ready':True,'containerID':'containerd://'+container,
                      'imageID':'test/image@sha256:'+'a'*64,'restartCount':0,
                      'state':{'running':{'startedAt':'1970-01-01T00:00:01Z'}}}]}}


class Transport:
    def __init__(self):
        self.pods = [pod('pcf','free5gc-pcf'), pod('callback','cityverse-af-callback')]
        self.calls = []
        self.change = lambda p: None
        self.change_rows = lambda rows: None
        self.clock = 100.

    def run(self, args, **kwargs):
        self.calls.append((args,kwargs))
        assert 0 < kwargs['timeout'] <= 10
        if 'exec' not in args:
            if len(self.calls)>1: self.change(self.pods)
            return SimpleNamespace(returncode=0,stdout=json.dumps({'items':deepcopy(self.pods)}))
        code = args[-1]
        prefix = code.split('import concurrent.futures',1)[0]
        env = {}
        exec(prefix,{},env)  # Test-only fixed literal assignments, no network code.
        assert env['BASE']=='http://10.0.0.8:8080'
        rows = [{'path':p,'status':200 if '/npcf-oam/' in p else 404,
                 'body':[] if '/npcf-oam/' in p else {'cause':'CONTEXT_NOT_FOUND'},
                 'observedAt':100.} for p in env['PATHS']]
        self.change_rows(rows)
        return SimpleNamespace(returncode=0,stdout=json.dumps(rows))

    def reader(self):
        return PcfRoundAbsence(SimpleNamespace(namespace='test-onprem',context='kubeadm-test',runner=self.run),
                               snapshot,clock=lambda:self.clock,monotonic=lambda:100.)


@pytest.mark.parametrize('fault', [None, 'unreleased', 'generation', 'counts', 'reused', 'traffic', 'scope', 'residual'])
def test_partial_registration_queries_all_pdu_ids_from_historical_allocation(tmp_path, fault):
    from backend.onprem.runtime.ue import GenerationStore
    store = GenerationStore(tmp_path / 'generation.db')
    counts = {'embb': 100, 'urllc': 0, 'mmtc': 0, 'v2x': 0}
    current, _ = store.request(counts)
    generation = current['generation']
    store.request(dict.fromkeys(counts, 0))
    assert store.read_generation(generation)['allocation'] == current['allocation']
    durable = {'roundId': 'partial', 'generation': generation, 'stage': 'completed',
               'cleanupStatus': 'verified', 'fleetLease': None, 'perUe': [], 'connectivityEvidence': None,
               'allocation': {'total': 100, 'baselineUes': 0, 'events': {'concert': 100}},
               'actions': [{'kind': 'ue_allocation', 'accepted': True, 'reused': False,
                            'generation': generation, 'counts': deepcopy(counts)}, {'kind': 'execution_failure'}],
               'releaseProof': {'scope': 'pre-established-round-resources-only',
                   **dict.fromkeys(('trafficStopped', 'policiesAbsent', 'rulesRestored',
                                    'ueLeaseReleased', 'fleetPreserved'), True)}}
    if fault == 'generation': durable['generation'] += 1
    if fault == 'counts': durable['actions'][0]['counts']['embb'] = 99
    if fault == 'reused': durable['actions'][0]['reused'] = True
    if fault == 'traffic': durable['actions'].append({'kind': 'traffic_window'})
    if fault == 'scope': durable['releaseProof']['scope'] = 'global'
    t = Transport()
    if fault == 'residual':
        def residual(rows):
            assert rows[-1]['path'].endswith('-15')
            rows[-1].update(status=200, body={'context': {}})
        t.change_rows = residual
    reader = t.reader()
    reader.ledger_reader = lambda: durable
    reader.release_reader = lambda value: fault != 'unreleased'
    reader.generation_reader = store.read_generation
    result = reader()
    if fault not in (None, 'residual'):
        assert result['available'] is False
        assert t.calls == []
    else:
        assert result['available'] is True
        assert result['knownRoundAbsent'] is (fault is None)
        assert result['amQueries'] == 100 and result['knownSmQueries'] == 1500
        assert result['globalSmInventoryComplete'] is False
        assert len(result['observations']) == 1600


def test_actual_id_routes_and_incarnation_bound_get_only():
    t=Transport(); result=t.reader()()
    assert result['available'] and result['knownRoundAbsent'] and result['nativeAbsenceObserved']
    assert result['globalSmInventoryComplete'] is False
    assert result['knownSmQueries']==result['amQueries']==1
    assert result['observations'][1]['path'].endswith('imsi-208930100000006-7')
    assert len(t.calls)==3
    assert all(not set(args)&{'patch','delete','apply','POST','DELETE'} for args,_ in t.calls)


@pytest.mark.parametrize('index',[0,1])
def test_residual_is_not_absence(index):
    t=Transport()
    def change(rows):
        rows[index]['status']=200
        rows[index]['body']=[{'PolicyAssociationID':'actual'}] if index==0 else {'context':{}}
    t.change_rows=change
    result=t.reader()()
    assert result['available'] is True and result['knownRoundAbsent'] is False


@pytest.mark.parametrize('fault',['wrong404','html404','missing','duplicate','foreignpath','stale','future','boolstatus','nonfinite'])
def test_bad_response_fails_closed(fault):
    t=Transport()
    def change(rows):
        if fault=='wrong404': rows[1]['body']={'cause':'OTHER'}
        elif fault=='html404': rows[1]['body']='Not Found'
        elif fault=='missing': rows.pop()
        elif fault=='duplicate': rows[1]=deepcopy(rows[0])
        elif fault=='foreignpath': rows[1]['path']+='1'
        elif fault=='stale': rows[1]['observedAt']=84.
        elif fault=='future': rows[1]['observedAt']=102.
        elif fault=='boolstatus': rows[1]['status']=True
        else: rows[1]['observedAt']=float('nan')
    t.change_rows=change
    assert t.reader()()['available'] is False


@pytest.mark.parametrize('owner',[0,1])
@pytest.mark.parametrize('fault',['uid','ip','restart','image','start','container','unready','duplicate'])
def test_epoch_or_singleton_change_rejected(owner,fault):
    t=Transport()
    def change(pods):
        p=pods[owner]; c=p['status']['containerStatuses'][0]
        if fault=='uid':p['metadata']['uid']='replaced'
        elif fault=='ip':p['status']['podIP']='10.0.0.10'
        elif fault=='restart':c['restartCount']=1
        elif fault=='image':c['imageID']='test@sha256:'+'b'*64
        elif fault=='start':c['state']['running']['startedAt']='1970-01-01T00:00:02Z'
        elif fault=='container':c['containerID']='containerd://new'
        elif fault=='unready':c['ready']=False
        else:pods.append(deepcopy(p))
    t.change=change
    assert t.reader()()['available'] is False


@pytest.mark.parametrize('fault',['session_missing','session_bool','session_default','pod','ref','duplicate','wronggeneration','wronground','wrongsource','missingproof','allocationunknown'])
def test_scope_cannot_infer_native_session(fault):
    value=snapshot()
    if fault.startswith('session'):value['perUe'][0]['sessionId']={'session_missing':None,'session_bool':True,'session_default':'0'}[fault]
    elif fault=='pod':value['perUe'][0]['podUid']=''
    elif fault=='ref':value['perUe'][0]['smContextRef']=''
    elif fault=='duplicate':value['perUe']*=2;value['allocation']['total']=2
    elif fault=='wronggeneration':value['connectivityEvidence']['generation']=True
    elif fault=='wronground':value['connectivityEvidence']['roundId']='foreign'
    elif fault=='wrongsource':value['connectivityEvidence']['source']='fixture-client'
    elif fault=='missingproof':value.pop('connectivityEvidence')
    else:value['actions'][0]['accepted']=False
    if fault in {'session_missing','session_bool','session_default','pod','ref','duplicate'}:
        value['connectivityEvidence']['identities']=deepcopy(value['perUe'])
    with pytest.raises(ValueError):scope_for_round(value)


def test_zero_or_preallocation_is_not_native_absence_and_never_calls_transport():
    t=Transport(); reader=t.reader()
    for value in (idle_snapshot(), {**idle_snapshot(),'roundId':'zero-round',
                 'actions':[{'kind':'zero_workload','requested':False}]}):
        result=reader(value)
        assert result['available'] and result['knownRoundAbsent']
        assert result['nativeAbsenceObserved'] is False and result['scope']['kind']=='not_created'
    assert t.calls==[]
    unknown={**idle_snapshot(),'roundId':'unknown','actions':[{'kind':'ue_allocation','requested':True}]}
    assert reader(unknown)['available'] is False


def gen17_terminal():
    sha='a'*64
    return {'roundId':'42022d4e-6fc3-454e-b0b8-b739e46f1768','sequence':539,
        'stage':'completed','executionOutcome':'cancelled','cleanupStatus':'verified',
        'generation':17,'allocation':{'total':50},'perUe':[],'actions':[],
        'gen17PartialRelease':{'state':'acknowledged','receipt':{
            'schema':'cityverse.gen17-partial-release-reservation/v1','roundId':'42022d4e-6fc3-454e-b0b8-b739e46f1768',
            'sequence':538,'beforeSha256':sha,'rawRoundSha256':'b'*64,'state':'reserved'}},
        'releaseProof':{'schema':'cityverse.gen17-partial-failed-round-release/v1',
            'roundId':'42022d4e-6fc3-454e-b0b8-b739e46f1768','generation':17,'zeroGeneration':18,
            'trafficStopped':True,'policiesAbsent':True,'rulesRestored':True,'uesReleased':True,
            'podsAbsent':True,'normalGracefulTeardown':False,'scope':'exact-partial-registration-round',
            'beforeSha256':sha,'physicalZeroSha256':'c'*64,'zeroReceiptSha256':'d'*64,'observedAt':100.}}


def test_gen17_terminal_scope_uses_evidence_without_native_query():
    t=Transport(); result=t.reader()(gen17_terminal())
    assert result['available'] and result['knownRoundAbsent']
    assert result['scope']['kind']=='verified_exceptional_release'
    assert result['nativeAbsenceObserved'] is False and result['terminalEvidenceAccepted'] is True
    assert result['amQueries']==result['knownSmQueries']==0 and t.calls==[]


@pytest.mark.parametrize('fault',['round','seq','stage','outcome','cleanup','generation','total','ack','schema','zero','flag','sha'])
def test_gen17_terminal_scope_rejects_near_miss(fault):
    value=gen17_terminal()
    if fault=='round':value['roundId']='foreign'
    elif fault=='seq':value['sequence']=538
    elif fault=='stage':value['stage']='cleaning'
    elif fault=='outcome':value['executionOutcome']='failed'
    elif fault=='cleanup':value['cleanupStatus']='blocked'
    elif fault=='generation':value['generation']=18
    elif fault=='total':value['allocation']['total']=49
    elif fault=='ack':value['gen17PartialRelease']['state']='reserved'
    elif fault=='schema':value['releaseProof']['schema']='foreign'
    elif fault=='zero':value['releaseProof']['zeroGeneration']=19
    elif fault=='flag':value['releaseProof']['policiesAbsent']=False
    else:value['releaseProof']['physicalZeroSha256']='bad'
    with pytest.raises(ValueError):scope_for_round(value)


def gen25_terminal():
    return {'roundId':'1c39a5c6-81e4-42f7-8a02-1801004d3ea0','sequence':1004,
        'stage':'completed','executionOutcome':'cancelled','cleanupStatus':'verified',
        'generation':25,'allocation':{'total':50},
        'counts':{'allocated':50,'registered':50,'pduEstablished':49,'trafficVerified':49},
        'perUe':[],'actions':[],
        'gen25PartialRelease':{'state':'reserved','receipt':{
            'roundId':'1c39a5c6-81e4-42f7-8a02-1801004d3ea0','sourceGeneration':25,
            'sequence':1002,
            'rawRoundSha256':'3a43067ce877e584a05d973719ac2558b6efbe12b0ac2b0e80b56fd322952810',
            'beforeSha256':'0f14a2410bf5cfe0691493c566ec96134b45f582274d51c52b212fff6d02ca12'}},
        'releaseProof':{'schema':'cityverse.gen25-partial-failed-round-release/v1',
            'roundId':'1c39a5c6-81e4-42f7-8a02-1801004d3ea0','generation':25,'zeroGeneration':26,
            'beforeSha256':'0f14a2410bf5cfe0691493c566ec96134b45f582274d51c52b212fff6d02ca12',
            'sourceArtifactSha256':'5c843b0028abd402d0c8bead04bbf721a6bce0ec7ac61d50bc37c3cdc0290ddf',
            'physicalZeroSha256':'ad02eb2c74e5b1d8b51a0585ac79ac7c79af64cf8c1223f0d6e217123005bb27',
            'scope':'exact-partial-pdu-round','uesReleased':True,'podsAbsent':True,
            'normalGracefulTeardown':False,'observedAt':100.}}


def test_gen25_terminal_scope_uses_exact_evidence_without_native_query():
    t=Transport(); result=t.reader()(gen25_terminal())
    assert result['available'] and result['knownRoundAbsent']
    assert result['scope']=={
        'kind':'verified_exceptional_release',
        'roundId':'1c39a5c6-81e4-42f7-8a02-1801004d3ea0',
        'generation':25,'zeroGeneration':26,'bindings':[],
        'terminalEvidenceSha256':'ad02eb2c74e5b1d8b51a0585ac79ac7c79af64cf8c1223f0d6e217123005bb27'}
    assert result['nativeAbsenceObserved'] is False and result['terminalEvidenceAccepted'] is True
    assert result['amQueries']==result['knownSmQueries']==0 and t.calls==[]


@pytest.mark.parametrize('fault',['round','seq','total_type','count','perue','state','receipt_seq','raw_sha',
                                   'before_sha','proof_fields','schema','source_sha','zero_sha',
                                   'scope','released','released_integer','pods_integer','graceful_integer','observed'])
def test_gen25_terminal_scope_rejects_near_miss(fault):
    value=gen25_terminal()
    if fault=='round':value['roundId']='foreign'
    elif fault=='seq':value['sequence']=1003
    elif fault=='total_type':value['allocation']['total']=50.0
    elif fault=='count':value['counts']['pduEstablished']=50
    elif fault=='perue':value['perUe']=[{}]
    elif fault=='state':value['gen25PartialRelease']['state']='acknowledged'
    elif fault=='receipt_seq':value['gen25PartialRelease']['receipt']['sequence']=1003
    elif fault=='raw_sha':value['gen25PartialRelease']['receipt']['rawRoundSha256']='a'*64
    elif fault=='before_sha':value['releaseProof']['beforeSha256']='a'*64
    elif fault=='proof_fields':value['releaseProof']['trafficStopped']=True
    elif fault=='schema':value['releaseProof']['schema']='foreign'
    elif fault=='source_sha':value['releaseProof']['sourceArtifactSha256']='a'*64
    elif fault=='zero_sha':value['releaseProof']['physicalZeroSha256']='a'*64
    elif fault=='scope':value['releaseProof']['scope']='generic'
    elif fault=='released':value['releaseProof']['uesReleased']=False
    elif fault=='released_integer':value['releaseProof']['uesReleased']=1
    elif fault=='pods_integer':value['releaseProof']['podsAbsent']=1
    elif fault=='graceful_integer':value['releaseProof']['normalGracefulTeardown']=0
    else:value['releaseProof']['observedAt']=float('nan')
    with pytest.raises(ValueError):scope_for_round(value)


def test_reconciled_unwritten_allocation_is_not_created_scope_without_transport():
    value = idle_snapshot()
    value.update(roundId='unwritten-round', allocation={**value['allocation'], 'baselineUes': 1, 'total': 1})
    value['actions'] = [
        {'id':'allocation-id', 'kind':'ue_allocation', 'requested':True, 'accepted':False,
         'installed':False, 'effectVerified':False, 'generation':None,
         'requestedAt':'2026-10-07T04:36:13Z',
         'reconciliation':'native_write_not_observed', 'reconciledAt':'2026-10-07T04:37:13Z'},
        {'kind':'execution_failure', 'requested':False},
    ]
    t = Transport()
    result = t.reader()(value)
    assert result['available'] is True and result['knownRoundAbsent'] is True
    assert result['scope'] == {'kind':'not_created', 'roundId':'unwritten-round',
                               'generation':None, 'bindings':[]}
    assert result['nativeAbsenceObserved'] is False and t.calls == []


@pytest.mark.parametrize('fault', ['missing_marker','wrong_marker','accepted','installed','effect',
                                    'generation','bad_requested_at','missing_reconciled_at',
                                    'reconciled_before_request','duplicate','foreign_action'])
def test_unwritten_allocation_scope_rejects_unproven_shapes(fault):
    value = idle_snapshot()
    value.update(roundId='unwritten-round', allocation={**value['allocation'], 'baselineUes':1, 'total':1})
    intent = {'id':'allocation-id', 'kind':'ue_allocation', 'requested':True, 'accepted':False,
              'installed':False, 'effectVerified':False, 'generation':None,
              'requestedAt':'2026-10-07T04:36:13Z',
              'reconciliation':'native_write_not_observed', 'reconciledAt':'2026-10-07T04:37:13Z'}
    value['actions'] = [intent, {'kind':'execution_failure', 'requested':False}]
    if fault == 'missing_marker': intent.pop('reconciliation')
    elif fault == 'wrong_marker': intent['reconciliation'] = 'operator_claimed'
    elif fault == 'accepted': intent['accepted'] = True
    elif fault == 'installed': intent['installed'] = True
    elif fault == 'effect': intent['effectVerified'] = True
    elif fault == 'generation': intent['generation'] = 5
    elif fault == 'bad_requested_at': intent['requestedAt'] = 'invalid'
    elif fault == 'missing_reconciled_at': intent.pop('reconciledAt')
    elif fault == 'reconciled_before_request': intent['reconciledAt'] = '2026-10-07T04:35:13Z'
    elif fault == 'duplicate': value['actions'].insert(1, deepcopy(intent))
    else: value['actions'].append({'kind':'policy_plan', 'requested':True})
    with pytest.raises(ValueError, match='Possible native or policy side effects'):
        scope_for_round(value)


def test_timeout_transport_and_deadline_unavailable():
    t=Transport(); r=t.reader()
    def fail(*a,**k):raise TimeoutError('private remote text')
    r.driver.runner=fail
    assert r()['available'] is False
    t=Transport();r=t.reader();ticks=iter([100.,100.,111.]);r.monotonic=lambda:next(ticks,111.)
    assert r()['available'] is False and t.calls==[]


@pytest.mark.parametrize('fault', ['timeout', 'nonzero', 'decode'])
def test_pcf_failure_diagnostics_keep_phase_type_and_no_private_text(caplog, fault):
    import subprocess
    transport = Transport()
    reader = transport.reader()
    original = reader.driver.runner
    def run(args, **kwargs):
        if 'exec' not in args:
            return original(args, **kwargs)
        if fault == 'timeout':
            raise subprocess.TimeoutExpired(['private-command'], kwargs['timeout'],
                                            output='private-output', stderr='private-stderr')
        return SimpleNamespace(returncode=7 if fault == 'nonzero' else 0,
                               stdout='private-output', stderr='private-stderr')
    reader.driver.runner = run
    result = reader()
    assert result['available'] is False and result['reason'] == 'pcf_scope_or_observation_unavailable'
    assert 'phase=remote_query' in caplog.text and 'elapsedSeconds=' in caplog.text
    assert ('errorType=TimeoutExpired' if fault == 'timeout' else
            'reasonCode=command_nonzero' if fault == 'nonzero' else 'reasonCode=decode_json') in caplog.text
    assert 'private-' not in caplog.text


@pytest.mark.parametrize('fault',['generation_missing','nonzero_count','bool_count','proof_present','intent','requested_zero'])
def test_not_created_requires_absence_of_durable_side_effects(fault):
    value=idle_snapshot()
    if fault=='generation_missing':value.pop('generation')
    elif fault=='nonzero_count':value['counts']['registered']=1
    elif fault=='bool_count':value['counts']['registered']=False
    elif fault=='proof_present':value['connectivityEvidence']={}
    elif fault=='intent':value['actions']=[{'kind':'ue_allocation','requested':True}]
    else:value['actions']=[{'kind':'zero_workload','requested':True}]
    with pytest.raises(ValueError):scope_for_round(value)


@pytest.mark.parametrize('owner',[0,1])
def test_wrong_labels_unpinned_or_bool_restart_unavailable(owner):
    for field in ('label','image','restart'):
        t=Transport();p=t.pods[owner];c=p['status']['containerStatuses'][0]
        if field=='label':p['metadata']['labels']['app.kubernetes.io/name']='foreign'
        elif field=='image':c['imageID']='test:latest'
        else:c['restartCount']=False
        assert t.reader()()['available'] is False


def test_remote_script_has_hard_process_budget_and_valid_syntax():
    from backend.onprem.policy.absence import READ_SCRIPT
    compile(READ_SCRIPT,'readonly-pcf-http','exec')
    assert 'signal.alarm(8)' in READ_SCRIPT and 'max_workers=4' in READ_SCRIPT
