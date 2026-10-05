"""Unwired pure v2 counts composition; NOT an authoritative effect provider.

Inputs are internal candidate data. Hashes bind bytes, not trust or provenance.
A future fixed producer must validate signed intent, clean capture closure,
stage raw journal, original windows and fresh native observations independently.
No caller-supplied trust flag or activation switch exists here.
"""
from copy import deepcopy
import hashlib
import math

from backend.onprem.evidence.capture_contract import (
    PROFILE_BIDIR, canonical, exact_flow_counts, need,
)


def _sha(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def compose_candidate_counts(*, intent, sealed_observation, windows,
                             socket_receipts, post_native_fence, now):
    """Join original sealed metadata to separate sockets/native candidate inputs.

    Does not validate N5 attribution or installation, authenticate receipts,
    calculate throughput from packet counts, or authorize any journal transition.
    Invalid/incomplete candidate input raises the existing CaptureContractError.
    """
    need(type(now) in (int,float) and math.isfinite(now), 'Candidate clock invalid')
    need(type(intent) is dict and intent.get('profileId')==PROFILE_BIDIR,
         'Only fixed bidirectional candidate supported')
    source=deepcopy(sealed_observation)
    need(type(source) is dict and set(source)=={
        'actionId','upfPodUid','upfEpoch','netns','expectedReceiverPodUid',
        'startedAt','finishedAt','source','kernelDrops','pfcpTransactions',
        'packetsObserved','packets','bins','localIdentity','queueDrained','timestampSource'},
        'Original sealed observation schema required')
    need(source['source']=='native-af-packet' and source['timestampSource']=='SCM_TIMESTAMPNS'
         and source['queueDrained'] is True, 'Sealed timestamp/drain metadata invalid')
    for field,target in (('actionId','actionId'),('upfPodUid','upfPodUid'),
                         ('upfEpoch','upfEpoch'),('netns','netns'),
                         ('expectedReceiverPodUid','receiverPodUid')):
        need(canonical(source[field])==canonical(intent[target]), 'Sealed identity changed')
    need(type(source['pfcpTransactions']) is list and len(source['pfcpTransactions'])==1,
         'Single original PFCP transaction required')
    need(type(source['packetsObserved']) is int and source['packetsObserved']>=0
         and type(source['bins']) is list and type(source['localIdentity']) is dict,
         'Original capture metadata missing')
    need(type(post_native_fence) is dict and 'observedAt' in post_native_fence,
         'Separate postcapture native fence required')
    observation={k:deepcopy(source[k]) for k in ('actionId','upfPodUid','upfEpoch','netns',
        'startedAt','finishedAt','source','timestampSource','kernelDrops','packets')}
    observation.update(roundId=intent['roundId'],generation=intent['generation'],
        policyRevision=intent['targetPolicyRevision'],receiverPodUid=intent['receiverPodUid'],
        nativeObservedAt=post_native_fence['observedAt'],nativeFence=deepcopy(post_native_fence),
        windows=deepcopy(windows),socketReceipts=deepcopy(socket_receipts))
    counts=exact_flow_counts(intent,observation,now=now)
    return {'schemaVersion':'cityverse.policy-counts-candidate/v1','candidateOnly':True,
        'counts':counts,'sealedObservationSha256':_sha(source),
        'pfcpTransactionsSha256':_sha(source['pfcpTransactions']),
        'rawSocketReceiptsSha256':_sha(socket_receipts),
        'inputNativeFenceSha256':_sha(post_native_fence),
        'n5Attribution':'unavailable','installation':'unavailable','measuredEffect':'unavailable',
        'restoration':'unavailable','deploymentVerified':False,'effectVerified':False,
        'capabilityEnabled':False,
        'missingProducers':['authenticated_sealed_capture','typed_stage_raw_receipts',
            'authoritative_native_rules_ambr','exclusive_n5_pfcp_attribution',
            'predeclared_effect_thresholds_and_rate_evidence']}
