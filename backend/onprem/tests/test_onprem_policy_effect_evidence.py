"""Synthetic inputs only. No trusted producer or actual policy-effect proof."""
from copy import deepcopy
import pytest
from backend.onprem.evidence.capture_contract import CaptureContractError
from backend.onprem.evidence.policy_effect_evidence import compose_candidate_counts
from backend.onprem.tests.test_onprem_capture_contract_v2 import fixture


def inputs():
    intent,raw=fixture()
    source={k:deepcopy(raw[k]) for k in ('actionId','upfPodUid','upfEpoch','netns',
        'startedAt','finishedAt','source','kernelDrops','packets','timestampSource')}
    source.update(expectedReceiverPodUid=intent['receiverPodUid'],pfcpTransactions=[{'synthetic':True}],
        packetsObserved=8,bins=[],localIdentity={'synthetic':True},queueDrained=True)
    return dict(intent=intent,sealed_observation=source,windows=raw['windows'],
                socket_receipts=raw['socketReceipts'],post_native_fence=raw['nativeFence'],now=116)


def test_actual_reducer_composition_preserves_originals_and_never_promotes():
    args=inputs();before=deepcopy(args);result=compose_candidate_counts(**args)
    assert args==before and result['candidateOnly'] is True
    assert result['counts']['packetMetadataCount']==8
    assert result['counts']['finishedAt']==115 and result['counts']['nativeObservedAt']==115
    assert result['counts']['policyEffectClaimed'] is False
    assert all(result[k]=='unavailable' for k in ('n5Attribution','installation','measuredEffect','restoration'))
    assert all(result[k] is False for k in ('effectVerified','deploymentVerified','capabilityEnabled'))
    assert 'synthetic-cookie' not in str(result)


@pytest.mark.parametrize('fault',['trusted_flag','missing_socket','foreign_session','foreign_receiver',
    'bool_generation','bool_netns','kernel_drop','not_drained','multiple_pfcp','missing_pfcp',
    'stale','future','native_before_end','native_other_epoch','short_overlap','socket_cookie','nat_port',
    'raw_timestamp','raw_failed','nan_clock','bool_clock'])
def test_incomplete_or_mixed_candidates_rejected(fault):
    a=inputs();s=a['sealed_observation'];r=a['socket_receipts'][0]
    if fault=='trusted_flag':s['trusted']=True
    elif fault=='missing_socket':a['socket_receipts'].pop()
    elif fault=='foreign_session':a['post_native_fence']['target']['smContextRef']='foreign'
    elif fault=='foreign_receiver':s['expectedReceiverPodUid']='foreign'
    elif fault=='bool_generation':a['intent']['generation']=True
    elif fault=='bool_netns':s['netns']=True
    elif fault=='kernel_drop':s['kernelDrops']['n3']=1
    elif fault=='not_drained':s['queueDrained']=False
    elif fault=='multiple_pfcp':s['pfcpTransactions']*=2
    elif fault=='missing_pfcp':s['pfcpTransactions']=[]
    elif fault=='stale':a['now']=131
    elif fault=='future':a['now']=114
    elif fault=='native_before_end':a['post_native_fence']['observedAt']=114
    elif fault=='native_other_epoch':a['post_native_fence']['upfEpoch']='foreign'
    elif fault=='short_overlap':a['windows'][0]['startedAt']+=2
    elif fault=='socket_cookie':r['server']['start']['cookie']='different-cookie-value'
    elif fault=='nat_port':r['server']['start']['connected'][0]['remote_port']=49999
    elif fault=='raw_timestamp':r['server']['start']['timestamp']['timemillisecs']=1
    elif fault=='raw_failed':r['clientExitCode']=1
    elif fault=='nan_clock':a['now']=float('nan')
    else:a['now']=True
    with pytest.raises(CaptureContractError):compose_candidate_counts(**a)


def test_pfcp_bytes_hash_change_does_not_establish_n5_attribution():
    a=inputs();one=compose_candidate_counts(**a)
    a['sealed_observation']['pfcpTransactions']=[{'cause':1,'installed':True,'trusted':True}]
    two=compose_candidate_counts(**a)
    assert one['pfcpTransactionsSha256']!=two['pfcpTransactionsSha256']
    assert two['n5Attribution']=='unavailable' and two['installation']=='unavailable'
