"""Display projection only; these tests do not verify native observations."""
from copy import deepcopy
import json

import pytest

from backend.onprem.scenarios.presentation import VIEW_SCHEMA, project_round_summary
from backend.onprem.traffic.workload import workload_metadata
from backend.onprem.scenarios.contracts import idle_snapshot


def example():
    owner=dict(supi='imsi-208930100000001',scenario='baseline',slice='embb',sessionId='1',podUid='pod-uid',
        ueIp='10.101.0.1',tun='uesimtun0',upf='upf-embb',smContextRef='urn:uuid:full-ref',pfcpSeid='27',
        upfEpoch='exact-epoch',dnn='internet',sst=1,sd='000001',qfi=1,uplinkTeid=30,downlinkTeid=40)
    window=dict(binding=owner,direction='ul',receiverPodUid='n6-uid',endpoint='172.22.61.20',port=5200,
        durationSeconds=5,startedAt=100,finishedAt=105,receiverStartedAt=99,receiverFinishedAt=105.1,
        receivedMbps=.99,offeredTargetMbps=1,offeredObservedMbps=1,receivedBytes=618750,packets=520,
        lostPackets=0,source='native-iperf3-receiver',client={'raw':'PRIVATE'*1000},server={'raw':'PRIVATE'*1000})
    workload=workload_metadata([owner])
    row={**owner,'roundId':'round','generation':36,'policyRevision':0,'source':'receiver','observedAt':'old-original',
         'receivedUplinkMbps':.99,'receivedDownlinkMbps':None,'rttMs':None,'windows':[window]}
    return {**idle_snapshot(),'roundId':'round','requestId':'original-request','generation':36,
        'sequence':17,'policyRevision':0,'observedAt':'old-original','stage':'results_ready','strategy':'none',
        'perUe':[owner],'measurements':[row], 'counts':{'allocated':1,'registered':1,'pduEstablished':1,'trafficVerified':None},
        'capabilities':{'start':True,'staticPolicy':False,'aiPolicy':False,'verifiedMaxUes':1,'candidateMaxUes':5,
            'admissionMaxUes':5,'commissioningEnabled':True,'commissioningProfile':'scenario-offered-load-v1'},
        'actions':[dict(id='a',kind='traffic_window',requested=True,accepted=True,installed=True,effectVerified=True,
            stage='measuring_baseline',mode='batch',cleanupVerified=True,reports=[window],workload=workload,
            token='PRIVATE',jobs=[{'private':'PRIVATE'}],bindings=[owner])],
        'connectivityEvidence':dict(source='native',roundId='round',generation=36,stableSince='old-start',
            observedAt='old-original',verifiedAt='old-verified',identities=[owner],evidenceSources=['amf','smf','upf']),
        'releaseProof':dict(trafficStopped=True,policiesAbsent=True,rulesRestored=True,uesReleased=True,podsAbsent=True,
                            observedAt='old-release',scope='known-owned-round',globalSmfInventoryComplete=False)}


def test_preserves_truth_and_all_native_identity_without_renewing_age_or_state():
    full=example();before=deepcopy(full);summary=project_round_summary(full)
    assert full==before and summary['viewSchema']==VIEW_SCHEMA
    for key in ('roundId','requestId','generation','sequence','policyRevision','observedAt','stage','executionOutcome',
                'cleanupStatus','strategy','allocation','counts','capabilities','perUe','errors','connectivityEvidence','releaseProof'):
        assert summary[key]==full[key]
    assert summary['actions'][0]['workload']==full['actions'][0]['workload']
    assert summary['measurements'][0]['receivedDownlinkMbps'] is None
    assert summary['measurements'][0]['observedAt']=='old-original'
    window=summary['measurements'][0]['windows'][0]
    assert window=={k:v for k,v in full['measurements'][0]['windows'][0].items() if k not in ('client','server')}
    assert window['binding']['pfcpSeid']=='27' and window['binding']['qfi']==1
    assert 'PRIVATE' not in json.dumps(summary)


def test_unknown_fields_cannot_leak_through_any_nested_container():
    full=example()
    def infect(value):
        if isinstance(value,dict):
            for child in list(value.values()):infect(child)
            value['unreviewedSecret']={'secret':'NEVER_FORWARD'}
        elif isinstance(value,list):
            for child in value:infect(child)
    infect(full)
    summary=project_round_summary(full)
    assert 'NEVER_FORWARD' not in json.dumps(summary)
    assert 'unreviewedSecret' not in json.dumps(summary)
    assert 'token' not in summary['actions'][0]
    assert 'jobs' not in summary['actions'][0] and 'bindings' not in summary['actions'][0]
    summary['perUe'][0]['supi']='changed'
    assert full['perUe'][0]['supi']=='imsi-208930100000001'


def test_missing_fields_are_not_repaired_into_zero_or_observed_evidence():
    assert project_round_summary({})=={'viewSchema':VIEW_SCHEMA}
    summary=project_round_summary({'observedAt':None,'counts':{'trafficVerified':None},
                                  'measurements':[{'receivedUplinkMbps':None}]})
    assert summary['observedAt'] is None and summary['counts']=={'trafficVerified':None}
    assert summary['measurements']==[{'receivedUplinkMbps':None}]
    assert 'actions' not in summary and 'perUe' not in summary


@pytest.mark.parametrize('value', [True, False, None])
def test_compact_release_preserves_lease_and_retained_fleet_truth(value):
    full = {'releaseProof': {'scope': 'round-resources-only', 'generation': 94,
                            'ueLeaseReleased': value, 'fleetPreserved': value}}
    assert project_round_summary(full)['releaseProof'] == full['releaseProof']
    assert project_round_summary({'releaseProof': {}})['releaseProof'] == {}


@pytest.mark.parametrize('value',[{},[],float('nan'),float('inf')])
def test_malformed_scalar_never_copies_arbitrary_object_or_nonfinite_number(value):
    summary=project_round_summary({'counts':{'registered':value}})
    assert summary['counts']['registered'] is None
    json.dumps(summary,allow_nan=False)


def test_invalid_nested_lists_remain_null_not_successfully_empty():
    summary=project_round_summary({'measurements':{},'actions':[{'workload':{'perUe':{}},'reports':{}}]})
    assert summary['measurements'] is None
    assert summary['actions'][0]['reports'] is None
    assert summary['actions'][0]['workload']['perUe'] is None


def test_audit_failure_exits_preserved_without_raw_error():
    item=dict(id='failure',kind='traffic_failure',requested=False,accepted=False,installed=False,effectVerified=False,
              phase='evidence_reduce',code='batch.worker_failed',trafficActionId='owned',
              workerExits=[dict(key='u00-ul',clientExit=1,serverExit=0,stderr='PRIVATE')])
    summary=project_round_summary({'actions':[item]})['actions'][0]
    assert summary['workerExits']==[dict(key='u00-ul',clientExit=1,serverExit=0)]
    assert summary['phase']==item['phase'] and summary['code']==item['code']
    assert summary['effectVerified'] is False


def test_projection_reduces_duplicate_raw_payload_without_dropping_measurements():
    full=example();summary=project_round_summary(full)
    assert len(json.dumps(summary))<len(json.dumps(full))/5
    assert len(summary['measurements'])==len(full['measurements'])
    assert len(summary['actions'][0]['reports'])==len(full['actions'][0]['reports'])
