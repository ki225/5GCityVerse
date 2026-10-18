"""HTTP readback of injected external fixture claims; no live QER evidence."""
from uuid import uuid4
import pytest

from backend.onprem.agents.contracts import _digest
from backend.onprem.validation.normal import cohort_digest
from backend.onprem.validation.constrained import probe_workload_contract_digest
from backend.onprem.traffic.workload import (
    probe_workload_metadata,workload_metadata_for_snapshot,validate_record_workload)


@pytest.mark.parametrize('ues',[1,50,100])
def test_probe_plan_and_control_replay_use_selected_api_population(api,ues):
    ledger=api.context.round_ledger
    events=dict(concert=ues,typhoon=0,accident=0,medical=0,iot_surge=0)
    s=ledger.reserve(dict(requestId=uuid4().hex,baselineUes=0,events=events,strategy='ai'),
                     baseline_verified=True,capabilities={'start':True,'aiPolicy':True})
    owners=[dict(supi=f'imsi-{208930100000001+i}',scenario='concert',slice='embb',
        podUid='fixture-ue',ueIp=f'10.101.0.{i+2}',tun=f'ueTun{i}',sessionId='1',
        pfcpSeid=str(i+1),smContextRef='urn:uuid:'+str(uuid4()),dnn='internet',
        sst=1,sd='000001',upf='upf-embb',upfEpoch='fixture-epoch') for i in range(ues)]
    metadata=probe_workload_metadata(owners,100)
    claim=dict(schema='cityverse.scenario-constrained-fixture/v1',purpose='controlled_qer_fixture',
        track='constrained',requestId=s['requestId'],roundId=s['roundId'],generation=18,events=events,
        configSha256='c'*64,workloadContractDigest=probe_workload_contract_digest(events,100),
        manifestDigest='d'*64,fleetLeaseDigest=_digest(s['fleetLease']),
        comparisonFingerprint=metadata['comparisonFingerprint'],cohortSha256=cohort_digest(owners),
        profileId=metadata['profileId'],fixtureCapKbps=50,probeKbpsPerDirection=100)
    record=dict(id=str(uuid4()),kind='traffic_window',mode='batch',token=uuid4().hex,
        stage='measuring_baseline',workload=metadata,jobs=[],bindings=owners,
        offeredBySupi={r['supi']:100 for r in owners},aggregateKbps=100*ues)
    ledger.update(s['roundId'],s['sequence'],dict(generation=18,perUe=owners,actions=[
        dict(id=str(uuid4()),kind='scenario_validation_track',accepted=True,fixtureClaim=claim),record]))
    response=api.client.get('/api/onprem/scenario-rounds/current')
    assert response.status_code==200
    observed=response.json()
    assert observed['allocation']['total']==ues
    assert workload_metadata_for_snapshot(observed)==metadata
    control=ledger.batch_control()
    assert control['controlOnly'] is True
    replay=next(a for a in control['actions'] if a['kind']=='traffic_window')
    assert validate_record_workload(replay,control,allow_legacy=False)==metadata
