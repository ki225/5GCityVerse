"""Offline preparation binding; no dispatch and no native attestation."""
from copy import deepcopy
from dataclasses import asdict
import hashlib
from types import SimpleNamespace

import pytest

from backend.onprem_batch_traffic import build_jobs
from backend.onprem_retired_epoch import canonical, digest, RetirementBlocked
from backend.onprem_round_workload import workload_metadata, applied_rates
from backend.tests.test_onprem_retired_epoch import fixture, ARTIFACTS
from backend.tests.test_onprem_round_batch import rig  # noqa: F401


@pytest.mark.parametrize('fault',[None,'off','new_container','restart_count','claim','job','binding'])
def test_provider_preparation_does_not_dispatch_or_write_ledger(rig, fault):
    a,_,p=fixture()
    snapshot=deepcopy(rig.snapshot)
    bindings=rig.provider._bindings(snapshot)
    workload=workload_metadata(snapshot['perUe'])
    rates=applied_rates(workload)
    jobs=[asdict(j) for j in build_jobs(bindings,offered_by_supi=rates)]
    a.update(roundId=snapshot['roundId'],generation=snapshot['generation'],pod=jobs[0]['receiver_pod'],
             podUid=jobs[0]['receiver_uid'],jobsDigest=digest(jobs),bindingsDigest=digest(bindings))
    p['identity'].update(pod=a['pod'],podUid=a['podUid'])
    raw=canonical(a);sha=hashlib.sha256(raw).hexdigest()
    maintenance=dict(id=a['reservationId'],state='closure_claimed',authorizationSha256=sha,
                     approvalId=a['approvalId'],planSha256=a['planDigest'])
    record=dict(id=a['actionId'],kind='traffic_window',mode='batch',token=a['token'],cleanupVerified=False,
                jobs=jobs,bindings=bindings,aggregateKbps=workload['appliedUplinkKbps'],offeredBySupi=rates,workload=workload,maintenance=maintenance)
    snapshot.update(stage='cleaning',executionOutcome='failed',actions=[record])
    rig.provider.ledger=SimpleNamespace(current=lambda:deepcopy(snapshot))
    pod=next(p for p in rig.pods if p['metadata']['name']==a['pod'])
    pod['status']['containerStatuses'][0].update(containerID=a['newContainerId'],restartCount=1)
    if fault=='new_container':pod['status']['containerStatuses'][0]['containerID']='containerd://'+'c'*64
    if fault=='restart_count':pod['status']['containerStatuses'][0]['restartCount']=2
    if fault=='claim':maintenance['state']='reserved'
    if fault=='job':jobs[0]['port']+=1
    if fault=='binding':bindings[0]['ip']='10.101.0.99'
    if fault:
        with pytest.raises((RetirementBlocked,ValueError)):
            rig.provider.retired_epoch_command(raw,sha,p,enabled=fault!='off',now=110,artifacts=ARTIFACTS)
    else:
        argv,receipt=rig.provider.retired_epoch_command(raw,sha,p,enabled=True,now=110,artifacts=ARTIFACTS)
        assert argv[3]=='cityverse-close-retired-epoch' and receipt['evidenceValidity'] is False
    assert rig.calls==[]
    assert record['cleanupVerified'] is False
