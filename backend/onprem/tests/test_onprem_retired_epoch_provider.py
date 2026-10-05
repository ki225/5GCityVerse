"""Offline preparation binding; no dispatch and no native attestation."""
from copy import deepcopy
from dataclasses import asdict
import hashlib
from types import SimpleNamespace

import pytest

from backend.onprem.scenarios.batch_traffic import build_jobs
from backend.onprem.policy.retired_epoch import canonical, digest, RetirementBlocked
from backend.onprem.scenarios.round_workload import workload_metadata, applied_rates
from backend.onprem.tests.test_onprem_retired_epoch import fixture, ARTIFACTS
from backend.onprem.tests.test_onprem_round_batch import rig  # noqa: F401


@pytest.mark.parametrize('fault',[None,'off','new_container','restart_count','claim','job','binding',
    'missing_owner','foreign_round','foreign_generation','completed_owner','missing_generation','policy_owned'])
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
    # Production distinguishes a hydrated measurement snapshot from the fresh
    # compact ownership projection. Do not replace/bypass provider._owned.
    control={k:deepcopy(snapshot[k]) for k in ('roundId','generation','stage')}
    reads=[]
    def batch_control():
        reads.append('ownership')
        return deepcopy(control)
    rig.provider.ledger=SimpleNamespace(current=lambda:deepcopy(snapshot),batch_control=batch_control)
    pod=next(p for p in rig.pods if p['metadata']['name']==a['pod'])
    pod['status']['containerStatuses'][0].update(containerID=a['newContainerId'],restartCount=1)
    if fault=='new_container':pod['status']['containerStatuses'][0]['containerID']='containerd://'+'c'*64
    if fault=='restart_count':pod['status']['containerStatuses'][0]['restartCount']=2
    if fault=='claim':maintenance['state']='reserved'
    if fault=='job':jobs[0]['port']+=1
    if fault=='binding':bindings[0]['ip']='10.101.0.99'
    if fault=='missing_owner':control.clear()
    if fault=='foreign_round':control['roundId']='foreign'
    if fault=='foreign_generation':control['generation']+=1
    if fault=='completed_owner':control['stage']='completed'
    if fault=='missing_generation':rig.provider.resources.current_generation=lambda:None
    if fault=='policy_owned':rig.provider.resources.policy_quiet=lambda:False
    if fault:
        with pytest.raises((RetirementBlocked,ValueError)):
            rig.provider.retired_epoch_command(raw,sha,p,enabled=fault!='off',now=110,artifacts=ARTIFACTS)
    else:
        argv,receipt=rig.provider.retired_epoch_command(raw,sha,p,enabled=True,now=110,artifacts=ARTIFACTS)
        assert argv[3]=='cityverse-close-retired-epoch' and receipt['evidenceValidity'] is False
    assert rig.calls==[]
    assert record['cleanupVerified'] is False
    assert reads==([] if fault=='off' else ['ownership'])
