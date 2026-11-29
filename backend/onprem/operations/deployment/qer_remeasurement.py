"""Remeasure the original reference campaign under its single existing QER owner."""
from __future__ import annotations

import asyncio
from dataclasses import replace
import json
import hashlib
from pathlib import Path
import time

from backend.onprem.domain.evidence.measurements import _ambr_qer
from backend.onprem.domain.intents.action_contracts import ActionReceipt, ActionRequest
from backend.onprem.domain.intents.policy import EffectivePolicyResolver, QoSPolicyClaim
from backend.onprem.orchestration.managed_rounds.managed_qos import apply_with_guard
from .qer_campaign import check, current_run, persist, private_path


def pending_remeasurement(context, run_id):
    state=getattr(getattr(context,'settings',None),'round_state_file',None)
    if not state:
        return False
    path=Path(state).parent/'qer-campaign'/(hashlib.sha256(run_id.encode()).hexdigest()+'.json')
    if not path.exists():
        return False
    private_path(path)
    record=json.loads(path.read_bytes())
    return record['state'] in ('remeasuring','rollover-planned','rollover-dispatching')


def workload(runner, record):
    scope = record['scope']
    producer = current_run(runner, scope)
    control = runner.authority.read()
    receipt = control.get('controlReceipt') or {}
    eligible=control.get('state') == 'baseline_measuring' and not receipt
    if control.get('state')=='optimizing':
        from backend.onprem.storage.scenario.recovery import predecision_origin
        with runner.context.round_ledger.database.readonly_connection() as db:
            eligible=predecision_origin(db,control)
    check(control.get('roundId') == scope['roundId'] and eligible
          and receipt.get('phase') in (None, 'awaiting-traffic', 'ready-for-decision')
          and not any(receipt.get(k) for k in ('nativeIntentBinding','rounds','abort','handoff'))
          and producer.get('stage') == 'running' and not producer.get('actions'),
          'Remeasurement requires the original pre-decision baseline')
    rows = producer['startupReceipt']['demands']
    check(len(rows) == 1, 'Remeasurement requires the single original demand')
    row = rows[0]
    (report,) = row['workloadReports']
    binding = report['binding']
    handle = runner.context.round_coordinator.resources.traffic_execution._continuous_jobs.get((scope['sessionKey'],'ul'))
    check(row['state']=='traffic-active' and row['demandId']==scope['demandId'] and row['ueId']==scope['ueId']
          and row['trafficRunIds']==[report['nativeJobId']] and binding['sessionKey']==scope['sessionKey']
          and binding['upf']==scope['target'] and report['serviceRoute']['path_revision']==scope['pathRevision']
          and handle is not None and handle.claim.data['job_id']==report['nativeJobId']
          and handle.job['binding']==binding and not handle.collector.failure
          and handle.collector.native_processes==report['nativeProcesses'],
          'Original active producer, PDU, or receiver changed')
    identity = dict(job=report['nativeJobId'], processes=report['nativeProcesses'], binding=binding,
                    route=report['serviceRoute'], receiver=report['receiverPodUid'])
    if 'remeasurement' in record:
        check(record['remeasurement']['workload']==identity, 'Remeasurement workload incarnation changed')
    return identity


def set_rate(runner, path, record, step, rates):
    transition = record['remeasurement']
    prior = transition['initial'] if step=='fullRate' else transition['fullRate']
    previous_request = ActionRequest.from_dict(prior['request'])
    parent = QoSPolicyClaim.from_dict(prior['claim'])
    key, = previous_request.session_keys
    operation = previous_request.operation_id + (':remeasure-full' if step=='fullRate' else ':reinstall')
    if transition.get('priorCalibrationDigest'):
        operation='operator-renew:'+hashlib.sha256(json.dumps(
            [parent.intent_id,transition['priorCalibrationDigest'],step]).encode()).hexdigest()
    repo = runner.service.repository
    scopes = ['session:'+key, 'resource:'+previous_request.target_id]
    provider = runner.service.registry.get('update_qos').provider

    def guard(for_dispatch=True):
        workload(runner, record)
        repo.assert_fleet_open(parent.intent_id, operation)
        if for_dispatch and step=='capped':
            check(time.time()<transition['calibration']['valid_until'], 'New calibration expired before reinstall')

    repo.acquire(operation, scopes, intent_id=parent.intent_id, shared_scopes=scopes)
    pending = transition.get(step)
    if pending is None:
        try:
            guard()
            rows, effective = repo.qos_state((key,))
            check(len(rows)==1 and rows[0]['claim']==parent.to_dict()
                  and ActionRequest.from_dict(effective[key]['receipt']['request'])==previous_request,
                  'Original campaign is no longer sole effective QER owner')
            current = provider.current_policy((key,))
            native = current['sessions'][key]
            original = record['original']['sessions'][key]
            check(native['owner_id']==previous_request.owner_id and native['operation_id']==previous_request.operation_id
                  and all(native[field]==original[field] for field in provider.identity_fields)
                  and native['smf_boot_epoch']==record['smfBoot']
                  and native['authorizedRatesKbps']==original['authorizedRatesKbps']
                  and _ambr_qer(native['qers'])['mbrKbps']==previous_request.parameters['rates_kbps'],
                  'Native CAS owner, session incarnation or authorized rate changed')
            claim = replace(parent, revision=parent.revision+1, desired_ul_bps=rates['ul']*1000,
                            desired_dl_bps=rates['dl']*1000)
            desired, = EffectivePolicyResolver().reconcile((claim,))
            check(desired.rates_kbps==rates and desired.owner_id==previous_request.owner_id
                  and rates['dl']==previous_request.parameters['rates_kbps']['dl'],
                  'Remeasurement rate outside original policy bounds')
            req = replace(previous_request, operation_id=operation, expected_version=current['session_versions'][key],
                          parameters={'rates_kbps':rates})
            before = runner.service.registry.preflight(req)['before']
            pending = dict(request=req.to_dict(), claim=claim.to_dict(), before=before)
            transition[step] = pending
            persist(path,record)
        except Exception:
            repo.release_leases(operation)
            raise
        result = apply_with_guard(runner,req,before,guard)
    else:
        req = ActionRequest.from_dict(pending['request'])
        claim = QoSPolicyClaim.from_dict(pending['claim'])
        check(req.operation_id==operation and req.parameters['rates_kbps']==rates,'Remeasurement retry changed')
        result = runner.service.registry.readback(ActionReceipt(req,'recovery_required',pending['before']))
    check(result.state=='installation_confirmed','Native QER write needs exact original-operation readback')
    guard(for_dispatch=False)
    rows, effective = repo.qos_state((key,))
    check(len(rows)==1 and rows[0]['claim'] in (parent.to_dict(),claim.to_dict()) and
          ActionRequest.from_dict(effective[key]['receipt']['request']) in (previous_request,req),
          'Another campaign changed this PDU during readback')
    desired, = EffectivePolicyResolver().reconcile((claim,))
    repo.commit_qos(parent.intent_id, operation, [dict(target_id=req.target_id,claim=claim.to_dict())],
        {key:dict(target_id=req.target_id, baseline=effective[key]['baseline'],receipt=result.to_dict(),
                  value=desired.to_dict())},scopes)
    pending['receipt'] = result.to_dict()
    persist(path,record)
    repo.release_leases(operation)


async def remeasure(runner,path,args):
    from backend.onprem.operations.calibration.managed_path import capture_managed_path_calibration
    private_path(path)
    record=json.loads(path.read_bytes())
    scope=record['scope']
    check(scope['roundId']==args.round_id and scope['owner']==args.owner and scope['ueId']==args.ue_id
          and scope['target']==args.target_id and scope['commission']==runner.context.bootstrap_commission.digest
          and record['request']['parameters']['rates_kbps']['ul']==args.ul_kbps,
          'Remeasurement scope differs from installed campaign')
    transition=record.get('remeasurement')
    prior_digest=getattr(args,'prior_calibration_sha256',None)
    if prior_digest is not None:
        check(transition is not None,'Prior renewal receipt required')
        if any(t.get('priorCalibrationDigest')==prior_digest for t in record.get('remeasurementHistory',[])):
            return record
        if transition.get('priorCalibrationDigest')!=prior_digest:
            check(transition.get('complete') is True and record['state']=='installed' and
                  prior_digest==record['calibrationDigest'] and time.time()>=record['calibrationValidUntil'],
                  'Active, unexpired or superseded calibration cannot be renewed with this digest')
            # This remains in memory until the original scope, fresh producer
            # and sole claim have all been proven for the next CAS.
            record.setdefault('remeasurementHistory',[]).append(transition)
            transition=None
    if transition:
        check(prior_digest==transition.get('priorCalibrationDigest'), 'Use the original renewal identity')
        check(args.valid_for_seconds==transition['validForSeconds'],'Remeasurement validity changed')
        if transition.get('complete'):
            return record
    check(record['state'] in ('installed','remeasuring'),'Install the original reference campaign first')
    identity=workload(runner,record)
    observer=runner.service.observer
    if transition is None:
        # Close the full original producer and both native processes before the first CAS.
        windows=await observer.refresh_managed_startup_workload(args.round_id,args.owner,
                        deadline=time.time()+runner.policy['observationTimeoutSeconds'])
        _,producer=runner.authority.iteration_context(args.round_id,args.owner)
        _,rows=observer._city_workload_rows(producer,closed_windows=windows)
        check(len(rows)==1 and rows[0][2]['nativeJobId']==identity['job']
              and rows[0][2]['receivedMbps']>0, 'Current original receiver is required')
        _,effective=runner.service.repository.qos_state((scope['sessionKey'],))
        transition=dict(validForSeconds=args.valid_for_seconds,priorCalibrationDigest=prior_digest,workload=identity,
            initial=dict(request=record['request'],claim=record['claim'],receipt=effective[scope['sessionKey']]['receipt'],
                         calibrationDigest=record['calibrationDigest'],measuredUlCapacityBps=record['measuredUlCapacityBps']))
        record.update(state='remeasuring',remeasurement=transition)
        persist(path,record)
    full=_ambr_qer(record['original']['sessions'][scope['sessionKey']]['qers'])['mbrKbps']
    if not transition.get('fullRate',{}).get('receipt'):
        await asyncio.to_thread(set_rate,runner,path,record,'fullRate',full)
    if (transition.get('calibration',{}).get('valid_until',float('inf'))<=time.time()
            and 'capped' not in transition):
        transition.setdefault('expiredCalibrations',[]).append(transition.pop('calibration'))
        persist(path,record)
    if 'calibration' not in transition:
        published=await capture_managed_path_calibration(runner.context,round_id=args.round_id,owner=args.owner,
                target_id=args.target_id,output_private_directory=path.parent,valid_for_seconds=args.valid_for_seconds)
        check(workload(runner,record)==identity and published['session_keys']==[scope['sessionKey']]
              and published['evidence_sha256']!=transition['initial']['calibrationDigest'],
              'Fresh full-rate calibration must cover the original PDU')
        transition['calibration']=published
        persist(path,record)
    published=transition['calibration']
    if 'capped' not in transition:
        capacity=await current_capacity(runner,record,published,args)
        transition['validatedCapacityBps']=capacity
        persist(path,record)
    if not transition.get('capped',{}).get('receipt'):
        await asyncio.to_thread(set_rate,runner,path,record,'capped',transition['initial']['request']['parameters']['rates_kbps'])
    transition['complete']=True
    record.update(state='installed',request=transition['capped']['request'],claim=transition['capped']['claim'],
        calibrationDigest=published['evidence_sha256'],calibrationValidUntil=published['valid_until'],
        measuredUlCapacityBps=transition['validatedCapacityBps'])
    persist(path,record)
    return record


async def current_capacity(runner,record,published,args):
    from backend.onprem.domain.intents.contracts import SessionKey
    scope=record['scope']
    path_reader=runner.context.intent_path_capacity_reader
    observer=runner.service.observer
    raw=current_run(runner,scope)
    startup=raw['startupReceipt']
    definition=runner.context.city_scenario_repository.read_city_definition(scope['roundId'],
        config_revision=startup['configRevision'],scenario_revision=startup['scenarioRevision'])
    demand,=definition.demands
    row,=startup['demands']
    report,=row['workloadReports']
    key=SessionKey(*json.loads(scope['sessionKey']))
    session=observer.city_session_binding(demand,row,report,key,report['serviceRoute'])
    observations=(await asyncio.to_thread(path_reader.nf_load_reader.collect))['observations']
    targets={v['target_id']:v for v in observations}
    check(len(targets)==len(observations) and scope['target'] in targets,'Fresh target NF load required')
    evidence=(await asyncio.to_thread(path_reader.current_capacities,(session,),nf_observations=targets)).get(key.token,{})
    check(evidence.get('verified') and evidence.get('calibration_evidence_sha256')==published['evidence_sha256']
          and evidence.get('path_revision')==scope['pathRevision'] and evidence.get('session_key')==key.token
          and time.time()<published['valid_until'],'Fresh current full-rate PDU calibration required')
    capacity=evidence['ul_capacity_bps']
    check(capacity>args.ul_kbps*1000,'Fresh receiver did not demonstrate full-rate recovery')
    return capacity
