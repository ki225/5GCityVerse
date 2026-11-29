"""Explicit successor to one restored operator claim on the same native PDU."""
import hashlib
import json
import time
from pathlib import Path

from backend.onprem.domain.intents.action_contracts import ActionReceipt, ActionRequest
from backend.onprem.domain.intents.policy import EffectivePolicyResolver, QoSPolicyClaim
from backend.onprem.orchestration.managed_rounds.managed_qos import apply_with_guard
from backend.onprem.domain.scenarios.managed_handoff import observation_session_key
from .qer_campaign import check, closed_scenario, current_run, describe, persist, private_path


def campaign_file(directory, round_id):
    return directory / (hashlib.sha256(round_id.encode()).hexdigest()+'.json')


def read(path):
    private_path(path.parent)
    private_path(path)
    return json.loads(path.read_bytes())


def report_identity(row, key):
    (report,) = row['workloadReports']
    check(row['trafficRunIds']==[report['nativeJobId']] and report['binding']['sessionKey']==key
          and report['direction']=='ul' and report['receiverPodUid'] and report['nativeProcesses'],
          'Expected the exact closed dual-ended workload')
    return dict(job=report['nativeJobId'], receiver=report['receiverPodUid'], binding=report['binding'],
                processes=report['nativeProcesses'], route=report['serviceRoute'])


def current_successor(runner, scope, key):
    raw=current_run(runner,scope)
    (demand,)=raw['startupReceipt']['demands']
    identity=report_identity(demand,key)
    handle=runner.context.round_coordinator.resources.traffic_execution._continuous_jobs.get((key,'ul'))
    check(demand['state']=='traffic-active' and demand['branch']=='reuse'
          and observation_session_key(demand)==key and demand['ueId']==scope['ueId']
          and demand['demandId']==scope['demandId'] and identity['binding']['upf']==scope['target']
          and handle is not None and not handle.stop_event.is_set() and not handle.collector.failure
          and handle.claim.data['job_id']==identity['job'] and handle.job['binding']==identity['binding']
          and handle.collector.native_processes==identity['processes'],
          'Current retained session or independent active producer changed')
    return identity


def historical_owner(runner, old):
    scope=old['scope']
    raw=runner.context.round_ledger.queries.observation_snapshot(scope['roundId'],hydrate=False)
    closed_scenario(raw,scope)
    handoff=raw['applicationHandoff']['identity']
    check(handoff['roundId']==scope['roundId'] and handoff['principalId']==scope['owner']
          and handoff['commandKey'], 'Completed predecessor owner or handoff differs')
    receipt=runner.authority.read_control(scope['roundId'])
    check(receipt.get('principalId')==scope['owner'] and not receipt.get('nativeEffectsUnknown')
          and all(not r.get('operations') and not r.get('nativeEffectsUnknown')
                  for r in receipt.get('rounds',())), 'Predecessor has native AI operations')
    (demand,)=raw['startupReceipt']['demands']
    key=scope['sessionKey']
    check(demand['ueId']==scope['ueId'] and demand['demandId']==scope['demandId']
          and (demand.get('activation') or {}).get('target',{}).get('cityScenario')==dict(
              scenarioRunId=scope['roundId'], demandId=scope['demandId'],
              generation=scope['generation'], ueId=scope['ueId'])
          and (demand.get('admission') or {}).get('binding',{}).get('session_key')==key,
          'Predecessor lacks its exact original native activation and admission')
    return report_identity(demand,key)


def verify_restored_native(provider, old, key, policy):
    restoration=old['restoration']
    result=restoration['receipt']
    installed=result['installed']['sessions'][key]
    current=policy['sessions'][key]
    check(key==old['scope']['sessionKey'] and result['state']=='installation_confirmed'
          and result['request']==restoration['request']
          and installed['owner_id']==current['owner_id']==restoration['request']['owner_id']
          and installed['operation_id']==current['operation_id']==restoration['request']['operation_id']
          and current['smf_boot_epoch']==old['smfBoot'] and all(current[k]==v for k,v in installed.items())
          and all(current[k]==old['original']['sessions'][key][k] for k in provider.identity_fields),
          'Restored native QER version, owner or incarnation changed')


def fresh_measurement(directory, record, identity):
    digest=record['calibrationDigest']
    scope=record['scope']
    for path in directory.glob('managed-*.json'):
        private_path(path)
        if path.stat().st_size>8*1024*1024:
            continue
        raw=path.read_bytes()
        if hashlib.sha256(raw).hexdigest()!=digest:
            continue
        proof=json.loads(raw)
        expected=dict(roundId=scope['roundId'], generation=scope['generation'], requestId=scope['requestId'],
                      cityScenarioDefinitionDigest=scope['definition'])
        check(proof['schema']=='cityverse.path-calibration/v4' and proof['scenario_binding']==expected
              and proof['target_id']==scope['target'] and proof['profile_id']==path.stem
              and proof['all_job_bindings']=={scope['sessionKey']:identity['binding']}
              and proof['receiver_windows'] and all(
                  w['nativeJobId']==identity['job'] and w['direction']=='ul' and w['binding']==identity['binding']
                  for w in proof['receiver_windows']), 'Calibration belongs to a different producer')
        return
    raise ValueError('Fresh successor calibration file required')


def rollover(runner,path,args,closed_windows):
    parent_path=campaign_file(path.parent,args.from_round_id)
    old=read(parent_path)
    predecessor=old['scope']
    new=read(path) if path.exists() else None
    check(old['state'] in ('restored-awaiting-teardown','transferred')
          and predecessor['roundId']==args.from_round_id!=args.round_id
          and predecessor['owner']==args.owner and predecessor['ueId']==args.ue_id
          and predecessor['target']==args.target_id
          and predecessor['commission']==runner.context.bootstrap_commission.digest,
          'A closed restored campaign of the same owner, UE, UPF and city is required')
    if new:
        check(new.get('rollover',{}).get('fromRoundId')==args.from_round_id
              and new['state'] in ('installed','rollover-planned','rollover-dispatching')
              and new['scope']['roundId']==args.round_id and new['scope']['owner']==args.owner
              and new['request']['parameters']['rates_kbps']['ul']==args.ul_kbps,
              'Successor command identity differs')
    repo=runner.service.repository
    if new and new['state']=='installed':
        check(old.get('successor')==args.round_id, 'Predecessor transfer is incomplete')
        repo.release_leases(new['request']['operation_id'])
        return new
    key=predecessor['sessionKey']
    previous_job=historical_owner(runner,old)
    restored=old['restoration']
    predecessor_rows=[dict(target_id=args.target_id,claim=restored['claim'])]
    if new is None or new['state']=='rollover-planned':
        check(old['state']=='restored-awaiting-teardown', 'Predecessor already transferred')
        fresh=describe(runner,args,closed_windows,restored=old)
        scope=fresh['scope']
        identity=current_successor(runner,scope,key)
        check(scope['sessionKey']==key and scope['requestId']!=predecessor['requestId']
              and fresh['calibrationDigest']!=old['calibrationDigest']
              and identity['job']!=previous_job['job'] and identity['receiver']!=previous_job['receiver']
              and identity['binding']==previous_job['binding'],
              'Successor requires a new producer and receiver on the same UE and native PDU')
        fresh_measurement(path.parent,fresh,identity)
        rows,prior=repo.qos_state((key,))
        check(rows==predecessor_rows and prior[key]['receipt']==restored['receipt']
              and prior[key]['target_id']==args.target_id, 'Restored operator must be the sole PDU owner')
        meta=dict(fromRoundId=args.from_round_id,workload=identity,priorEffective=prior[key],
                  restorationOperation=restored['request']['operation_id'])
        if new:
            check(all(new[k]==fresh[k] for k in ('scope','claim','calibrationDigest'))
                  and ActionRequest.from_dict(new['request'])==ActionRequest.from_dict(fresh['request'])
                  and new['rollover']==meta,'Planned rollover changed')
        else:
            new=dict(fresh,state='rollover-planned',rollover=meta)
            persist(path,new)
    scope=new['scope']
    req=ActionRequest.from_dict(new['request'])
    claim=QoSPolicyClaim.from_dict(new['claim'])
    scopes=['session:'+key,'resource:'+args.target_id]
    prior=new['rollover']['priorEffective']

    def guard():
        check(current_successor(runner,scope,key)==new['rollover']['workload']
              and time.time()<new['calibrationValidUntil'],'Producer or calibration changed before dispatch')
        repo.assert_fleet_open(claim.intent_id,req.operation_id)
        check(repo.qos_state((key,))==(predecessor_rows,{key:prior}), 'Predecessor claims changed')

    repo.acquire(req.operation_id,scopes,intent_id=claim.intent_id,shared_scopes=scopes)
    if new['state']=='rollover-planned':
        try:
            guard()
            new['state']='rollover-dispatching'
            persist(path,new)
        except Exception:
            repo.release_leases(req.operation_id)
            raise
        result=apply_with_guard(runner,req,new['original'],guard,calibration_valid_until=new['calibrationValidUntil'])
    else:
        result=runner.service.registry.readback(ActionReceipt(req,'recovery_required',new['original']))
    check(result.state=='installation_confirmed','Successor native installation requires exact readback')
    rows,effective_state=repo.qos_state((key,))
    successor_rows=[dict(target_id=args.target_id,claim=claim.to_dict())]
    if rows==predecessor_rows:
        (effective,)=EffectivePolicyResolver().reconcile((claim,))
        repo.commit_qos(claim.intent_id,req.operation_id,successor_rows,
            {key:dict(target_id=args.target_id,baseline=prior['baseline'],receipt=result.to_dict(),value=effective.to_dict())},
            scopes,restored_predecessor=(restored['claim'],prior))
    else:
        check(rows==successor_rows and effective_state[key]['receipt']['request']==new['request']
              and effective_state[key]['baseline']==prior['baseline'],'Successor effective claim differs')
    old.update(state='transferred',successor=args.round_id)
    persist(parent_path,old)
    new.update(state='installed',installation=repo.qos_state((key,))[1][key]['receipt'])
    persist(path,new)
    repo.release_leases(req.operation_id)
    return new


def verify_managed_successor(runner,producer,demand,key):
    state=getattr(runner.context.settings,'round_state_file',None)
    if not state:
        return False
    directory=Path(state).parent/'qer-campaign'
    path=campaign_file(directory,producer['roundId'])
    if not path.exists():
        return False
    record=read(path)
    transfer=record.get('rollover')
    if not transfer or record['state']!='installed':
        return False
    scope=record['scope']
    parent=read(campaign_file(directory,transfer['fromRoundId']))
    identity=report_identity(demand,key)
    check(parent['state']=='transferred' and parent['successor']==scope['roundId']==producer['roundId']
          and parent['scope']['owner']==scope['owner']
          and parent['scope']['sessionKey']==scope['sessionKey']==key
          and scope['commission']==runner.context.bootstrap_commission.digest
          and scope['requestId']==producer['requestId'] and scope['generation']==producer['generation']
          and scope['definition']==producer['cityScenarioDefinitionDigest'] and scope['ueId']==demand['ueId']
          and scope['demandId']==demand['demandId'] and demand['state']=='traffic-active'
          and demand['branch']=='reuse' and observation_session_key(demand)==key
          and identity==transfer['workload'], 'Retained PDU successor ownership changed')
    rows,versions=runner.service.repository.qos_state((key,))
    check(any(row==dict(target_id=scope['target'],claim=record['claim']) for row in rows)
          and versions[key]['baseline']==transfer['priorEffective']['baseline'],
          'Retained PDU operator claim changed')
    provider=runner.service.registry.get('update_qos').provider
    native=provider.current_policy((key,))['sessions'][key]
    installed=versions[key]['receipt']['installed']['sessions'][key]
    return (native['smf_boot_epoch']==record['smfBoot'] and all(native[k]==v for k,v in installed.items())
            and native['owner_id']==record['request']['owner_id'])
