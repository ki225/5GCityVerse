"""Synthetic external traffic receipts for HTTP regression; never live evidence."""
from copy import deepcopy
from dataclasses import asdict
from uuid import uuid4

from backend.onprem.runtime.ue import timestamp
from backend.onprem.traffic import batch, protocol
from backend.onprem.traffic.planning import plan_workload
from backend.onprem.traffic.workload import workload_metadata


def publish_clocked_round(ledger, *, fault=None, result_windows=1):
    events = dict(concert=50, typhoon=0, accident=0, medical=0, iot_surge=0)
    snapshot = ledger.reserve(dict(requestId=uuid4().hex, baselineUes=0, events=events, strategy='ai'),
                              baseline_verified=True, capabilities={'start':True,'aiPolicy':True})
    rid, generation, boot = snapshot['roundId'], 18, str(uuid4())
    ue_uid, n6_uid = str(uuid4()), str(uuid4())
    bindings = [dict(slice='embb', ip=f'10.101.0.{i+2}', supi=f'imsi-{208930100000001+i}',
        generation=generation, pod='cv-ue-g18-0', podUid=ue_uid,
        receiverPod='n6-embb-fixture-fixture', receiverUid=n6_uid, tun=f'ueTun{i}',
        sessionId='1', pfcpSeid=str(i+1), smContextRef='urn:uuid:'+str(uuid4()),
        dnn='internet', sst=1, sd='000001', upf='upf-embb',
        upfEpoch=boot+':net:[123]:1:'+str(uuid4())) for i in range(50)]
    owners = [{**{k:b[k] for k in ('supi','slice','podUid','sessionId','pfcpSeid','smContextRef','dnn','sst','sd','upf','upfEpoch','tun')},
               'ueIp':b['ip'], 'scenario':'concert'} for b in bindings]
    plan = plan_workload(owners)
    rates = {row.supi:row.applied_kbps for row in plan.per_ue}
    shards = protocol.build_shards(bindings, round_id=rid, generation=generation,
        aggregate_kbps=plan.applied_ul_kbps, offered_by_supi=rates)
    ledger.update(rid, snapshot['sequence'], dict(generation=generation, perUe=owners,
        counts=dict.fromkeys(('allocated','registered','pduEstablished','trafficVerified'),50)))
    stages=[('measuring_baseline',100.)]+[('measuring_result',200.+100*i) for i in range(result_windows)]
    for stage, origin in stages:
        current=ledger.current();ledger.update(rid,current['sequence'],{'stage':stage})
        wall=1_900_000_000.+origin
        intents, receipts, reports = [], [], []
        for index,jobs in enumerate(shards):
            token=uuid4().hex
            reservation=dict(schemaVersion=batch.DETACHED_RESERVATION_SCHEMA, profile=protocol.SHARD_PROFILE,
                roundId=rid,generation=generation,shardIndex=index,shardCount=len(shards),token=token,
                manifestSha256=batch.detached_manifest_sha256(jobs),jobs=batch.detached_job_rows(jobs),
                createdMonotonic=origin,admissionDeadline=origin+batch.DETACHED_ADMISSION_SECONDS,
                clientChildDeadline=origin+batch.DETACHED_CLIENT_CHILD_SECONDS,
                serverChildDeadline=origin+batch.DETACHED_SERVER_CHILD_SECONDS,
                transportDeadline=origin+batch.DETACHED_TRANSPORT_SECONDS,clockSource='CLOCK_BOOTTIME',clockBootId=boot,
                roles=[dict(role=role,namespace='free5gc-onprem',pod=name,podUid=uid,
                    containerID='containerd://fixture-'+role,restartCount=0,bootId=boot,netns='net:[123]')
                    for role,name,uid in [('client',jobs[0].ue_pod,ue_uid),('server',jobs[0].receiver_pod,n6_uid)]])
            contract=protocol.detached_receiver_contract(reservation,jobs,round_id=rid,generation=generation,
                shard_index=index,shard_count=len(shards),token=token)
            raw={}
            for job in jobs:
                packets=int(job.offered_kbps*1000*18/9600)
                total=dict(seconds=18.,start=0.,end=18.,bytes=packets*1200,packets=packets,
                    bits_per_second=float(job.offered_kbps*1000),lost_packets=0,lost_percent=0.)
                header=dict(version='iperf 3.21',cookie=job.key.replace('-','').ljust(36,'x'),
                    timestamp=dict(timesecs=int(wall+4),timemillisecs=int((wall+4)*1000)),
                    accounting_timestamp=dict(schema='cityverse.iperf-accounting/v2',clock='CLOCK_BOOTTIME',
                        before_usec=int((origin+4)*1e6),after_usec=int((origin+4)*1e6)+10),
                    test_start=dict(protocol='UDP',num_streams=1,blksize=1200,omit=0,duration=18,
                                    reverse=int(job.direction=='dl'),bidir=0,gso=0,gro=0))
                client=dict(start={**deepcopy(header),'connected':[dict(local_host=job.ue_ip,
                    remote_host=job.endpoint,remote_port=job.port)]},end={})
                server=dict(start={**deepcopy(header),'connected':[dict(local_host=job.endpoint,
                    remote_host=job.receiver_peer,local_port=job.port)]},end={})
                sender,receiver=(client,server) if job.direction=='ul' else (server,client)
                sender['end']['sum_sent']={**total,'sender':True}
                receiver['end'].update(sum_received={**total,'sender':False},sum_sent={**total,'sender':True},
                    streams=[{'udp':{'sender':False,'out_of_order':0}}])
                # Deliberately unrelated UTC wrapper tails: boot accounting is authoritative.
                raw[job.key]=dict(job=job,client=client,server=server,clientExit=0,serverExit=0,
                    startedAt=wall+6,finishedAt=wall+34,receiverStartedAt=wall+6,receiverFinishedAt=wall+32.5)
            intent=dict(id=str(uuid4()),kind='traffic_window',stage=stage,mode='batch',token=token,
                requested=True,accepted=False,installed=False,effectVerified=False,cleanupVerified=False,
                bindings=[b for b in bindings if b['supi'] in {j.supi for j in jobs}],
                offeredBySupi={j.supi:rates[j.supi] for j in jobs},aggregateKbps=sum(rates[s] for s in {j.supi for j in jobs}),
                workload=workload_metadata(owners),jobs=[asdict(j) for j in jobs],
                shardIndex=index,shardCount=len(shards),executionMode='detached-shard-v1',detachedReservation=reservation)
            ledger.reserve_batch_action(rid,generation,intent);intents.append(intent)
            receipts.append(dict(roundId=rid,generation=generation,shardIndex=index,token=token,
                                 jobs=jobs,records=raw,receiverContract=contract))
        combined=protocol.aggregate_shards(shards,receipts,round_id=rid,generation=generation,
            now=wall+25,observer_boottime=origin+25,execution_mode='detached-shard-v1')
        for intent,receipt in zip(intents,receipts):
            raw={key:{k:v for k,v in value.items() if k!='job'} for key,value in receipt['records'].items()}
            if fault=='raw_exit' and stage=='measuring_result':next(iter(raw.values()))['clientExit']=124
            timing={'observerNow':wall+24,'observerBoottime':origin+24}
            for field in ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt'):
                timing[field+'Min']=min(v[field] for v in raw.values());timing[field+'Max']=max(v[field] for v in raw.values())
            ledger.batch_checkpoint(rid,generation,intent['token'],intent['jobs'],
                'native_postflight' if fault=='no_closure' else 'final_freshness',timing,raw=raw)
        by_supi={r['supi']:r for r in owners}
        for sample in combined['samples']:
            job=sample['job'];received=protocol.receiver_summary(sample['server'] if job.direction=='ul' else sample['client'])
            reports.append({**{k:v for k,v in sample.items() if k!='job'},
                'binding':{**by_supi[job.supi],'ip':job.ue_ip,'generation':generation},'direction':job.direction,
                'receiverPodUid':job.receiver_uid,'endpoint':job.endpoint,'port':job.port,'durationSeconds':18,
                'offeredTargetMbps':job.offered_kbps/1000,'receivedBytes':received['bytes'],'source':'native-iperf3-receiver'})
        aggregate={k:v for k,v in combined.items() if k!='samples'}
        if fault=='missing_pair':aggregate.pop('accountingObservation')
        if fault=='foreign_boot':aggregate['accountingObservation']['clockBootId']=str(uuid4())
        if fault=='altered_projection' and stage=='measuring_result':
            for report in reports:
                for field in ('startedAt','finishedAt','effectiveStartedAt','effectiveFinishedAt'):report[field]+=2
            aggregate['effectiveStartedAt']+=2;aggregate['effectiveFinishedAt']+=2
        measured={}
        for report in reports:
            row=measured.setdefault(report['binding']['supi'],{**by_supi[report['binding']['supi']],
                'roundId':rid,'generation':generation,'policyRevision':0,'source':'receiver',
                'observedAt':timestamp(aggregate['effectiveFinishedAt'])})
            row['receivedUplinkMbps' if report['direction']=='ul' else 'receivedDownlinkMbps']=report['receivedMbps']
        ledger.finish_batch_shards(rid,generation,[a['id'] for a in intents],stage=stage,
            jobs=[asdict(j) for shard in shards for j in shard],reports=reports,
            shard_receipts=[dict(actionId=a['id'],token=a['token'],shardIndex=i,cleanupVerified=True) for i,a in enumerate(intents)],
            aggregate=aggregate,measurements=list(measured.values()),observed_at=timestamp(aggregate['effectiveFinishedAt']),finished_at=timestamp(wall+26))
    return rid
