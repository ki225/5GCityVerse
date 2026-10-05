"""Fixed v2 batch profile reduction only; no commissioning ownership adapter.

Raw iperf interval durations and on-connect wall-clock bounds are distinct.
Neither these records nor wrapper clocks prove continuous packet delivery;
post-policy packet capture remains mandatory for effect commissioning.
"""
import math
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.policy.policy_traffic import receiver_summary,sender_summary

PORTS={'u00-ul':5201,'u00-dl':5203,'u01-ul':5202,'u01-dl':5204}

def need(value):
    if not value:raise PolicyBlocked('commissioning.batch_profile_or_evidence_invalid')

def number(value):
    return type(value) in (int,float) and math.isfinite(value)

def validate_jobs(jobs,*,partial=False):
    need(isinstance(jobs,(list,tuple)) and len(jobs)<=4)
    need(len({j.key for j in jobs})==len(jobs))
    if not partial:need({j.key for j in jobs}==set(PORTS))
    for j in jobs:
        need(j.key in PORTS and j.port==PORTS[j.key] and j.direction==j.key[-2:]
             and j.duration==10 and j.offered_kbps==4000 and j.endpoint=='172.22.61.20'
             and j.receiver_peer=='172.22.61.10' and j.upf_name=='upf-embb')
    if not partial:
        target=[j for j in jobs if j.key.startswith('u00')]
        control=[j for j in jobs if j.key.startswith('u01')]
        for pair in (target,control):
            need(len({(j.supi,j.ue_uid,j.ue_ip,j.tun,j.session_id,j.pfcp_seid,j.sm_context_ref,j.upf_epoch) for j in pair})==1)
        need(target[0].supi!=control[0].supi and target[0].ue_ip!=control[0].ue_ip
             and target[0].sm_context_ref!=control[0].sm_context_ref
             and target[0].pfcp_seid!=control[0].pfcp_seid
             and len({(j.generation,j.receiver_uid,j.upf_epoch) for j in jobs})==1)

def _raw_bounds(raw,job,outer_start,outer_end,now):
    start=raw.get('start',{});test=start.get('test_start',{});stamp=start.get('timestamp',{})
    need(start.get('version')=='iperf 3.21')
    expected={'protocol':'UDP','reverse':int(job.direction=='dl'),'duration':10,'num_streams':1,
              'omit':0,'target_bitrate':4000000,'bidir':0,'gso':0,'gro':0}
    need(all(type(test.get(k)) is type(v) and test[k]==v for k,v in expected.items()))
    ms=stamp.get('timemillisecs');sec=stamp.get('timesecs')
    need(type(ms) is int and type(sec) is int and ms>=0 and sec==ms//1000)
    summary=raw.get('end',{}).get('sum',{})
    need(all(number(summary.get(k)) for k in ('start','end','seconds')) and summary['start']==0
         and 10<=summary['seconds']<=11 and abs(summary['end']-summary['seconds'])<1e-6)
    intervals=raw.get('intervals');need(isinstance(intervals,list) and 1<=len(intervals)<=20)
    previous=0.
    for interval in intervals:
        row=interval.get('sum',{})
        need(all(number(row.get(k)) for k in ('start','end','seconds','bytes','bits_per_second'))
             and abs(row['start']-previous)<1e-6 and row['seconds']>0
             and abs(row['end']-row['start']-row['seconds'])<1e-6
             and row['bytes']>0 and row['bits_per_second']>0 and row.get('omitted') is False)
        previous=row['end']
    need(previous>=10 and abs(previous-summary['end'])<1e-6)
    begin=ms/1000;end=begin+summary['end']
    need(outer_start-.001<=begin and end<=outer_end+.002 and 0<=now-end<15)
    return begin,end

def reduce_baseline(jobs,records,*,now):
    from backend.onprem.scenarios.batch_traffic import validate_socket_pair
    validate_jobs(jobs);need(number(now) and isinstance(records,dict) and set(records)==set(PORTS))
    result=[];cookies=set()
    for job in jobs:
        row=records[job.key]
        need(row.get('job')==job and type(row.get('clientExit')) is int and row['clientExit']==0
             and type(row.get('serverExit')) is int and row['serverExit']==0)
        times=[row.get(k) for k in ('startedAt','finishedAt','receiverStartedAt','receiverFinishedAt')]
        need(all(number(v) for v in times));start,end,rs,re=times
        need(10<=end-start<=14 and 10<=re-rs<=32 and rs<=start+1 and end-1<=re<=end+3
             and 0<=now-end<15 and 0<=now-re<15)
        client,server=row['client'],row['server'];validate_socket_pair(job,client,server)
        cookie=client['start']['cookie'];need(cookie not in cookies);cookies.add(cookie)
        cb,ce=_raw_bounds(client,job,start,end,now);sb,se=_raw_bounds(server,job,rs,re,now)
        begin,finish=max(cb,sb),min(ce,se)
        need(finish-begin>=10)
        received=receiver_summary(server if job.direction=='ul' else client)
        sent=sender_summary(client if job.direction=='ul' else server)
        need(all(10<=r['seconds']<=11 for r in (received,sent))
             and 3_200_000<=sent['bits_per_second']<=4_800_000 and received['bits_per_second']>=3_000_000)
        result.append({'job':job,'startedAt':begin,'finishedAt':finish,
            'receiverStartedAt':rs,'receiverFinishedAt':re,'receivedMbps':received['bits_per_second']/1e6,
            'offeredObservedMbps':sent['bits_per_second']/1e6,'packets':received['packets'],
            'lostPackets':received['lost_packets'],'client':client,'server':server})
    need(min(r['finishedAt'] for r in result)-max(r['startedAt'] for r in result)>=9)
    return tuple(result)
