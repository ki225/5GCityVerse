"""calibration responsibilities."""
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh
from backend.onprem.storage.journals.calibration import campaign_status
import asyncio
import time
from backend.onprem.core.errors import ContractError
from copy import deepcopy
from backend.onprem.intents.application.execution import invoke
from dataclasses import dataclass
import weakref
from backend.onprem.domain.intents.contracts import spaced_json_digest as digest
from backend.onprem.runtime.scenarios.engine import remaining_timeout
from backend.onprem.domain.capacity.path_calibration import job_key
from backend.onprem.domain.capacity.path_calibration import plain
from backend.onprem.domain.capacity.path_calibration import require



@dataclass(frozen=True)
class CampaignPause:
    campaign_id:str
    state:str
    reason:str


def campaign_pause(resources):
    """An existing campaign pause needs no native IO or renewed execution budget."""
    try:record=campaign_status(resources.traffic_execution.continuous_directory)
    except (OSError,ValueError,ContractError):
        record={'campaign_id':'unconfirmed','state':'unknown'}
    if record is not None and record['state']!='completed':
        resources.nf_campaign_status={'campaign_id':record['campaign_id'],'state':record['state']}
        reason='operator_owned_campaign'
        from backend.onprem.runtime.scenarios.engine import ExecutionDeadlineExceeded
        try:remaining_timeout(.01)
        except ExecutionDeadlineExceeded:reason='original_deadline_exhausted'
        return CampaignPause(record['campaign_id'],record['state'],reason)
    return None


async def campaign_sample(resources,job,closing_capture):
    pause=campaign_pause(resources)
    if pause is not None:return pause
    resources.traffic_execution._nf_campaign_samples=getattr(resources.traffic_execution, '_nf_campaign_samples',0)+1
    try:return await resources._sample_without_nf_campaign(job,closing_capture=closing_capture)
    finally:resources.traffic_execution._nf_campaign_samples-=1


_grants=weakref.WeakSet()


@dataclass(frozen=True,eq=False)
class NfCampaignGrant:
    journal:object
    phase:str
    job_sha256:str

    def validate(self,job):
        require(self in _grants,'unsealed_grant')
        record=self.journal.read()
        require(record['state']=='launching' and record['phase']==self.phase
            and self.job_sha256 in record['authorized_jobs']
            and digest(plain(job))==self.job_sha256,'grant_phase_changed')
        return dict(campaign_id=record['campaign_id'],phase=self.phase,job_sha256=self.job_sha256)


class CampaignFlows:
    def __init__(self,resources,registry,journal,check):
        self.resources,self.registry,self.journal,self.check=resources,registry,journal,check
        self.original=[];self.running={};self.seen_cookies=set();self.point=0

    async def traffic_jobs(self,snapshot):return deepcopy(self.original)

    def guard(self,job):
        from backend.onprem.runtime.scenarios.transition import ScenarioFlowRuntime
        base=ScenarioFlowRuntime(self.resources,self.registry,None).guard(job)
        def guarded(binding):
            remaining_timeout(10)
            record=self.journal.read()
            if record['state']=='completed' and record['phase']=='restore':
                # Restored ordinary scenario flow retains its original PDU/path
                # ownership, not the completed campaign's intent revision/lease.
                return base(binding)
            self.check()
            return base(binding)
        return guarded

    async def stop(self,running):
        await invoke(running.stop,deadline=time.monotonic()+remaining_timeout(15))
        require(running.claim.data.get('state')=='stopped','stop_unknown')

    async def claim_original(self,jobs):
        transition=getattr(self.resources,'scenario_flow_transitions',None)
        if transition is not None:
            require(not any(transition.journal.for_session(j['roundFence']['roundId'],
                j['roundFence']['generation'],j['binding']['sessionKey']) for j in jobs),'foreign_transition')
        require(not getattr(self.resources,'scenario_flow_transitions',None) or
            not any(j.get('scenarioTransition') for j in jobs),'foreign_transition')
        expected={job_key(j):j for j in jobs}
        require(set(self.resources.traffic_execution._continuous_jobs)==set(expected),'exact_existing_jobs_required')
        for key,job in expected.items():
            running=self.resources.traffic_execution._continuous_jobs[key]
            require(not running.job.get('scenarioTransition') and plain(running.job)==plain(job),'original_job_changed')
            await invoke(running._verify)
            require(running.claim.data['state']=='running','original_job_not_running')
            with running.collector.lock:
                require(set(running.collector.starts)=={'client','server'},'original_cookie_missing')
                cookies={s['cookie'] for s in running.collector.starts.values()}
                require(len(cookies)==1,'original_cookie_changed')
                self.seen_cookies.update(cookies)
            self.original.append(plain(job))
        self.journal.update('stopping_original',original_jobs=self.original,
            original_claims=[str(self.resources.traffic_execution._continuous_jobs[job_key(j)].claim.path) for j in self.original])
        for job in self.original:
            await self.stop(self.resources.traffic_execution._continuous_jobs[job_key(job)])
        self.resources.traffic_execution._continuous_jobs.clear();self.resources.traffic_execution._continuous_cursors.clear()
        self.journal.update('ready')

    async def start(self,job):
        self.check();remaining_timeout(15)
        factory=self.resources.traffic_execution.continuous_server_stream_factory
        # Journal exact job authorization BEFORE dispatch, preserving unknown
        # launch ownership even if no Python NativeContinuousJob is returned.
        hashes=list(self.journal.record['authorized_jobs']);hashes.append(digest(plain(job)))
        self.journal.update('launching',authorized_jobs=hashes)
        launch={**plain(job),'nfCampaign':campaign_grant(self.journal,job)}
        running=await invoke(self.resources.traffic.start_continuous,launch,
            guard=self.guard(job),claim_directory=self.resources.traffic_execution.continuous_directory,
            deadline=time.monotonic()+remaining_timeout(15),interval_seconds=job['duration'],
            server_stream=factory(job) if job.get('serviceRoute') else None)
        self.running[job_key(job)]=running
        self.resources.traffic_execution._continuous_jobs[job_key(job)]=running
        field='restoration_claims' if self.journal.record['phase']=='restore' else 'point_claims'
        self.journal.update('launching',**{field:[*self.journal.record[field],str(running.claim.path)]})
        return running

    async def raw_window(self,running,job):
        while True:
            self.check();remaining_timeout(1)
            await invoke(running._verify)
            with running.collector.lock:
                require(not running.collector.failure,'native_stream_failed')
                roles=running.collector.intervals
                rx_role='server' if job['direction']=='ul' else 'client'
                rx=deepcopy(list(roles[rx_role]));tx=deepcopy(list(roles['client' if rx_role=='server' else 'server']))
                processes=deepcopy(running.collector.native_processes)
            if rx and tx and set(processes)=={'client','server'}:
                receiver=rx[0]
                senders=[s for s in tx if s['relative_start']==receiver['relative_start'] and s['relative_end']==receiver['relative_end']]
                if len(senders)==1:
                    sender=senders[0]
                    require(receiver['source_clock_verified'] is True and sender['source_clock_verified'] is True
                        and age_fresh(time.time()-receiver['source_end'], NO_SKEW_WINDOW) and receiver['source_end']-receiver['source_start']>=(1 if self.journal.record['phase']=='restore' else 5),
                        'native_window_clock_invalid')
                    require(receiver['cookie']==sender['cookie'] and receiver['cookie'] not in self.seen_cookies,'cookie_reused')
                    self.seen_cookies.add(receiver['cookie'])
                    return dict(binding=deepcopy(job['binding']),receiverPodUid=job['receiver_uid'],endpoint=job['endpoint'],port=job['port'],
                        direction=job['direction'],startedAt=receiver['source_start'],finishedAt=receiver['source_end'],
                        durationSeconds=job['duration'],offeredTargetMbps=job['offered_mbps'],
                        receivedMbps=receiver['bits_per_second']/1e6,offeredObservedMbps=sender['bits_per_second']/1e6,
                        receivedBytes=receiver['bytes'],packets=receiver['packets'],lostPackets=receiver['lost_packets'],
                        source='native-iperf3-receiver',flow_id=receiver['cookie']+':'+job['direction'],
                        receiverInterval=receiver,senderInterval=sender,nativeProcesses=processes,
                        serviceRoute=deepcopy(job.get('serviceRoute')),
                        nativeJobId=running.claim.data['job_id'],measurement_phase=self.journal.record['phase'])
            await asyncio.sleep(min(.1,remaining_timeout(.1)))

    async def sample(self,job):return await self.raw_window(await self.start(job),job)

    async def cleanup_point(self):
        try:
            for running in list(self.running.values()):await self.stop(running)
        except BaseException:
            self.journal.update('unknown',cleanup_verified=False);raise
        self.running.clear()
        self.resources.traffic_execution._continuous_jobs.clear();self.resources.traffic_execution._continuous_cursors.clear()
        self.journal.update('ready',authorized_jobs=[])
        self.point+=1

    async def restore(self):
        require(not self.running,'point_cleanup_required')
        self.journal.update('launching',phase='restore',authorized_jobs=[])
        # Original rates/path/PDU are restored with fresh jobs and native clocks.
        for job in self.original:
            running=await self.start(job)
            proof=await self.raw_window(running,job)
            self.journal.update('launching',restoration_proofs=[*self.journal.record.get('restoration_proofs',[]),proof])
        self.check()
        for job in self.original:self.resources.traffic_execution._continuous_jobs[job_key(job)]=self.running[job_key(job)]
        self.resources.traffic_execution._continuous_cursors.clear()
        self.running.clear()
        self.journal.update('restored',cleanup_verified=True)


class CampaignPathRunner:
    def __init__(self,runner,flows):self.runner,self.flows=runner,flows
    async def run(self,*args,**kwargs):
        self.flows.journal.update('ready',phase='point-'+str(self.flows.point),authorized_jobs=[])
        return await self.runner.run(*args,**kwargs)
    def pin_receipt(self,*args,**kwargs):return self.runner.pin_receipt(*args,**kwargs)



def campaign_grant(journal,job):
    grant=NfCampaignGrant(journal,journal.record['phase'],digest(plain(job)))
    _grants.add(grant);return grant
