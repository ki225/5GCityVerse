"""Admit a commissioned calibration and qualify its measured path samples."""
import math
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis, parse_memory_bytes
from copy import deepcopy
from backend.onprem.domain.intents.contracts import timestamp
from uuid import UUID
from backend.onprem.domain.intents.contracts import spaced_json_digest as digest

def _require(condition, code):
    if not condition:
        raise ContractError('nf_calibration:' + code)


def _number(value, *, positive=False):
    _require(type(value) in (int,float) and math.isfinite(value) and (value>0 if positive else value>=0),'invalid_counter')
    return value


def resource_class(resources):
    """Exact Kubernetes reservations AND hard limits, normalized without aliases."""
    _require(isinstance(resources,dict) and set(resources)=={'requests','limits'},'complete_resource_class_required')
    result={}
    for category in ('requests','limits'):
        row=resources[category]
        _require(isinstance(row,dict) and set(row)=={'cpu','memory'},'complete_resource_class_required')
        result[category]=dict(cpu_millicores=parse_cpu_millis(row['cpu']),memory_bytes=parse_memory_bytes(row['memory']))
        _require(all(type(v) in (int,float) and math.isfinite(v) and v>0 for v in result[category].values()),'positive_resource_class_required')
    _require(all(result['requests'][k]<=result['limits'][k] for k in result['requests']),'requests_exceed_limits')
    return result


def scheduling_class(sample):
    return dict(resource_class=resource_class(sample['identity']['resources']),
        cgroup_source=sample['source'],cpu_scheduling=sample['cpu_scheduling'])


def _validate_resource_sample(sample):
    _require(sample.get('source') in {'native-nf-cgroup-v2/v1','native-nf-cgroup-v1/v1'},'native_cgroup_source_required')
    identity=sample['identity']; limits=identity['resources']['limits']
    normalized=resource_class(identity['resources'])
    scheduling=sample['cpu_scheduling']
    shares=max(2,min(262144,int(normalized['requests']['cpu_millicores']*1024/1000)))
    kind='shares' if sample['source']=='native-nf-cgroup-v1/v1' else 'weight'
    expected=shares if kind=='shares' else 1+(shares-2)*9999//262142
    _require(scheduling==dict(kind=kind,value=expected),'cgroup_cpu_reservation_differs_from_native')
    cpu=parse_cpu_millis(limits['cpu'])/1000; memory=parse_memory_bytes(limits['memory'])
    _require(_number(sample['cpu_quota_usec'],positive=True)/_number(sample['cpu_period_usec'],positive=True)==cpu,'cgroup_cpu_limit_differs_from_native')
    _require(sample['memory_limit']==memory and 0<_number(sample['memory_current'])<memory,'cgroup_memory_limit_or_headroom_invalid')
    for key in ('usage_usec','nr_periods','nr_throttled','throttled_usec'):
        _number(sample['cpu'][key])
    for key in ('max','oom','oom_kill'):
        _require(type(sample['memory_events'][key]) is int and sample['memory_events'][key]>=0,'native_memory_events_required')
    _require(0<=sample['observed_at']-sample['started_at']<=30,'resource_sample_window_invalid')
    return cpu,memory


def _session_scope(rows):
    """Keep all decision facts, excluding two known proof-capture clocks only."""
    value=deepcopy(rows)
    for row in value:
        proof=row.get('proof')
        if isinstance(proof,dict):
            proof.pop('observedAt',None)
            if isinstance(proof.get('spatialRan'),dict):
                proof['spatialRan'].pop('observedAt',None)
    return value


def active_counter_pair(samples,reports):
    """First time-qualified pair; measured rates never influence selection."""
    if not reports:return None
    start=max(timestamp(row['startedAt']) for row in reports)
    end=min(timestamp(row['finishedAt']) for row in reports)
    eligible=[]
    for sample in samples:
        try:
            times=[timestamp(sample[key]) for key in ('sampling_started_at','read_started_at','observed_at','sampling_finished_at')]
        except (KeyError,TypeError,ValueError):
            raise ContractError('calibration_capture_active_counter_clock_invalid') from None
        if not times[0]<=times[1]<=times[2]<=times[3]:
            raise ContractError('calibration_capture_active_counter_clock_invalid')
        if start<=times[0] and times[-1]<=end:eligible.append(sample)
    for i,first in enumerate(eligible):
        for second in eligible[i+1:]:
            if first['sampling_finished_at']<=second['sampling_started_at']:
                return deepcopy([first,second])
    return None


def require(condition,reason):
    if not condition:raise ContractError('nf_campaign:'+reason)


def plain(job):
    return {k:deepcopy(v) for k,v in job.items() if k not in {'nfCampaign','scenarioTransition'}}


def job_key(job):return job['binding']['sessionKey'],job['direction']


def direction_domain(value):
    """Exact native session/direction declaration; absence is never zero load."""
    require(type(value) is dict and 1 <= len(value) <= 500,'direction_domain_required')
    result = {}
    for key,directions in value.items():
        require(type(key) is str and 1 <= len(key) <= 1024
            and type(directions) in (list,tuple) and 1 <= len(directions) <= 2
            and all(type(d) is str and d in {'ul','dl'} for d in directions)
            and len(set(directions)) == len(directions),'direction_domain_invalid')
        result[key] = sorted(directions)
    return {key:result[key] for key in sorted(result)}


def evidence_directions(evidence):
    shape = evidence['load_shape']
    if evidence.get('schema') in {'cityverse.path-calibration/v3','cityverse.path-calibration/v4'}:
        declared = direction_domain(shape.get('directions_by_session'))
        require(set(declared) == set(shape['all_rates_kbps']),'direction_cohort_changed')
        require(all(set(shape['all_rates_kbps'][key]) == set(directions) for key,directions in declared.items()),
            'direction_rates_changed')
        return declared
    require('directions_by_session' not in shape,'legacy_direction_domain_forbidden')
    return {key:['dl','ul'] for key in shape['all_rates_kbps']}


def validate_payload(value):
    fields={'campaign_id','intent_id','intent_revision','scenario_binding','target_id','traffic_profile','points','duration_seconds','deadline','valid_seconds'}
    require(type(value) is dict and set(value) in (fields,fields|{'directions_by_session'}),'payload_invalid')
    declared=direction_domain(value['directions_by_session']) if 'directions_by_session' in value else None
    expected=set().union(*(set(d) for d in declared.values())) if declared is not None else {'ul','dl'}
    require(type(value['campaign_id']) is str and str(UUID(value['campaign_id']))==value['campaign_id'],'campaign_id_invalid')
    points=value['points']
    require(type(points) is list and 3<=len(points)<=8 and len({digest(p) for p in points})==len(points),'three_to_eight_distinct_points_required')
    require(all(type(p) is dict and set(p)==expected and all(type(r) is int and 1<=r<=8000 for r in p.values()) for p in points),'rates_invalid')
    require(type(value['duration_seconds']) is int and 8<=value['duration_seconds']<=15,'duration_invalid')
    require(type(value['intent_revision']) is int and value['intent_revision']>0
        and type(value['traffic_profile']) is str and 1<=len(value['traffic_profile'])<=256,'scope_invalid')
    require(type(value['deadline']) in (int,float) and math.isfinite(value['deadline']),'deadline_invalid')
    require(type(value['valid_seconds']) is int and 1<=value['valid_seconds']<=3600,'ttl_invalid')

from backend.onprem.domain.intents.contracts import spaced_json_digest
from backend.onprem.domain.intents.contracts import SessionKey


MANAGED_WIRE_TRIAL_PAUSE = 10.25


def hardware_identity(proof):
    fields = ('source', 'target_id', 'pod_uid', 'node_name', 'node_uid', 'system_uuid', 'machine_id',
              'architecture', 'operating_system', 'kernel_version', 'os_image', 'container_runtime', 'capacity')
    if (not isinstance(proof, dict) or proof.get('source') != 'native-kubernetes-node-hardware/v1'
            or any(not isinstance(proof.get(k),str) or not proof[k] or proof[k].lower() in {'unknown','none','null'} for k in fields if k!='capacity')
            or not isinstance(proof.get('capacity'),dict) or not all(proof['capacity'].get(k) for k in ('cpu','memory'))):
        raise ContractError('native_path_hardware_proof_missing')
    return {k:deepcopy(proof[k]) for k in fields}


def nf_fingerprint(row):
    value={k:row.get(k) for k in ('pod_uid','container_id','restart_count','resources','image','image_id',
                                'upf_epoch','netns','evidence_service_uid')}
    value['interfaces']={role:{k:v for k,v in entry.items() if k!='rx_bytes'}
                         for role,entry in row.get('interfaces',{}).items()}
    return spaced_json_digest(value, allow_nan=True)


def positive(value):
    if type(value) not in (int,float) or not math.isfinite(value) or value<=0:
        raise ContractError('invalid_native_path_calibration_rate')
    return value


def native_session_id(value):
    # Existing accepted round receipts serialize this identifier as decimal text;
    # the native SMF JSON uses an integer. Accept only canonical identities.
    if type(value) is str and value.isascii() and value.isdecimal() and str(int(value)) == value:
        value = int(value)
    if type(value) is not int or not 1 <= value <= 15:
        raise ContractError('native_path_pdu_session_identity_invalid')
    return value


def native_identity(row, census):
    key = SessionKey(census['network_scope'], row['supi'], row['sessionId'], row['smContextRef'])
    if (row.get('session_key') != key.token or row.get('establishedEpoch') != key.established_epoch
        or row.get('networkScope') != key.network_scope
        or row.get('smf_boot_epoch') != census['smf_boot_epoch']
        or not 0 < timestamp(row['created_at']) <= timestamp(census['observed_at'])):
        raise ContractError('native_path_current_session_identity_invalid')
    return key


def native_snssai(row):
    if type(row.get('sst')) is not int or not 0 <= row['sst'] <= 255 or not isinstance(row.get('sd'), str):
        raise ContractError('native_path_native_slice_missing')
    return f"{row['sst']}-{row['sd']}"


def calibration_cohort(census, bindings):
    """Exact full measured sender cohort, including non-target realtime_control PDUs."""
    if (census.get('source')!='native-smf-active-sessions' or census.get('complete') is not True
            or not census.get('smf_boot_epoch') or not isinstance(census.get('sessions'),list)):
        raise ContractError('native_calibration_full_census_missing')
    rows={r.get('session_key'):r for r in census['sessions']}
    if len(rows)!=len(census['sessions']) or set(rows)!=set(bindings):
        raise ContractError('native_calibration_full_cohort_changed')
    identities={}
    for key,row in rows.items():
        native_identity(row,census)
        binding=bindings[key]
        if (binding.get('sessionKey')!=key or binding.get('supi')!=row.get('supi')
                or native_session_id(binding.get('sessionId'))!=native_session_id(row.get('sessionId'))
                or binding.get('smContextRef')!=row.get('smContextRef')):
            raise ContractError('native_calibration_full_binding_changed')
        identities[key]={f:row.get(f) for f in ('session_key','networkScope','supi','sessionId','smContextRef',
            'establishedEpoch','created_at','smf_boot_epoch','upf_node_ip','upf_id','upfEpoch','dnn','sst','sd','pfcpSeid')}
    return identities


def contiguous_calibration_windows(trace, *, cutoff, deadline, wire_series=False):
    """Recompute a lower bound from the original contiguous endpoint histories."""
    from backend.onprem.domain.evidence.intent_observations import validate_trace
    histories,start,end=validate_trace(trace,cutoff=cutoff,deadline=deadline,minimum_seconds=5)
    reports=[]
    for flow in histories:
        key=flow['identity']
        rx=flow['streams'][flow['receiver_role']]
        tx=flow['streams'][flow['sender_role']]
        target=positive(key['offered_bps'])
        if (not 3<=len(rx)==len(tx)<=(24 if wire_series else 6) or any(not .98*target<=positive(t['bits_per_second'])<=1.02*target
                or positive(r['bits_per_second'])>t['bits_per_second']*1.02
                or abs(r['relative_start']-t['relative_start'])>.1
                or abs(r['relative_end']-t['relative_end'])>.1 for r,t in zip(rx,tx))):
            raise ContractError('native_calibration_full_sender_window_unproven')
        reports.append(dict(source='native-iperf3-contiguous-receiver',nativeJobId=key['job_id'],
            binding=key['binding'],direction=key['direction'],startedAt=start,finishedAt=end,
            offeredObservedMbps=sum(t['bytes'] for t in tx)*8/sum(t['seconds'] for t in tx)/1e6,
            receivedMbps=min(r['bits_per_second'] for r in rx)/1e6))
    return reports


def calibration_envelope(evidence):
    """Validate raw receivers for every claimed simultaneous sender, never descriptors."""
    shape=evidence['load_shape'];rates=shape['all_rates_kbps'];bindings=evidence.get('all_job_bindings',{})
    directions=evidence_directions(evidence)
    windows=evidence.get('all_receiver_windows',())
    contiguous=evidence.get('schema')=='cityverse.path-calibration/v4'
    if contiguous:
        earliest=max(evidence['native_census_before']['observed_at'],evidence['nf_samples'][0]['sampling_finished_at'],
            evidence['hardware_proofs'][0]['finished_at'])
        latest=min(evidence['native_census_after']['observed_at'],evidence['nf_samples'][1]['sampling_started_at'],
            evidence['hardware_proofs'][1]['observed_at'])
        if contiguous_calibration_windows(evidence['native_trace'],cutoff=earliest,deadline=latest,
                wire_series=evidence.get('wire_load_basis')=='native-interface-rx-consecutive-trials/v1')!=windows:
            raise ContractError('native_calibration_contiguous_trace_mismatch')
    if set(bindings)!=set(rates) or len(windows)!=shape['all_jobs_count']:
        raise ContractError('native_calibration_full_receiver_coverage_missing')
    opening=calibration_cohort(evidence['native_census_before'],bindings)
    closing=calibration_cohort(evidence['native_census_after'],bindings)
    if opening!=closing:raise ContractError('native_calibration_full_incarnation_changed')
    seen=set();starts=[];ends=[]
    for window in windows:
        binding=window.get('binding',{});key=binding.get('sessionKey');direction=window.get('direction')
        pair=(key,direction)
        if key not in bindings or direction not in directions.get(key,()) or pair in seen:
            raise ContractError('native_calibration_full_receiver_identity_changed')
        expected=bindings[key]
        if any(binding.get(f)!=v for f,v in expected.items()):
            raise ContractError('native_calibration_full_receiver_identity_changed')
        start,end=timestamp(window['startedAt']),timestamp(window['finishedAt'])
        offered=positive(window['offeredObservedMbps'])*1000
        received=positive(window['receivedMbps'])*1000
        if (window.get('source')!=('native-iperf3-contiguous-receiver' if contiguous else 'native-iperf3-receiver') or end-start<5
                or not .98*rates[key][direction]<=offered<=1.02*rates[key][direction]
                or received>offered*1.02 or start<opening[key]['created_at']):
            raise ContractError('native_calibration_full_sender_window_unproven')
        if evidence.get('schema') == 'cityverse.path-calibration/v3':
            receiver,sender=window.get('receiverInterval') or {},window.get('senderInterval') or {}
            if (not window.get('nativeJobId') or not receiver.get('cookie')
                    or any(receiver.get(k)!=sender.get(k) for k in ('cookie','relative_start','relative_end'))):
                raise ContractError('native_calibration_directional_raw_identity_unproven')
            for field,reported in (('receiverInterval',received*1000),('senderInterval',offered*1000)):
                interval=window.get(field) or {}
                first,last=interval.get('source_start'),interval.get('source_end')
                count=interval.get('bytes');seconds=interval.get('seconds')
                relative_first,relative_last=interval.get('relative_start'),interval.get('relative_end')
                if (type(first) not in (int,float) or type(last) not in (int,float)
                        or not math.isfinite(first) or not math.isfinite(last) or last-first<5
                        or type(count) is not int or count<=0
                        or interval.get('source')!='native-iperf3-json-stream'
                        or interval.get('sender') is not (field=='senderInterval')
                        or interval.get('job_id')!=window['nativeJobId']
                        or interval.get('binding')!=binding or interval.get('direction')!=direction
                        or interval.get('source_clock_verified') is not True
                        or type(seconds) not in (int,float) or not math.isfinite(seconds) or seconds<=0
                        or type(relative_first) not in (int,float) or type(relative_last) not in (int,float)
                        or not math.isfinite(relative_first) or not math.isfinite(relative_last)
                        or relative_first<0 or abs(relative_last-relative_first-seconds)>.001
                        or last-first>seconds+.001
                        or abs(count*8/seconds-reported)>max(1,reported*.001)
                        or type(interval.get('bits_per_second')) not in (int,float)
                        or not math.isfinite(interval['bits_per_second'])
                        or abs(interval['bits_per_second']-reported)>max(1,reported*.001)
                        or first<evidence['nf_samples'][0]['observed_at']
                        or last>evidence['nf_samples'][1]['observed_at']
                        or min(last,end)-max(first,start)<5):
                    raise ContractError('native_calibration_directional_raw_window_unproven')
                starts.append(first);ends.append(last)
        seen.add(pair);starts.append(start);ends.append(end)
    if seen!={(key,d) for key,dirs in directions.items() for d in dirs} or min(ends)-max(starts)<5:
        raise ContractError('native_calibration_full_joint_window_missing')
    if (not timestamp(evidence['native_census_before']['observed_at'])<=min(starts)
            or not max(ends)<=timestamp(evidence['native_census_after']['observed_at'])<=timestamp(evidence['calibrated_at'])):
        raise ContractError('native_calibration_full_census_clock_changed')
    if (not evidence['nf_samples'][0]['observed_at']<=min(starts)
            or not max(ends)<=evidence['nf_samples'][1]['observed_at']
            or not evidence['hardware_proofs'][0]['observed_at']<=min(starts)
            or not max(ends)<=evidence['hardware_proofs'][1]['observed_at']):
        raise ContractError('native_calibration_full_envelope_clock_changed')
    selected=[w for w in windows if w['binding']['sessionKey'] in shape['session_keys']]
    if selected!=evidence['receiver_windows']:
        raise ContractError('native_calibration_selected_receivers_changed')


def _wire_deltas_valid(samples,directions=None):
    deltas={role:samples[1]['interfaces'][role]['rx_bytes']-samples[0]['interfaces'][role]['rx_bytes']
        for role in ('n3','n6')}
    required={'n3','n6'} if directions is None else {
        'n3' if direction=='ul' else 'n6' for values in directions.values() for direction in values}
    return all(delta>=0 for delta in deltas.values()) and all(deltas[role]>0 for role in required)


def matched_wire_trial(trace,left,right):
    """Each native counter span must contain a whole dual-ended bin for every job."""
    for flow in trace['streams']:
        receivers=flow['streams'][flow['receiver_role']]
        senders=flow['streams'][flow['sender_role']]
        if not any(min(r['source_start_lower'],s['source_start_lower'])>=left['observed_at']
                   and max(r['source_end_upper'],s['source_end_upper'])<=right['read_started_at']
                   for r,s in zip(receivers,senders,strict=True)):
            return False
    return True


def current_envelope_clocks(census,bindings):
    """Original current clocks for ALL paths in the measured sender envelope."""
    clocks=[timestamp(census['observed_at'])]
    for row in census['sessions']:
        if row['session_key'] not in bindings:continue
        paths=[p for p in census.get('upfs',()) if p.get('node_ip')==row.get('upf_node_ip')]
        if (len(paths)!=1 or paths[0].get('upf_id')!=row.get('upf_id')
                or paths[0].get('upf_epoch')!=row.get('upfEpoch')):
            raise ContractError('native_path_current_full_envelope_path_changed')
        clocks.append(timestamp(paths[0]['observed_at']))
        if 'observed_at' in row:clocks.append(timestamp(row['observed_at']))
    return clocks

from dataclasses import dataclass

from backend.onprem.domain.scenarios.workload import PROFILE_ID
from backend.onprem.domain.scenarios.demand import MAX_ROUND_UES

CANDIDATE_LIMITS = frozenset((1, 5, 10, 20, 25, 50, 100, 250, 500))


def calibration_from_environment(environment):
    """Parse trusted process configuration once at startup, never HTTP input."""
    flag = environment.get("CITYVERSE_ONPREM_COMMISSIONING_ENABLED", "false")
    candidate = environment.get("CITYVERSE_ONPREM_CANDIDATE_MAX_UES")
    if flag not in ("true", "false"):
        raise CalibrationBlocked("Commissioning operator flag must be exactly true or false")
    if flag == "false":
        if candidate is not None:
            raise CalibrationBlocked("Candidate configuration requires commissioning opt-in")
        return CalibrationAdmission()
    if candidate not in {str(limit) for limit in CANDIDATE_LIMITS}:
        raise CalibrationBlocked("Commissioning candidate configuration is missing or invalid")
    return CalibrationAdmission(True, int(candidate))


class CalibrationBlocked(ValueError):
    pass


@dataclass(frozen=True)
class CalibrationAdmission:
    """Operator-owned immutable limits, distinct from caller-supplied demand."""

    enabled: bool = False
    candidate_max_ues: int | None = None

    @property
    def verified_max_ues(self):
        # A commissioning candidate is unverified until its live receipts pass.
        return 0 if self.enabled else 1

    def __post_init__(self):
        if type(self.enabled) is not bool:
            raise CalibrationBlocked("Commissioning requires an explicit boolean operator flag")
        if self.enabled:
            if type(self.candidate_max_ues) is not int or self.candidate_max_ues not in CANDIDATE_LIMITS:
                raise CalibrationBlocked("Candidate limit must be an explicit operator choice: 1, 5, 10, 20, 25, 50, 100, 250 or 500")
        elif self.candidate_max_ues is not None:
            raise CalibrationBlocked("Candidate limit cannot be configured without commissioning opt-in")

    def capabilities(self):
        return {
            "applicationMaxUes": MAX_ROUND_UES,
            "verifiedMaxUes": self.verified_max_ues,
            "verifiedMaxUesScope": "scenario-offered-load-v1",
            "commissioningEnabled": self.enabled,
            "candidateMaxUes": self.candidate_max_ues,
            "admissionMaxUes": self.candidate_max_ues if self.enabled else self.verified_max_ues,
            "commissioningProfile": PROFILE_ID if self.enabled else None,
            "commissioningLabel": "Unverified commissioning" if self.enabled else None,
            "staticPolicy": False,
            "aiPolicy": False,
        }

    def admit(self, *, total_ues, strategy, profile_id):
        """Check validated demand against the fixed operator contract.

        The caller still must run the fixed planner and all native, ownership,
        freshness and cleanup gates. This receipt is NOT worker authorization
        or a native evidence record, and cannot promote verifiedMaxUes.
        """
        if type(total_ues) is not int or not 0 <= total_ues <= MAX_ROUND_UES:
            raise CalibrationBlocked("Actual shared UE demand must be an integer from 0 to 500")
        if strategy != "none":
            raise CalibrationBlocked("Commissioning admits NONE strategy only")
        if profile_id != PROFILE_ID:
            raise CalibrationBlocked("Only the fixed scenario offered-load profile is admitted")
        limit = self.candidate_max_ues if self.enabled else self.verified_max_ues
        if total_ues > limit:
            raise CalibrationBlocked("Requested UE demand exceeds the operator admission limit")
        return {
            "totalUes": total_ues,
            "profileId": PROFILE_ID,
            "strategy": "none",
            "capacityStatus": "unverified_commissioning" if total_ues > self.verified_max_ues else "within_verified_limit",
            "verifiedMaxUes": self.verified_max_ues,
            "admissionMaxUes": limit,
            "nativeEvidenceRequired": True,
        }
