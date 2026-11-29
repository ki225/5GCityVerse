"""Persist calibration campaign measurements and path receipts."""
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import timestamp
from backend.onprem.domain.capacity.path_calibration import evidence_directions
from backend.onprem.domain.capacity.path_calibration import _wire_deltas_valid, calibration_envelope, hardware_identity, matched_wire_trial, native_identity, native_session_id, native_snssai, nf_fingerprint, positive


@dataclass(frozen=True)
class PathCalibration:
    profile_id:'str'
    evidence_file:'str'
    evidence_sha256:'str'
    valid_until:'float'
    safety_factor:'float'=.9

    def load(self,now):
        path=Path(self.evidence_file)
        if (not path.is_absolute() or path.is_symlink() or not path.is_file()
            or path.stat().st_size>8*1024*1024 or not .1<=self.safety_factor<=.95):
            raise ContractError('invalid_native_path_calibration_evidence')
        encoded=path.read_bytes()
        if hashlib.sha256(encoded).hexdigest()!=self.evidence_sha256:
            raise ContractError('native_path_calibration_digest_changed')
        evidence=json.loads(encoded)
        at=timestamp(evidence['calibrated_at']);until=timestamp(self.valid_until)
        if (evidence.get('schema') not in {'cityverse.path-calibration/v1','cityverse.path-calibration/v2','cityverse.path-calibration/v3','cityverse.path-calibration/v4'} or not at<=now<until
            or until-at>3600 or evidence.get('profile_id')!=self.profile_id):
            raise ContractError('native_path_calibration_expired_or_invalid')
        for key in ('target_id','native_node_ip','native_upf_id','upf_epoch','dnn','s_nssai','nf_fingerprint'):
            if not evidence.get(key):raise ContractError('native_path_calibration_scope_missing')
        capacities={}
        directional=evidence['schema'] in {'cityverse.path-calibration/v3','cityverse.path-calibration/v4'}
        v2=directional or evidence['schema']=='cityverse.path-calibration/v2'
        if v2:
            hardware=evidence['hardware_proofs']
            if (len(hardware)!=2 or hardware_identity(hardware[0])!=hardware_identity(hardware[1])
                    or hardware[0]['target_id']!=evidence['target_id']
                    or any(h['pod_uid']!=evidence['nf_samples'][0]['pod_uid'] for h in hardware)):
                raise ContractError('native_path_calibration_hardware_changed')
            shape=evidence['load_shape']
            keys=shape.get('session_keys')
            rates=shape.get('rates_kbps')
            all_rates=shape.get('all_rates_kbps')
            directions=evidence_directions(evidence)
            if (not isinstance(keys,list) or not 1<=len(keys)<=32 or len(set(keys))!=len(keys)
                    or set(rates)!=set(keys) or type(shape.get('all_jobs_combined_kbps')) is not int
                    or type(shape.get('combined_budget_kbps')) is not int
                    or type(shape.get('all_jobs_count')) is not int or not (1 if directional else 2)<=shape['all_jobs_count']<=1000
                    or not 1<=shape['all_jobs_combined_kbps']<=shape['combined_budget_kbps']<=8000
                    or not isinstance(all_rates,dict) or sum(len(d) for d in directions.values())!=shape['all_jobs_count']
                    or not set(keys)<=set(all_rates)
                    or any(set(r)!=set(directions[k]) or any(type(v) is not int or v<=0 for v in r.values()) for k,r in all_rates.items())
                    or sum(v for r in all_rates.values() for v in r.values())!=shape['all_jobs_combined_kbps']
                    or any(set(r)!=set(directions[k]) or r!=all_rates[k]
                        or any(type(v) is not int or v<=0 for v in r.values()) for k,r in rates.items())):
                raise ContractError('native_path_calibration_load_shape_invalid')
            calibration_envelope(evidence)
            by_session={key:{} for key in keys}
        windows=evidence.get('receiver_windows',())
        if not (1 if directional else 2)<=len(windows)<=100:
            raise ContractError('native_path_calibration_receiver_windows_missing')
        for window in windows:
            binding=window.get('binding',{})
            native_session_id(binding.get('sessionId'))
            start,end=timestamp(window['startedAt']),timestamp(window['finishedAt'])
            received=positive(window['receivedMbps'])*1_000_000
            offered=positive(window['offeredObservedMbps'])*1_000_000
            direction=window.get('direction')
            source='native-iperf3-contiguous-receiver' if evidence['schema']=='cityverse.path-calibration/v4' else 'native-iperf3-receiver'
            if (window.get('source')!=source or direction not in ('ul','dl')
                or end-start<5 or not end<=at or at-end>120 or received>offered*1.02
                or not binding.get('supi') or not binding.get('smContextRef')):
                raise ContractError('native_path_calibration_window_not_verified')
            capacities.setdefault(direction,[]).append(received*self.safety_factor)
            if v2:
                key=window.get('binding',{}).get('sessionKey')
                if key not in by_session or offered>rates[key][direction]*1000*1.02:
                    raise ContractError('native_path_calibration_receiver_shape_changed')
                by_session[key].setdefault(direction,[]).append(received*self.safety_factor)
        expected_directions=set().union(*(set(directions[k]) for k in keys)) if directional else {'ul','dl'}
        if set(capacities)!=expected_directions:
            raise ContractError('native_path_calibration_both_directions_required')
        # Separate directional runs do not establish that their sum is achievable.
        if not directional and not any(min(timestamp(u['finishedAt']), timestamp(d['finishedAt'])) -
                   max(timestamp(u['startedAt']), timestamp(d['startedAt'])) >= 5
                   for u in windows if u['direction'] == 'ul'
                   for d in windows if d['direction'] == 'dl'):
            raise ContractError('native_path_calibration_duplex_window_missing')
        before,after=evidence['native_census_before'],evidence['native_census_after']
        for census in (before,after):
            if (census.get('source')!='native-smf-active-sessions' or census.get('complete') is not True
                or not census.get('smf_boot_epoch') or census['smf_boot_epoch']!=before['smf_boot_epoch']):
                raise ContractError('native_path_calibration_census_not_verified')
            upfs = [u for u in census.get('upfs', ()) if u.get('node_ip') == evidence['native_node_ip']]
            if (len(upfs) != 1 or upfs[0].get('upf_id') != evidence['native_upf_id']
                or upfs[0].get('upf_epoch') != evidence['upf_epoch']
                or not timestamp(census['observed_at']) <= timestamp(upfs[0]['observed_at']) <= at
                or timestamp(upfs[0]['observed_at']) - timestamp(census['observed_at']) > EVIDENCE_MAX_AGE_SECONDS):
                raise ContractError('native_path_calibration_upf_scope_mismatch')
        if not timestamp(before['observed_at'])<=min(timestamp(w['startedAt']) for w in windows):
            raise ContractError('native_path_calibration_census_order_invalid')
        if not max(timestamp(w['finishedAt']) for w in windows)<=timestamp(after['observed_at'])<=at:
            raise ContractError('native_path_calibration_census_order_invalid')
        for census in (before,after):
            cohort=[r for r in census['sessions'] if r.get('upf_node_ip')==evidence['native_node_ip']]
            if (v2 and {r.get('session_key') for r in cohort}!=set(keys)
                    or not v2 and len(cohort)!=1 or any(r.get('upfEpoch')!=evidence['upf_epoch'] for r in cohort)):
                raise ContractError('native_path_calibration_cohort_not_isolated')
            for row in cohort:
                native_identity(row, census)
                if (row.get('upf_id') != evidence['native_upf_id'] or row.get('dnn') != evidence['dnn']
                    or native_snssai(row) != evidence['s_nssai']):
                    raise ContractError('native_path_calibration_service_scope_mismatch')
            for window in windows:
                binding=window['binding'];matches=[r for r in cohort if r.get('supi')==binding.get('supi') and native_session_id(r.get('sessionId'))==native_session_id(binding.get('sessionId'))]
                if len(matches)!=1:raise ContractError('native_path_calibration_receiver_session_mismatch')
                row=matches[0]
                if (native_session_id(row.get('sessionId')) != native_session_id(binding.get('sessionId'))
                    or any(row.get(key)!=binding.get(key) for key in ('supi','smContextRef'))):
                    raise ContractError('native_path_calibration_receiver_session_mismatch')
                if timestamp(window['startedAt']) < timestamp(row['created_at']):
                    raise ContractError('native_path_calibration_receiver_predates_session')
        samples=evidence['nf_samples']
        if len(samples) != 2 or any(
            type(s.get('interfaces', {}).get(role, {}).get('rx_bytes')) is not int
            or not 0 <= s['interfaces'][role]['rx_bytes'] < 2**64
            for s in samples for role in ('n3', 'n6')):
            raise ContractError('native_path_calibration_nf_counter_invalid')
        if (len(samples)!=2 or any(nf_fingerprint(s)!=evidence['nf_fingerprint']
                                  or s.get('target_id') != evidence['target_id']
                                  or s.get('upf_epoch') != evidence['upf_epoch'] for s in samples)
            or not samples[0]['observed_at']<=min(timestamp(w['startedAt']) for w in windows)
            or not max(timestamp(w['finishedAt']) for w in windows)<=samples[1]['observed_at']<=at
            or not _wire_deltas_valid(samples,directions if directional else None)):
            raise ContractError('native_path_calibration_nf_scope_not_verified')
        if v2:
            if (not hardware[0]['observed_at']<=min(timestamp(w['startedAt']) for w in windows)
                    or not max(timestamp(w['finishedAt']) for w in windows)<=hardware[1]['observed_at']<=hardware[1]['finished_at']<=at
                    or not 0<=hardware[0]['finished_at']-hardware[0]['observed_at']<=8
                    or not 0<=hardware[1]['finished_at']-hardware[1]['observed_at']<=8
                    or any(set(d)!=set(directions[k]) for k,d in by_session.items())):
                raise ContractError('native_path_calibration_hardware_clock_or_receiver_coverage')
            evidence['per_session_capacity_bps']={k:{d:min(values) for d,values in dirs.items()} for k,dirs in by_session.items()}
            capacities={d:[sum(row[d] for row in evidence['per_session_capacity_bps'].values() if d in row)] for d in expected_directions}
        wire_samples=samples
        if 'wire_load_basis' in evidence or 'active_nf_samples' in evidence:
            active=evidence.get('active_nf_samples')
            series=(evidence.get('wire_load_basis')=='native-interface-rx-consecutive-trials/v1'
                    and evidence.get('schema')=='cityverse.path-calibration/v4')
            basis='native-interface-rx-active-declared-directions/v1' if directional else 'native-interface-rx-active-duplex/v1'
            if (not v2 or not series and evidence.get('wire_load_basis')!=basis
                    or not isinstance(active,list) or len(active)!=(4 if series else 2)):
                raise ContractError('native_path_active_wire_basis_invalid')
            joint_start=max(timestamp(w['startedAt']) for w in evidence['all_receiver_windows'])
            joint_end=min(timestamp(w['finishedAt']) for w in evidence['all_receiver_windows'])
            prior=None
            for sample in active:
                try:clocks=[timestamp(sample[k]) for k in ('sampling_started_at','read_started_at','observed_at','sampling_finished_at')]
                except (KeyError,TypeError,ValueError):raise ContractError('native_path_active_wire_clock_invalid') from None
                if (not joint_start<=clocks[0]<=clocks[1]<=clocks[2]<=clocks[3]<=joint_end
                        or prior is not None and prior>clocks[0]
                        or sample.get('source')!='native-upf-interface-rx'
                        or not 0<=clocks[3]-clocks[0]<=10
                        or nf_fingerprint(sample)!=evidence['nf_fingerprint']
                        or sample.get('target_id')!=evidence['target_id'] or sample.get('upf_epoch')!=evidence['upf_epoch']):
                    raise ContractError('native_path_active_wire_scope_or_interval_invalid')
                prior=clocks[-1]
                for role in ('n3','n6'):
                    value=sample.get('interfaces',{}).get(role,{}).get('rx_bytes')
                    if (type(value) is not int or not 0<=value<2**64
                            or not samples[0]['interfaces'][role]['rx_bytes']<=value<=samples[1]['interfaces'][role]['rx_bytes']):
                        raise ContractError('native_path_active_wire_counter_invalid')
            for left,right in zip(active,active[1:]):
                if not _wire_deltas_valid((left,right),directions if directional else None):
                    raise ContractError('native_path_active_wire_counter_invalid')
                if not 0<right['observed_at']-left['observed_at']<=30:
                    raise ContractError('native_path_active_wire_clock_invalid')
                if series and not matched_wire_trial(evidence['native_trace'],left,right):
                    raise ContractError('native_path_wire_trial_receiver_coverage_missing')
            wire_samples=active
        wire_rates=[sum(right['interfaces'][role]['rx_bytes']-left['interfaces'][role]['rx_bytes']
            for role in ('n3','n6'))*8/positive(right['observed_at']-left['observed_at'])
            for left,right in zip(wire_samples,wire_samples[1:])]
        evidence['calibrated_wire_load_bps']=max(wire_rates)
        evidence['common_duplex_window'] = next((
            {'startedAt':u['startedAt'],'finishedAt':u['finishedAt']}
            for u in windows if u['direction']=='ul' for d in windows if d['direction']=='dl'
            if timestamp(u['startedAt'])==timestamp(d['startedAt'])
            and timestamp(u['finishedAt'])==timestamp(d['finishedAt'])), None)
        return evidence,{direction:min(values) for direction,values in capacities.items()}

from dataclasses import asdict
import os
import time
from backend.onprem.domain.capacity.configuration import CapacityProfile
from backend.onprem.domain.intents.contracts import spaced_json_digest as _digest
from copy import deepcopy
from threading import RLock
from backend.onprem.domain.capacity.path_calibration import _number
from backend.onprem.domain.capacity.path_calibration import _require
from backend.onprem.domain.capacity.path_calibration import _validate_resource_sample
from backend.onprem.domain.capacity.path_calibration import require
from backend.onprem.domain.capacity.path_calibration import scheduling_class
from backend.onprem.domain.capacity.path_calibration import direction_domain
from backend.onprem.storage.core.codec import dumps



def load_capacity_receipt(path,sha256,*,now=None):
    """Verify immutable raw native traces; produce only the observed NF envelope."""
    now=time.time() if now is None else now
    path=Path(path)
    _require(path.is_absolute() and not path.is_symlink() and path.is_file() and path.stat().st_size<=1024*1024,'invalid_receipt_file')
    raw=path.read_bytes(); _require(hashlib.sha256(raw).hexdigest()==sha256,'receipt_digest_changed')
    record=json.loads(raw)
    directional=record.get('schema')=='cityverse.nf-capacity-calibration/v2'
    _require(record.get('schema') in {'cityverse.nf-capacity-calibration/v1','cityverse.nf-capacity-calibration/v2'},'receipt_schema_invalid')
    declared=direction_domain(record.get('direction_domain')) if directional else None
    if 'campaign_journal' in record:
        journal=Path(record['campaign_journal'])
        _require(journal.is_absolute() and not journal.is_symlink() and journal.is_file()
            and journal.stat().st_size<=2*1024*1024,'campaign_journal_required')
        owner=json.loads(journal.read_bytes())
        _require(owner.get('schema')=='cityverse.nf-campaign/v1' and owner.get('state')=='completed'
            and owner.get('cleanup_verified') is True and owner.get('receipt_sha256')==sha256
            and owner.get('restoration_proofs'),'campaign_cleanup_not_verified')
    at=_number(record['calibrated_at'],positive=True); ttl=record['valid_seconds']
    _require(type(ttl) is int and 1<=ttl<=3600 and at<=now<at+ttl,'receipt_expired_or_future')
    trials=record['trials']; _require(type(trials) is list and 3<=len(trials)<=8,'three_to_eight_load_points_required')
    loads=[]; identity=None; hardware=None; software=None; resource_point=None; scheduling_point=None; shapes=[]; finished=[]; cohort=None
    service_trials=[]
    for trial in trials:
        path_profile=PathCalibration(**trial['path_profile'])
        evidence,_=path_profile.load(now)
        _require(evidence['schema']==('cityverse.path-calibration/v3' if directional else 'cityverse.path-calibration/v2'),
            'exact_native_cohort_and_hardware_required')
        if directional:
            _require(evidence_directions(evidence)==declared,'campaign_direction_domain_changed')
        _require(evidence['target_id']==record['target_id'],'different_target')
        current_cohort=_digest(evidence['all_job_bindings'])
        if cohort is None:cohort=current_cohort
        _require(current_cohort==cohort,'campaign_owned_cohort_changed')
        resources=trial['resources']; _require(len(resources)==2,'bracketing_cgroup_samples_required')
        first,last=resources
        _require(not finished or first['started_at']>=finished[-1],'overlapping_or_replayed_experiment')
        point=_validate_resource_sample(first); _require(point==_validate_resource_sample(last),'resource_point_changed')
        actual_class=scheduling_class(first)
        _require(actual_class==scheduling_class(last),'resource_scheduling_changed')
        if scheduling_point is None:scheduling_point=actual_class
        _require(scheduling_point==actual_class,'campaign_resource_class_changed')
        _require(first['target_id']==last['target_id']==record['target_id'],'resource_target_changed')
        _require(first['identity']==last['identity'],'container_changed')
        for sample,native in zip(resources,evidence['nf_samples']):
            _require(all(sample['identity'].get(k)==native.get(k) for k in ('pod_uid','container_id','restart_count','resources','image','image_id')),'cgroup_not_bound_to_measured_nf')
        _require(first['observed_at']<=evidence['nf_samples'][0]['observed_at'] and evidence['nf_samples'][1]['observed_at']<=last['started_at']<=last['observed_at']<=at,'cgroup_window_does_not_bracket_load')
        seconds=last['observed_at']-first['observed_at']; _require(seconds>=5,'experiment_window_too_short')
        cpu_delta=last['cpu']['usage_usec']-first['cpu']['usage_usec']
        _require(0<cpu_delta<=seconds*point[0]*1_000_000*1.05,'nf_cpu_usage_missing_or_impossible')
        for name in ('nr_periods','nr_throttled','throttled_usec'):
            _require(last['cpu'][name]>=first['cpu'][name],'cpu_counter_reset')
        _require(last['cpu']['throttled_usec']==first['cpu']['throttled_usec'],'cpu_throttling_during_experiment')
        _require(all(last['memory_events'][k]==first['memory_events'][k] for k in ('max','oom','oom_kill')),'memory_limit_or_oom_during_experiment')
        for window in evidence['receiver_windows']:
            _require(window['receivedMbps']>=window['offeredObservedMbps']*.95,'receiver_demand_not_sustained')
        current=nf_fingerprint(evidence['nf_samples'][0])
        hw=hardware_identity(evidence['hardware_proofs'][0])
        # Node hardware scope excludes transient workload UID/target, which remain
        # independently pinned in the receipt and current native action preflight.
        hw={k:v for k,v in hw.items() if k not in {'target_id','pod_uid'}}
        sw=evidence['nf_samples'][0]['image_id']
        _require(isinstance(sw,str) and 'sha256:' in sw,'immutable_native_image_digest_required')
        if identity is None: identity,hardware,software,resource_point=current,hw,sw,point
        _require((current,hw,sw,point)==(identity,hardware,software,resource_point),'campaign_native_scope_changed')
        loads.append(_number(evidence['calibrated_wire_load_bps'],positive=True))
        shapes.append(_digest(evidence['load_shape']))
        finished.append(last['observed_at'])
        # Derived exclusively from the hash-pinned raw receiver experiment,
        # never a supplied serviceResults/expected-attainment assertion. This
        # is a finite empirical lower bound, NOT a statistical QoS guarantee.
        service_trials.append(dict(
            evidenceRef='sha256:'+path_profile.evidence_sha256,
            loadShape=deepcopy(evidence['load_shape']),
            cohort=deepcopy(evidence['all_job_bindings']),
            nativeCensus=deepcopy(evidence['native_census_after']),
            receivers=[dict(sessionKey=w['binding']['sessionKey'],direction=w['direction'],
                receivedBps=w['receivedMbps']*1_000_000,
                lowerBoundBps=w['receivedMbps']*1_000_000*path_profile.safety_factor,
                windowStart=w['startedAt'],windowEnd=w['finishedAt'],
                receiverInterval=deepcopy(w.get('receiverInterval')),
                endpoint=w.get('endpoint'), receiverPodUid=w.get('receiverPodUid'),
                flowId=w.get('flow_id'), binding=deepcopy(w['binding']),
                serviceRoute=deepcopy(w.get('serviceRoute')))
                for w in evidence['all_receiver_windows']],
            validUntil=min(at+ttl,path_profile.valid_until)))
    _require(len(set(shapes))==len(shapes) and len(set(loads))==len(loads),'distinct_measured_loads_required')
    _require(max(loads)>=min(loads)*1.1,'measured_load_range_too_narrow')
    # 5% interior margin below highest *observed passing* point, never beyond it.
    maximum=max(loads); minimum=min(loads)
    _require(minimum<maximum*.95,'no_conservative_measured_envelope')
    valid_until=min(at+ttl,*[t['path_profile']['valid_until'] for t in trials])
    profile=CapacityProfile(record['profile_id'],'UPF',_digest(hardware),software,record['traffic_profile'],
        resource_point[0],resource_point[1],minimum,maximum,.05,
        f'sha256:{sha256}:{path}',valid_until,'nf_ingress_wire_bps','native-upf-interface-rx','resource')
    scope={k:getattr(profile,k) for k in ('nf_type','hardware_id','software_version','traffic_profile','cpu_cores','memory_bytes')}
    patch=dict(calibration_profile_id=profile.profile_id,calibration_scope=scope,
        calibration_resource_class=scheduling_point,
        measurement_resource_ids=[record['target_id']+':nf-ingress-wire'],
        load_metric_name=profile.load_metric_name,load_metric_source=profile.load_metric_source,load_metric_scope=profile.load_metric_scope)
    return dict(capacity_profile=asdict(profile),calibration_scope=scope,target_policy_calibration=patch,
        calibration_resource_class=scheduling_point,
        measurement_resource_ids=[record['target_id']+':nf-ingress-wire'],
        measured_target_id=record['target_id'],native_pod_uid=trials[0]['resources'][0]['identity']['pod_uid'],
        definition='observed passing load envelope at one actual resource point; not maximum capacity; container CPU excludes external kernel costs and proves no linear scaling',
        evidence_sha256=sha256,
        service_effect_calibration=dict(schemaVersion=('cityverse.receiver-effect-calibration/v2' if directional else 'cityverse.receiver-effect-calibration/v1'),
            definitionRef='native-iperf3-receiver-lower-bound/v1',
            metric='native_receiver_bps',unit='bps',statistic='empirical-lower-bound',
            targetId=record['target_id'],resourceClass=scheduling_point,
            trials=service_trials,
            limitations=['same-full-cohort-and-load-shape-only','same-hardware-software-and-native-path-only',
                'exact-post-action-resource-class-only','no-confidence-or-maximum-capacity-claim',
                'not-application-QoS-or-resize-continuity-proof'],
            **({'direction_domain':declared} if directional else {})))


class CampaignJournal:
    def __init__(self,active_directory,directory,campaign_id,scope):
        self.lock=RLock()
        self.active=fence_path(active_directory);self.path=directory/'campaign.json'
        self.owner=self.active.with_name('nf-campaign-owner.lock')
        previous=campaign_status(active_directory)
        require(previous is None or previous['state']=='completed','unresolved_owner')
        fd=os.open(self.owner,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(fd,'w') as handle:handle.write(campaign_id);handle.flush();os.fsync(handle.fileno())
        self.record=dict(schema='cityverse.nf-campaign/v1',campaign_id=campaign_id,state='claimed',
            phase='claimed',revision=0,scope=deepcopy(scope),original_jobs=[],original_claims=[],
            point_claims=[],restoration_claims=[],authorized_jobs=[])
        self._write()

    def read(self):
        with self.lock:
            value=json.loads(self.path.read_bytes())
            require(value==self.record and json.loads(self.active.read_bytes())==value,'journal_changed')
            require((self.record['state']=='completed' and not self.owner.exists())
                or self.owner.read_text()==self.record['campaign_id'],'journal_owner_changed')
            return value

    def _write(self):
        raw=dumps(self.record, compact=False).encode()
        for path in (self.path,self.active):
            temp=path.with_name(path.name+'.next')
            fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
            with os.fdopen(fd,'wb') as handle:handle.write(raw);handle.flush();os.fsync(handle.fileno())
            os.replace(temp,path)

    def save(self,expected,state,**changes):
        with self.lock:
            self.read();require(self.record['state']==expected,'phase_cas_failed')
            self.record.update(changes,state=state,revision=self.record['revision']+1)
            self._write()

    def update(self,state,**changes):self.save(self.record['state'],state,**changes)




def fence_path(directory):return Path(directory)/'nf-campaign-active.campaign'

def campaign_status(directory):
    if not directory:return None
    path=fence_path(directory)
    if not path.exists():
        if path.with_name('nf-campaign-owner.lock').exists():
            return {'schema':'cityverse.nf-campaign/v1','campaign_id':'unconfirmed','state':'unknown'}
        return None
    require(not path.is_symlink() and path.stat().st_size<=2*1024*1024,'fence_invalid')
    value=json.loads(path.read_bytes())
    require(value.get('schema')=='cityverse.nf-campaign/v1','fence_invalid')
    return value
