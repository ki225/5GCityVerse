"""nf responsibilities."""

from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh, is_fresh
import argparse
import asyncio
import hashlib
import json
import math
import os
import time
from dataclasses import asdict
from pathlib import Path
from backend.onprem.core.errors import ContractError
from backend.onprem.storage.journals.calibration import PathCalibration
from backend.onprem.domain.capacity.path_calibration import (
    hardware_identity,
    nf_fingerprint,
    native_session_id,
    calibration_cohort,
    calibration_envelope,
)
from backend.onprem.domain.intents.contracts import (
    spaced_json_digest as _digest,
    ServiceIntent,
    timestamp,
    spaced_json_digest as digest,
)
from copy import deepcopy
from uuid import uuid4
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.evidence.sessions import V2, IDENTITY_FIELDS
from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope, remaining_timeout
from backend.onprem.runtime.resources.calibration import CampaignFlows, CampaignPathRunner
from backend.onprem.storage.journals.calibration import CampaignJournal, load_capacity_receipt
from backend.onprem.intents.observations.nf_load import NativeNfResourceReader
from backend.onprem.domain.capacity.path_calibration import (
    _require,
    _session_scope,
    _validate_resource_sample,
    active_counter_pair,
    plain,
    require,
    direction_domain,
    job_key,
    validate_payload,
)
from backend.onprem.storage.core.private_files import write_private
from backend.onprem.operations.calibration.manual_resize import (
    _dispatch_manual_resize,
    _manual_resize_context,
    _manual_resize_reconcile,
)


async def measure_nf_resize(port, value):
    """Existing private operator socket; one persistent manual CPU experiment."""
    from uuid import UUID
    from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis
    from backend.onprem.domain.intents.attachment_contracts import validate_binding
    fields = {'measurement_id', 'intent_id', 'intent_revision', 'scenario_binding', 'target_id',
              'allocation_id', 'expected_allocation_revision', 'cpu_request', 'deadline'}
    require(isinstance(value, dict) and set(value) == fields, 'manual_resize_scope_invalid')
    require(isinstance(value['measurement_id'], str) and str(UUID(value['measurement_id'])) == value['measurement_id']
        and value['target_id'] in port.targets and type(value['intent_revision']) is int
        and value['intent_revision'] > 0 and type(value['expected_allocation_revision']) is int
        and value['expected_allocation_revision'] > 0 and isinstance(value['cpu_request'], str)
        and parse_cpu_millis(value['cpu_request']) > 0, 'manual_resize_scope_invalid')
    validate_binding(value['scenario_binding'])
    service = port.service
    fingerprint = digest(value)
    previous = await invoke(service.repository.idempotent_operation, port.owner,
        'manual-resize:'+value['measurement_id'], fingerprint)
    if previous is not None:
        with deadline_scope(NativeDeadline.at(service.clock()+30, clock=service.clock)):
            return await invoke(_manual_resize_reconcile, port, previous)
    require(type(value['deadline']) in (int, float) and math.isfinite(value['deadline'])
        and 0 < value['deadline']-service.clock() <= 600, 'manual_resize_deadline_invalid')
    require(service.scenario_adapter is not None, 'manual_resize_scenario_not_configured')
    current = await service.get(value['intent_id'], port.owner)
    port._quiescent(current)
    intent = ServiceIntent.from_dict({key: val for key, val in current.items() if key in ServiceIntent.__dataclass_fields__})
    require(intent.revision == value['intent_revision'] and intent.is_active(service.clock()), 'manual_resize_intent_changed')
    binding = await invoke(service.repository.intent_scenario_attachment, intent.intent_id, port.owner)
    require(binding == value['scenario_binding'], 'manual_resize_attachment_changed')
    # Continuous structured-demand authority replaces finite attachment guards.
    # Keep the existing admission lock while the shielded invoke drains all IO.
    async with _manual_resize_context(port).application_admission_lock:
        budget = NativeDeadline.at(min(value['deadline'], intent.valid_until), clock=service.clock)
        with deadline_scope(budget):
            return await invoke(_dispatch_manual_resize, port, value, intent, binding, fingerprint)


class NativeNfCapacityCalibrationRunner:
    """No deploy/resize/QER/UE creation. Uses the caller's exact owned load runner.

    Every point launches the existing guarded receiver experiment. The operator
    prepares one real allocation first; different allocations need new campaigns.
    """
    def __init__(self,path_runner,resource_reader,*,clock=time.time):
        self.path_runner,self.resource_reader,self.clock=path_runner,resource_reader,clock

    async def run(self,snapshot,*,profile_id,target_id,traffic_profile,points,output_directory,
                  target_session_keys,duration_seconds=10,valid_seconds=900,
                  cleanup_point=None,before_finalize=None,after_write=None,directions_by_session=None):
        _require(isinstance(points,(list,tuple)) and 3<=len(points)<=8,'three_to_eight_load_points_required')
        _require(len({_digest(p) for p in points})==len(points),'distinct_load_points_required')
        _require(type(traffic_profile) is str and 1<=len(traffic_profile)<=256,'traffic_profile_required')
        _require(type(valid_seconds) is int and 1<=valid_seconds<=3600,'bounded_ttl_required')
        declared=direction_domain(directions_by_session) if directions_by_session is not None else None
        directory=Path(output_directory)
        _require(directory.is_absolute() and directory.is_dir() and not directory.is_symlink(),'private_output_directory_required')
        trials=[]
        for index,rates in enumerate(points):
            try:
                before=await asyncio.to_thread(self.resource_reader.sample,target_id)
                _validate_resource_sample(before)
                evidence=await self.path_runner.run(snapshot,profile_id=f'{profile_id}-point-{index}',target_id=target_id,
                    rates_kbps=rates,target_session_keys=target_session_keys,duration_seconds=duration_seconds,
                    **({'directions_by_session':declared} if declared is not None else {}))
                after=await asyncio.to_thread(self.resource_reader.sample,target_id)
                path_profile=self.path_runner.pin_receipt(evidence,directory/f'point-{index}.json',valid_seconds=valid_seconds,safety_factor=.9)
                trials.append(dict(path_profile=asdict(path_profile),resources=[before,after]))
            finally:
                if cleanup_point is not None:await cleanup_point()
        # No full-schema receipt exists before native cleanup/restoration succeeds.
        # Per-point path receipts alone cannot be imported as an NF profile.
        provenance=await before_finalize() if before_finalize is not None else None
        record=dict(schema='cityverse.nf-capacity-calibration/v1',profile_id=profile_id,target_id=target_id,
                    traffic_profile=traffic_profile,calibrated_at=self.clock(),valid_seconds=valid_seconds,trials=trials)
        if declared is not None:
            record.update(schema='cityverse.nf-capacity-calibration/v2',direction_domain=declared)
        if provenance is not None:record['campaign_journal']=provenance
        path=directory/'nf-capacity.json'
        sha=write_private(path,record,error=lambda code:ContractError('nf_calibration:'+code))
        if after_write is not None:await after_write(sha)
        return load_capacity_receipt(path,sha,now=self.clock())


class NativePathCalibrationRunner:
    def __init__(self, resources, native_api, nf_load_reader, *, hardware_reader=None, clock=time.time):
        self.resources, self.native_api, self.nf_load_reader = resources, native_api, nf_load_reader
        self.clock = clock
        self.hardware_reader=hardware_reader
        self.last_observation = None

    async def run(self, snapshot, *, profile_id, target_id, offered_mbps=None, duration_seconds=10,
                  target_session_key=None, target_session_keys=None, rates_kbps=None, functional_combined_budget_kbps=8000,
                  directions_by_session=None):
        began=time.monotonic();timings={}
        self.last_observation={'state':'validating','profile_id':profile_id,'target_id':target_id,'timings_seconds':timings}
        from backend.onprem.domain.evidence.sessions import session_rows
        rows=session_rows(snapshot)
        v2=rates_kbps is not None
        declared=direction_domain(directions_by_session) if directions_by_session is not None else None
        if not v2 or offered_mbps is not None:
            raise ContractError('explicit_combined_duplex_calibration_rates_required')
        if target_session_keys is not None:
            if (target_session_key is not None or not isinstance(target_session_keys,(list,tuple))
                    or not 1<=len(target_session_keys)<=32 or len(set(target_session_keys))!=len(target_session_keys)):
                raise ContractError('native_calibration_exact_cohort_required')
            selected=[r for r in rows if r.get('sessionKey') in target_session_keys]
            if len(selected)!=len(target_session_keys):raise ContractError('native_calibration_exact_cohort_required')
        elif target_session_key is None:
            selected=rows if len(rows)==1 else []
        else:
            if not isinstance(target_session_key,str) or not target_session_key:
                raise ContractError('native_calibration_exact_session_key_required')
            selected=[r for r in rows if r.get('sessionKey')==target_session_key]
        if ((not v2 and (type(offered_mbps) is not int or not 8 <= offered_mbps <= 10))
                or type(duration_seconds) is not int or not 8 <= duration_seconds <= 15
                or not isinstance(profile_id, str) or not profile_id or len(profile_id) > 128
                or not selected or not v2 and len(selected)!=1 or not snapshot.get('roundId')):
            raise ContractError('bounded_owned_single_session_calibration_required')
        if any(r.get('upf') and r['upf']!=target_id for r in selected):
            raise ContractError('native_calibration_target_upf_mismatch')
        # Real jobs retain exact Pod/receiver UIDs, native TUN binding and the
        # existing immutable roundFence. No stand-alone synthetic lease exists.
        phase=time.monotonic();jobs = await self.resources.traffic_jobs(snapshot)
        all_jobs_count=len(jobs)
        keys={r.get('sessionKey') for r in selected}
        selected_jobs=[j for j in jobs if j.get('binding',{}).get('sessionKey') in keys] if target_session_key is not None or target_session_keys is not None else jobs
        if v2:
            if (type(functional_combined_budget_kbps) is not int or not 2<=functional_combined_budget_kbps<=8000
                    or type(rates_kbps) is not dict
                    or set(rates_kbps)!=(set().union(*(set(declared[k]) for k in keys)) if declared is not None and keys<=set(declared) else {'ul','dl'})
                    or any(type(r) is not int or r<=0 for r in rates_kbps.values())):
                raise ContractError('native_calibration_combined_budget_invalid')
            combined=0;all_rates={}
            for job in jobs:
                if job in selected_jobs:rate=rates_kbps.get(job.get('direction'))
                else:
                    raw=job.get('offered_mbps');rate=raw*1000 if type(raw) in (int,float) else None
                if type(rate) not in (int,float) or rate<=0 or int(rate)!=rate:
                    raise ContractError('native_calibration_full_job_envelope_missing')
                combined+=int(rate)
                key=job.get('binding',{}).get('sessionKey');direction=job.get('direction')
                if not isinstance(key,str) or not key or direction not in ('ul','dl') or direction in all_rates.setdefault(key,{}):
                    raise ContractError('native_calibration_full_job_cohort_missing')
                all_rates[key][direction]=int(rate)
            if (declared is not None and (set(declared)!=set(all_rates)
                    or any(set(all_rates[k])!=set(d) for k,d in declared.items()))
                    or declared is None and any(set(r)!= {'ul','dl'} for r in all_rates.values())):
                raise ContractError('native_calibration_full_job_cohort_missing')
            if combined>functional_combined_budget_kbps:raise ContractError('native_calibration_full_job_budget_exceeded')
            if not callable(self.hardware_reader):raise ContractError('native_path_hardware_reader_missing')
            first_hardware=await asyncio.to_thread(self.hardware_reader,target_id)
            hardware_identity(first_hardware)
            if first_hardware['target_id']!=target_id or not age_fresh(self.clock()-first_hardware['observed_at'], NO_SKEW_WINDOW):
                raise ContractError('native_path_hardware_proof_stale')
        timings['native_job_preflight']=time.monotonic()-phase
        expected_pairs=({(key,d) for key in keys for d in declared[key]} if declared is not None
            else {(key,d) for key in keys for d in ('ul','dl')})
        if (len(selected_jobs)!=len(expected_pairs)
                or {(j.get('binding',{}).get('sessionKey'),j.get('direction')) for j in selected_jobs}!=expected_pairs):
            raise ContractError('native_calibration_exact_duplex_jobs_required')
        current_bindings={r.get('sessionKey'):r for r in rows}
        if len(current_bindings)!=len(rows) or set(current_bindings)!=set(all_rates):
            raise ContractError('native_calibration_full_owned_cohort_missing')
        proof_fields=('sessionKey','supi','sessionId','smContextRef','upfEpoch','nativeUpfId',
                      'dnn','sst','sd','tun','ueIp','podUid','containerId','processEpoch')
        all_bindings={k:{f:v for f,v in row.items() if f in proof_fields} for k,row in current_bindings.items()}
        for job in jobs:
            key=job['binding']['sessionKey']
            if any(job['binding'].get(f)!=v for f,v in all_bindings[key].items()):
                raise ContractError('native_calibration_full_job_binding_changed')
            job['offered_mbps'], job['duration'] = all_rates[key][job['direction']]/1000, duration_seconds
        phase=time.monotonic();before = await asyncio.to_thread(self.native_api.active_inventory)
        timings['native_census_before']=time.monotonic()-phase
        self.last_observation['native_census_before']=before
        calibration_cohort(before,all_bindings)  # BEFORE any sender dispatch.
        binding = selected[0]
        matches = [r for r in before.get('sessions', ())
                   if r.get('supi') == binding.get('supi')
                   and native_session_id(r.get('sessionId')) == native_session_id(binding.get('sessionId'))
                   and r.get('smContextRef') == binding.get('smContextRef')]
        if before.get('complete') is not True or len(matches) != 1:
            raise ContractError('native_calibration_current_session_missing')
        row = matches[0]
        cohort=[r for r in before['sessions'] if r.get('upf_node_ip')==row.get('upf_node_ip')]
        if (v2 and {r.get('session_key') for r in cohort}!=keys or not v2 and len(cohort)!=1):
            raise ContractError('native_calibration_shared_nf_not_isolated')
        phase=time.monotonic();first = await asyncio.to_thread(self.nf_load_reader.sample, target_id)
        timings['native_nf_before']=time.monotonic()-phase
        self.last_observation['nf_samples']=[first]
        if v2 and (first_hardware['pod_uid']!=first['pod_uid']
                or not age_fresh(self.clock()-first_hardware['observed_at'], NO_SKEW_WINDOW)
                or not age_fresh(self.clock()-before['observed_at'], NO_SKEW_WINDOW)):
            raise ContractError('native_path_hardware_or_census_stale_before_measurement')
        # Shield and drain: cancelling a Python await cannot stop native work
        # already running in to_thread. Never return while a listener is owned.
        active = asyncio.gather(*(self.resources.sample(j) for j in jobs), return_exceptions=True)
        phase=time.monotonic()
        try:
            results = await asyncio.shield(active)
        except asyncio.CancelledError:
            while not active.done():
                try:
                    await asyncio.shield(active)
                except asyncio.CancelledError:
                    continue
            active.result()
            raise
        timings['receiver_parallel']=time.monotonic()-phase
        self.last_observation['receiver_windows']=[r for r in results if not isinstance(r,BaseException)]
        phase=time.monotonic();second = await asyncio.to_thread(self.nf_load_reader.sample, target_id)
        timings['native_nf_after']=time.monotonic()-phase
        self.last_observation['nf_samples'].append(second)
        phase=time.monotonic();after = await asyncio.to_thread(self.native_api.active_inventory)
        timings['native_census_after']=time.monotonic()-phase
        self.last_observation['native_census_after']=after
        if v2:
            second_hardware=await asyncio.to_thread(self.hardware_reader,target_id)
            if hardware_identity(first_hardware)!=hardware_identity(second_hardware):
                raise ContractError('native_path_hardware_changed')
        failures = [r for r in results if isinstance(r, BaseException)]
        if failures:
            raise ContractError('native_calibration_receiver_measurement_failed') from failures[0]
        evidence = {
            'schema':'cityverse.path-calibration/v1', 'profile_id':profile_id,
            'calibrated_at':self.clock(), 'target_id':target_id, 'native_node_ip':row['upf_node_ip'],
            'native_upf_id':row['upf_id'], 'upf_epoch':row['upfEpoch'],
            'dnn':row['dnn'], 's_nssai':f"{row['sst']}-{row['sd']}",
            'nf_fingerprint':nf_fingerprint(first), 'nf_samples':[first, second],
            'native_census_before':before, 'native_census_after':after,
            'receiver_windows':deepcopy([r for j,r in zip(jobs,results) if j in selected_jobs]),
            'runner_timings_seconds':{**timings,'total':time.monotonic()-began},
            'measurement_definition':'simultaneous independent UDP direction jobs; separate actual windows; achieved lower-bound budgets, not maximum capacity',
        }
        if v2:
            evidence.update(schema='cityverse.path-calibration/v2',hardware_proofs=[first_hardware,second_hardware],
                all_job_bindings=all_bindings,all_receiver_windows=deepcopy(results),
                load_shape={'session_keys':sorted(keys),'rates_kbps':{k:dict(rates_kbps) for k in keys},
                    'all_rates_kbps':all_rates,
                    'all_jobs_combined_kbps':combined,'combined_budget_kbps':functional_combined_budget_kbps,
                    'all_jobs_count':all_jobs_count})
            if declared is not None:
                evidence['schema']='cityverse.path-calibration/v3'
                evidence['load_shape']['directions_by_session']=declared
                evidence['load_shape']['rates_kbps']={k:dict(all_rates[k]) for k in keys}
            calibration_envelope(evidence)
        self.last_observation={'state':'collected_uncommissioned','evidence':evidence}
        return evidence

    def pin_receipt(self, evidence, evidence_file, *, valid_seconds=900, safety_factor=.9):
        """Write a concrete operator-chosen receipt, then validate before returning a profile.

        The caller must not configure a profile until this method succeeds.
        Output contains network measurement metadata and raw iperf reports, never
        AKA material or credentials. Existing evidence is never overwritten.
        """
        path = Path(evidence_file)
        if (not path.is_absolute() or path.exists() or path.is_symlink()
                or type(valid_seconds) is not int or not 1 <= valid_seconds <= 3600):
            raise ContractError('native_calibration_unique_absolute_receipt_required')
        raw = json.dumps(evidence, sort_keys=True, allow_nan=False).encode()
        if len(raw) > 8 * 1024 * 1024:
            raise ContractError('native_calibration_receipt_unbounded')
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, 'wb') as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        profile = PathCalibration(evidence['profile_id'], str(path), hashlib.sha256(raw).hexdigest(),
                                  evidence['calibrated_at'] + valid_seconds, safety_factor)
        profile.load(self.clock())
        return profile


async def capture_path_calibration(context, service, path_reader, *, target_id, intent_id, owner,
        output_private_directory, maximum_seconds=90, valid_seconds=900, safety_factor=.9,
        poll_seconds=.25, clock=time.time, monotonic=time.monotonic,directions_by_session=None):
    """Return an un-published typed profile over one genuinely NEW joint window.

    All native ports are read-only. The normal scenario owns its senders; this
    helper only waits for their next accepted, complete receiver receipt.
    """
    declared=direction_domain(directions_by_session) if directions_by_session is not None else None
    if (type(maximum_seconds) not in (int,float) or not math.isfinite(maximum_seconds)
            or not 1<=maximum_seconds<=120 or type(poll_seconds) not in (int,float)
            or not .01<=poll_seconds<=1 or not isinstance(target_id,str) or not target_id):
        raise ContractError('calibration_capture_bounds_invalid')
    directory=Path(output_private_directory)
    if (not directory.is_absolute() or directory.is_symlink() or not directory.is_dir()
            or directory.resolve()!=directory or os.name!='nt' and directory.stat().st_mode&0o077):
        raise ContractError('calibration_capture_private_directory_required')
    deadline=monotonic()+maximum_seconds
    def bounded():
        if monotonic()>=deadline:raise ContractError('calibration_capture_deadline_exceeded')
    binding=await invoke(service.repository.intent_scenario_attachment,intent_id,owner)
    if (not isinstance(binding,dict) or set(binding)!= {'roundId','generation','requestId','scenarioId'}
            or binding['scenarioId']!=binding['roundId'] or type(binding['generation']) is not int):
        raise ContractError('calibration_capture_city_attachment_required')
    async def scope():
        bounded()
        held=await invoke(service.repository.intent_scenario_attachment,intent_id,owner)
        if held!=binding:raise ContractError('calibration_capture_attachment_changed')
        async with service.scenario_adapter.attachment_guard(binding,owner) as proof:
            if proof.get('ready') is not True or proof.get('binding')!=binding:
                raise ContractError('calibration_capture_attachment_not_ready')
            raw=await invoke(context.round_ledger.queries.live_snapshot,binding['roundId'])
            body=await service.get(intent_id,owner)
        contract=ServiceIntent.from_dict({k:body[k] for k in ServiceIntent.__dataclass_fields__ if k in body})
        if not contract.is_active(clock()):raise ContractError('calibration_capture_intent_inactive')
        if (raw.get('schemaVersion')!=V2 or any(raw.get(k)!=binding[k] for k in ('roundId','generation','requestId'))
                or raw.get('stage') not in {'measuring_baseline','measuring_result'}
                or raw.get('executionOutcome') is not None or raw.get('cancelRequested')
                or any(a.get('kind')=='scenario_cancel_requested' for a in raw.get('actions',()))):
            raise ContractError('calibration_capture_round_changed')
        bounded()
        return raw,contract
    initial,contract=await scope()
    rows=initial.get('perSession')
    if not isinstance(rows,list) or not 1<=len(rows)<=500:
        raise ContractError('calibration_capture_session_cohort_missing')
    fields=set(IDENTITY_FIELDS)|{'sst','sd'}
    bindings={r.get('sessionKey'):{k:deepcopy(v) for k,v in r.items() if k in fields} for r in rows}
    if (len(bindings)!=len(rows) or any(not isinstance(k,str) or not k for k in bindings)
            or any(not set(IDENTITY_FIELDS)<=r.keys() for r in bindings.values())):
        raise ContractError('calibration_capture_full_identity_required')
    if declared is not None and set(declared)!=set(bindings):
        raise ContractError('calibration_capture_full_job_cohort_missing')
    selected=sorted(r['sessionKey'] for r in rows if r.get('upf')==target_id)
    if not 1<=len(selected)<=32:raise ContractError('calibration_capture_target_cohort_missing')
    revision=await invoke(path_reader.registry_revision)
    async def native_reads():
        bounded()
        pending=asyncio.gather(invoke(path_reader.api.active_inventory),
            invoke(path_reader.nf_load_reader.sample,target_id),invoke(path_reader.hardware_reader,target_id),
            return_exceptions=True)
        try:
            result=await asyncio.shield(pending)
        except asyncio.CancelledError:
            # Cancelling an await cannot stop an already running native GET.
            # Drain these bounded reads before releasing the capture port.
            while not pending.done():
                try:await asyncio.shield(pending)
                except asyncio.CancelledError:continue
            pending.result()
            raise
        if any(isinstance(value,BaseException) for value in result):
            raise ContractError('calibration_capture_native_read_unavailable')
        census,nf,hardware=result
        bounded()
        if any(not is_fresh(timestamp(r['observed_at']), clock(), NO_SKEW_WINDOW) for r in (census,nf,hardware)):
            raise ContractError('calibration_capture_native_proof_stale')
        calibration_cohort(census,bindings)
        return census,nf,hardware
    before,nf_before,hw_before=await native_reads()
    opening_finished=clock()
    row=next(r for r in before['sessions'] if r['session_key']==selected[0])
    target_native=[r for r in before['sessions'] if r.get('upf_node_ip')==row['upf_node_ip']]
    if {r['session_key'] for r in target_native}!=set(selected):
        raise ContractError('calibration_capture_target_not_isolated')
    chosen=None;active_pair=None;active_samples=[]
    async def passive_samples():
        for _ in range(32):
            bounded()
            worker=asyncio.create_task(invoke(path_reader.nf_load_reader.sample,target_id))
            try:value=await asyncio.shield(worker)
            except asyncio.CancelledError:
                while not worker.done():
                    try:await asyncio.shield(worker)
                    except asyncio.CancelledError:continue
                    except Exception:break
                if not worker.cancelled():worker.exception()
                raise
            bounded();active_samples.append(deepcopy(value))
            await asyncio.sleep(min(poll_seconds,max(0,deadline-monotonic())))
    sampler=asyncio.create_task(passive_samples())
    try:
        while chosen is None:
            bounded()
            raw=await invoke(context.round_ledger.queries.live_snapshot,binding['roundId'])
            if any(raw.get(k)!=initial.get(k) for k in ('roundId','requestId','generation','policyRevision','fixedPopulation')):
                raise ContractError('calibration_capture_round_changed')
            if raw.get('executionOutcome') is not None or raw.get('cancelRequested'):
                raise ContractError('calibration_capture_round_changed')
            for candidate in reversed(raw.get('actions',())):
                if (candidate.get('kind')!='traffic_window' or candidate.get('accepted') is not True
                        or candidate.get('installed') is not True or candidate.get('effectVerified') is not True
                        or candidate.get('failureDiagnostics') or candidate.get('cancelled')
                        or timestamp(candidate['requestedAt'])<opening_finished):continue
                reports=candidate.get('reports',[]);jobs=candidate.get('jobs',[])
                expected_count=sum(len(d) for d in declared.values()) if declared is not None else len(bindings)*2
                if len(reports)!=expected_count or len(jobs)!=len(reports):continue
                if all(timestamp(w['startedAt'])>=opening_finished for w in reports):
                    pair=active_counter_pair(active_samples,reports)
                    if pair is not None:chosen=deepcopy(candidate);active_pair=pair;break
            if chosen is None and sampler.done():
                await sampler
                raise ContractError('calibration_capture_active_counter_budget_exhausted')
            if chosen is None:await asyncio.sleep(min(poll_seconds,max(0,deadline-monotonic())))
    finally:
        sampler.cancel()
        while not sampler.done():
            try:await asyncio.shield(sampler)
            except asyncio.CancelledError:continue
            except Exception:break
        if not sampler.cancelled():
            error=sampler.exception()
            if error is not None:raise error
    after,nf_after,hw_after=await native_reads()
    closing,closing_contract=await scope()
    if (closing_contract!=contract or any(closing.get(k)!=initial.get(k)
            for k in ('roundId','requestId','generation','policyRevision','fixedPopulation'))
            or _session_scope(closing.get('perSession',[]))!=_session_scope(rows)):
        raise ContractError('calibration_capture_scope_changed')
    rates={}
    for job in chosen['jobs']:
        key=job.get('binding',{}).get('sessionKey');direction=job.get('direction')
        offered=job.get('offered_mbps');rate=offered*1000 if type(offered) in (int,float) else None
        if (key not in bindings or direction not in ('ul','dl') or direction in rates.setdefault(key,{})
                or type(rate) not in (int,float) or not math.isfinite(rate) or rate<=0 or int(rate)!=rate
                or any(job['binding'].get(k)!=v for k,v in bindings[key].items())):
            raise ContractError('calibration_capture_job_identity_or_rate_changed')
        rates[key][direction]=int(rate)
    if set(rates)!=set(bindings) or any(set(v)!=set(declared[k] if declared is not None else ('ul','dl')) for k,v in rates.items()):
        raise ContractError('calibration_capture_full_job_cohort_missing')
    combined=sum(v for values in rates.values() for v in values.values())
    if not 1<=combined<=8000:raise ContractError('calibration_capture_combined_budget_exceeded')
    evidence=dict(schema='cityverse.path-calibration/v2',profile_id='capture-'+uuid4().hex,
        calibrated_at=clock(),target_id=target_id,native_node_ip=row['upf_node_ip'],
        native_upf_id=row['upf_id'],upf_epoch=row['upfEpoch'],dnn=row['dnn'],s_nssai=f"{row['sst']}-{row['sd']}",
        nf_fingerprint=nf_fingerprint(nf_before),nf_samples=[nf_before,nf_after],
        wire_load_basis='native-interface-rx-active-duplex/v1',active_nf_samples=active_pair,
        native_census_before=before,native_census_after=after,hardware_proofs=[hw_before,hw_after],
        all_job_bindings=bindings,all_receiver_windows=chosen['reports'],
        receiver_windows=[w for w in chosen['reports'] if w['binding']['sessionKey'] in selected],
        load_shape=dict(session_keys=selected,rates_kbps={k:rates[k] for k in selected},all_rates_kbps=rates,
            all_jobs_combined_kbps=combined,combined_budget_kbps=8000,all_jobs_count=len(chosen['jobs'])),
        scenario_binding=deepcopy(binding),traffic_action_id=chosen['id'],
        scenario_sessions_before=deepcopy(rows),scenario_sessions_after=deepcopy(closing['perSession']),
        measurement_definition='existing owned scenario concurrent receiver window; achieved conservative budget, never maximum capacity')
    if declared is not None:
        evidence.update(schema='cityverse.path-calibration/v3',wire_load_basis='native-interface-rx-active-declared-directions/v1')
        evidence['load_shape']['directions_by_session']=declared
    calibration_envelope(evidence)
    bounded()
    runner=NativePathCalibrationRunner(None,None,None,clock=clock)
    profile=runner.pin_receipt(evidence,directory/('path-'+uuid4().hex+'.json'),
        valid_seconds=valid_seconds,safety_factor=safety_factor)
    return dict(profile=profile,expected_registry_revision=revision,scenario_binding=deepcopy(binding),
        traffic_action_id=chosen['id'],session_keys=tuple(selected),all_session_keys=tuple(sorted(bindings)))


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--receipt',required=True); parser.add_argument('--sha256',required=True)
    args=parser.parse_args(argv)
    print(json.dumps(load_capacity_receipt(args.receipt,args.sha256),sort_keys=True,allow_nan=False))


def _nf_campaign_intent_scope(port, current, value):
    """Current intent authority plus the original bounded campaign horizon.

    A managed intent has no time-window expiry. Its existing run binding is
    checked instead, while the command's absolute operation deadline remains.
    """
    require(current['revision'] == value['intent_revision'], 'intent_changed')
    deadline = value['deadline']
    require(type(deadline) in (int, float) and math.isfinite(deadline), 'deadline_invalid')
    service = port.service
    if current.get('validity_mode', 'time-window') == 'scenario-managed':
        intent = ServiceIntent.from_dict({k:v for k,v in current.items()
            if k in ServiceIntent.__dataclass_fields__})
        runner = getattr(service, 'scenario_iteration_runner', None)
        guard = getattr(runner, '_current_managed_intent', None)
        context = getattr(runner, 'context', None)
        require(context is not None and callable(guard), 'managed_campaign_authority_not_configured')
        binding = value['scenario_binding']
        run = intent.managed_run
        require(intent.intent_id == value['intent_id'] and run.owner == port.owner
            and (run.scenario_run_id, run.traffic_request_id, run.generation) ==
                (binding['roundId'], binding['requestId'], binding['generation']),
            'managed_campaign_binding_changed')
        guard(intent)
    else:
        require(current.get('validity_mode', 'time-window') == 'time-window', 'intent_changed')
        until = current['valid_until']
        require(type(until) in (int, float) and math.isfinite(until), 'intent_changed')
        deadline = min(deadline, until)
        context = service.scenario_adapter.context
    require(service.clock() < deadline, 'intent_changed')
    return context, deadline


async def capture_nf_capacity(port,value):
    validate_payload(value)  # Invalid points/expiry dispatch ZERO native IO.
    service=port.service
    directory=port.directory/('nf-campaign-'+value['campaign_id'])
    if directory.exists():
        path=directory/'campaign.json'
        require(not path.is_symlink() and path.is_file() and path.stat().st_size<=2*1024*1024,'existing_campaign_unknown')
        record=json.loads(path.read_bytes())
        require(record['campaign_id']==value['campaign_id'] and
            record['scope'].get('approval_sha256')==digest(value),'campaign_approval_changed')
        return dict(campaign_id=record['campaign_id'],state=record['state'],
            cleanup_verified=record.get('cleanup_verified') is True,receipt_sha256=record.get('receipt_sha256'),
            replay=True,native_execution_verified=False)
    remaining=value['deadline']-service.clock()
    require(0<remaining<=600,'deadline_invalid')
    current=await service.get(value['intent_id'],port.owner);port._quiescent(current)
    context,horizon=_nf_campaign_intent_scope(port,current,value)
    resources=context.round_coordinator.resources
    require(port.path_reader is not None and value['target_id'] in port.targets
        and resources.traffic_execution.continuous_directory and callable(resources.traffic_execution.continuous_server_stream_factory),'not_configured')
    binding=await invoke(service.repository.intent_scenario_attachment,value['intent_id'],port.owner)
    require(binding==value['scenario_binding'],'attachment_changed')
    from backend.onprem.domain.intents.attachment_contracts import validate_binding
    validate_binding(binding)
    # Execution and restoration share ONE original bounded horizon. Reserve
    # restoration up front; never extend on timeout or reset per point.
    budget=NativeDeadline.at(horizon,clock=service.clock)
    load_budget=getattr(port.path_reader.nf_load_reader,'maximum_sample',10)
    hardware_budget=getattr(port.path_reader.hardware_reader,'maximum_read_seconds',8)
    # Both cgroup brackets, two native counters/hardware/census closing reads.
    # This reserve is conservative admission, not a claimed duration guarantee;
    # every actual IO is still clamped by the original wall+monotonic horizon.
    per_point_native_budget=2*hardware_budget+2*load_budget+20
    require(budget.remaining()>=len(value['points'])*(value['duration_seconds']+per_point_native_budget)+30,'insufficient_budget')
    directory.mkdir(mode=0o700,exist_ok=False)
    async with service.scenario_adapter.attachment_guard(binding,port.owner):
        with deadline_scope(budget):
            snapshot=await invoke(context.round_ledger.queries.live_snapshot,binding['roundId'])
            require(all(snapshot.get(k)==v for k,v in binding.items() if k!='scenarioId'),'round_changed')
            jobs=await resources.traffic_jobs(snapshot)
            keys={j['binding']['sessionKey'] for j in jobs}
            declared=direction_domain(value['directions_by_session']) if 'directions_by_session' in value else None
            expected={(k,d) for k in keys for d in (declared.get(k,()) if declared is not None else ('ul','dl'))}
            require(1<=len(keys)<=32 and (declared is None or set(declared)==keys)
                and len(jobs)==len(expected) and {job_key(j) for j in jobs}==expected
                and all(j['binding'].get('upf')==value['target_id'] for j in jobs),'isolated_full_cohort_required')
            require(all(sum(p[d] for _,d in expected)<=8000 for p in value['points']),'combined_budget_exceeded')
            scope=dict(binding=binding,population_revision=snapshot['populationRevision'],intent_revision=current['revision'],
                jobs_sha256=digest([plain(j) for j in jobs]),deadline=budget.wall_deadline,
                approval_sha256=digest(value),per_point_native_budget_seconds=per_point_native_budget)
            journal=CampaignJournal(resources.traffic_execution.continuous_directory,directory,value['campaign_id'],scope)
            lease_owner='nf-campaign:'+value['campaign_id']
            lease_scopes=['intent:'+value['intent_id'],'resource:'+value['target_id'],
                'resource:'+port.path_reader.nf_load_reader.targets[value['target_id']]['pod'],
                *('session:'+k for k in keys)]
            await invoke(service.repository.acquire,lease_owner,lease_scopes,
                intent_id=value['intent_id'],shared_scopes=lease_scopes)
            journal.update('claimed',lease_owner=lease_owner,lease_scopes=lease_scopes)
            while getattr(resources.traffic_execution, '_nf_campaign_samples',0):await asyncio.sleep(min(.1,remaining_timeout(.1)))
            await asyncio.wait_for(resources.traffic_execution._continuous_lock.acquire(),remaining_timeout(10))
            flows=None
            try:
                require(not getattr(resources.traffic_execution, '_continuous_reservations',None)
                    and not getattr(resources.traffic_execution, '_continuous_stopping',False)
                    and not getattr(resources.traffic_execution, '_nf_campaign_samples',0),'unresolved_owner')
                def check():
                    cancel=getattr(resources,'request_cancel_check',None)
                    if callable(cancel):cancel()
                    require(all(resources._owns_round_fence(j['roundFence']) for j in jobs),'ownership_changed')
                    actual=service.repository.get(value['intent_id'],port.owner)
                    active_context,_=_nf_campaign_intent_scope(port,actual,value)
                    require(active_context is context, 'intent_changed')
                    active=context.round_ledger.queries.live_snapshot(binding['roundId'])
                    require(all(active.get(k)==binding[k] for k in ('roundId','generation','requestId'))
                        and active.get('populationRevision')==scope['population_revision'],'population_changed')
                    record=journal.read();require(record['state']!='unknown','unresolved_owner')
                flows=CampaignFlows(resources,resources.service_routes,journal,check)
                await flows.claim_original(jobs)
                path=NativePathCalibrationRunner(flows,port.path_reader.api,port.path_reader.nf_load_reader,
                    hardware_reader=port.path_reader.hardware_reader,clock=service.clock)
                runner=NativeNfCapacityCalibrationRunner(CampaignPathRunner(path,flows),
                    NativeNfResourceReader(port.path_reader.nf_load_reader,clock=service.clock),clock=service.clock)
                async def finalize():
                    # Reserved restoration uses the ORIGINAL absolute horizon,
                    # not a new timeout measured after point collection expires.
                    with deadline_scope(budget,independent=True):await flows.restore()
                    require(journal.read().get('cleanup_verified') is True,'restoration_unknown')
                    with deadline_scope(budget,independent=True):remaining_timeout(.01)
                    return str(journal.path)
                async def seal(sha):journal.update('completed',receipt_sha256=sha)
                async def cleanup():
                    with deadline_scope(budget,independent=True):await flows.cleanup_point()
                points_budget=NativeDeadline.at(budget.wall_deadline-30,clock=service.clock)
                with deadline_scope(points_budget):
                    result=await runner.run(snapshot,profile_id='nf-'+value['campaign_id'],target_id=value['target_id'],
                        traffic_profile=value['traffic_profile'],points=value['points'],output_directory=directory,
                        target_session_keys=sorted(keys),duration_seconds=value['duration_seconds'],valid_seconds=value['valid_seconds'],
                        cleanup_point=cleanup,before_finalize=finalize,after_write=seal,
                        **({'directions_by_session':declared} if declared is not None else {}))
                await invoke(service.repository.release_leases,lease_owner)
                journal.owner.unlink()
                return dict(profile_id=result['capacity_profile']['profile_id'],receipt=str(directory/'nf-capacity.json'),
                    sha256=result['evidence_sha256'],cleanup_verified=True,native_execution_verified=False)
            except BaseException:
                # No second launch, blind cleanup, or auto-clear after uncertainty.
                journal.update('unknown',cleanup_verified=False)
                raise
            finally:resources.traffic_execution._continuous_lock.release()
