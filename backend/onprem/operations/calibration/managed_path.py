"""Commission the measured capacity of an already-running, locally owned city demand flow."""
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh
import asyncio
from copy import deepcopy
import logging
from pathlib import Path
import time
from uuid import uuid4

from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX
from backend.onprem.runtime.traffic.interval_evidence import closed_interval_trace
from backend.onprem.core.errors import ContractError
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.capacity.path_calibration import (
    MANAGED_WIRE_TRIAL_PAUSE,
    calibration_cohort,
    contiguous_calibration_windows,
    nf_fingerprint,
)
from backend.onprem.operations.calibration.nf import NativePathCalibrationRunner


async def capture_managed_path_calibration(context, *, round_id, owner, target_id, output_private_directory,
                                          valid_for_seconds=900):
    if type(valid_for_seconds) is not int or not 1 <= valid_for_seconds <= 3600:
        raise ContractError('calibration_capture_validity_out_of_range')
    directory = Path(output_private_directory)
    if (not directory.is_absolute() or directory.resolve()!=directory or not directory.is_dir()
            or directory.stat().st_mode & 0o077):
        raise ContractError('calibration_capture_private_directory_required')
    reader = context.intent_path_capacity_reader
    observer = context.intent_service.observer
    authority = context.round_ledger.authority
    deadline = time.time()+context.intent_service.scenario_iteration_runner.policy['observationTimeoutSeconds']

    async def scope():
        current,raw = await invoke(authority.iteration_context,round_id,owner)
        if (time.time()>=deadline or not raw['requestId'].startswith(CITY_START_REQUEST_PREFIX)
                or raw.get('applicationHandoff') or raw.get('cleanupStatus')!='not-started'
                or current.get('state') not in {'baseline_measuring','optimizing'}
                or (current.get('controlReceipt') or {}).get('nativeIntentBinding')):
            raise ContractError('calibration_capture_pre_ai_workload_required')
        return current,raw

    async def native_reads():
        results=await asyncio.gather(invoke(reader.api.active_inventory),
            invoke(reader.nf_load_reader.sample,target_id),invoke(reader.hardware_reader,target_id),
            return_exceptions=True)
        for source,value in zip(('smf','nf','hardware'),results,strict=True):
            if isinstance(value,BaseException):
                logging.getLogger(__name__).warning('calibration_source_refused source=%s type=%s',
                    source,type(value).__name__)
                raise ContractError('calibration_capture_native_read_unavailable') from value
        if not all(age_fresh(time.time()-r['observed_at'], NO_SKEW_WINDOW) for r in results):
            raise ContractError('calibration_capture_native_proof_stale')
        return results

    initial,raw=await scope()
    demands=raw['startupReceipt']['demands']
    if not 1<=len(demands)<=32 or any(d['state']!='traffic-active' or len(d['workloadReports'])!=1 for d in demands):
        raise ContractError('calibration_capture_full_job_cohort_missing')
    originals=[d['workloadReports'][0] for d in demands]
    bindings={r['binding']['sessionKey']:r['binding'] for r in originals}
    if len(bindings)!=len(demands) or any(b['upf']!=target_id for b in bindings.values()):
        raise ContractError('calibration_capture_target_not_isolated')
    revision=await invoke(reader.registry_revision)
    # Qualify the entire city first. A large city can take minutes. Kernel
    # counter reads for the actual calibration only bracket its measured bins.
    closed=await observer._refresh_owned_city_workload(context,raw,owner,deadline=deadline,
        not_before=time.time(),with_routes=True)
    current,updated=await scope()
    _,rows=await invoke(observer._city_workload_rows,updated,closed_windows=closed)
    if (initial!=current or updated['startupReceipt']!=raw['startupReceipt']
            or updated['sequence']!=raw['sequence']+1):
        raise ContractError('calibration_capture_scope_changed')
    sessions=[observer.city_session_binding(*r) for r in rows]
    runtime=context.round_coordinator.resources.traffic_execution
    await invoke(reader.nf_load_reader.collect)
    before,nf_before,hw_before=await native_reads()
    opening=calibration_cohort(before,bindings)
    cutoff=time.time()
    # Fix the sampling schedule before observing the rates. Include every
    # adjacent counter span and require real dual-end bins inside each one.
    await asyncio.sleep(11)
    samples=[]
    for index in range(4):
        if time.time()>=deadline:
            raise ContractError('calibration_capture_deadline_exceeded')
        if index:
            await asyncio.sleep(MANAGED_WIRE_TRIAL_PAUSE)
        samples.append(await invoke(reader.nf_load_reader.sample,target_id))
    trace=None
    selection_deadline=min(deadline,time.time()+20)
    while time.time()<selection_deadline:
        chosen={}
        selected_at=time.time()
        for demand_id,(handle,original,route) in closed.items():
            key=(original['binding']['sessionKey'],original['direction'])
            if (runtime._continuous_jobs.get(key) is not handle or handle.stop_event.is_set()
                    or handle.claim.data['job_id']!=original['nativeJobId']):
                raise ContractError('typed_workload_process_changed')
            report=runtime._continuous_report(handle.job,handle,cutoff=selected_at,not_before=cutoff,commit=False)
            if report is None:
                break
            if (report['flow_id']!=original['flow_id'] or report['nativeJobId']!=original['nativeJobId']
                    or report['binding']!=original['binding'] or report['nativeProcesses']!=original['nativeProcesses']
                    or report['serviceRoute']!=original['serviceRoute']):
                raise ContractError('typed_workload_process_changed')
            chosen[demand_id]=(handle,report,route)
        if len(chosen)==len(closed):
            for number in range(3,25):
                candidate=closed_interval_trace(chosen,number)
                if candidate is None or any(flow['streams'][role][0]['source_start_lower']<cutoff
                       for flow in candidate['streams'] for role in ('client','server')):
                    break
                if (candidate['common_coverage_start']<=samples[0]['sampling_started_at']
                        and candidate['common_coverage_end']>=samples[-1]['sampling_finished_at']):
                    trace=candidate
                    break
        if trace is not None:
            break
        await asyncio.sleep(.25)
    if trace is None:
        raise ContractError('calibration_capture_active_counter_coverage_missing')
    reports=contiguous_calibration_windows(trace,cutoff=cutoff,deadline=selected_at,wire_series=True)
    after,nf_after,hw_after=await native_reads()
    if (opening!=calibration_cohort(after,bindings) or await scope()!=(current,updated)
            or any(r['binding']!=bindings[r['binding']['sessionKey']] for r in reports)):
        raise ContractError('calibration_capture_scope_changed')
    rates={}
    for demand,_,report,key,_ in rows:
        if demand.traffic_bps%1000:
            raise ContractError('calibration_capture_job_identity_or_rate_changed')
        rates[key.token]={report['direction']:demand.traffic_bps//1000}
    native=next(iter(opening.values()))
    evidence=dict(schema='cityverse.path-calibration/v4',profile_id='managed-'+uuid4().hex,
        calibrated_at=time.time(),target_id=target_id,native_node_ip=native['upf_node_ip'],
        native_upf_id=native['upf_id'],upf_epoch=native['upfEpoch'],dnn=native['dnn'],
        s_nssai=f"{native['sst']}-{native['sd']}",nf_fingerprint=nf_fingerprint(nf_before),
        nf_samples=[nf_before,nf_after],active_nf_samples=samples,
        wire_load_basis='native-interface-rx-consecutive-trials/v1',
        native_census_before=before,native_census_after=after,hardware_proofs=[hw_before,hw_after],
        all_job_bindings=bindings,all_receiver_windows=reports,receiver_windows=reports,native_trace=trace,
        load_shape=dict(session_keys=sorted(rates),rates_kbps=rates,all_rates_kbps=deepcopy(rates),
            all_jobs_combined_kbps=sum(sum(v.values()) for v in rates.values()),
            combined_budget_kbps=8000,all_jobs_count=len(rates),directions_by_session={k:list(v) for k,v in rates.items()}),
        scenario_binding={k:updated[k] for k in ('roundId','requestId','generation','cityScenarioDefinitionDigest')},
        workload_observation_ref=updated['workloadObservations'][-1]['evidenceRef'])
    profile=await invoke(NativePathCalibrationRunner(None,None,None).pin_receipt,evidence,
        directory/(evidence['profile_id']+'.json'),valid_seconds=valid_for_seconds)
    holdout=await invoke(reader.nf_load_reader.calibration_holdout,target_id)
    if await scope()!=(current,updated):
        raise ContractError('calibration_capture_scope_changed')
    revision=await invoke(reader._publish_calibration,profile,sessions,expected_registry_revision=revision,
        nf_observations=holdout)
    if await scope()!=(current,updated):
        raise ContractError('calibration_capture_scope_changed')
    return dict(profile_id=profile.profile_id,evidence_sha256=profile.evidence_sha256,
        session_keys=sorted(bindings),registry_revision=revision,valid_until=profile.valid_until)
