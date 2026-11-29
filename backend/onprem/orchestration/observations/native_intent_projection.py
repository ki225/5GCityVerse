"""Project bounded native session and traffic evidence for current intent reads."""
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh, clamp_max_age
import math
import time
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from contextvars import copy_context
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import timestamp


def _current_sender_interval(handle, report, *, clock, maximum_age):
    def require(ok, code):
        if not ok:
            raise ContractError(code)
    direction, binding = report['direction'], report['binding']
    # Capacity admission needs a live offered rate. Its path, NF and
    # actual received calibration have separate native evidence.
    client = handle.confirm_managed(absent=False, deadline=time.monotonic()+10)
    role = 'client' if direction == 'ul' else 'server'
    with handle.collector.lock:
        require(not handle.collector.failure and not handle.collector.pending_reads
                and not handle.stop_event.is_set() and handle.collector.intervals[role]
                and handle.collector.native_processes == report['nativeProcesses']
                and client == report['nativeProcesses']['client'], 'typed_workload_process_changed')
        interval = deepcopy(handle.collector.intervals[role][-1])
    checked_at = clock()
    require(interval.get('binding') == binding and interval.get('direction') == direction
            and interval.get('role') == role and interval.get('sender') is True
            and interval.get('job_id') == report['nativeJobId']
            and interval.get('route') == handle.job['serviceRoute'] == report['serviceRoute']
            and interval.get('server_pod_uid') == handle.job['receiver_uid'] == report['receiverPodUid']
            and interval.get('ue_pod_uid') == binding['podUid']
            and interval.get('round_fence') == {k:handle.job['roundFence'].get(k)
                for k in ('roundId','generation','populationRevision')}
            and interval.get('source_clock_verified') is True
            and interval.get('source') == 'native-iperf3-json-stream'
            and report['flow_id'] == str(interval.get('cookie'))+':'+direction
            and interval['source_start'] < interval['source_end'] <= checked_at
            and 0 <= checked_at-interval['source_end'] <= clamp_max_age(maximum_age)
            and math.isfinite(interval['bits_per_second']) and interval['bits_per_second'] > 0
            and interval['bytes'] > 0, 'typed_workload_sender_interval_invalid')
    return interval


def _current_workload_rates(runtime, demand, key, direction, report, route, *, clock, maximum_age):
    from datetime import datetime, timezone
    from backend.onprem.intents.observability.metrics import _native_rate_windows
    from backend.onprem.runtime.traffic.interval_evidence import closed_interval_trace
    handle=runtime._continuous_jobs.get((key.token,direction))
    if handle is None or handle.claim.data['job_id']!=report['nativeJobId'] or handle.stop_event.is_set():
        raise ContractError('typed_workload_process_changed')
    # Read current traffic after the separate NF/capacity sampling.
    # Bracket the selected raw bins with both original live process identities.
    cutoff=clock()
    deadline=time.monotonic()+10
    with ThreadPoolExecutor(max_workers=1) as pool:
        client=pool.submit(copy_context().run,handle.confirm_managed,absent=False,deadline=deadline)
        server=handle.server_stream._identity(deadline)
        if {'client':client.result(),'server':server}!=report['nativeProcesses']:
            raise ContractError('typed_workload_process_changed')
    role=report['receiverInterval']['role']
    with handle.collector.lock:
        ends=[r['source_end_upper'] for r in reversed(handle.collector.intervals[role])
              if cutoff-clamp_max_age(maximum_age)<=r['source_end_upper']<=cutoff]
    for upper in (cutoff,*ends):
        sample=runtime._continuous_report(handle.job,handle,cutoff=upper,commit=False)
        if sample is not None:
            break
    if not sample or any(sample.get(k)!=report.get(k) for k in ('binding','nativeJobId','nativeProcesses',
            'serviceRoute','receiverPodUid','port','endpoint','flow_id','direction','offeredTargetMbps')):
        raise ContractError('typed_workload_process_changed')
    checked=clock()
    if any(not 0<=checked-sample[k]['source_end']<=clamp_max_age(maximum_age)
           for k in ('receiverInterval','senderInterval')):
        raise ContractError('typed_workload_interval_invalid')
    trace=closed_interval_trace({demand.demand_id:(handle,sample,route)})
    if trace is None:
        raise ContractError('native_rate_window_incomplete')
    return _native_rate_windows(dict(sample,nativeRateTrace=trace),datetime.fromtimestamp(checked,timezone.utc))


def typed_native_cohorts(reader,bindings,*,clock):
    """Complete native census joined to commissioned UPFs, never selected UEs."""
    api=getattr(reader,'api',None)
    if not callable(getattr(api,'active_inventory',None)):
        return ()  # No native proof: quality source remains explicitly unknown.
    from backend.onprem.domain.capacity.path_calibration import calibration_cohort, native_session_id
    scope=reader.current_upfs.proof() if getattr(reader,'current_upfs',None) is not None else None
    upfs=scope.bindings() if scope is not None else reader.upfs
    census=api.active_inventory()
    now=clock()
    if scope is not None:scope.validate_census(census)
    if (type(census.get('observed_at')) not in (int,float)
            or not age_fresh(now-census['observed_at'], NO_SKEW_WINDOW)):
        raise ContractError('typed_workload_native_cohort_stale')
    # Validate every actual native PDU, including idle/non-demand sessions. A
    # workload subset must never shrink the NF's certified shared cohort.
    native_bindings={r.get('session_key'):dict(sessionKey=r.get('session_key'),supi=r.get('supi'),
        sessionId=r.get('sessionId'),smContextRef=r.get('smContextRef')) for r in census.get('sessions',())}
    rows=calibration_cohort(census,native_bindings)
    if not set(bindings)<=set(rows):raise ContractError('typed_workload_native_cohort_changed')
    for key,binding in bindings.items():
        native=rows[key]
        if (binding.get('sessionKey')!=key or binding.get('supi')!=native['supi']
                or native_session_id(binding.get('sessionId'))!=native_session_id(native['sessionId'])
                or binding.get('smContextRef')!=native['smContextRef']):
            raise ContractError('typed_workload_native_cohort_changed')
    cohorts={target:[] for target in upfs}
    for key,native in rows.items():
        targets=[target for target,value in upfs.items() if value.get('native_node_ip')==native['upf_node_ip']]
        if not targets:
            if key in bindings:raise ContractError('typed_workload_native_cohort_path_changed')
            continue  # Not a commissioned city NF; never assign it a guessed alias.
        if len(targets)!=1:raise ContractError('typed_workload_native_cohort_path_changed')
        target=targets[0];commissioned=upfs[target]
        paths=[p for p in census.get('upfs',()) if p.get('node_ip')==native['upf_node_ip']]
        if ((key in bindings and bindings[key].get('upf')!=target)
                or commissioned.get('native_node_ip')!=native['upf_node_ip']
                or commissioned.get('native_upf_id',native['upf_id'])!=native['upf_id']
                or len(paths)!=1 or paths[0].get('upf_id')!=native['upf_id']
                or paths[0].get('upf_epoch')!=native['upfEpoch']
                or not census['observed_at']<=timestamp(paths[0]['observed_at'])<=now):
            raise ContractError('typed_workload_native_cohort_path_changed')
        cohorts[target].append(key)
    if scope is not None:scope.finish()
    return tuple((target,tuple(sorted(keys))) for target,keys in sorted(cohorts.items()))


def spatial_assumption_ref(context):
    """Commit decision scope while retaining capture clocks in raw evidence.

    These exact RAN receipt timestamps change on each genuine read. They grant
    freshness only through native validation, never a new attachment identity.
    Every other field, including all identities and other timestamps, remains
    committed. This is not a recursive metadata/clock filter.
    """
    from backend.onprem.domain.intents.contracts import compact_json_digest as _digest
    semantic = deepcopy(context)
    spatial = semantic.get('spatial_demand')
    if isinstance(spatial,dict):
        spatial.pop('observedAt',None)
        bindings = spatial.get('actualBindings')
        if isinstance(bindings,list):
            for binding in bindings:
                if isinstance(binding,dict):
                    binding.pop('observedAt',None)
    return _digest(semantic)

from backend.onprem.domain.intents.contracts import (
    CITY_START_REQUEST_PREFIX,
    spaced_json_digest,
    SessionBinding,
    SessionKey,
    FlowBinding,
    finite,
)
from dataclasses import asdict
from backend.onprem.domain.evidence.observations import Metric, ObservationSnapshot
from backend.onprem.domain.intents.scope import MembershipResolver
from backend.onprem.domain.evidence.sessions import V2, IDENTITY_FIELDS, canonical_session_key, session_rows


class _NativeIntentProjectionMixin:
    def _normalize_city_workload(self, raw, intent, definition, rows):
        import msgspec
        from backend.onprem.domain.intents.contracts import compact_json_digest
        from backend.onprem.domain.evidence.observations import missing_measurements
        sessions, metrics, paths = [], [], []
        for demand, row, report, key, route in rows:
            sessions.append(self.city_session_binding(demand,row,report,key,route))
            paths.append({k:v for k,v in route.items() if k != 'observed_at'})
        declaration=dict(schemaVersion='cityverse.typed-workload-declaration/v1',
            scenarioRunId=raw['roundId'],definitionDigest=raw['cityScenarioDefinitionDigest'],
            directions={r[3].token:[r[2]['direction']] for r in rows})
        spatial = dict(source='typed-native-scenario-workload', scenario=msgspec.to_builtins(definition),
            startupReceipt=deepcopy(raw['startupReceipt']),workloadDeclaration=declaration)
        revision = compact_json_digest([raw['roundId'],raw['generation'],raw['cityScenarioDefinitionDigest'],paths])
        # Each input interval was checked for freshness at the start of the
        # read, before the native process and route were revalidated.
        managed = intent is not None and intent.validity_mode == 'scenario-managed'
        capacities, versions, missing, target_measurements = (), (), [], ()
        bindings = {row[3].token: row[2]['binding'] for row in rows}
        with ThreadPoolExecutor(max_workers=1) as workers:
            cohorts = workers.submit(copy_context().run, typed_native_cohorts,
                self.session_binding_reader, bindings, clock=self.clock)
            from backend.onprem.intents.observations.nf_load import NativeNfLoadReader
            sample_options = {'initialize_pair':True} if managed and isinstance(self.nf_load_reader,NativeNfLoadReader) else {}
            native_load = self.nf_load_reader.collect(**sample_options) if self.nf_load_reader is not None else None
            if self.resource_telemetry is not None:
                from backend.onprem.intents.observations.nf_load import NativeResourceTelemetry
                options = ({'nf_observations':{r['target_id']:r for r in native_load.get('observations',())}}
                    if native_load is not None and isinstance(self.resource_telemetry,NativeResourceTelemetry) else {})
                telemetry=self.resource_telemetry.collect(tuple(sessions),(),**options)
                metrics.extend(telemetry['metrics'])
                capacities=tuple(sorted(telemetry['available_resources'].items()))
                versions=tuple(sorted(telemetry['target_versions'].items()))
                missing.extend(telemetry.get('missing',()))
                # Private server data, not a model/client grant. The collector has
                # inspected these exact Pods; never infer an alias from equal RVs.
                if type(self.resource_telemetry) is NativeResourceTelemetry:
                    context=self.ports.city_scenario_context()
                    spatial['nativePathCalibrations'] = deepcopy(telemetry.get('path_calibrations', {}))
                    spatial['nativeTargetBindings']=dict(
                        cityId=context.bootstrap_commission.city.definition.city_id,
                        configRevision=definition.config_revision,scenarioRunId=definition.scenario_run_id,
                        scenarioRevision=definition.scenario_revision,trafficRequestId=raw['requestId'],
                        targets=deepcopy(telemetry.get('target_identities',{})))
            if native_load is not None:
                metrics.extend(native_load['metrics'])
                missing.extend(native_load.get('missing',()))
                # Membership is certified by the exact native counter reader, not
                # inferred from workload requests or whichever metrics happened to
                # arrive. Missing counter pairs retain missing values, never zero.
                target_measurements = tuple(native_load['target_measurement_ids'])
            native_cohorts = cohorts.result()
        workload_metrics = []
        for demand,row,report,key,route in rows:
            direction=report['direction']
            rates=None
            if managed and raw['requestId'].startswith(CITY_START_REQUEST_PREFIX):
                runtime=self.ports.city_scenario_context().round_coordinator.resources.traffic_execution
                rates=_current_workload_rates(runtime, demand, key, direction, report, route,
                                             clock=self.clock, maximum_age=self.maximum_age)
            for suffix,side in (('_throughput','receiver'),('_received_bps','receiver'),('_offered_bps','sender')):
                interval=report[side+'Interval']
                start,end,value=interval['source_start'],interval['source_end'],interval['bits_per_second']
                if rates is not None:
                    start,end,value,_=rates[side]
                workload_metrics.append(Metric(direction+suffix,value,'bps','native-iperf3-'+side,end,end-start,key.token))
        at=min(m.observed_at for m in workload_metrics)
        metrics=workload_metrics+metrics
        infrastructure=getattr(self.ports.city_scenario_context(),'city_infrastructure',None)
        policy=getattr(infrastructure,'policy',None)
        if policy is not None and not infrastructure.configuration_error:
            aliases={r['manifest_entry_id']:r['resource_id'] for r in policy.targets
                if r['kind']=='upf' and r['management_mode']=='bootstrap'}
            spatial['nativeSessionTargetIds']={target:aliases[target] for target,keys in native_cohorts
                if keys and target in aliases}
        revision=compact_json_digest([revision,versions,spatial.get('nativeTargetBindings')])
        if not (type(at) in (int,float) and math.isfinite(at) and at <= self.clock()
                if managed else 0 <= self.clock()-at <= clamp_max_age(self.maximum_age)):
            raise ContractError('observation_stale')
        return ObservationSnapshot(compact_json_digest([revision,[asdict(m) for m in metrics]]), at, revision,
            tuple(sessions), tuple(metrics), capacities, target_versions=versions,
            target_measurement_ids=target_measurements, maximum_age_seconds=clamp_max_age(self.maximum_age),
            native_target_session_keys=native_cohorts,
            traffic_request_id=raw['requestId'], spatial_context=spatial,
            spatial_context_ref=spatial_assumption_ref(spatial), demand_revision=compact_json_digest(msgspec.to_builtins(definition)),
            cohort_digest=compact_json_digest(sorted(s.key.token for s in sessions)),
            path_bindings_ref=compact_json_digest(paths), path_evidence=tuple(paths),
            offered_load_ref=compact_json_digest([(r[0].demand_id,r[2]['direction'],r[2]['offeredTargetMbps']) for r in rows]),
            measurement_requests=missing_measurements(sessions,metrics,missing,workload_directions=declaration['directions']))

    @staticmethod
    def _receiver_native_scope(raw):
        from backend.onprem.domain.scenarios.readiness import observation_job_scopes
        if (raw.get('stage') in {'cleaning','completed'} or raw.get('executionOutcome') is not None
                or raw.get('cancelRequested') is True
                or any(a.get('kind')=='scenario_cancel_requested' for a in raw.get('actions',()))):
            raise ContractError('native_observation_scope_changed')
        if raw.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
            return dict(authority={k:deepcopy(raw.get(k)) for k in ('schemaVersion','roundId','requestId',
                'generation','cityScenarioDefinitionDigest','allocationId','demandId')},
                demands=[{k:deepcopy(row.get(k)) for k in ('demandId','ueId','state','sessionKey',
                    'applicationInstanceId','trafficRunIds')} for row in raw['startupReceipt']['demands']],
                jobs=[dict(binding=deepcopy(report['binding']),route={k:v for k,v in report['serviceRoute'].items()
                    if k != 'observed_at'},jobId=report['nativeJobId'],direction=report['direction'])
                    for row in raw['startupReceipt']['demands'] for report in row.get('workloadReports',())])
        rows=[]
        for row in session_rows(raw):
            value=deepcopy(row)
            proof=value.get('proof',{})
            proof.pop('observedAt',None)
            if isinstance(proof.get('spatialRan'),dict):proof['spatialRan'].pop('observedAt',None)
            rows.append(value)
        return dict(authority={key:deepcopy(raw.get(key)) for key in ('roundId','requestId','generation',
                'schemaVersion','populationRevision','policyRevision','fixedPopulation','fleetLease','allocation',
                'trafficMode','workload','resolvedRequirements')},
            sessions=sorted(rows,key=lambda row:row['sessionKey']),
            jobs=observation_job_scopes(raw),
            geography=spatial_assumption_ref({'spatial_demand':raw.get('spatialDemand')}))

    def _empty_population(self, raw):
        """A current native absence proof is independent of receiver windows."""
        marker = raw['nativeEmptyPopulation']
        if (raw.get('devices') != [] or raw.get('perSession') != []
                or not isinstance(marker, dict) or not callable(self.empty_population_reader)):
            raise ContractError('native_empty_population_proof_unavailable')
        try:
            proof = self.empty_population_reader(raw)
            identity = ('source', 'generation', 'populationRevision', 'operationId', 'deltaId', 'deltaVersion')
            if (not isinstance(proof, dict) or proof.get('source') != 'native-owned-empty-population/v1'
                    or proof.get('roundId') != raw.get('roundId')
                    or any(proof.get(k) != marker.get(k) for k in identity)
                    or any(type(proof.get(k)) is not int for k in ('generation', 'populationRevision'))
                    or proof['generation'] != raw.get('generation')
                    or proof['populationRevision'] != raw.get('populationRevision')
                    or any(not isinstance(proof.get(k), str) or not proof[k]
                           for k in ('operationId', 'deltaId', 'deltaVersion'))):
                raise ValueError('Empty population identity changed')
            tombstones = proof.get('tombstones')
            if (not isinstance(tombstones, list) or not 1 <= len(tombstones) <= 100
                    or tombstones != marker.get('tombstones')):
                raise ValueError('Empty population removal identity changed')
            fields = {'deviceId', 'supi', 'podIndex', 'nativeAbsent', 'podAbsent'}
            for row in tombstones:
                if (not isinstance(row, dict) or set(row) != fields
                        or any(not isinstance(row[k], str) or not row[k] for k in ('deviceId', 'supi'))
                        or type(row['podIndex']) is not int or row['podIndex'] < 0
                        or row['nativeAbsent'] is not True or row['podAbsent'] is not True):
                    raise ValueError('Empty population absence not proven')
            if len({r['deviceId'] for r in tombstones}) != len(tombstones):
                raise ValueError('Duplicate removed device')
            observed_at = timestamp(proof['observedAt'])
            version = spaced_json_digest([raw.get('roundId'), *[proof[k] for k in identity],
                tombstones])
        except Exception:
            raise ContractError('native_empty_population_proof_unavailable') from None
        if not 0 <= self.clock() - observed_at <= self.maximum_age:
            raise ContractError('observation_stale')
        return ObservationSnapshot('owned-empty:' + version + ':' + str(observed_at), observed_at,
            'owned-empty:' + version, maximum_age_seconds=self.maximum_age,
            traffic_request_id=raw.get('requestId', ''))

    def from_native(self, raw, intent, *, _capture_native=None, _prepared_native=None):
        owners, measurements = session_rows(raw), raw.get('measurements', ())
        from backend.onprem.intents.application.admission import verify_resident_observation
        verify_resident_observation(self.ports.resident_population(), raw, owners)
        v2 = raw.get('schemaVersion') == V2
        if v2 and not owners and raw.get('nativeEmptyPopulation') is not None:
            return self._empty_population(raw)
        if owners and raw.get('nativeEmptyPopulation') is not None:
            raise ContractError('empty_population_marker_conflicts_with_sessions')
        if not owners or not measurements:
            raise ContractError('current_receiver_measurements_missing')
        mapped = self.config.get('session_bindings', ())
        sessions, metrics, times, native_paths = [], [], [], []
        reader = self.session_binding_reader
        batch_read = getattr(reader, 'current_bindings', None)
        try:
            resolved = (deepcopy(_prepared_native['bindings']) if _prepared_native is not None
                else batch_read(raw) if callable(batch_read) else None)
            if _capture_native is not None:_capture_native['bindings']=deepcopy(resolved)
        except Exception as error:
            from backend.onprem.domain.intents.effect_evidence import capture_native_failure
            capture_native_failure(getattr(self,'native_failure_sink',None),'integration_batch',error)
            from backend.onprem.domain.intents.planning_window import PlanningObservationUnavailable
            raise PlanningObservationUnavailable('native_session_inventory_binding_unavailable') from None
        measured = {}
        for row in measurements:
            identity = canonical_session_key(row.get('sessionKey')).token if v2 else (row.get('supi'), row.get('sessionId'))
            if identity in measured:
                raise ContractError('ambiguous_receiver_session')
            measured[identity] = row
        if v2 and set(measured) != {r['sessionKey'] for r in owners}:
            raise ContractError('receiver_device_session_coverage_changed')
        for owner in owners:
            row = measured.get(owner['sessionKey'] if v2 else (owner.get('supi'), owner.get('sessionId')))
            if row is None or row.get('source') != 'receiver':
                raise ContractError('receiver_session_missing')
            for field in ('roundId', 'generation'):
                if row.get(field) != raw.get(field):
                    raise ContractError('foreign_receiver_observation')
            if not owner.get('upfEpoch') or row.get('upfEpoch') != owner.get('upfEpoch'):
                raise ContractError('receiver_path_epoch_changed')
            if v2 and any(row.get(k) != owner.get(k) for k in IDENTITY_FIELDS):
                raise ContractError('receiver_device_session_identity_changed')
            if reader is not None:
                try:
                    proof = (resolved[(owner.get('supi'), str(owner.get('sessionId')))]
                             if resolved is not None else reader(owner, raw))
                    if (proof.get('source') != 'native-smf-session-inventory'
                            or type(proof.get('observed_at')) not in (int, float)
                            or not 0 <= self.clock() - proof['observed_at'] <= self.maximum_age
                            or proof.get('native_supi') != owner.get('supi')
                            or str(proof.get('native_session_id')) != str(owner.get('sessionId'))
                            or proof.get('native_generation') != raw.get('generation')
                            or proof.get('upf_epoch') != owner.get('upfEpoch')
                            or v2 and proof.get('native_upf_id') != owner.get('nativeUpfId')
                            or not proof.get('sm_context_ref') or not proof.get('smf_boot_epoch')
                            or type(proof.get('session_created_at')) not in (int, float)
                            or not 0 < proof['session_created_at'] <= self.clock()):
                        raise ValueError('Unbound native identity')
                    binding = dict(proof['binding'])
                    if binding['key']['established_epoch'] != proof['sm_context_ref']:
                        raise ValueError('Session establishment epoch differs from native context')
                except Exception as error:
                    from backend.onprem.domain.intents.effect_evidence import capture_native_failure
                    capture_native_failure(getattr(self,'native_failure_sink',None),'integration_owner',error)
                    from backend.onprem.domain.intents.planning_window import PlanningObservationUnavailable
                    raise PlanningObservationUnavailable('native_session_inventory_binding_unavailable') from None
            else:
                matches = [b for b in mapped if b.get('native_supi') == owner.get('supi')
                           and str(b.get('native_session_id')) == str(owner.get('sessionId'))
                           and b.get('native_generation') == raw.get('generation')]
                if len(matches) != 1:
                    raise ContractError('exact_session_binding_not_commissioned')
                binding = dict(matches[0]['binding'])
            binding['key'] = SessionKey(**binding['key'])
            binding['flows'] = tuple(FlowBinding(**f) for f in binding.get('flows', ()))
            session = SessionBinding(**binding)
            if (session.key.supi != owner.get('supi')
                    or str(session.key.pdu_session_id) != str(owner.get('sessionId'))
                    or session.upf_id != owner.get('upf')):
                raise ContractError('commissioned_binding_differs_from_native_identity')
            if v2 and session.key.token != owner['sessionKey']:
                raise ContractError('commissioned_binding_differs_from_native_identity')
            from backend.onprem.domain.evidence.measurements import _measurement_interval
            application_reports = self._application_reports(raw, session)
            reports = application_reports if application_reports is not None else row.get('windows', ())
            intervals = [_measurement_interval(report) for report in reports]
            if not intervals or any(a is None or b is None for a, b in intervals):
                raise ContractError('receiver_window_clock_missing')
            directional = any(report.get('direction') in ('ul','dl') for report in reports)
            if directional:
                directions = [report.get('direction') for report in reports]
                if len(set(directions)) != len(directions) or any(d not in ('ul','dl') for d in directions):
                    raise ContractError('ambiguous_receiver_direction')
                for report in reports:
                    native = report.get('binding', {})
                    if (report.get('source') != 'native-iperf3-receiver'
                            or native.get('supi') != session.key.supi
                            or str(native.get('sessionId')) != str(session.key.pdu_session_id)
                            or (native.get('smContextRef') != session.key.established_epoch
                                and (report.get('serviceRoute') or {}).get('session_key') != session.key.token)):
                        raise ContractError('receiver_direction_native_binding_mismatch')
                    if v2 and any(native.get(k) != owner.get(k) for k in IDENTITY_FIELDS):
                        raise ContractError('receiver_direction_native_binding_mismatch')
            if not directional and len(set(intervals)) != 1:
                # Window averages cannot be re-integrated over their intersection.
                raise ContractError('receiver_windows_not_synchronized')
            started, finished = max(a for a, _ in intervals), min(b for _, b in intervals)
            if not directional and not started < finished:
                raise ContractError('receiver_windows_do_not_overlap')
            if reader is not None and min(a for a,_ in intervals) < proof['session_created_at']:
                raise ContractError('receiver_window_predates_native_session')
            times.extend(b for _,b in intervals)
            sessions.append(session)
            native_paths.append((session.key.token, owner.get('upfEpoch')))
            if directional:
                for report,(direction_started,direction_finished) in zip(reports,intervals):
                    direction=report['direction']
                    duration=direction_finished-direction_started
                    received=report.get('receivedMbps')
                    offered=report.get('offeredObservedMbps')
                    for name,value in ((f'{direction}_throughput',received),
                                       (f'{direction}_received_bps',received),
                                       (f'{direction}_offered_bps',offered)):
                        if value is not None:
                            metrics.append(Metric(name,finite(value,'native directional rate',0)*1_000_000,'bps','native-iperf3-receiver',
                                direction_finished,duration,session.key.token))
                if len(set(intervals)) != 1 or set(directions)!={'ul','dl'}:
                    # Directional averages are valid individually, but cannot be
                    # relabeled as combined/loss/latency on a synthetic interval.
                    continue
            for name, field, unit, factor in (
                ('ul_throughput', 'receivedUplinkMbps', 'bps', 1_000_000),
                ('dl_throughput', 'receivedDownlinkMbps', 'bps', 1_000_000),
                ('rtt', 'rttMs', 'ms', 1), ('loss', 'lossPercent', 'percent', 1),
            ):
                value = row.get(field)
                if directional and name in {'ul_throughput','dl_throughput'}:
                    continue
                # Aggregated RTT is not a per-session latency measurement.
                if value is None or name == 'rtt' and row.get('rttSource') != 'receiver-session':
                    continue
                metrics.append(Metric(name, value * factor, unit, 'native-receiver', finished,
                                      finished - started, session.key.token))
        membership = MembershipResolver().resolve(intent, sessions)
        tokens = {m.session_token for m in membership.members}
        requested = self._current_requested(raw, sessions)
        telemetry_rows = []
        for session in sessions:
            rates = requested.get(session.key.token)
            own = [m for m in metrics if m.resource_id == session.key.token and m.name in {'ul_throughput', 'dl_throughput'}]
            if rates and own:
                for direction in ('ul','dl'):
                    receiver=next((m for m in own if m.name==direction+'_throughput'),None)
                    if receiver:
                        metrics.append(Metric(direction+'_requested_bps',rates[direction],'bps',
                            'requested-traffic-configuration',receiver.observed_at,receiver.window_seconds,session.key.token))
            if len(own) != 2 or len({(m.observed_at,m.window_seconds) for m in own}) != 1:
                continue
            actual=[m for m in metrics if m.resource_id==session.key.token and m.name in {'ul_offered_bps','dl_offered_bps'}]
            if (len(actual)!=2 or len({(m.observed_at,m.window_seconds) for m in own+actual})!=1):
                continue
            at, window = own[0].observed_at,own[0].window_seconds
            demand = sum(m.value for m in actual)
            received = sum(m.value for m in own)
            telemetry_rows.append({'session_key': session.key.token,
                'source': 'native-accepted-traffic-window', 'accepted': True,
                'observed_at': at, 'window_seconds': window,
                'offered_bps': demand, 'received_bps': received})
            metrics.extend((Metric('offered_bps', demand, 'bps', 'native-iperf3-sender', at, window, session.key.token),
                            Metric('received_bps', received, 'bps', 'native-receiver', at, window, session.key.token)))
            if demand > 0:
                metrics.append(Metric('demand_satisfaction', min(100, received / demand * 100), 'percent',
                                      'native-receiver/offered', at, window, session.key.token))
        for objective in intent.objectives:
            if objective.scope == 'group' and objective.statistic == 'sum' and objective.metric in {'ul_throughput', 'dl_throughput'}:
                values = [m for m in metrics if m.name == objective.metric and m.resource_id in tokens]
                if (len(values) == len(tokens) and values
                        and len({(m.observed_at - m.window_seconds, m.observed_at) for m in values}) == 1):
                    metrics.append(Metric(objective.metric, sum(m.value for m in values), objective.unit,
                        'native-receiver-aggregate', min(m.observed_at for m in values),
                        min(m.window_seconds for m in values), intent.intent_id, statistic='sum', scope='group'))
        target_measurements = []
        for target, cohort in getattr(resolved, 'target_session_keys', ()):
            values = [m for m in metrics if m.name == 'offered_bps' and m.resource_id in cohort]
            if (cohort and len(values) == len(cohort)
                    and {m.resource_id for m in values} == set(cohort)
                    and len({(m.observed_at, m.window_seconds) for m in values}) == 1):
                resource_id = target + ':offered'
                metrics.append(Metric('offered_bps', sum(m.value for m in values), 'bps',
                    'native-complete-nf-cohort/accepted-traffic', values[0].observed_at,
                    values[0].window_seconds, resource_id, scope='resource'))
                target_measurements.append((target, (resource_id,)))
                nf = self.config.get('nf_telemetry_targets', {}).get(target)
                pod = nf.get('pod') if isinstance(nf, dict) else nf
                if pod and pod != target:
                    target_measurements.append((pod, (resource_id,)))
        # Capacity validation depends on this request's measured NF scope.
        # Acquire it once BEFORE resource telemetry consumes calibrated paths.
        native_load=None
        if self.nf_load_reader is not None:
            native_load=deepcopy(_prepared_native['nf_load']) if _prepared_native is not None else self.nf_load_reader.collect()
            if _capture_native is not None:_capture_native['nf_load']=deepcopy(native_load)
        capacities, target_versions = (), ()
        missing=[]
        if self.resource_telemetry is not None:
            from backend.onprem.intents.observations.nf_load import NativeResourceTelemetry
            nf_options={}
            if native_load is not None and isinstance(self.resource_telemetry,NativeResourceTelemetry):
                observations=native_load.get('observations',())
                scopes={row['target_id']:deepcopy(row) for row in observations}
                if len(scopes)!=len(observations):raise ContractError('ambiguous_current_nf_observation')
                nf_options={'nf_observations':scopes}
            telemetry = (deepcopy(_prepared_native['telemetry']) if _prepared_native is not None else
                self.resource_telemetry.collect(tuple(sessions),tuple(telemetry_rows),**nf_options))
            if _capture_native is not None:
                prepared=deepcopy(telemetry)
                # Only these exact duplicates depend on the opening receiver.
                # First-pass/routed behavior keeps the original complete input.
                prepared['metrics']=tuple(m for m in prepared['metrics'] if not (
                    m.source=='native-accepted-traffic-window' and m.scope=='per_session'
                    and m.name in {'offered_bps','received_bps'}))
                _capture_native['telemetry']=prepared
            missing.extend(telemetry.get('missing',()))
            identities = {(m.name, m.resource_id, m.statistic, m.scope): m for m in metrics}
            for metric in telemetry['metrics']:
                identity = (metric.name, metric.resource_id, metric.statistic, metric.scope)
                if identity in identities:
                    if metric.value != identities[identity].value or metric.unit != identities[identity].unit:
                        raise ContractError('native_telemetry_metric_conflict')
                else:
                    metrics.append(metric)
            capacities = tuple(sorted(telemetry['available_resources'].items()))
            target_versions = tuple(sorted(telemetry['target_versions'].items()))
        nf_configuration = []
        if self.nf_load_reader is not None:
            missing.extend(native_load.get('missing',()))
            missing.extend(f"{row['target_id']}:native_nf_load:{row['stage']}:{row['code']}"
                           for row in native_load.get('diagnostics', ()))
            metrics.extend(native_load['metrics'])
            measurement_map = dict(target_measurements)
            for target, identities in native_load['target_measurement_ids']:
                measurement_map[target] = identities
                nf = self.config.get('nf_telemetry_targets', {}).get(target)
                pod = nf.get('pod') if isinstance(nf, dict) else nf
                if pod:
                    measurement_map[pod] = identities
            target_measurements = list(sorted(measurement_map.items()))
            for row in native_load.get('observations', ()):
                configuration={key: row.get(key) for key in
                    ('target_id','pod_uid','resource_version','container_id','restart_count',
                     'resources','image','image_id','upf_epoch','netns','evidence_service_uid')}
                configuration['interfaces']={role:{key:value.get(key) for key in ('name','ifindex','mac')}
                    for role,value in row.get('interfaces',{}).items()}
                nf_configuration.append(configuration)
        revision = spaced_json_digest([
            raw.get('roundId'), raw.get('generation'), raw.get('policyRevision'), raw.get('populationRevision',0),
            sorted((s.key.token, s.path_revision) for s in sessions), sorted(native_paths), target_versions,
            tuple(getattr(resolved,'target_session_keys',())),
            getattr(resolved, 'census_revision', None), getattr(resolved, 'target_session_keys', ()),
            *([{'commissioned_upfs':resolved.registry_revision}] if getattr(resolved,'registry_revision',None) else []),
            target_measurements, nf_configuration,
        ], allow_nan=True)
        observed = min(times)
        from backend.onprem.domain.evidence.observations import missing_measurements
        requests=missing_measurements(sessions,metrics,missing)
        observation_id = spaced_json_digest([revision, observed, [asdict(m) for m in metrics]], allow_nan=True)
        planning_context = (deepcopy(_prepared_native['planning_context']) if _prepared_native is not None
            else self._planning_context(raw,intent,sessions))
        if _capture_native is not None:
            _capture_native['planning_context']=deepcopy(planning_context)
        if _prepared_native is not None:
            # Reused facts are request-local original native measurements, never
            # receiver timestamps or a renewed native authorization clock.
            clocks=[m.observed_at for m in metrics if m.source not in {
                'native-receiver','native-iperf3-receiver','native-iperf3-sender',
                'requested-traffic-configuration','native-receiver/offered','native-receiver-aggregate'}]
            clocks.extend(proof['observed_at'] for proof in (resolved or {}).values())
            if self.nf_load_reader is not None:
                clocks.extend(row['observed_at'] for row in native_load.get('observations',()) if 'observed_at' in row)
            _prepared_native['original_source_clocks']=tuple(clocks)
            if any(not 0<=self.clock()-stamp<=self.maximum_age for stamp in clocks):
                raise ContractError('observation_stale')
        return ObservationSnapshot(observation_id, observed, revision, tuple(sessions), tuple(metrics), capacities,
                                   maximum_age_seconds=self.maximum_age, target_versions=target_versions,
                                   traffic_request_id=raw.get('requestId', ''),
                                   target_measurement_ids=tuple(target_measurements),
                                   native_target_session_keys=tuple(getattr(resolved,'target_session_keys',())),
                                   measurement_requests=requests, **planning_context)
