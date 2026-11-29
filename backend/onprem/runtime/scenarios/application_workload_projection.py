from backend.onprem.core.time_codec import (
    EVIDENCE_WINDOW,
    NO_SKEW_WINDOW,
    age_fresh,
)
import json
import math
import re
import hashlib
from datetime import datetime, timezone


def _build_application_workload_projection_mixin(logger_name, module_name):
    # This method logs under its original public module. Capture that name
    # without changing the module identity of the mixin itself.
    __name__ = logger_name

    class _ApplicationWorkloadProjectionMixin:
        __module__ = module_name
        __qualname__ = "_ApplicationWorkloadProjectionMixin"

        @staticmethod
        def project_workloads(census, receipt, snapshot, producers, definitions, catalog, *, now,
                              live_report=None, listener_activity=None, clock=None, qualified_rows=None):
            """Join real dual-end windows to this cut's native jobs, routes and owners.

        Process presence alone is not workload evidence. Missing or stale reports
        remain unknown, including when the surrounding native census is complete.
        """
            import msgspec
            from copy import deepcopy
            from backend.onprem.domain.city.observations import (
                ApplicationConsumer,
                ApplicationPathProof,
                ApplicationTrafficRun,
                TrafficMeasurement,
            )
            from backend.onprem.core.struct_digest import digest
            from backend.onprem.domain.city.validation import ProfilePin
            from backend.onprem.domain.evidence.measurements import validate_window
            from backend.onprem.core.errors import RoundRuntimeBlocked
            def need(value):
                if not value:
                    raise ValueError('application_workload_exact_join_unavailable')
            if not census.instances:
                return census
            try:
                need(receipt.get('nativeComplete') is True and snapshot.flows is not None)
                runs, consumers, versions, measured = [], {}, {}, []
                apps = {a.instance_id:a for a in census.instances}
                endpoints = {e.application_instance_id:e for e in census.endpoints or ()}
                servers = {r['target']:r for r in receipt['lifecycleServers']}
                if live_report is not None:
                    # The full city capture can take minutes. Re-read the same
                    # listening incarnation before selecting its latest real bin.
                    # A mutable stream can never replace the durable job identity.
                    need(callable(listener_activity) and callable(clock))
                    servers = {target:dict(server, activity=listener_activity(server))
                               for target,server in servers.items()}
                    now = datetime.fromtimestamp(clock(), timezone.utc)
                leases = {key:json.loads(raw) for key, _, raw in receipt['routeCensus']['service_route_flows']}
                managers = {r['podUid']:r for r in receipt['nativeReceipts']}
                manager_pods = {r['podUid']:r for r in receipt['managerPods']}
                by_definition = {s.scenario_run_id:s for s in definitions}
                for producer in producers:
                    definition = by_definition[producer['roundId']]
                    need(producer['cityScenarioDefinitionDigest'] == digest(definition))
                    rows = deepcopy((producer['startupReceipt'] or {}).get('demands', []))
                    latest = (producer.get('workloadObservations') or [None])[-1]
                    if latest is not None:
                        from backend.onprem.domain.intents.contracts import compact_json_digest
                        need(latest['schemaVersion'] == 'cityverse.workload-observation/v1'
                            and latest['scenarioRunId'] == producer['roundId']
                            and latest['definitionDigest'] == digest(definition)
                            and latest['generation'] == producer['generation']
                            and latest['baseSequence'] < producer['sequence']
                            and latest['evidenceRef'] == compact_json_digest({k:v for k,v in latest.items() if k!='evidenceRef'}))
                        replacements = {r['demandId']:r for r in latest['demands']}
                        need(len(replacements) == len(latest['demands'])
                            and set(replacements) == {r['demandId'] for r in rows if r['state']=='traffic-active'})
                        for row in rows:
                            if row['demandId'] in replacements:
                                row['workloadReports'] = replacements[row['demandId']]['workloadReports']
                    for row in rows:
                        if row.get('state') != 'traffic-active':
                            continue
                        retired = receipt.get('settledApplications', {}).get('targets', {}).get(row.get('applicationInstanceId'))
                        if retired is not None:
                            need(retired['scenario']['scenarioRunId'] == producer['roundId']
                                and retired['scenario']['demandId'] == row['demandId']
                                and retired['scenario']['instanceId'] == row['applicationInstanceId']
                                and row['applicationInstanceId'] not in apps)
                            continue  # Exact historical demand, never an active flow.
                        demand = next(d for d in definition.demands if d.demand_id==row['demandId'])
                        reports = row.get('workloadReports')
                        need(type(reports) is list and len(reports)==1)
                        report = reports[0]
                        if live_report is not None:
                            original = report
                            report = live_report(producer, row, original, now.timestamp())
                            need(type(report) is dict and all(report.get(k)==original[k] for k in (
                                'binding','receiverPodUid','endpoint','port','direction','durationSeconds',
                                'offeredTargetMbps','nativeJobId','continuous','nativeProcesses','serviceRoute'))
                                and report['finishedAt'] >= original['finishedAt'])
                        identifier = report['nativeJobId']
                        need(row['trafficRunIds']==[identifier] and report['continuous'] is True)
                        original_route = report['serviceRoute']
                        matching_leases = [(key,value) for key,value in leases.items()
                            if value['binding_id']==original_route['binding_id']
                            and value['round_id']==producer['roundId']
                            and value['generation']==producer['generation']
                            and value['flow_direction']==report['direction']
                            and value['flow_port']==report['port']]
                        need(len(matching_leases)==1)
                        flow_id, route = matching_leases[0]
                        app = apps[row['applicationInstanceId']]
                        endpoint = endpoints[app.instance_id]
                        server = servers[app.instance_id]
                        record, profile = catalog.resolve(producer['trafficProfileRefs'][demand.demand_id], 'traffic')
                        _, app_profile = catalog.resolve(app.profile_pin.ref, 'application')
                        direction = 'ul' if profile.direction=='uplink' else 'dl'
                        need(profile.direction in ('uplink','downlink') and profile.purpose=='workload'
                            and profile.parallel_flows==1 and profile.offered_bps==demand.traffic_bps)
                        binding = report['binding']
                        flow = next(f for f in snapshot.flows if f.flow_id==flow_id)
                        session = next(s for s in snapshot.sessions or () if s.key==flow.session_key)
                        need(flow.scenario_run_id==definition.scenario_run_id==app.owner_scenario_run_id
                            and flow.application_instance_id==app.instance_id
                            and flow.endpoint_revision==endpoint.endpoint_revision
                            and flow.endpoint_id==endpoint.endpoint_id
                            and session.key.ue_id==demand.ue_id==binding['deviceId']
                            and session.ue_ip==binding['ueIp'] and session.service_id==demand.service_id
                            and binding['generation']==producer['generation']
                            and route['session_key']==binding['sessionKey']
                            and route['round_id']==definition.scenario_run_id
                            and route['demand_group_id']==demand.demand_id
                            and route['application_instance_id']==app.instance_id
                            and route['application_pod_uid']==report['receiverPodUid']==app.pod_uids[0])
                        validate_window(dict(binding=binding,direction=direction,receiver_uid=app.pod_uids[0],
                            endpoint=endpoint.entry_address,port=report['port'],
                            duration=profile.measurement_window_ms//1000,offered_mbps=profile.offered_bps/1_000_000),
                            report, now=now.timestamp())
                        native = managers[binding['podUid']]
                        # The native census deliberately exposes a token digest,
                        # while continuous raw windows retain the reservation token.
                        need(isinstance(identifier, str) and re.fullmatch(r'[0-9a-f]{32}', identifier) is not None)
                        job_ref = hashlib.sha256(identifier.encode('ascii')).hexdigest()
                        processes = [p for p in native['processes'] if p.get('jobRef')==job_ref]
                        jobs = [j for j in native['jobs'] if j.get('jobRef')==job_ref]
                        need(len(processes)==len(jobs)==1 and jobs[0]['state']=='RUNNING'
                            and jobs[0]['roundId']==definition.scenario_run_id
                            and jobs[0]['generation']==producer['generation'])
                        process = processes[0]
                        observed_process = report['nativeProcesses']['client']
                        need(str(observed_process['pid'])==process['pid']
                            and observed_process['starttime']==process['startTicks']
                            and observed_process['processGroup']==process['processGroup']
                            and observed_process['boot_id']==native['bootId']
                            and process['connectionEpoch']==flow.connection_epoch)
                        probes = report['nativeToolEvidence']
                        tool_versions = {}
                        for role in ('client','server'):
                            raw = probes[role]
                            match = re.match(r'^iperf ([0-9]+(?:\.[0-9]+)+)(?:\s|$)', raw['version'])
                            need(match is not None and raw['json_stream'] is True and raw['forceflush'] is True)
                            # A city may pin the native product/version string or
                            # the legacy numeric spelling. Compare only the two
                            # spellings actually identified by this binary.
                            number = match.group(1)
                            tool_versions[role] = number if app_profile.tool_version == number else 'iperf '+number
                        need(probes['server']['process']==report['nativeProcesses']['server']
                            and probes['server']['process']['container_id']==server['endpoint']['direction_incarnations'][direction]['container_id']
                            and manager_pods[binding['podUid']]['image']==app_profile.client_image_ref)
                        activity = server['activity']
                        directional = activity['per_direction'][direction]
                        current_tool = directional['native_tool']
                        native_clock = current_tool['clock_mapping']
                        for label, observed_at in (('all-listeners', activity['observed_at']),
                                ('direction', directional['observed_at']), ('clock-opening', native_clock['wall_before']),
                                ('clock-closing', native_clock['wall_after'])):
                            need(type(observed_at) in (int,float) and math.isfinite(observed_at))
                            age = now.timestamp() - observed_at
                            if observed_at < receipt['observedAt'] or not age_fresh(age, NO_SKEW_WINDOW):
                                if live_report is not None:
                                    import logging
                                    logging.getLogger(__name__).warning(
                                        'Native receiver activity timing refused field=%s ageSeconds=%.3f sinceOpeningSeconds=%.3f',
                                        label, age, observed_at-receipt['observedAt'])
                                need(False)
                        need(directional['port'] == report['port'] and directional['listening'] is True
                             and current_tool['process'] == probes['server']['process']
                             and current_tool['version'] == probes['server']['version']
                             and current_tool['json_stream'] is True and current_tool['forceflush'] is True)
                        need(current_tool['process']['pid'] == 1)
                        need(native_clock['boot_id'] == current_tool['process']['boot_id']
                             and native_clock['wall_before'] <= native_clock['wall_after'])
                        need(all(original_route.get(k)==route.get(k) for k in (
                            'binding_id','session_key','round_id','generation','application_instance_id',
                            'application_pod_uid','endpoint_revision','owner_id','path_revision','pdr_ids','far_ids')))
                        intervals = [report['receiverInterval'],report['senderInterval']]
                        for interval, sender in zip(intervals,(False,True)):
                            need(interval['job_id']==identifier and interval['binding']==binding
                                and interval['route']==original_route and interval['direction']==direction
                                and interval['round_fence']['roundId']==definition.scenario_run_id
                                and interval['round_fence']['generation']==producer['generation']
                                and interval['source']=='native-iperf3-json-stream'
                                and interval['source_clock_verified'] is True and interval['sender'] is sender
                                and type(interval['bytes']) is int and interval['bytes']>0
                                and age_fresh(now.timestamp()-interval['source_end'], NO_SKEW_WINDOW))
                        need(intervals[0]['cookie']==intervals[1]['cookie']
                            and all(abs(intervals[0][k]-intervals[1][k]) <= .1
                                    for k in ('relative_start','relative_end'))
                            and max(i['source_start_upper'] for i in intervals)
                                < min(i['source_end_lower'] for i in intervals))
                        observed = datetime.fromtimestamp(max(i['source_end_upper'] for i in intervals),timezone.utc)
                        until = min(deadline for deadline in (
                            flow.evidence.valid_until, census.evidence.valid_until,
                            datetime.fromtimestamp(EVIDENCE_WINDOW.valid_until(min(i['source_end'] for i in intervals)),timezone.utc))
                            if deadline is not None)
                        need(observed <= now < until)
                        def proof(scope):
                            return msgspec.structs.replace(flow.evidence,observed_at=observed,valid_until=until,
                                scope=scope,evidence_refs=tuple(dict.fromkeys((*flow.evidence.evidence_refs,
                                    'native-window:'+digest(report)))))
                        port = next(p for p in endpoint.ports if p.port==report['port']
                                    and p.direction==profile.direction and p.protocol==profile.protocol)
                        backend = next(b for b in endpoint.backends if b.backend_id==report['receiverPodUid'])
                        measurements = tuple(TrafficMeasurement('ue' if i['role']=='client' else 'server',
                            'workload',session.key,endpoint.endpoint_revision,flow.connection_epoch,
                            backend.backend_id,i['bytes'],proof('measurement:'+identifier+':'+('ue' if i['role']=='client' else 'server')))
                            for i in intervals)
                        path = ApplicationPathProof(digest(session),flow.flow_id,endpoint.endpoint_revision,
                            flow.connection_epoch,backend.backend_id,binding['tun'],True,True,proof('application-path:'+identifier))
                        runs.append(ApplicationTrafficRun(identifier,definition.scenario_run_id,definition.scenario_revision,
                            demand.demand_id,demand.ue_id,session.key,session.service_id,session.sst,session.sd,session.dnn,
                            flow.flow_id,app.instance_id,app.incarnation,endpoint.endpoint_id,endpoint.endpoint_revision,
                            flow.connection_epoch,backend.backend_id,port.name,
                            ProfilePin(record.ref,record.version,record.digest,record.kind),
                            manager_pods[binding['podUid']]['image'],tool_versions['client'],'workload','running',path,
                            measurements,proof('traffic:'+identifier)))
                        consumers.setdefault(app.instance_id,[]).append(ApplicationConsumer(identifier,
                            definition.scenario_run_id,'active',proof('consumer:'+app.instance_id+':'+identifier)))
                        versions.setdefault(app.instance_id,set()).add(tool_versions['server'])
                        measured.append((demand,row,report,session.key,original_route))
                need({r.flow_id for r in runs}==set(leases) and len(runs)==len(leases)
                    and len({r.run_id for r in runs})==len(runs))
                projected, eps = [], []
                for app in census.instances:
                    owned = consumers.get(app.instance_id,[])
                    _, profile = catalog.resolve(app.profile_pin.ref,'application')
                    need(len(owned)==servers[app.instance_id]['activity']['active_connections']
                        and len(owned)<=profile.max_concurrent_flows_per_instance
                        and len(versions.get(app.instance_id,()))==1)
                    directional = servers[app.instance_id]['activity']['per_direction']
                    for direction, value in directional.items():
                        count = sum(1 for run in runs if run.application_instance_id == app.instance_id
                            and next(p for p in endpoints[app.instance_id].ports if p.name == run.port_name).port == value['port'])
                        need(type(value['active_connections']) is int and value['active_connections'] == count
                             and value.get('owned_udp_workloads', 0) == count)
                    projected.append(msgspec.structs.replace(app,consumers=tuple(owned),
                        available_flows=profile.max_concurrent_flows_per_instance-len(owned),
                        tool_version=next(iter(versions[app.instance_id]))))
                    eps.append(msgspec.structs.replace(endpoints[app.instance_id],reachable=bool(owned)))
                if qualified_rows is not None:
                    qualified_rows.extend(measured)
                return msgspec.structs.replace(census,instances=tuple(projected),endpoints=tuple(eps),traffic_runs=tuple(runs))
            except (KeyError,TypeError,ValueError,LookupError,StopIteration,RoundRuntimeBlocked) as error:
                if live_report is not None:
                    import logging
                    import traceback
                    lines = [frame.lineno for frame in traceback.extract_tb(error.__traceback__)
                             if frame.name == 'project_workloads']
                    logging.getLogger(__name__).warning('Live workload projection unavailable: errorType=%s lines=%s',
                        type(error).__name__,lines)
                return msgspec.structs.replace(census,traffic_runs=None)

    _ApplicationWorkloadProjectionMixin.project_workloads.__qualname__ = "_ApplicationWorkloadProjectionMixin.project_workloads"
    return _ApplicationWorkloadProjectionMixin


_ApplicationWorkloadProjectionMixin = _build_application_workload_projection_mixin(
    "backend.onprem.runtime.scenarios.traffic_absence", __name__
)
