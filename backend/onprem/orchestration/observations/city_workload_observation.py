from backend.onprem.core.time_codec import (
    EVIDENCE_MAX_AGE_SECONDS,
    NO_SKEW_WINDOW,
    clamp_max_age,
    is_fresh,
)
from backend.onprem.domain.intents.contracts import (
    CITY_START_REQUEST_PREFIX,
    SessionBinding,
    SessionKey,
    timestamp,
)
import math
import time
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from contextvars import copy_context
from backend.onprem.core.errors import ContractError
from backend.onprem.orchestration.observations.native_intent_projection import _current_sender_interval


class _CityWorkloadObservationMixin:
    def native_city_bindings(self, inventory, upfs, *, deadline=None):
        """Classify the whole native census through a fresh commissioned city cut.

        This is not the current scenario's membership. Unknown/foreign sessions
        invalidate the complete join, including users outside active intents.
        """
        import json
        from datetime import datetime, timezone
        from uuid import UUID
        from backend.onprem.domain.city.startup import snapshot_identity_issues, ue_issues, session_issues
        from backend.onprem.domain.city.observations import CitySnapshot
        def require(value):
            if not value:
                raise ContractError('complete_native_city_service_scope_required')
        try:
            context = self.ports.city_scenario_context()
            commission = context.bootstrap_commission
            source_pin = context.city_observation_configuration.read()['sessions']
            instance_ids = source_pin['instanceIds']
            def classify(snapshot, model, frames):
                now = datetime.now(timezone.utc)
                require(isinstance(snapshot, CitySnapshot)
                        and not snapshot_identity_issues(commission.city, snapshot, now)
                        and snapshot.evidence.completeness == 'complete'
                        and snapshot.sessions is not None and snapshot.ues is not None)
                roster = {b.ue_id:b for b in commission.bindings}
                require(len(roster) == len(commission.bindings)
                        and len(snapshot.ues) == len(roster) and {u.ue_id for u in snapshot.ues} == set(roster))
                at = inventory.get('observed_at')
                require(inventory.get('source') == 'native-smf-active-sessions'
                        and inventory.get('complete') is True
                        and inventory.get('network_scope') == source_pin['networkScope']
                        and type(at) in (int,float) and math.isfinite(at) and is_fresh(at, now.timestamp(), NO_SKEW_WINDOW)
                        and type(inventory.get('census_revision')) is int and inventory['census_revision'] >= 0
                        and type(inventory.get('sessions')) is list and len(inventory['sessions']) <= 4096
                        and type(inventory.get('upfs')) is list and 1 <= len(inventory['upfs']) <= 64)
                population = frames['population_frame']
                smf_sources = [r for r in population.source_receipts
                               if r.source == 'cityverse.smf-oam/v2:all-contexts']
                require(population.complete is True and population.contexts is not None
                        and population.total_smf_contexts == len(population.contexts) == len(inventory['sessions'])
                        and 0 < population.observed_at <= now.timestamp()
                        and len(smf_sources) == 2*len(instance_ids['smf'])
                        and {r.target_id for r in smf_sources} == set(instance_ids['smf'])
                        and all(UUID(r.process_incarnation) == UUID(inventory['smf_boot_epoch']) for r in smf_sources))
                native_upfs = {r['node_ip']:r for r in inventory['upfs']}
                require(len(native_upfs) == len(inventory['upfs'])
                        and len({r['upf_id'] for r in inventory['upfs']}) == len(native_upfs))
                for native in native_upfs.values():
                    stamp = native.get('observed_at')
                    require(native.get('upf_epoch') and native.get('target_id')
                            and type(stamp) in (int,float) and math.isfinite(stamp)
                            and at <= stamp <= now.timestamp() and now.timestamp()-stamp <= EVIDENCE_MAX_AGE_SECONDS)
                native_rows = {r['session_key']:r for r in inventory['sessions']}
                require(len(native_rows) == len(inventory['sessions']) == len(snapshot.sessions))
                result, seen, refs = [], set(), set()
                for session in snapshot.sessions:
                    binding = roster[session.key.ue_id]
                    ue, issues = ue_issues(binding.ue_id, snapshot, now)
                    require(not issues and not session_issues(commission.city, snapshot, session, ue, now))
                    smf, boot, ref = json.loads(session.key.generation)
                    require(UUID(boot) == UUID(inventory['smf_boot_epoch'])
                            and binding.network_scope == inventory['network_scope'])
                    key = SessionKey(binding.network_scope, binding.supi, session.key.pdu_session_id, ref)
                    native = native_rows[key.token]
                    target_rows = [(name, value) for name,value in upfs.items()
                                   if value['native_node_ip'] == native['upf_node_ip']]
                    require(len(target_rows) == 1 and len(session.upf_path) == 1)
                    target, configuration = target_rows[0]
                    hop = session.upf_path[0]
                    nf = [n for n in snapshot.nf_instances if n.instance_id == hop.instance_id]
                    smfs = [n for n in snapshot.nf_instances if n.instance_id == session.smf_instance_id]
                    native_upf = native_upfs[native['upf_node_ip']]
                    require(len(nf) == len(smfs) == 1
                            and (instance_ids['upf'].get(target) == hop.instance_id
                                 or target not in instance_ids['upf'] and nf[0].native_identity == target
                                 and configuration.get('pod_uid') in nf[0].pod_uids)
                            and instance_ids['smf'].get(smf) == session.smf_instance_id
                            and configuration.get('city_instance_id',hop.instance_id) == hop.instance_id
                            and configuration['native_upf_id'] == native_upf['upf_id'] == native['upf_id']
                            and native_upf['target_id'] == target and native_upf['upf_epoch'] == native['upfEpoch']
                            and (native['networkScope'],native['supi'],native['sessionId'],native['smContextRef'],
                                 native['establishedEpoch'],native['dnn'],native['sst'],native['sd'] or None) ==
                                (key.network_scope,key.supi,key.pdu_session_id,ref,ref,session.dnn,session.sst,session.sd)
                            and UUID(native['smf_boot_epoch']) == UUID(boot)
                            and str(native['pfcpSeid']).isdigit() and 0 < int(native['pfcpSeid']) < 2**64
                            and type(native['created_at']) in (int,float) and 0 < native['created_at'] <= native_upf['observed_at']
                            and key.token not in seen and ref not in refs)
                    seen.add(key.token); refs.add(ref)
                    result.append(SessionBinding(key, f'{session.sst}-{session.sd or ""}', session.dnn, smf,
                        target, configuration['slice_instance_id'], '', session.service_id,
                        f"{inventory['smf_boot_epoch']}:{native['upf_id']}:{native['upfEpoch']}:{native['pfcpSeid']}"))
                require(seen == set(native_rows))
                require(context.city_observation_configuration.read()['sessions'] == source_pin)
                return tuple(result)
            return context.city_observation_consume_current(classify, deadline=deadline)
        except ContractError:
            raise
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise ContractError('complete_native_city_service_scope_required') from error

    def city_workload_rows(self, raw, *, intent=None):
        return self._city_workload_rows(raw, intent=intent)

    def _city_workload_rows(self, raw, *, intent=None, reserved_intent=None, closed_windows=None,
                            sender_load_only=False):
        """Read the exact durable producer and recheck its native ownership.

        Neither city snapshots nor registration/probe state become traffic
        measurements. The original two-endpoint intervals retain their clocks.
        """
        import json
        from backend.onprem.core.struct_digest import digest
        from backend.onprem.domain.evidence.measurements import validate_window, validate_current_window
        from backend.onprem.domain.intents.contracts import ServiceIntent
        context = self.ports.city_scenario_context()
        def require(ok, code='typed_workload_identity_changed'):
            if not ok:
                raise ContractError(code)
        require(context is not None and raw.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1',
                'typed_city_observation_required')
        ledger, repository = context.round_ledger, context.city_scenario_repository
        control = ledger.queries.batch_control()
        # Principal comes from the authority, never from a traffic report.
        authority = ledger.authority.read()
        owner = authority.get('principalId')
        current, producer = ledger.authority.iteration_context(raw['roundId'], owner)
        require(producer == raw and control.get('roundId') == raw['roundId'])
        receipt = raw.get('startupReceipt') or {}
        definition = repository.read_city_definition(raw['roundId'],
            config_revision=receipt.get('configRevision'), scenario_revision=receipt.get('scenarioRevision'))
        require(definition is not None and definition.config_revision == context.bootstrap_commission.city.config_revision
                and digest(definition) == raw.get('cityScenarioDefinitionDigest')
                and receipt.get('scenarioRunId') == raw['roundId'])
        submission = repository.find(request_id=raw['requestId'])
        request = submission['configuration']
        require(request.get('cityScenarioDefinitionDigest') == digest(definition))
        require(intent is None or reserved_intent is None, 'typed_workload_intent_binding_changed')
        selected_intent = intent if intent is not None else reserved_intent
        managed_binding, binding_reader = None, None
        if selected_intent is not None:
            require(type(selected_intent) is ServiceIntent, 'typed_workload_intent_binding_changed')
            if raw['requestId'].startswith(CITY_START_REQUEST_PREFIX):
                getter_name = ('read_reserved_native_intent_binding' if reserved_intent is not None
                               else 'read_native_intent_binding')
                binding_reader=getattr(ledger.authority,getter_name,None)
                require(callable(binding_reader),'typed_workload_managed_intent_binding_unavailable')
                # Owner/run are the current authority's joins, never fields
                # accepted from the frozen public demand or model output.
                managed_binding = binding_reader(raw['roundId'],owner,intent=selected_intent)
            else:
                require(reserved_intent is None and request.get('aiIntentId') == selected_intent.intent_id,
                        'typed_workload_intent_binding_changed')
        resources = context.round_coordinator.resources
        rows = deepcopy(receipt.get('demands'))
        require(type(rows) is list and len(rows) == len(definition.demands)
                and {r.get('demandId') for r in rows} == {d.demand_id for d in definition.demands}
                and receipt.get('expectedUes') == len(definition.participants), 'typed_workload_population_changed')
        latest = (raw.get('workloadObservations') or [None])[-1]
        if latest is not None:
            from backend.onprem.domain.intents.contracts import compact_json_digest
            require(latest.get('schemaVersion') == 'cityverse.workload-observation/v1'
                    and latest.get('scenarioRunId') == raw['roundId']
                    and latest.get('definitionDigest') == digest(definition)
                    and latest.get('generation') == raw['generation']
                    and latest.get('evidenceRef') == compact_json_digest({k:v for k,v in latest.items() if k != 'evidenceRef'})
                    and latest.get('baseSequence',-1) < raw['sequence'], 'typed_workload_observation_changed')
            replacements = latest.get('demands')
            require(type(replacements) is list and len(replacements) == sum(r['state']=='traffic-active' for r in rows)
                    and {r.get('demandId') for r in replacements} == {r['demandId'] for r in rows if r['state']=='traffic-active'})
            for replacement in replacements:
                row = next(r for r in rows if r['demandId'] == replacement['demandId'])
                if (latest['baseSequence'] < raw.get('managedHandoffSequence', 0)
                        and any(link['demandId'] == row['demandId'] for link in raw.get('managedHandoffBindings', ()))):
                    continue
                row['workloadReports'] = replacement['workloadReports']
        results = []
        for demand in definition.demands:
            row = next(r for r in rows if r['demandId'] == demand.demand_id)
            require(row.get('ueId') == demand.ue_id)
            if row.get('state') != 'traffic-active':
                require(not row.get('workloadReports'), 'typed_workload_partial_report')
                continue
            traffic, _, _ = resources.city_workload_policy(definition, demand, request)
            direction = 'ul' if traffic.direction == 'uplink' else 'dl'
            reports = row.get('workloadReports')
            require(type(reports) is list and len(reports) == 1, 'typed_workload_reports_missing')
            report = reports[0]
            binding = report.get('binding') or {}
            native = next((b for b in context.bootstrap_commission.bindings if b.ue_id == demand.ue_id), None)
            key = SessionKey(*json.loads(binding['sessionKey']))
            require(native is not None and (key.network_scope, key.supi) == (native.network_scope, native.supi)
                    and binding.get('deviceId') == demand.ue_id and binding.get('generation') == raw['generation']
                    and binding.get('supi') == key.supi and binding.get('sessionId') == key.pdu_session_id
                    and binding.get('smContextRef') == key.established_epoch
                    and report.get('continuous') is True and report.get('direction') == direction
                    and row.get('trafficRunIds') == [report.get('nativeJobId')])
            handle = resources.traffic_execution._continuous_jobs.get((key.token, direction))
            require(handle is not None and handle.claim.data['job_id'] == report['nativeJobId']
                    and handle.job.get('roundFence', {}).get('roundId') == raw['roundId']
                    and handle.job['roundFence'].get('generation') == raw['generation'])
            require(handle.job['binding'] == binding and handle.job['offered_mbps'] == demand.traffic_bps/1_000_000
                    and handle.job['duration'] == traffic.measurement_window_ms//1000)
            if sender_load_only:
                interval = _current_sender_interval(handle,report,clock=self.clock,maximum_age=self.maximum_age)
                results.append((key.token, direction, interval))
                continue
            checked_at = self.clock()
            if managed_binding is not None:
                validate_current_window(handle.job, report, now=checked_at)
            else:
                validate_window(handle.job, report, now=checked_at)
                require(0 <= checked_at-report['finishedAt'] <= clamp_max_age(self.maximum_age), 'observation_stale')
            expected_route = report.get('serviceRoute') or {}
            for field, role, sender in (('receiverInterval', 'server' if direction == 'ul' else 'client', False),
                                        ('senderInterval', 'client' if direction == 'ul' else 'server', True)):
                interval = report.get(field) or {}
                interval_end = timestamp(interval.get('source_end'))
                interval_current = (type(interval_end) in (int,float) and math.isfinite(interval_end)
                    and interval_end <= checked_at) if managed_binding is not None else (
                        interval_end is not None and 0 <= checked_at-interval_end <= clamp_max_age(self.maximum_age))
                with handle.collector.lock:
                    require(sum(actual == interval for actual in handle.collector.intervals[role]) == 1,
                            'typed_workload_interval_not_in_native_history')
                require(interval.get('binding') == binding and interval.get('route') == expected_route
                        and interval.get('job_id') == report['nativeJobId'] and interval.get('direction') == direction
                        and interval.get('round_fence') == {k:handle.job['roundFence'].get(k)
                            for k in ('roundId','generation','populationRevision')}
                        and interval.get('role') == role and interval.get('sender') is sender
                        and interval.get('source_clock_verified') is True
                        and interval.get('source') == 'native-iperf3-json-stream'
                        and report.get('flow_id') == str(interval.get('cookie'))+':'+direction
                        and interval_current,
                        'typed_workload_interval_invalid')
            require(report['receivedMbps'] == report['receiverInterval']['bits_per_second']/1_000_000
                    and report['offeredObservedMbps'] == report['senderInterval']['bits_per_second']/1_000_000
                    and report['receivedBytes'] == report['receiverInterval']['bytes']
                    and report['packets'] == report['receiverInterval']['packets']
                    and report['lostPackets'] == report['receiverInterval']['lost_packets']
                    and report['startedAt'] == report['receiverInterval']['source_start']
                    and report['finishedAt'] == report['receiverInterval']['source_end'])
            if closed_windows is not None:
                closed_handle, closed_report, route = closed_windows[demand.demand_id]
                require(closed_handle is handle and closed_report == report, 'typed_workload_process_changed')
                client = handle.confirm_managed(absent=False, deadline=time.monotonic()+10)
            elif callable(getattr(getattr(handle, 'guard', None), 'read_route', None)):
                with ThreadPoolExecutor(max_workers=2) as workers:
                    verified = workers.submit(copy_context().run, handle._verify, read_route=True)
                    confirmed = workers.submit(copy_context().run, handle.confirm_managed,
                        absent=False, deadline=time.monotonic()+10)
                    route, client = verified.result(), confirmed.result()
            else:
                handle._verify()
                client = handle.confirm_managed(absent=False, deadline=time.monotonic()+10)
                route = resources.service_routes.for_session(raw, binding)
            with handle.collector.lock:
                require(handle.collector.failure is None and report.get('nativeProcesses') == handle.collector.native_processes
                        and client == report['nativeProcesses'].get('client'), 'typed_workload_process_changed')
            require({k:v for k,v in route.items() if k != 'observed_at'} ==
                    {k:v for k,v in expected_route.items() if k != 'observed_at'}
                    and route.get('round_id') == raw['roundId'] and route.get('owner_id') == raw['roundId']
                    and route.get('application_run_id') == raw['roundId']
                    and route.get('application_instance_id') == row.get('applicationInstanceId')
                    and route.get('demand_group_id') == demand.demand_id
                    and route.get('native_path_verified') is True, 'typed_workload_path_changed')
            results.append((demand, row, report, key, route))
        # Active demands were already required to carry a report above.
        require(bool(results), 'typed_workload_not_active')
        if managed_binding is not None:
            require(binding_reader(raw['roundId'],owner,intent=selected_intent) == managed_binding,
                    'native_observation_scope_changed')
        closing, latest = ledger.authority.iteration_context(raw['roundId'], owner)
        require(latest == raw and closing == current, 'native_observation_scope_changed')
        return definition, results

    async def refresh_city_workload(self, intent, *, deadline, not_before=None, with_routes=False):
        """Observe already-running jobs; never launch, retry or extend a lease."""
        from backend.onprem.intents.application.execution import invoke
        context = self.ports.city_scenario_context()
        if context is None or self.ports.intent_observation_source() is not None:
            return
        ledger = context.round_ledger
        current = await invoke(ledger.authority.read)
        _, raw = await invoke(ledger.authority.iteration_context,current['roundId'],current['principalId'])
        managed_current = False
        if raw['requestId'].startswith(CITY_START_REQUEST_PREFIX):
            getter=getattr(ledger.authority,'read_native_intent_binding',None)
            if not callable(getter):
                raise ContractError('typed_workload_managed_intent_binding_unavailable')
            getter(raw['roundId'],current['principalId'],intent=intent)
            managed_current = intent.validity_mode == 'scenario-managed'
        return await self._refresh_owned_city_workload(context, raw, current['principalId'],
            deadline=deadline if managed_current else min(deadline,intent.valid_until),
            not_before=not_before, legacy_intent_id=None if raw['requestId'].startswith(CITY_START_REQUEST_PREFIX) else intent.intent_id,
            with_routes=with_routes)

    async def refresh_managed_startup_workload(self, run_id, owner, *, deadline, city_observer=None):
        """Refresh the owned producer before the scenario binds its managed intent."""
        from backend.onprem.intents.application.execution import invoke
        context = self.ports.city_scenario_context()
        current, raw = await invoke(context.round_ledger.authority.iteration_context, run_id, owner)
        control = current.get('controlReceipt') or {}
        if (not raw['requestId'].startswith(CITY_START_REQUEST_PREFIX) or control.get('nativeIntentBinding')
                or control.get('phase', 'awaiting-traffic') not in {'awaiting-traffic', 'ready-for-decision'}):
            raise ContractError('typed_workload_intent_binding_changed')
        return await self._refresh_owned_city_workload(context, raw, owner, deadline=deadline, with_routes=True,
            **({'city_observer':city_observer} if city_observer is not None else {}))

    async def _refresh_owned_city_workload(self, context, raw, owner, *, deadline, not_before=None,
                                           legacy_intent_id=None, with_routes=False, city_observer=None):
        from backend.onprem.intents.application.execution import invoke
        from backend.onprem.runtime.scenarios.engine import NativeDeadline
        from backend.onprem.core.struct_digest import digest
        receipt=raw['startupReceipt']
        definition=await invoke(context.city_scenario_repository.read_city_definition,raw['roundId'],
            config_revision=receipt['configRevision'],scenario_revision=receipt['scenarioRevision'])
        if (definition is None or definition.config_revision!=context.bootstrap_commission.city.config_revision
                or digest(definition)!=raw['cityScenarioDefinitionDigest']):
            raise ContractError('typed_workload_identity_changed')
        resources=context.round_coordinator.resources
        request=(await invoke(context.city_scenario_repository.find,request_id=raw['requestId']))['configuration']
        if legacy_intent_id is not None and request.get('aiIntentId') != legacy_intent_id:
            raise ContractError('typed_workload_intent_binding_changed')
        active=[r for r in receipt['demands'] if r['state']=='traffic-active']
        handles=[]
        for row in active:
            demand=next(d for d in definition.demands if d.demand_id==row['demandId'] and d.ue_id==row['ueId'])
            traffic,_,_=resources.city_workload_policy(definition,demand,request)
            direction='ul' if traffic.direction=='uplink' else 'dl'
            report=row['workloadReports'][0]
            handle=resources.traffic_execution._continuous_jobs.get((report['binding']['sessionKey'],direction))
            if (handle is None or handle.claim.data['job_id'] not in row['trafficRunIds']
                    or handle.job['roundFence'].get('roundId')!=raw['roundId']
                    or handle.job['roundFence'].get('generation')!=raw['generation']
                    or handle.job['offered_mbps']!=demand.traffic_bps/1_000_000):
                raise ContractError('typed_workload_process_changed')
            handles.append(handle)
        if not handles:
            raise ContractError('typed_workload_reports_missing')
        # Effect verification already waited for a post-installation history.
        # A completed recent interval from that same stream can close the cut.
        cutoff = self.clock() if not_before is None else max(not_before, self.clock()-clamp_max_age(self.maximum_age))
        captured=await resources.capture_continuous_windows([h.job for h in handles],
            not_before=cutoff,
            deadline=NativeDeadline.at(deadline,clock=self.clock),expected_handles=handles,
            **({'with_routes': True} if with_routes else {}),
            **({'city_observer':city_observer} if city_observer is not None else {}))
        reports, routes = captured if with_routes else (captured, None)
        await invoke(context.round_ledger.authority.record_city_workload_observation,raw['roundId'],
            principal_id=owner,expected_sequence=raw['sequence'],
            reports=[dict(demandId=row['demandId'],workloadReports=[report]) for row,report in zip(active,reports)])
        if routes is not None:
            return {row['demandId']: (handle, report, routes[report['binding']['sessionKey']])
                    for row, handle, report in zip(active, handles, reports, strict=True)}

    def from_city_workload(self, raw, intent, *, closed_windows=None):
        if closed_windows is None:
            definition, rows = self.city_workload_rows(raw, intent=intent)
        else:
            definition, rows = self._city_workload_rows(raw, intent=intent, closed_windows=closed_windows)
        if intent is None or intent.validity_mode != 'scenario-managed':
            return self._normalize_city_workload(raw,intent,definition,rows)
        authority = self.ports.city_scenario_context().round_ledger.authority
        return self._current_city_workload_snapshot(raw,intent,definition,rows,
            authority.read_native_intent_binding)

    def reserved_city_workload_snapshot(self, raw, intent, *, closed_windows=None):
        """Observe a reserved identity without minting bound or active authority."""
        definition, rows = self._city_workload_rows(raw,reserved_intent=intent,closed_windows=closed_windows)
        authority = self.ports.city_scenario_context().round_ledger.authority
        return self._current_city_workload_snapshot(raw,intent,definition,rows,
            authority.read_reserved_native_intent_binding)

    def _current_city_workload_snapshot(self, raw, intent, definition, rows, reader):
        authority = self.ports.city_scenario_context().round_ledger.authority
        owner = authority.read().get('principalId')
        current, producer = authority.iteration_context(raw['roundId'],owner)
        if producer != raw:
            raise ContractError('native_observation_scope_changed')
        opening = reader(raw['roundId'],owner,intent=intent)
        snapshot = self._normalize_city_workload(raw,intent,definition,rows)
        if (reader(raw['roundId'],owner,intent=intent) != opening
                or authority.iteration_context(raw['roundId'],owner) != (current,raw)):
            raise ContractError('native_observation_scope_changed')
        return snapshot

    @staticmethod
    def city_session_binding(demand,row,report,key,route):
        import json
        from uuid import UUID
        binding = report['binding']
        session_identity = row.get('sessionKey') or {}
        smf, boot, native_context = json.loads(session_identity['generation'])
        if (session_identity.get('ueId') != demand.ue_id or session_identity.get('pduSessionId') != key.pdu_session_id
                or native_context != key.established_epoch
                or UUID(route['path_revision'].split(':',1)[0]).hex != boot):
            raise ContractError('typed_workload_session_changed')
        return SessionBinding(key, f"{binding['snssai']['sst']}-{binding['snssai']['sd']}",
            binding['dnn'], smf, binding['upf'], binding['slice'], '', demand.service_id, route['path_revision'])

    @staticmethod
    def _current_offered(raw, sessions):
        """Actual sender reports only; requested traffic never becomes evidence."""
        rates={}
        by_identity={(s.key.supi,str(s.key.pdu_session_id)):s for s in sessions}
        for row in raw.get('measurements',()):
            for report in row.get('windows',()):
                binding=report.get('binding',{})
                session=by_identity.get((binding.get('supi'),str(binding.get('sessionId'))))
                direction=report.get('direction')
                value=report.get('offeredObservedMbps')
                if (session is None or direction not in ('ul','dl')
                        or report.get('source')!='native-iperf3-receiver'
                        or binding.get('smContextRef')!=session.key.established_epoch
                        or type(value) not in (int,float) or not math.isfinite(value) or value<0):
                    continue
                target=rates.setdefault(session.key.token,{})
                if direction in target:
                    return {}
                target[direction]=value*1_000_000
        return rates

    @staticmethod
    def _current_requested(raw, sessions):
        actions = raw.get('actions', ())
        aggregates = [a for a in actions if a.get('kind') == 'traffic_aggregate']
        if aggregates:
            latest = aggregates[-1]
            ids = latest.get('shardActionIds')
            if latest.get('accepted') is not True or not isinstance(ids, list):
                return {}
            windows = [a for a in actions if a.get('id') in ids]
            if len(windows) != len(ids) or [a.get('id') for a in windows] != ids:
                return {}
        else:
            windows = [a for a in actions if a.get('kind') == 'traffic_window'][-1:]
        if not windows or any(a.get('accepted') is not True or a.get('cleanupVerified') is not True for a in windows):
            return {}
        unique_supis = len({s.key.supi for s in sessions}) == len(sessions)
        rates = {}
        for window in windows:
            explicit = window.get('offeredBySession')
            if isinstance(explicit, dict):
                values = explicit
            elif unique_supis and isinstance(window.get('offeredBySupi'), dict):
                values = {s.key.token: window['offeredBySupi'][s.key.supi] for s in sessions
                          if s.key.supi in window['offeredBySupi']}
            else:
                return {}
            for key, value in values.items():
                if key in rates:
                    return {}
                from backend.onprem.domain.scenarios.workload import valid_rate, direction_rate
                if not valid_rate(value):
                    return {}
                rates[key] = {direction: direction_rate(value, direction) * 1000 for direction in ('ul', 'dl')}
        return rates if set(rates) == {s.key.token for s in sessions} else {}
