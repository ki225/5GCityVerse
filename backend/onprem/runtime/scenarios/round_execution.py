"""Activate and execute the admitted round workload."""
from __future__ import annotations
from backend.onprem.domain.scenarios.lifecycle import read_cleanup, operation_progress
import asyncio
import time
from copy import deepcopy
from backend.onprem.core.errors import EvidenceUnavailable, RoundRuntimeBlocked
from backend.onprem.core.time_codec import timestamp
from backend.onprem.domain.evidence.sessions import V2
from backend.onprem.domain.intents.policy_errors import PolicyBlocked
from backend.onprem.domain.evidence.ue import RequestGuardDiagnostic
from backend.onprem.runtime.clients.errors import native_window_reason, failure_code, safe_reason
from backend.onprem.runtime.scenarios.engine import action
from backend.onprem.runtime.scenarios.engine import (
    OwnedRoundCancelled,
    ScenarioRoundCancelled,
    _valid_scenario_cancel_marker,
)


class _RoundExecutionMixin:
    def _check_cancel(self):
        if self._cancel.is_set():
            owned=self._owned_cancellation()
            if owned is not None:
                raise owned
            scenario = self._scenario_cancellation()
            if scenario is not None:
                raise scenario
            raise RoundRuntimeBlocked("Round cancelled")

    def _scenario_cancellation(self):
        """Read-only classification, never a native teardown authorization."""
        if not self._cancel.is_set():
            return None
        try:
            current = read_cleanup(self.ledger)
            markers = [a for a in current.get('actions', ()) if a.get('kind') == 'scenario_cancel_requested']
            attached = getattr(self, 'scenario_attachment_reader', None)
            if (len(markers) != 1 or not callable(attached)
                    or attached(current['roundId']) is not None
                    or self._intent_lease(current['roundId']) is not None
                    or markers[0].get('generation') != current.get('generation')
                    or not _valid_scenario_cancel_marker(current, markers[0], self._wall_clock())):
                return None
            return ScenarioRoundCancelled(markers[0])
        except Exception:
            return None

    def _owned_cancellation(self):
        reader=getattr(self.ledger.leases,'intent_traffic_drain_authority',None)
        if not callable(reader):return None
        try:
            current=self.ledger.queries.ownership_control()
            authority=reader(current['roundId'])
            if authority is None:return None
            lease,permit=authority['lease'],authority['permit']
            permit.validate(lease,self._wall_clock())
            return OwnedRoundCancelled(current['roundId'],lease,permit)
        except Exception:
            return None  # Missing/foreign/stale authority stays a real guard failure.

    async def _execute(self, round_id):
        """Old allocation/full-cohort startup is no longer executable."""
        raise RoundRuntimeBlocked("startup_executor_not_configured")

    async def _hold_configuration(self, round_id):
        """Retired scenario traffic loop; no implicit restart or resampling."""
        raise RoundRuntimeBlocked("startup_executor_not_configured")

    def _intent_lease(self,round_id=None):
        reader=getattr(self.ledger.leases,'intent_traffic_lease',None)
        return reader(round_id) if callable(reader) else None

    async def _renew_intent_traffic(self,lease):
        """Historical leases cannot authorize new scenario dispatch."""
        raise RoundRuntimeBlocked("startup_executor_not_configured")

    async def _ensure_intent_restored(self,round_id):
        """Read explicit completed restoration only; never initiate auto-restore."""
        entry = await asyncio.to_thread(self._intent_lease, round_id)
        if entry is None or entry['state'] in {'released', 'draining', 'drained'}:
            return
        raise RoundRuntimeBlocked('Historical intent restoration requires explicit owned reconciliation')

    async def _hold_intent_traffic(self,round_id):
        """Timed scenario hold/expiry execution is retired."""
        raise RoundRuntimeBlocked("startup_executor_not_configured")

    async def finish_intent_traffic(self,lease,proof):
        """Retired entry: reject before accessing journals or native resources."""
        raise RoundRuntimeBlocked('scenario.legacy_cleanup_retired')

    async def drain_intent_traffic(self,lease,permit):
        """Retired entry: reject before accessing journals or native resources."""
        raise RoundRuntimeBlocked('scenario.legacy_cleanup_retired')

    async def _complete_or_drain(self,current,proof):
        """Whole-generation scenario cleanup is retired."""
        raise RoundRuntimeBlocked('scenario.legacy_cleanup_retired')

    async def _release_constrained_fixture(self, current):
        if any(a.get("kind") == "scenario_validation_track" for a in current.get("actions", ())):
            raise RoundRuntimeBlocked("Archived fixture requires operator reconciliation")

    def _record_execution_failure(self, exc):
        """Persist sanitized causal stage atomically before cleanup changes it."""
        current = read_cleanup(self.ledger)
        if type(exc) is ScenarioRoundCancelled:
            owned = self._scenario_cancellation()
            if owned is not None and owned.cancellation == exc.cancellation:
                # The durable request and cancelled window already retain the
                # exact lineage. Do not introduce another policy-action kind or
                # overwrite an earlier failed/passed execution outcome.
                if current.get('executionOutcome') is None:
                    self._update(executionOutcome='cancelled')
                return
        if type(exc) is OwnedRoundCancelled:
            owned=self._owned_cancellation()
            if owned is not None and owned.cancellation==exc.cancellation:
                self._update(executionOutcome='cancelled',actions=[*current['actions'],
                    action('owned_round_cancelled',requested=False,accepted=False,
                           cancellation=deepcopy(exc.cancellation))])
                return
        if any(item.get("kind") == "execution_failure" for item in current["actions"]):
            return  # Retry/recovery must not replace the original cause.
        stage = current.get("stage")
        stages = {"preflight", "allocating", "registering", "establishing_pdu",
                  "verifying_connectivity", "measuring_baseline", "measuring_result", "results_ready"}
        from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
        evidence_type = type(exc) in (EvidenceUnavailable, EvidenceConflict, EvidenceIntegrityFault)
        receipt = {**action("execution_failure"), "requested": False,
                   "stage": stage if stage in stages else "unknown",
                   "code": failure_code(exc), "observedAt": timestamp(),
                   "errorType": type(exc).__name__ if evidence_type else
                       "PolicyBlocked" if isinstance(exc, PolicyBlocked) else
                       "RoundRuntimeBlocked" if isinstance(exc, RoundRuntimeBlocked) else "UnexpectedError"}
        if evidence_type:
            blocker = {
                'Current UE generation requires operator reconciliation before resize or retirement': 'ue.generation_not_ready',
                'Durable UE retirement quarantine blocks controller mutation': 'ue.retirement_quarantine',
                'UE allocation generation changed during native refresh': 'ue.request_generation_changed',
            }.get(str(exc))
            if blocker:
                receipt['nativeRequestBlocker'] = blocker
        diagnostic = RequestGuardDiagnostic.normalize(getattr(exc, 'nativeRequestDiagnostic', None))
        if diagnostic:
            receipt['nativeRequestDiagnostic'] = diagnostic
        if isinstance(getattr(exc, "nativeSnapshotDiagnostic", None), dict):
            receipt["nativeSnapshotDiagnostic"] = deepcopy(exc.nativeSnapshotDiagnostic)
        windows = [a for a in current['actions'] if a.get('kind') == 'traffic_window']
        window_timeout = bool(windows and any(d.get('reasonCode') == 'traffic.original_deadline_exhausted'
            for d in windows[-1].get('failureDiagnostics', ())))
        self._update(executionOutcome="cancelled" if self._cancel.is_set() else "failed",
                     operationProgress=operation_progress('failed', str(stage or 'execution'),
                         reason=('operation.timeout' if window_timeout or isinstance(exc, TimeoutError) or str(exc) == 'Native connectivity setup deadline exceeded'
                             else 'native.registration_rejected' if str(exc) == 'ue.registration_rejected'
                             else 'execution.ownership_conflict' if str(exc) in {'Native generation was superseded', 'Round ownership changed', 'Persistent scenario ownership changed'}
                             else 'execution.rejected')),
                     actions=[*current["actions"], receipt],
                     errors=[*current["errors"], "Execution blocked: " + safe_reason(exc)])

    async def _established(self):
        """Startup receipt executor is uncommissioned; never synthesize readiness."""
        raise RoundRuntimeBlocked("startup_executor_not_configured")

    async def _publish_city_demand_observation(self, snapshot):
        if snapshot.get('allocationMode') != 'continuous':
            return
        observer = self.city_demand_observer
        if not callable(observer):
            raise RoundRuntimeBlocked('City demand session publication is unavailable')
        current = await asyncio.to_thread(self.ledger.queries.live_snapshot, snapshot['roundId'])
        if (current.get('roundId') != snapshot['roundId']
                or current.get('generation') != snapshot['generation']
                or current.get('allocationId') != snapshot.get('allocationId')
                or current.get('demandId') != snapshot.get('demandId')):
            raise RoundRuntimeBlocked('City demand observation owner changed')
        result = observer(current, expected_round_sequence=current['sequence'],
                          expected_generation=current['generation'])
        if not hasattr(result, '__await__'):
            raise RoundRuntimeBlocked('City demand observer must be asynchronous')
        await result

    async def _verify_spatial_connection(self, *, deadline=None):
        from backend.onprem.runtime.scenarios.engine import observe_until
        limit = deadline if deadline is not None else self._monotonic() + min(15, self.setup_timeout)
        async def waiting(error, budget):
            await asyncio.to_thread(self._update, operationProgress=operation_progress(
                'waiting_evidence', 'connection_setup', waiting_for='native_spatial_evidence',
                retry_after=min(self.poll_seconds, budget), reason='native.observation_unavailable'))
        async def retrying():
            await asyncio.to_thread(self._update, operationProgress=operation_progress(
                'retrying', 'connection_setup', waiting_for='native_spatial_evidence'))
        patch = await observe_until(self._capture_spatial_connection,
            remaining=lambda: limit-self._monotonic(),
            retryable=lambda error: isinstance(error, (EvidenceUnavailable, TimeoutError)),
            waiting=waiting, retrying=retrying, before_read=self._check_cancel,
            interval=self.poll_seconds)
        if patch is not None:
            self._update(**patch)

    async def _capture_spatial_connection(self):
        snapshot = read_cleanup(self.ledger)
        if not snapshot.get("spatialDemand"):
            return
        verify = getattr(self.resources, "verify_spatial_bindings", None)
        if not callable(verify):
            raise RoundRuntimeBlocked("Native spatial attachment verification is not configured")
        from backend.onprem.runtime.scenarios.engine import run_blocking
        evidence = await run_blocking(verify, snapshot)
        if not isinstance(evidence, dict) or not evidence.get("bindings"):
            raise EvidenceUnavailable("Native spatial attachment evidence is incomplete")
        actual = {row.get("supi"): row for row in evidence["bindings"]}
        expected = {row["supi"]: row for row in snapshot["perUe"]}
        if (len(actual) != len(evidence["bindings"]) or set(actual) != set(expected)
                or evidence.get("generation") != snapshot["generation"]
                or evidence.get("topologyRevision") != snapshot["spatialDemand"]["topologyRevision"]
                or any(not row.get("servingCellId") or not row.get("gnbId") or not row.get("gnbPodUid")
                       or row.get("demandGroupId") != expected[supi].get("demandGroupId")
                       for supi, row in actual.items())):
            raise RoundRuntimeBlocked("Native spatial attachment scope differs from requested UE allocation")
        spatial = deepcopy(snapshot["spatialDemand"])
        spatial["actualBindings"] = deepcopy(evidence["bindings"])
        spatial["generation"] = snapshot["generation"]
        spatial["observedAt"] = evidence.get("observedAt")
        per_ue = deepcopy(snapshot["perUe"])
        for row in per_ue:
            native = actual.get(row["supi"], {})
            row["ranBinding"] = deepcopy(native)
            for key in ("servingCellId", "servingGnb", "demandGroupId", "sourceLocation", "ranBinding"):
                if key in native:
                    row[key] = deepcopy(native[key])
        connectivity = deepcopy(snapshot["connectivityEvidence"])
        connectivity["spatialRan"] = deepcopy(evidence)
        # This is the same verified identity set, enriched with independently
        # checked radio membership. Keep the durable PCF scope join coherent.
        connectivity["identities"] = deepcopy(snapshot['perSession'] if snapshot.get('schemaVersion') == V2 else per_ue)
        return dict(spatialDemand=spatial, connectivityEvidence=connectivity, perUe=per_ue)

    async def _measure_with_deadline(self, stage, deadline):
        return await self._measure(stage, deadline=deadline)

    async def _capture_ready_windows(self, jobs, prepared, deadline):
        from backend.onprem.runtime.scenarios.engine import observe_until
        from backend.onprem.runtime.scenarios.engine import ExecutionDeadlineExceeded
        not_before = time.time()-max(job['duration'] for job in jobs)
        transient = {'traffic.native_evidence_unavailable', 'traffic.native_read_timeout',
                     'traffic.original_deadline_exhausted', 'traffic.control_plane_unavailable'}
        async def read():
            return await self.resources.capture_continuous_windows(
                jobs, not_before=not_before, deadline=deadline, expected_handles=prepared)
        async def waiting(error, budget):
            await asyncio.to_thread(self._update, operationProgress=operation_progress(
                'waiting_evidence', 'receiver_measurement', waiting_for='fresh_receiver_window',
                retry_after=min(self.poll_seconds, budget), reason=native_window_reason(error)))
        async def retrying():
            await asyncio.to_thread(self._update, operationProgress=operation_progress(
                'retrying', 'receiver_measurement', waiting_for='fresh_receiver_window'))
        reports = await observe_until(read, remaining=deadline.remaining,
            retryable=lambda error: native_window_reason(error) in transient,
            waiting=waiting, retrying=retrying, before_read=self._check_cancel,
            interval=self.poll_seconds, exhausted=ExecutionDeadlineExceeded)
        await asyncio.to_thread(self._update,
            operationProgress=operation_progress('running', 'receiver_measurement'))
        return reports

    async def _measure(self, stage, *, deadline=None):
        async with self._population_window_lock:
            if callable(self.population_refresh):
                await self.population_refresh()
            return await self._measure_locked(stage, deadline=deadline)

    async def _recover(self):
        """Retired entry: reject before accessing journals or native resources."""
        raise RoundRuntimeBlocked('scenario.legacy_cleanup_retired')

    async def _cleanup_group_policy(self, snapshot):
        if any(a.get('kind') in {'group_policy_plan', 'adaptive_qer_cleanup'} for a in snapshot['actions']):
            raise RoundRuntimeBlocked('Archived group policy requires operator reconciliation')

    async def _owned_stop(self,snapshot,*,recovery=False):
        """Retired entry: reject before accessing journals or native resources."""
        raise RoundRuntimeBlocked('scenario.legacy_cleanup_retired')

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
import hashlib
import json


class _RoundWorkloadLaunchMixin:
    def _selected_pdu_readback(self, source, gnb, upf, association, snapshot):
        """Bind fresh exact-identity reads for this one activation's final guard."""
        from backend.onprem.runtime.policy.pending_admission import PendingAdmissionCoordinator
        from backend.onprem.runtime.sources.policy_candidates import _native_epoch
        from backend.onprem.domain.intents.infrastructure import digest
        target, = (key for key, iid in source.instances['upf'].items() if iid == upf.instance_id)
        spec = source.paths.targets[target]
        smf_target, = (t for t in source.registration_config.smfs
                       if source.instances['smf'].get(t.logical_id) == association.smf_instance_id)
        smf, = (n for n in snapshot.nf_instances if n.instance_id == association.smf_instance_id
                and n.incarnation == association.smf_incarnation)
        gnb_target, = (t for t in source.registration_config.gnb_targets
                       if source.instances['gnb'].get(t.logical_id) == gnb.instance_id)
        peers = ((gnb_target.pod_name, gnb), (smf_target.pod_name, smf),
                 (spec['pod_name'], upf))

        def readback(installation):
            self.city_context.city_deployment_authority(ownership=False)
            for name, peer in peers:
                pod = source.paths.client.call('get', 'pod', name, '-o', 'json')
                uid = pod.get('metadata', {}).get('uid')
                if (uid not in peer.pod_uids or pod['metadata'].get('deletionTimestamp')
                        or pod.get('status', {}).get('phase') != 'Running'
                        or digest(dict(podUid=uid, containerEpoch=_native_epoch(pod))) != peer.incarnation):
                    raise EvidenceUnavailable('Selected PDU source Pod incarnation changed')
            state = source.upf_control.read(target)
            if (state.get('complete') is not True or state.get('registered') is not True
                    or state.get('accepting') is not True or state.get('pfcp_associated') is not True
                    or state.get('network_scope') != installation.admission.identity.network_scope
                    or state.get('target_upf_id') != installation.admission.target_upf_id
                    or state.get('smf_boot_epoch') != installation.native_boot_epoch):
                raise EvidenceConflict('Selected SMF admission target changed')
            coordinator = PendingAdmissionCoordinator(source.upf_control.admission_api(), clock=source.clock)
            return coordinator.recover_installation(installation.admission, installation.operation_id,
                                                   installation.native_boot_epoch), state
        return readback

    def configure_city_application(self):
        """Compose from pinned templates and observed node identity, with real admission."""
        from backend.onprem.runtime.resources.scenario_application_service import ScenarioApplicationService
        context = self.city_context
        app = getattr(context, 'scenario_application_service', None)
        configuration = context.city_observation_configuration
        document = configuration.read()['applications']
        if document is None:
            raise EvidenceUnavailable('Pinned application sources unavailable')
        if app is None:
            controller = self.city_application_controller_factory()
            if (str(controller.journal.path) != document['applicationJournal']
                    or controller.slots != document['slots'] or controller.templates != document['templates']):
                raise EvidenceIntegrityFault('Application mutation and observation catalogs differ')
            nodes = {node for slot in controller.slots.values() for node in slot['node_ids']}
            if len(nodes) != 1:
                raise EvidenceIntegrityFault('Explicit single-host application placement required')
            node_id = next(iter(nodes))
            node = controller.client.call('get', 'node', node_id, '-o', 'json')
            if node['metadata']['name'] != node_id:
                raise EvidenceConflict('Application node identity differs')
            hostname = node['metadata']['labels']['kubernetes.io/hostname']
            executor = self.city_application_deployment_factory(controller)
            app = ScenarioApplicationService(controller, deployment_executor=executor,
                central_site_id=context.bootstrap_commission.city.definition.bootstrap.central_site_id,
                node_id=node_id, node_hostname=hostname,
                workspace=context.settings.round_state_file.parent, traffic_execution=self.traffic_execution)
            context.scenario_application_service = app
        controller = app.controller
        if (str(controller.journal.path) != document['applicationJournal']
                or controller.slots != document['slots'] or controller.templates != document['templates']):
            raise EvidenceIntegrityFault('Recovered application catalogs differ from commissioned pins')
        sources = self.city_sources_factory()
        paths = getattr(sources.get('session_reader'), 'paths', None)
        if paths is None:
            raise EvidenceUnavailable('Native application session path reader unavailable')
        self.service_routes = controller.bindings.with_session_reader(paths).for_current_operation(
            self.capture_city_current_operation)
        self.configure_city_dispatch(context.round_ledger.authority)
        self.configure_city_handoff()
        # Bootstrap may have set the ownership directory before a typed app
        # existed. Preserve that journal but bind the now-validated controller;
        # an unused intent provider must not become this listener's authority.
        directory = (getattr(self.traffic_execution, 'continuous_directory', None)
                     or context.settings.round_state_file.parent / 'scenario-traffic')
        self.traffic_execution.configure_continuous(directory,
            server_stream_factory=lambda job: controller._stream_reader(
                job['serviceRoute']['application_instance_id'], job['receiver_uid'],
                job['direction'], min(10, self.duration)))
        return app

    def prepare_city_application(self, definition, demand, producer, *, deadline_at):
        app = self.configure_city_application()
        document = self.city_context.city_observation_configuration.read()['applications']
        slots = sorted(key for key, pin in document['profileBindings'].items()
                       if pin['ref'] == demand.application_profile_ref)
        if not slots:
            raise EvidenceIntegrityFault('Application profile has no commissioned native template')
        existing = [r for r in app.journal.scenario_instances(definition.scenario_run_id)
                    if r['demandId'] == demand.demand_id]
        occupied = {r['slotId'] for r in app.journal.scenario_instances()
                    if r['state'] not in {'removed', 'unmet'}}
        slot = existing[0]['slotId'] if existing else next((key for key in slots if key not in occupied), slots[0])
        return app.prepare(scenario_run_id=definition.scenario_run_id, demand_id=demand.demand_id,
            slot_id=slot, operation_id='app-' + hashlib.sha256(json.dumps(
                [definition.scenario_run_id, demand.demand_id], separators=(',', ':')).encode()).hexdigest(),
            allocation_id=producer['allocationId'], deadline_at=deadline_at)

    def city_workload_policy(self, definition, demand, request):
        from backend.onprem.domain.city.profiles import ProfileCatalog
        profiles = ProfileCatalog(self.city_context.bootstrap_commission.source_profiles)
        ref = request.get('trafficProfileRefs', {}).get(demand.demand_id)
        _, traffic = profiles.resolve(ref, 'traffic')
        _, application = profiles.resolve(demand.application_profile_ref, 'application')
        _, execution = profiles.resolve(application.execution_policy_ref, 'application-execution')
        from backend.onprem.domain.city.profiles import validate_workload_profile
        validate_workload_profile(traffic, demand.traffic_bps)
        return traffic, application, execution

    async def _launch_startup_job(self, definition, demand, producer, receipt_row, receipt, checkpoint, *,
                                  binding, ue_pod, endpoint, port, direction, traffic, route, route_id,
                                  traffic_members, guard, registry, observation_seconds):
        """Own the flow lease, launch the continuous job, record it for the startup re-read and capture its window."""
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        fence = self._round_fence(producer)
        job = dict(binding=binding, ue_pod=ue_pod, receiver_pod=endpoint['receiver_pod'],
            receiver_uid=endpoint['pod_uid'], endpoint=endpoint['address'], port=port, direction=direction,
            offered_mbps=traffic.offered_bps / 1_000_000, duration=traffic.measurement_window_ms // 1000,
            roundFence=fence, serviceRoute=route, flowOperationId=route_id,
            ownedTrafficMembers=traffic_members)
        job.update(scenarioRunId=definition.scenario_run_id, demandId=demand.demand_id)
        flow_id = ':'.join((route_id, route['binding_id'], route['version'], str(port), direction))
        job['flowId'] = flow_id
        lease = dict(route, flow_operation_id=route_id, flow_direction=direction, flow_port=port,
                     flow_container=route['direction_containers'][direction])
        await asyncio.to_thread(registry.acquire_flow, flow_id, lease)
        self.traffic_execution._continuous_flow_leases[flow_id] = lease
        workload_started_at = time.time()
        launch_deadline = time.monotonic() + observation_seconds + 15

        async def record_launch(running):
            # The launch is out: its run id is durable before any process readback can fail.
            receipt_row['trafficRunIds'] = [running.claim.data['job_id']]
            receipt_row.update(state='pending', reason='launch-readback-required')
            await checkpoint(receipt)

        self._launch_attempted().add(demand.demand_id)
        with deadline_scope(NativeDeadline.at(launch_deadline, clock=time.monotonic)):
            running = await self.traffic_execution._ensure_continuous_job(job, guard=guard,
                opening_observation_seconds=observation_seconds, on_launched=record_launch)
        self.__dict__.setdefault('_startup_workload_jobs', {})[demand.demand_id] = (job, running)
        self.__dict__.setdefault('_startup_workload_started', {})[demand.demand_id] = workload_started_at
        receipt_row['trafficRunIds'] = [running.claim.data['job_id']]
        receipt_row.update(state='pending', reason='actual-workload-census-required')
        await checkpoint(receipt)
        reports = await self._read_startup_windows(demand.demand_id)
        receipt_row.update(state='traffic-active', reason=None, workloadReports=list(reports))

from contextvars import ContextVar
from backend.onprem.runtime.scenarios.round_startup import STALE_CANDIDATE, _StartupCandidateRejected


_pdu_admission_readback = ContextVar('pdu_admission_readback', default=None)


class _RoundActivationMixin:
    def validate_city_activation(self, mutation):
        """Final native boundary: immutable request, live owner and fresh absence."""
        from backend.onprem.core.native_dispatch import KubeadmMutationKind
        context = self.city_context
        commission = context.bootstrap_commission
        target, request = json.loads(mutation.target_json), json.loads(mutation.input_text or '{}')
        scope = target.get('cityScenario') or {}
        current = context.round_ledger.queries.live_snapshot()
        import msgspec
        from backend.onprem.domain.city.scenario import ScenarioDefinition
        from backend.onprem.core.struct_digest import digest
        from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
        submission = ScenarioScheduleRepository(context.round_ledger.database, initialize=False).find(
            request_id=current.get('requestId'))
        body = submission['configuration'] if submission else {}
        try:
            definition = msgspec.convert(body.get('cityScenarioDefinition'), type=ScenarioDefinition, strict=True)
        except (ValueError, TypeError, msgspec.ValidationError):
            raise EvidenceIntegrityFault('Exact immutable city definition required') from None
        authorized_demands = [d for d in definition.demands
                              if d.demand_id == scope.get('demandId') and d.ue_id == scope.get('ueId')]
        if (definition.scenario_run_id != scope.get('scenarioRunId')
                or digest(definition) != current.get('cityScenarioDefinitionDigest')
                or len(authorized_demands) != 1
                or scope.get('demandId') not in body.get('pduCreationAuthorizedDemands', [])):
            raise EvidenceIntegrityFault('Explicit submitted PDU demand authority required')
        demand = authorized_demands[0]
        bindings = [b for b in commission.bindings if b.ue_id == demand.ue_id]
        services = [s for s in commission.city.profile(commission.city.definition.service_catalog_ref,
            'services').services if s.id == demand.service_id]
        if (len(bindings) != 1 or len(services) != 1 or bindings[0].supi != target.get('supi')
                or any(request.get(k) != target.get(k) for k in
                       ('supi', 'incarnation', 'operationId', 'expectedRevision'))
                or (request.get('dnn'), request.get('sst'), request.get('sd')) !=
                   (services[0].dnn, services[0].sst, services[0].sd or '')):
            raise EvidenceConflict('Native request differs from commissioned UE or submitted service')
        rows = (current.get('startupReceipt') or {}).get('demands', [])
        matches = [row for row in rows if row.get('demandId') == scope.get('demandId')
                   and row.get('ueId') == scope.get('ueId')]
        if (mutation.kind is not KubeadmMutationKind.UE_SESSION_ACTIVATE
                or (mutation.context, mutation.namespace) != (commission.context, commission.namespace)
                or target.get('bootstrapCommissionDigest') != commission.digest
                or current.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                or current.get('stage') != 'starting' or current.get('roundId') != scope.get('scenarioRunId')
                or current.get('generation') != scope.get('generation') or len(matches) != 1
                or matches[0].get('state') != 'pending'
                or (matches[0].get('activation') or {}).get('target') != target
                or matches[0]['activation'].get('request') != request):
            raise EvidenceConflict('Exact pending city activation authority required')
        control = self.controller.driver.registration_control
        native, identity = control.status(target['podIdentity'][0], target['supi'])
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        if remaining_timeout(commission.registration.control_timeout_ms / 1000) < commission.registration.control_timeout_ms / 1000:
            raise EvidenceUnavailable('Approved native timeout exceeds remaining startup deadline')
        if (list(identity) != target['podIdentity'] or native['incarnation'] != target['incarnation']
                or native['revision'] != target['expectedRevision'] or native['operationId']
                or type(request.get('expectedPduSessionId')) is not int
                or native.get('nextPduSessionId') != request['expectedPduSessionId']
                or native['sessionState'] != 'absent' or native['registrationState'] != 'registered'
                or target['registrationProfileSha256'] != commission.registration.digest
                or tuple(control.command(identity[0], 'activate')) != mutation.argv
                or request['timeoutMilliseconds'] != commission.registration.activation_timeout_ms):
            raise EvidenceConflict('Native activation identity or confirmed absence changed')
        allocation = context.city_allocation_repository.get_allocation(
            current['allocationId'], context.round_ledger.authority.read()['principalId'])
        if allocation is None or allocation.get('status') != 'active':
            raise EvidenceUnavailable('Active city allocation authority unavailable')
        from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
        recorded = matches[0].get('admission') or {}
        installation = AdmissionInstallation.from_dict(recorded.get('installation') or {})
        expected = installation.admission
        if (recorded.get('state') != 'installed' or expected.owner_id != definition.scenario_run_id
                or expected.identity.network_scope != bindings[0].network_scope
                or expected.identity.nonce != target['operationId']
                or expected.identity.supi != target['supi']
                or expected.identity.pdu_session_id != request['expectedPduSessionId']
                or installation.operation_id != target['operationId'] or not expected.active(time.time())):
            raise EvidenceUnavailable('Exact live installed UPF admission required')
        scoped = _pdu_admission_readback.get()
        if scoped is not None and scoped[:2] == (target['operationId'], recorded['upfInstanceId']):
            recovered, upf = scoped[2](installation)
        else:
            with self.city_admission_operation(recorded['upfInstanceId']) as (coordinator,upf):
                recovered = coordinator.recover_installation(expected, installation.operation_id,
                                                             installation.native_boot_epoch)
        if recovered != installation or upf['smf_boot_epoch'] != installation.native_boot_epoch:
            raise EvidenceConflict('Native UPF admission lineage changed')
        if remaining_timeout(commission.registration.control_timeout_ms / 1000) < commission.registration.control_timeout_ms / 1000:
            raise EvidenceUnavailable('Approved native timeout exceeds remaining startup deadline after admission readback')

    async def _activate_city_demand(self, definition, demand, row, producer, frames,
                                    receipt, checkpoint, candidate, *, deadline):
        import msgspec
        from dataclasses import asdict
        from backend.onprem.domain.evidence.registration import AuthorizedService
        context = self.city_context
        commission = context.bootstrap_commission
        if deadline-time.monotonic() < commission.registration.control_timeout_ms / 1000:
            row.update(state='blocked', reason='approved-native-timeout-exceeds-remaining-attempt')
            await checkpoint(receipt)
            return False
        identity = next(b for b in commission.bindings if b.ue_id == demand.ue_id)
        members = [m for m in frames['population_frame'].evidence if m.proof.supi == identity.supi]
        if len(members) != 1:
            raise EvidenceUnavailable('Exact native resident required')
        member = members[0]
        control = self.controller.driver.registration_control
        native, pod = await asyncio.to_thread(control.status, member.pod_identity[0], identity.supi)
        if tuple(pod) != tuple(member.pod_identity):
            raise EvidenceUnavailable('Resident UE process changed since startup planning')
        if native['registrationState'] == 'registered' and native['sessionState'] == 'active':
            raise _StartupCandidateRejected('existing-session-needs-current-qualification', reuse=True)
        if (native['sessionState'] != 'absent' or native['operationId'] or
                native['registrationState'] != 'registered'):
            row.update(state='unknown', reason='confirmed-native-absence-changed')
            await checkpoint(receipt)
            return False
        service = next(s for s in commission.city.profile(commission.city.definition.service_catalog_ref,
            'services').services if s.id == demand.service_id)
        authorized = AuthorizedService(service.dnn, service.sst, service.sd or '')
        pdu_id = native.get('nextPduSessionId')
        if type(pdu_id) is not int or not 1 <= pdu_id <= 15:
            row.update(state='blocked', reason='native-pdu-reservation-identity-unavailable')
            await checkpoint(receipt)
            return True
        operation = (row.get('admission') or {}).get('operationId') or ('pdu-' + hashlib.sha256(json.dumps([
            producer['requestId'], self.city_context.round_ledger.authority.read()['queueId'],
            definition.scenario_run_id, demand.demand_id, candidate.gnb_instance_id,
            candidate.upf_instance_id], separators=(',', ':')).encode()).hexdigest())
        final_readback = None
        def qualify(capture):
            nonlocal final_readback
            snapshot = capture.snapshot
            if any(s.key.ue_id == demand.ue_id for s in snapshot.sessions or ()):
                raise _StartupCandidateRejected('current-session-can-be-reused', reuse=True)
            population = json.loads(capture.source_cut_json)['opening']['population']
            current = [m for m in population['evidence'] if m['proof']['supi'] == identity.supi]
            source = capture.resolved_source
            gnbs = [g for g in snapshot.gnb_instances or ()
                    if (g.instance_id, g.incarnation) == (candidate.gnb_instance_id, candidate.gnb_incarnation)]
            upfs = [u for u in snapshot.nf_instances or ()
                    if (u.instance_id, u.incarnation) == (candidate.upf_instance_id, candidate.upf_incarnation)]
            capabilities = [c for c in snapshot.nf_capabilities or ()
                            if (c.instance_id, c.incarnation) == (candidate.upf_instance_id, candidate.upf_incarnation)]
            pfcp = [p for p in snapshot.pfcp_associations or () if p.upf_instance_id == candidate.upf_instance_id
                    and p.upf_incarnation == candidate.upf_incarnation and p.associated is True]
            if (snapshot.sessions is None or len(current) != 1
                    or tuple(current[0]['pod_identity']) != tuple(pod) or current[0]['native_snapshot'] != native
                    or source.instances['gnb'].get(current[0]['serving_gnb_id']) != candidate.gnb_instance_id
                    or len(gnbs) != 1 or len(upfs) != 1 or len(capabilities) != 1 or len(pfcp) != 1
                    or any(n.state.deployment != 'running' or n.state.readiness != 'ready'
                           or n.state.health != 'healthy' for n in (*gnbs, *upfs))
                    or upfs[0].state.admission != 'accepting'
                    or type(capabilities[0].available_sessions) is not int or capabilities[0].available_sessions < 1
                    or demand.service_id not in capabilities[0].service_ids
                    or not set(demand.required_capabilities) <= set(capabilities[0].capability_tags)
                    or not any(link.from_ref == 'gnb:' + candidate.gnb_instance_id
                               and link.to_ref == 'nf:' + candidate.upf_instance_id
                               and link.interface == 'N3' and link.reachable is True
                               for link in snapshot.connectivity or ())):
                raise _StartupCandidateRejected(STALE_CANDIDATE)
            final_readback = self._selected_pdu_readback(source, gnbs[0], upfs[0], pfcp[0], snapshot)
        try:
            from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
            with deadline_scope(NativeDeadline.at(time.time()+max(0, deadline-time.monotonic()), clock=time.time)):
                await self.install_city_admission(definition, demand, candidate, row, receipt, checkpoint,
                    native, operation, pod, deadline=deadline, qualify=qualify)
        except _StartupCandidateRejected:
            raise
        except Exception as exc:
            from backend.onprem.domain.intents.admission_contracts import AdmissionRequestNotSent
            if type(exc) is AdmissionRequestNotSent and row.get('admission', {}).get('commandId'):
                command = row['admission']['commandId']
                context.round_ledger.authority.finish_city_native_dispatch(command,
                    'not-sent-' + hashlib.sha256(json.dumps(exc.request_identity).encode()).hexdigest())
                row.setdefault('admissionAttempts', []).append(row.pop('admission'))
                row['attempts'].append(dict(candidate=msgspec.to_builtins(candidate),
                    operationId=operation, result='not-sent', reason='native-admission-pre-send-rejected'))
                row.update(state='blocked', reason='native-admission-pre-send-rejected')
                await checkpoint(receipt)
                return False
            reason = ('native-admission-reconciliation-required' if row.get('admission')
                      else 'candidate-capture-unavailable')
            row.update(state='unknown', reason=reason,
                       diagnosticType=type(exc).__name__)
            await checkpoint(receipt)
            return True
        target = dict(podIdentity=list(pod), supi=identity.supi, incarnation=native['incarnation'],
            operationId=operation, expectedRevision=native['revision'],
            bootstrapCommissionDigest=commission.digest,
            registrationProfileSha256=commission.registration.digest,
            cityScenario=dict(scenarioRunId=definition.scenario_run_id, demandId=demand.demand_id,
                              generation=producer['generation'], ueId=demand.ue_id), generation=producer['generation'])
        native_request = dict(supi=identity.supi, incarnation=native['incarnation'], operationId=operation,
            expectedRevision=native['revision'], expectedPduSessionId=pdu_id, **asdict(authorized),
            timeoutMilliseconds=commission.registration.activation_timeout_ms)
        row.update(state='pending', activation=dict(target=target, request=native_request),
                   reason='activation-dispatch-pending')
        row['attempts'].append(dict(candidate=msgspec.to_builtins(candidate), operationId=operation, result='pending'))
        await checkpoint(receipt)
        readback_token = _pdu_admission_readback.set((operation, candidate.upf_instance_id, final_readback)
                                                    if final_readback is not None else None)
        try:
            with deadline_scope(NativeDeadline.at(time.time()+max(0, deadline-time.monotonic()), clock=time.time)):
                after = await asyncio.to_thread(control.activate, pod[0], identity.supi,
                    incarnation=native['incarnation'], operation_id=operation, expected_revision=native['revision'],
                    service=authorized, city_scope=target['cityScenario'], expected_pdu_session_id=pdu_id,
                    commission_digest=commission.digest)
            row['attempts'][-1]['result'] = after['sessionState']
        except Exception as exc:
            from backend.onprem.core.native_dispatch import not_sent_proof
            proof = not_sent_proof(exc)
            if proof is not None:
                row['attempts'][-1].update(result='not-sent', reason=str(proof))
                row.pop('activation', None)
                try:
                    await self.cancel_unsent_city_admission(definition, row, receipt, checkpoint)
                except (EvidenceConflict, EvidenceIntegrityFault):
                    raise
                except Exception:
                    row.update(state='unknown', reason='unused-admission-cancellation-unproven')
                    await checkpoint(receipt)
                    return True
                await checkpoint(receipt)
                raise
            if isinstance(exc, (EvidenceConflict, EvidenceIntegrityFault)):
                raise
            row['attempts'][-1]['result'] = 'unknown'
            row.update(state='unknown', reason='activation-reconciliation-required')
        finally:
            _pdu_admission_readback.reset(readback_token)
        await checkpoint(receipt)
        return True
