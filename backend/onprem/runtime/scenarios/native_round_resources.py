"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable

from backend.onprem.core.time_codec import (
    EVIDENCE_WINDOW,
    age_fresh,
    seconds,
    timestamp,
)
import re
import asyncio
import hashlib
import json
import logging
import time
from backend.onprem.runtime.traffic.native_execution import NativeTrafficExecution
from backend.onprem.runtime.traffic.native_execution import TrafficExecutionHooks
from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS, V2, session_rows
from backend.onprem.domain.evidence.measurements import fresh
from backend.onprem.core.errors import ReleaseProofBlocked, RoundRuntimeBlocked
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from backend.onprem.runtime.scenarios.round_startup import (
    RETAINED_CAPTURE_ATTEMPTS,
    RETAINED_CAPTURE_DEADLINE_SECONDS,
    RETAINED_CAPTURE_RETRY_SECONDS,
    STARTUP_REPORT_REFRESH_AFTER_SECONDS,
    STARTUP_WORKLOAD_ATTEMPTS,
    STARTUP_WORKLOAD_RETRY_SECONDS,
    _transient_startup_failure,
)
from backend.onprem.runtime.scenarios.round_startup import _RoundStartupReadinessMixin
from backend.onprem.runtime.scenarios.round_admission_dispatch import _RoundAdmissionDispatchMixin
from backend.onprem.runtime.scenarios.round_execution import _RoundActivationMixin
from backend.onprem.runtime.scenarios.round_execution import _RoundWorkloadLaunchMixin
from backend.onprem.runtime.scenarios.round_leases import _OwnedRoundDrainMixin
from backend.onprem.runtime.scenarios.round_leases import _RoundLeasesMixin
from backend.onprem.runtime.scenarios.round_admission_dispatch import _RoundNativeStatusMixin
from backend.onprem.runtime.scenarios.city_scenario_startup import _CityScenarioStartupMixin




class NativeRoundResources(
    _CityScenarioStartupMixin,
    _RoundStartupReadinessMixin,
    _RoundAdmissionDispatchMixin,
    _RoundActivationMixin,
    _RoundWorkloadLaunchMixin,
    _OwnedRoundDrainMixin,
    _RoundLeasesMixin,
    _RoundNativeStatusMixin,
):
    """Production bridge to native collector, exact Pod UIDs and iperf sidecars.

    policy_quiet must check the durable AF journal for unknown/live ownership.
    It is mandatory even for NONE: an earlier uncertain external policy may not
    be hidden by selecting a strategy that creates no additional AF policy.
    """
    subset_leasing_enabled = False
    owned_native_teardown_factory = None  # Optional private composition; legacy read-only fixtures keep the default.

    def __init__(self, controller, traffic, *, policy_quiet, pcf_absence=None, duration=5,
                 offered_mbps=None, concurrency=4,owned_native_teardown_factory=None,
                 session_workload_compiler=None):
        if controller.driver is None or not callable(policy_quiet):
            raise ValueError("Native mutation driver and durable policy guard required")
        if type(duration) is not int or not 5 <= duration <= 30:
            raise ValueError("Measurement duration must be 5–30 seconds")
        if type(concurrency) is not int or not 1 <= concurrency <= 8:
            raise ValueError("Traffic concurrency must be 1–8")
        self.controller, self.traffic, self.policy_quiet = controller, traffic, policy_quiet
        if owned_native_teardown_factory is not None and not callable(owned_native_teardown_factory):
            raise ValueError('Trusted native teardown factory must be callable')
        self.owned_native_teardown_factory=owned_native_teardown_factory
        if owned_native_teardown_factory is not None:
            controller._owned_native_factory=owned_native_teardown_factory
            controller._owned_native_snapshot_reader=lambda:self.round_reader()
        # Internal exact-round exception is installed only for an owned fixture.
        # The public zero-argument admission guard remains unchanged.
        self.fixture_policy_quiet = None
        self.fixture_cleanup_quiet = None
        self.round_reader = None
        self.city_native_dispatch_authority = None
        self.control_reader = None
        self.request_cancel_check = None
        self.pcf_absence = pcf_absence
        from backend.onprem.domain.scenarios.workload import SessionWorkloadCompiler
        if session_workload_compiler is not None and not isinstance(session_workload_compiler,SessionWorkloadCompiler):
            raise ValueError('Trusted session workload compiler required')
        self.session_workload_compiler = session_workload_compiler
        self.service_routes = None  # Set only by the server-owned native route factory.
        self.duration, self.concurrency = duration, concurrency
        from backend.onprem.domain.scenarios.demand import DEFAULT_TRAFFIC
        self.offered = offered_mbps or {name:max(row['offeredUplinkMbpsPerUe'],row['offeredDownlinkMbpsPerUe']) for name,row in DEFAULT_TRAFFIC.items()}
        if set(self.offered) != set(DEFAULT_TRAFFIC) or any(
                type(n) not in (int, float) or not .001 <= n <= 20 for n in self.offered.values()):
            raise ValueError("A bounded offered-load profile is required for every group")

        from backend.onprem.runtime.resources.calibration import campaign_sample, campaign_pause
        hooks = TrafficExecutionHooks(
            round_fence=self._round_fence, round_fence_matches=self._round_fence_matches,
            owns_round_fence=self._owns_round_fence, guard_reason=self._guard_reason,
            guard_clock_readback=self._guard_clock_readback,
            closing_cache_refresh_eligible=self._closing_cache_refresh_eligible,
            closing_native_status=self._closing_native_status, closing_round_owner=self._closing_round_owner,
            continuous_native_status=self._continuous_native_status, status=self.status,
            round_reader=lambda: self.round_reader, service_routes=lambda: self.service_routes,
            request_cancel_check=lambda: self.request_cancel_check,
            flow_transitions=lambda: getattr(self, 'scenario_flow_transitions', None),
            population_reader=lambda: getattr(self, 'population_status_reader', None),
            campaign_sample=lambda job, closing: campaign_sample(self, job, closing),
            campaign_pause=lambda: campaign_pause(self),
            native_dispatch_authority=lambda: self.city_native_dispatch_authority,
            city_observation_budget=lambda: self.city_context.bootstrap_commission.observation_operation_timeout_ms / 1000)
        self.traffic_execution = NativeTrafficExecution(controller, traffic, concurrency=concurrency, hooks=hooks)
        self.sample = self.traffic_execution.sample
        self._sample_without_nf_campaign = self.traffic_execution._sample_without_nf_campaign
        self.configure_continuous = self.traffic_execution.configure_continuous
        self.ensure_continuous_jobs = self.traffic_execution.ensure_continuous_jobs
        self.capture_continuous_windows = self.traffic_execution.capture_continuous_windows
        self.read_continuous = self.traffic_execution.read_continuous
        self.stop_continuous = self.traffic_execution.stop_continuous
        self.measure_rtt = self.traffic_execution.measure_rtt

    def city_retained_network(self, round_id):
        """Fresh stable identities for app-only handoff; never a release proof."""
        import msgspec
        from backend.onprem.storage.scenario.control import ClosedHandoffNetwork
        def materialize(snapshot, model, frames):
            def identities(rows, fields=None):
                # This typed port is persisted as JSON by the handoff authority.
                # Canonicalize arrays once here, including nested UPF paths and
                # pod UID tuples; cold receipts must retain exact equality.
                return sorted(({k: v for k, v in msgspec.json.decode(msgspec.json.encode(row)).items()
                                if k != 'evidence' and (fields is None or k in fields)}
                               for row in rows or ()), key=lambda r: json.dumps(r, sort_keys=True))
            return dict(snapshotRevision=snapshot.snapshot_revision,
                observedAt=snapshot.evidence.observed_at.isoformat(),
                validUntil=(snapshot.evidence.valid_until.isoformat()
                            if snapshot.evidence.valid_until is not None else None),
                complete=(snapshot.evidence.completeness == 'complete' and
                          all(v is not None for v in (snapshot.nf_instances, snapshot.ues, snapshot.sessions))),
                nf=identities(snapshot.nf_instances, {'instanceId','nfType','nativeIdentity','podUids','incarnation'})
                    + identities(snapshot.gnb_instances, {'instanceId','gnbId','nativeIdentity','podUids','incarnation'}),
                registrations=identities(snapshot.ues, {'ueId','registration','servingGnbInstanceId'}),
                sessions=identities(snapshot.sessions),
                evidenceRefs=list(snapshot.evidence.evidence_refs))
        from backend.onprem.core.errors import LocalRuntimeCaptureChanged
        from backend.onprem.runtime.sources.observation_scope import retry_unsettled_capture
        # Removing the receiver Pod makes the runtime census differ between its opening and
        # closing cuts while the kubelet drops the sandbox: read again, bounded, nothing sent.
        try:
            current = self.city_context.round_ledger.queries.live_snapshot()
            if current.get('roundId') != round_id:
                raise EvidenceConflict('Retained network owner changed')
            if not current.get('applicationHandoff'):
                raise EvidenceConflict('Current retained network requires an active handoff')
            value = retry_unsettled_capture(
                lambda: self._consume_city_startup(materialize,publish=False),
                attempts=RETAINED_CAPTURE_ATTEMPTS, delay=RETAINED_CAPTURE_RETRY_SECONDS,
                deadline=time.monotonic() + RETAINED_CAPTURE_DEADLINE_SECONDS,
                on_retry=lambda: logging.getLogger(__name__).info(
                    'Retained network re-read after local runtime capture change'))
            closing = self.city_context.round_ledger.queries.live_snapshot()
            if closing != current:
                raise EvidenceUnavailable('Retained network handoff owner changed during capture')
        except LocalRuntimeCaptureChanged:
            from backend.onprem.core.errors import RetainedNetworkUnavailable
            raise RetainedNetworkUnavailable('Local census did not settle before the deadline') from None
        except (EvidenceUnavailable, TimeoutError, OSError) as error:
            from backend.onprem.core.errors import RetainedNetworkUnavailable
            raise RetainedNetworkUnavailable('Retained network census unavailable (' + type(error).__name__ + ')') from error
        return ClosedHandoffNetwork(value,closing) if value['validUntil'] is None else value

    def read_retained_startup_readiness(self, definition, producer):
        """Qualify a retained run (one session per participant UE) without resuming its startup."""
        from backend.onprem.domain.city.definitions import SessionKey
        from backend.onprem.core.errors import ActuationBlocked
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        import msgspec
        from backend.onprem.domain.scenarios.managed_handoff import observation_target, observation_path

        receipt = producer.get('startupReceipt') or {}
        rows = {row['demandId']: row for row in receipt.get('demands', ())}
        if (not definition.participants or not definition.demands
                or producer.get('stage') not in {'starting', 'running'}
                or producer.get('applicationHandoff') or producer.get('cleanupStatus') != 'not-started'
                or any(action.get('kind') == 'demand_traffic_drain_requested'
                       for action in producer.get('actions', ()))):
            return None
        demand_ids = {d.demand_id for d in definition.demands}
        if rows.keys() != demand_ids or not all(
                row.get('trafficRunIds') and observation_target(row) and row.get('sessionKey')
                and row.get('applicationInstanceId') and observation_path(row) for row in rows.values()):
            return None
        ue_ids = [p.ue_id for p in definition.participants]
        groups = {ue_id: [row for row in rows.values() if row['ueId'] == ue_id] for ue_id in ue_ids}
        if len(set(ue_ids)) != len(ue_ids) or any(not group for group in groups.values()) or sum(
                map(len, groups.values())) != len(rows):
            return None
        plans = []
        for ue_id, group in groups.items():
            first = group[0]
            target = observation_target(first)
            key = msgspec.convert(first['sessionKey'], type=SessionKey, strict=True)
            selected = observation_path(first)
            if key.ue_id != ue_id or any(
                    row['sessionKey'] != first['sessionKey']
                    or observation_target(row) != target
                    or observation_path(row)['upfInstanceId'] != selected['upfInstanceId']
                    or observation_path(row)['gnbInstanceId'] != selected['gnbInstanceId']
                    for row in group):
                return None
            plans.append((ue_id, group, target, key, selected))

        context = self.city_context
        deadline = time.monotonic() + context.bootstrap_commission.observation_operation_timeout_ms / 1000

        def retained_ip(target, key):
            native, identity = self.controller.driver.registration_control.status(target['podIdentity'][0], target['supi'])
            if (list(identity) != target['podIdentity'] or native['incarnation'] != target['incarnation']
                    or native['operationId'] != target['operationId'] or native['sessionState'] != 'active'
                    or native['registrationState'] != 'registered' or native.get('nextPduSessionId') != key.pdu_session_id):
                raise EvidenceConflict('Original UE registration or PDU changed')
            return native['ueIp']

        revisions, windows, receiver_ok = [], [], True
        with deadline_scope(NativeDeadline.at(deadline, clock=time.monotonic)):
            # Every participant must qualify; any mismatch raises or returns None (fail-closed).
            for ue_id, group, target, key, selected in plans:
                ue_ip = retained_ip(target, key)
                cap = self.capture_city_current_operation(deadline=deadline, session_domain=True,
                    pdu_admission=True, pdu_ue_id=ue_id, pdu_upf_id=selected['upfInstanceId'])
                with cap:
                    snapshot = cap.snapshot
                    sessions = [row for row in snapshot.sessions or () if row.key == key]
                    if len(sessions) != 1:
                        raise EvidenceUnavailable('Original PDU missing from commissioned native readback')
                    session, = sessions
                    if (session.ue_ip != ue_ip or session.serving_gnb_instance_id != selected['gnbInstanceId']
                            or len(session.upf_path) != 1 or session.upf_path[0].instance_id != selected['upfInstanceId']):
                        raise EvidenceConflict('Original commissioned PDU path changed')
                revisions.append(snapshot.snapshot_revision)
                try:
                    app = self.configure_city_application()
                    windows.extend(window for row in group for window in
                        self.traffic_execution.read_retained_receiver(producer, row,
                            lambda job: app.controller._stream_reader(job['receiver_pod'], job['receiver_uid'],
                                                                      job['direction'], 10),
                            expected_ue_ip=ue_ip, deadline=deadline, current=True))
                except (EvidenceConflict, EvidenceIntegrityFault):
                    raise
                except (ActuationBlocked, EvidenceUnavailable, OSError, TimeoutError, ValueError, KeyError, RuntimeError) as error:
                    import logging
                    logging.getLogger(__name__).warning('Current retained receiver unavailable: %s', type(error).__name__)
                    receiver_ok = False
                if retained_ip(target, key) != ue_ip:
                    raise EvidenceUnavailable('Original PDU address changed during current readback')
        return dict(snapshotRevision=revisions[-1], receiverWindowAt=min(window['receiverWindowAt'] for window in windows) if receiver_ok and windows else None)

    async def _reconcile_city_historical(self, definition, producer, old_rows):
        from datetime import datetime, timezone
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        from backend.onprem.domain.scenarios.managed_handoff import (
            historical_readback_failure_reason,
            observation_target,
        )
        context = self.city_context
        # This branch reads original jobs only and records historical
        # receiver evidence. It does not grant current workload/AI authority.
        from backend.onprem.storage.rounds.round_workload_authority import CurrentStartupReconciliation
        deadline = time.monotonic() + remaining_timeout(context.bootstrap_commission.policy.observation_timeout_ms / 1000)
        app = await asyncio.to_thread(self.configure_city_application)
        rows = []
        for demand in definition.demands:
            old = old_rows[demand.demand_id]
            row = dict(demandId=demand.demand_id, ueId=demand.ue_id, state='unknown',
                       reason='receiver-readback-unavailable')
            rows.append(row)
            try:
                target = observation_target(old)
                def read_receiver():
                    def assert_retained_pdu():
                        native, identity = self.controller.driver.registration_control.status(
                            target['podIdentity'][0], target['supi'])
                        if (list(identity) != target['podIdentity'] or native['incarnation'] != target['incarnation']
                                or native['operationId'] != target['operationId'] or native['sessionState'] != 'active'
                                or native['registrationState'] != 'registered'
                                or native.get('nextPduSessionId') != old['sessionKey']['pduSessionId']):
                            raise EvidenceUnavailable('Retained PDU changed during receiver readback')
                        return native['ueIp']
                    target_native_ip = assert_retained_pdu()
                    windows = self.traffic_execution.read_retained_receiver(producer, old,
                        lambda job: app.controller._stream_reader(job['receiver_pod'], job['receiver_uid'],
                                                                  job['direction'], 10),
                        expected_ue_ip=target_native_ip, deadline=deadline, historical=True)
                    if assert_retained_pdu() != target_native_ip:
                        raise EvidenceUnavailable('Retained PDU address changed during receiver readback')
                    return windows
                windows = await asyncio.to_thread(read_receiver)
            except Exception as exc:
                from traceback import extract_tb
                import logging
                logging.getLogger(__name__).warning('Retained receiver readback failed type=%s source=%s',
                    type(exc).__name__, [(frame.name, frame.lineno) for frame in extract_tb(exc.__traceback__)[-8:]])
                row['diagnosticType'] = type(exc).__name__
                row['reason'] = historical_readback_failure_reason(exc)
                continue
            row.update(state='receiver-observed', reason=None, receiverReadbacks=windows)
        return CurrentStartupReconciliation.create(dict(scenarioRunId=definition.scenario_run_id,
            snapshotRevision=None, observedAt=datetime.now(timezone.utc).isoformat(), validUntil=None,
            evidenceRefs=[w['evidenceRef'] for row in rows for w in row.get('receiverReadbacks', [])],
            status='reconciled' if all(r['state'] == 'receiver-observed' for r in rows) else 'paused',
            executionResumed=False, reason='historical-receiver-readback', demands=rows))

    def _launch_attempted(self):
        return self.__dict__.setdefault('_startup_launch_attempted', set())

    async def _read_startup_windows(self, demand_id):
        """One read of a launched startup job's receiver window; the job is never started again."""
        from backend.onprem.runtime.scenarios.engine import NativeDeadline
        job, running = self._startup_workload_jobs[demand_id]
        observation_seconds = self.city_context.bootstrap_commission.observation_operation_timeout_ms / 1000
        measurement_deadline = time.monotonic() + observation_seconds + job['duration'] + 25
        return await self.capture_continuous_windows([job], not_before=self._startup_workload_started[demand_id],
            deadline=NativeDeadline.at(time.time() + max(0, measurement_deadline-time.monotonic()), clock=time.time),
            expected_handles=[running])

    async def _finish_launched_startup(self, demand, row, receipt, checkpoint, budget_end):
        """A recorded launch whose window readback is missing: read again (bounded), never relaunch."""
        from backend.onprem.runtime.sources.observation_scope import retry_unsettled_capture_async
        log = logging.getLogger(__name__)
        demand_id = demand.demand_id
        if demand_id not in getattr(self, '_startup_workload_jobs', {}):
            return   # restarted since the launch: the recorded run is kept as it is, nothing is sent
        tries, last = [1], []

        def retriable(error):
            last[:] = [error]
            return _transient_startup_failure(error)
        try:
            reports = await retry_unsettled_capture_async(lambda: self._read_startup_windows(demand_id),
                attempts=STARTUP_WORKLOAD_ATTEMPTS, delay=STARTUP_WORKLOAD_RETRY_SECONDS, deadline=budget_end,
                monotonic=time.monotonic, retry_on=retriable,
                on_retry=lambda: (tries.__setitem__(0, tries[0] + 1),
                    log.warning('Startup window readback retry demand=%s attempt=%d/%d after %s', demand_id, tries[0],
                                STARTUP_WORKLOAD_ATTEMPTS, type(last[0]).__name__ if last else None)))
        except (EvidenceConflict, EvidenceIntegrityFault) as error:
            from backend.onprem.runtime.scenarios.round_startup import reject_startup_evidence
            reject_startup_evidence(row, error)
            row['startupAttempts'] = tries[0]
            return
        except Exception as exc:
            log.warning('Startup window readback failed demand=%s type=%s attempts=%d', demand_id,
                type(exc).__name__, tries[0])
            row.update(state='unknown', startupAttempts=tries[0], diagnosticType=type(exc).__name__,
                       reason='window-readback-retries-exhausted' if _transient_startup_failure(exc)
                       else 'application-or-workload-readback-required')
            return
        row.update(state='traffic-active', reason=None, workloadReports=list(reports))

    async def _refresh_stale_startup_reports(self, definition, receipt, checkpoint, producer):
        """Re-read every workload window together when sequential admission aged the earliest one.

        The running transition needs every demand's receiver window to be at most 15 s old (that
        limit is unchanged). Workloads start one after another, so with many UEs the first window
        can be older than that. All jobs are still running; one cohort capture yields a fresh
        window for each of them, and the next checkpoint re-evaluates the unchanged gate.
        """
        rows = receipt.get('demands') or []
        jobs = getattr(self, '_startup_workload_jobs', {})
        if (len(rows) < 2 or any(r.get('state') != 'traffic-active' or len(r.get('workloadReports') or ()) != 1
                                 or r['demandId'] not in jobs for r in rows)):
            return producer
        newest = max(r['workloadReports'][0]['finishedAt'] for r in rows)
        oldest = min(r['workloadReports'][0]['finishedAt'] for r in rows)
        if time.time() - oldest <= STARTUP_REPORT_REFRESH_AFTER_SECONDS:
            return producer
        try:
            from backend.onprem.runtime.scenarios.engine import NativeDeadline
            observation = self.city_context.bootstrap_commission.observation_operation_timeout_ms / 1000
            selected = [jobs[r['demandId']] for r in rows]
            started = time.time()
            reports = await self.capture_continuous_windows([job for job, _ in selected], not_before=max(started, newest),
                deadline=NativeDeadline.at(time.time() + observation + max(j['duration'] for j, _ in selected) + 25,
                                           clock=time.time),
                expected_handles=[handle for _, handle in selected])
            by_job = {report.get('nativeJobId'): report for report in reports}
            if any(r['trafficRunIds'][0] not in by_job for r in rows):
                return producer
            for row in rows:
                row['workloadReports'] = [by_job[row['trafficRunIds'][0]]]
            return await checkpoint(receipt)
        except Exception as exc:
            logging.getLogger(__name__).warning('Startup workload window refresh failed type=%s', type(exc).__name__)
            return producer

    async def start_city_workload(self, definition, demand, session, app, frames, producer,
                                  receipt_row, request, receipt, checkpoint, *, deadline, snapshot, retained_pdu=False, retry_probe=None,
                                  handoff_operation=None, expected_receiver_uid=None):
        """Bind a fresh native path and launch the existing durable traffic producer."""
        from backend.onprem.domain.intents.action_contracts import ActionRequest
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        context = self.city_context
        traffic, application, execution = self.city_workload_policy(definition, demand, request)
        native_identity = next(b for b in context.bootstrap_commission.bindings if b.ue_id == demand.ue_id)
        members = [m for m in frames['population_frame'].evidence if m.proof.supi == native_identity.supi]
        if len(members) != 1:
            raise EvidenceUnavailable('Exact workload UE process unavailable')
        member = members[0]
        smf_id, boot, sm_context = json.loads(session.key.generation)
        key = json.dumps([native_identity.network_scope, native_identity.supi,
                          session.key.pdu_session_id, sm_context], separators=(',', ':'))
        if receipt_row.get('branch') == 'reuse' and not receipt_row.get('activation'):
            status, identity = await asyncio.to_thread(self.controller.driver.registration_control.status,
                member.pod_identity[0], native_identity.supi)
            if (tuple(identity) != tuple(member.pod_identity) or not status.get('operationId')
                    or status['incarnation'] != member.native_snapshot['incarnation']
                    or status['sessionState'] != 'active' or status['registrationState'] != 'registered'
                    or status.get('nextPduSessionId') != session.key.pdu_session_id
                    or status['ueIp'] != session.ue_ip or len(session.upf_path) != 1):
                raise EvidenceUnavailable('Retained PDU workload observation changed')
            observed = dict(sessionKey=key, target=dict(supi=native_identity.supi, podIdentity=list(identity),
                incarnation=status['incarnation'], operationId=status['operationId']),
                path=dict(gnbInstanceId=session.serving_gnb_instance_id, upfInstanceId=session.upf_path[0].instance_id))
            if receipt_row.get('reuseObservation', observed) != observed:
                raise EvidenceConflict('Retained PDU workload identity changed since startup')
            receipt_row['reuseObservation'] = observed
        self.configure_city_dispatch(context.round_ledger.authority)
        observation_seconds = context.bootstrap_commission.observation_operation_timeout_ms / 1000

        def capture_workload_path():
            return self.capture_city_current_operation(deadline=time.monotonic() + observation_seconds,
                session_domain=True, retained_startup=True)

        registry = self.service_routes.for_current_operation(capture_workload_path)
        registry.city_native_dispatch_authority = context.round_ledger.authority
        registry.city_round_reader = lambda: self.round_reader()
        def read_inputs(current):
            endpoint = current.endpoint(app['instanceId'])
            return endpoint,current.session(key,endpoint['address']),current.inspect_application(app['instanceId'])
        endpoint,path,application_state = await asyncio.to_thread(registry.consume_current,read_inputs)
        if expected_receiver_uid is not None and endpoint['pod_uid'] != expected_receiver_uid:
            raise EvidenceConflict('Replacement workload receiver UID changed')
        if path['smf_boot_epoch'].replace('-', '') != boot:
            raise EvidenceConflict('Workload session epoch changed')
        native = path['native_session']
        ue_pod, ue_uid = member.pod_identity[:2]
        native_pod = await asyncio.to_thread(self.controller.driver.read_pod, ue_pod)
        traffic_status = [c for c in native_pod.get('status', {}).get('containerStatuses', [])
                          if c.get('name') == 'traffic']
        if (native_pod.get('metadata', {}).get('uid') != ue_uid or len(traffic_status) != 1
                or not traffic_status[0].get('state', {}).get('running')):
            raise EvidenceUnavailable('Exact workload traffic container unavailable')
        traffic_status = traffic_status[0]
        traffic_members = [dict(podUid=ue_uid, container='traffic',
            containerId=traffic_status.get('containerID'), restartCount=traffic_status.get('restartCount'),
            startedAt=traffic_status['state']['running'].get('startedAt'))]
        # Both containers share the Pod network namespace. The resident UE
        # image provides iproute2 and ping; the traffic image runs iperf3.
        addresses = json.loads(await asyncio.to_thread(self.traffic._run,
            ['exec', ue_pod, '-c', 'ue', '--', 'ip', '-j', 'address', 'show']))
        interfaces = [r for r in addresses if any(
            a.get('local') == session.ue_ip for a in r.get('addr_info', []))]
        if len(interfaces) != 1:
            raise EvidenceUnavailable('Exact native UE data interface unavailable')
        interface, = interfaces
        ifname = interface['ifname']
        tun = ifname
        if ifname == 'ueTun':
            aliases = [alias for alias in interface.get('altnames', ()) if re.fullmatch(r'ueTun[0-9]+', alias)]
            if len(aliases) != 1:
                raise EvidenceIntegrityFault('Retained UE interface has no unique traffic-manager alternative name')
            tun, = aliases
        binding = dict(sessionKey=key, deviceId=demand.ue_id, supi=native_identity.supi,
            pduSessionId=session.key.pdu_session_id, sessionId=session.key.pdu_session_id,
            establishedEpoch=sm_context, smContextRef=sm_context, podUid=ue_uid,
            generation=producer['generation'], snssai={'sst': session.sst, 'sd': session.sd},
            dnn=session.dnn, upf=path['upf_target_id'], nativeUpfId=native['upf_id'],
            upfEpoch=path['upf_epoch'], ueIp=session.ue_ip, ip=session.ue_ip, tun=tun,
            slice=demand.service_id, containerId=member.pod_identity[2],
            processEpoch=member.native_snapshot['incarnation'], pfcpSeid=path['pfcp_seid'])
        route_scope = definition.scenario_run_id + ':' + demand.demand_id
        if handoff_operation is not None:
            route_scope = json.dumps([definition.scenario_run_id, demand.demand_id, handoff_operation, key])
        route_id = 'route-' + hashlib.sha256(route_scope.encode()).hexdigest()[:40]
        existing = await asyncio.to_thread(registry.read, route_id)
        if existing is None:
            action = ActionRequest('bind_application_endpoint', route_id, definition.scenario_run_id,
                route_id, 'absent', dict(round_id=definition.scenario_run_id,
                    generation=producer['generation'], service_type=demand.service_id,
                    demand_group_id=demand.demand_id, upf_target_id=path['upf_target_id'],
                    upf_epoch=path['upf_epoch'], application_instance_id=app['instanceId'],
                    expected_app_version=application_state['version']), (key,))
            route = await asyncio.to_thread(registry.bind_for_session, action, producer, binding)
        else:
            route = await asyncio.to_thread(registry.for_session, producer, binding)
        direction = 'ul' if traffic.direction == 'uplink' else 'dl'
        port = route.get('direction_ports', {}).get(direction)
        if port is None:
            raise EvidenceIntegrityFault('Explicit native workload listener direction required')
        guard_registry = registry
        def guard(actual, *, read_route=False):
            # Closed-vocabulary reason (runtime.traffic.capability.OWNERSHIP_REASONS); never free text.
            def fail(reason):
                guard.last_reason = reason
                return False
            guard.last_reason = 'unknown'
            try:
                current = context.round_ledger.queries.live_snapshot()
                if (current.get('roundId') != definition.scenario_run_id or current.get('stage') == 'completed'
                        or any(a.get('kind') == 'demand_traffic_drain_requested' for a in current.get('actions', []))):
                    return fail('round_fence_changed')
                latest_pod = self.controller.driver.read_pod(ue_pod)
                latest_traffic = [c for c in latest_pod.get('status', {}).get('containerStatuses', [])
                                  if c.get('name') == 'traffic']
                if (latest_pod.get('metadata', {}).get('uid') != ue_uid or len(latest_traffic) != 1
                        or latest_traffic[0].get('containerID') != traffic_members[0]['containerId']
                        or latest_traffic[0].get('restartCount') != traffic_members[0]['restartCount']
                        or latest_traffic[0].get('state', {}).get('running', {}).get('startedAt')
                            != traffic_members[0]['startedAt']):
                    return fail('identity_changed')
                observed, pod = self.controller.driver.registration_control.status(ue_pod, native_identity.supi)
                if not (actual == binding and list(pod) == list(member.pod_identity)):
                    return fail('identity_changed')
                if not (observed['sessionState'] == 'active' and observed['ueIp'] == session.ue_ip
                        and observed['incarnation'] == binding['processEpoch']):
                    return fail('session_missing')
                fresh_path = (guard_registry.for_session(current, actual) if read_route else
                    guard_registry.consume_current(lambda view: view.session(key, endpoint['address'])))
                if not all(fresh_path[k] == path[k] for k in ('path_revision', 'pfcp_seid', 'upf_epoch')):
                    return fail('route_changed')
                guard.last_reason = 'verified'
                return fresh_path if read_route else True
            except Exception as error:
                import logging
                logging.getLogger(__name__).warning('Native ownership guard read failed errorType=%s',type(error).__name__)
                return fail('native_read_unavailable')
        guard.read_route = lambda binding: guard(binding, read_route=True)
        from backend.onprem.runtime.scenarios import round_startup as readiness
        from backend.onprem.storage.scenario.recovery import probe_id
        original = probe_id(definition.scenario_run_id,demand.demand_id,key,endpoint['endpoint_revision'])
        if retry_probe:
            if retry_probe != original or not existing or receipt_row.get('probeHistory') or receipt_row.get('trafficRunIds'):
                raise EvidenceConflict('Exact previous readiness probe scope required')
            previous = await asyncio.to_thread(readiness.reconcile_previous,self,original=original,
                previous=receipt_row['probe'],endpoint=endpoint,route=existing,ue_pod=ue_pod,
                native_pod=native_pod,ue_uid=ue_uid)
            receipt_row['probeHistory'] = [previous]
            receipt_row['probe'] = previous if previous['state'] == 'verified' else None
            producer = await checkpoint(receipt)
        if not receipt_row.get('probe'):
            receipt_row['probe'] = dict(state='pending', kind='user-plane-probe', sessionKey=key,
                                       endpointRevision=endpoint['endpoint_revision'])
            producer = await checkpoint(receipt)
            probe_budget = execution.probe.timeout_ms / 1000
            transport_budget = probe_budget + 15
            probe_deadline = time.monotonic() + observation_seconds + transport_budget
            timeout = min(transport_budget, probe_deadline - time.monotonic())
            if timeout <= 0:
                raise EvidenceUnavailable('Probe deadline expired')
            command_id = ('probe-retry-' + hashlib.sha256(original.encode()).hexdigest() if retry_probe else original)
            permit = context.round_ledger.authority.claim_city_native_dispatch(definition.scenario_run_id,
                producer['allocationId'], producer['demandId'], producer['generation'],
                command_id, 'user-plane-probe', producer['sequence'], traffic_members=traffic_members)
            if not permit['dispatch_permitted']:
                raise EvidenceUnavailable('Unknown probe dispatch requires readback')
            def run_probe():
                if not guard(binding):
                    context.round_ledger.authority.finish_city_native_dispatch(command_id, command_id+'-not-sent')
                    raise EvidenceUnavailable('Probe native path authority changed before send')
                wire = ['exec',ue_pod,'-c','ue','--','sh','-c',readiness.RUN_PING,'readiness']
                return self.traffic._run(wire+[command_id,ifname,format(probe_budget,'g'),endpoint['receiver_address']],
                    timeout=transport_budget).strip()
            with deadline_scope(NativeDeadline.at(probe_deadline, clock=time.monotonic)):
                result = await asyncio.to_thread(run_probe)
            if re.fullmatch(re.escape(command_id)+r' [0-9]+',result) is None:
                raise EvidenceUnavailable('Native readiness result absent')
            success = result == command_id + ' 0'
            context.round_ledger.authority.finish_city_native_dispatch(command_id,
                ('probe-result-' if success else 'probe-no-reply-') + hashlib.sha256(result.encode()).hexdigest())
            receipt_row['probe'].update(commandId=command_id,state='verified' if success else 'no-reply')
            await checkpoint(receipt)
            if not success:
                raise EvidenceUnavailable('Native UE received no readiness echo reply')
        elif receipt_row['probe']['state'] != 'verified':
            raise EvidenceConflict('Unknown probe requires reconciliation')
        await self._launch_startup_job(definition, demand, producer, receipt_row, receipt, checkpoint,
            binding=binding, ue_pod=ue_pod, endpoint=endpoint, port=port, direction=direction, traffic=traffic,
            route=route, route_id=route_id, traffic_members=traffic_members, guard=guard, registry=registry,
            observation_seconds=observation_seconds)

    def _release_proof(self, snapshot):
        current = self.controller.store.current()
        generation = current["generation"] if current else 0
        if current and any(current["desired"].values()):
            raise RoundRuntimeBlocked("Native generation still requests UEs")
        if not callable(self.pcf_absence):
            raise ReleaseProofBlocked("release.pcf_observation_unavailable")
        # These independent bounded readers share one freshness budget. Preserve
        # their source clocks and drain every future, including failure exits.
        # A serial RAN/process scan after native reads can expire valid evidence.
        pods_observed = time.time()
        pods = self._pods()
        def timed(read):
            started = time.time()
            return read(), started
        with ThreadPoolExecutor(max_workers=5) as pool:
            native_future = pool.submit(self.controller.adapter.observe_release, generation)
            pcf_future = pool.submit(self.pcf_absence, snapshot)
            ran_future = pool.submit(self._ran_context_proof)
            quiet_future = pool.submit(timed, self.policy_quiet)
            traffic_future = pool.submit(timed, lambda: self._traffic_absent(pods))
            evidence, pcf = native_future.result(), pcf_future.result()
            ran = ran_future.result()
            (quiet, quiet_observed), (traffic_absent, traffic_observed) = quiet_future.result(), traffic_future.result()
        if (not isinstance(pcf, dict) or pcf.get('source') != 'native-pcf-known-round'
                or pcf.get('available') is not True or not fresh(pcf.get('observedAt'))
                or pcf.get('globalSmInventoryComplete') is not False):
            logging.getLogger(__name__).warning(
                'PCF baseline evidence rejected shapeValid=%s sourceValid=%s available=%s '
                'fresh=%s knownScopeValid=%s', isinstance(pcf, dict),
                isinstance(pcf, dict) and pcf.get('source') == 'native-pcf-known-round',
                isinstance(pcf, dict) and pcf.get('available') is True,
                isinstance(pcf, dict) and fresh(pcf.get('observedAt')),
                isinstance(pcf, dict) and pcf.get('globalSmInventoryComplete') is False)
            raise ReleaseProofBlocked("release.pcf_observation_unavailable")
        if snapshot is not None:
            scope = pcf.get('scope')
            expected_generation = snapshot.get('generation')
            terminal_proof = snapshot.get('releaseProof')
            exceptional = (isinstance(terminal_proof, dict) and
                (terminal_proof.get('schema') == 'cityverse.gen17-partial-failed-round-release/v1'
                 or terminal_proof.get('operatorAbandon', {}).get('schema')
                    in ('cityverse.gen34-cancelled-operator-release/v1',
                        'cityverse.gen36-cancelled-ai-operator-release/v1')))
            device_inventory=False
            if (isinstance(scope,dict)
                    and scope.get('kind')=='allocated_supi_pdu_inventory'
                    and (getattr(getattr(self.controller,'driver',None),'device_profile',None) is not None
                         or bool(snapshot.get('spatialDemand')))):
                allocations=[a for a in snapshot.get('actions',[]) if a.get('kind')=='ue_allocation']
                try:
                    from backend.onprem.runtime.policy.absence import PcfRoundAbsence, pre_established_device_actions
                    expected=PcfRoundAbsence(self.controller.driver,None,
                        generation_reader=self.controller.store.read_generation)._allocation_scope(snapshot)
                    device_inventory=(snapshot.get('perUe')==[] and snapshot.get('connectivityEvidence') is None
                        and snapshot.get('strategy')=='none' and len(allocations)==1
                        and allocations[0].get('accepted') is True and allocations[0].get('reused') is False
                        and pre_established_device_actions(snapshot)
                        and scope==expected and pcf.get('nativeAbsenceObserved') is True
                        and type(pcf.get('amQueries')) is int and pcf['amQueries']==len({r['supi'] for r in expected['bindings']})
                        and type(pcf.get('knownSmQueries')) is int and pcf['knownSmQueries']==len(expected['bindings']))
                except Exception:
                    device_inventory=False
                if not device_inventory:
                    raise ReleaseProofBlocked('release.pcf_scope_mismatch')
            if (not isinstance(scope, dict) or 'roundId' not in scope or 'generation' not in scope
                    or scope['roundId'] != snapshot.get('roundId')
                    or type(scope['generation']) is not type(expected_generation)
                    or scope['generation'] != expected_generation
                    or scope.get('kind') != ('not_created' if expected_generation is None else
                        'allocated_supi_pdu_inventory' if device_inventory else
                        'verified_exceptional_release' if exceptional else 'known_native_bindings')):
                raise ReleaseProofBlocked("release.pcf_scope_mismatch")
        if pcf.get('knownRoundAbsent') is not True:
            raise ReleaseProofBlocked("release.pcf_policies_remain")
        if evidence.get("generation") != generation or not fresh(evidence.get("observedAt")):
            raise ReleaseProofBlocked("release.snapshot_invalid")
        observed = [seconds(evidence['observedAt']), seconds(pcf['observedAt'])]
        for key in ("ue", "amf", "smf", "upf"):
            source = evidence.get("sources", {}).get(key, {})
            if source.get("available") is not True or not fresh(source.get("observedAt")):
                raise ReleaseProofBlocked("release.source_" + key + "_unavailable")
            observed.append(seconds(source['observedAt']))
        # Native collector retains unresolved known SMF refs and unattributed
        # kernel sessions as rows; even an unregistered row blocks admission.
        if evidence.get("ues") != []:
            raise ReleaseProofBlocked("release.known_resources_remain")
        observed.extend(ran["observed"])
        observed.extend([pods_observed, quiet_observed, traffic_observed])
        owned = [p for p in pods if p["metadata"].get("labels", {}).get("cityverse.io/managed-by") == "onprem-ue-controller"]
        quiet = quiet is True
        latest = self.controller.store.current()
        if (latest['generation'] if latest else 0) != generation or (latest and any(latest['desired'].values())):
            raise ReleaseProofBlocked("release.generation_changed")
        oldest = min(observed)
        proof_age = time.time() - oldest
        if not age_fresh(proof_age, EVIDENCE_WINDOW):
            raise ReleaseProofBlocked("release.proof_expired", round(proof_age, 3))
        proof={"trafficStopped": traffic_absent, "policiesAbsent": quiet,
                "rulesRestored": quiet and not evidence["ues"], "uesReleased": True,
                "podsAbsent": not owned, "observedAt": timestamp(oldest),
                "source": "native-round-release/v1", "generation": generation,
                "proofAgeSeconds": round(proof_age, 3),
                "scope": "known-round-and-managed-runtime",
                "ranContextProof": ran["metadata"],
                "pcfPolicyCoverage": deepcopy(pcf),
                "globalSmfInventoryComplete": evidence["sources"]["smf"].get("inventoryComplete") is True}
        if snapshot is not None and self.owned_native_teardown_factory is not None:
            from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
            journal=OwnedNormalStopRepository(self.controller.store)
            receipt=journal.read()
            if (receipt and receipt.baseline.round_id==snapshot.get('roundId')
                    and all(proof.get(k) is True for k in ('trafficStopped','policiesAbsent','rulesRestored','uesReleased','podsAbsent','globalSmfInventoryComplete'))):
                journal.complete(receipt)
        return proof

    def _guard_reason(self, binding, fence=None, *, status=None, checked_at=None, readback=None):
        """Same native read and predicates as _guard; expose no identity values."""
        if fence is not None and fence.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
            if not self._owns_round_fence(fence):
                return 'round_fence_changed'
            if not isinstance(status, dict) or status.get('schemaVersion') != fence['schemaVersion']:
                return 'source_not_fresh'
            try:
                snapshot, frames = status['citySnapshot'], status['cityFrames']
                if not fresh(status['observedAt']):
                    return 'source_not_fresh'
                scope, supi, pdu, context_ref = json.loads(binding['sessionKey'])
                resident = [r for r in frames['population_frame'].evidence if r.proof.supi == supi]
                sessions = [s for s in snapshot.sessions or () if s.key.ue_id == binding['deviceId']
                            and s.key.pdu_session_id == pdu and json.loads(s.key.generation)[2] == context_ref]
                if len(resident) != 1 or len(sessions) != 1:
                    return 'native_session_missing'
                member, session = resident[0], sessions[0]
                if (member.pod_identity[1] != binding['podUid'] or
                        member.native_snapshot['incarnation'] != binding['processEpoch'] or
                        member.native_snapshot['sessionState'] != 'active' or session.state != 'active' or
                        session.ue_ip != binding['ueIp']):
                    return 'native_session_changed'
                route = status['cityRoutes'][binding['sessionKey']]
                return 'verified' if route['upf_epoch'] == binding['upfEpoch'] and str(
                    route['pfcp_seid']) == str(binding['pfcpSeid']) else 'native_session_changed'
            except (KeyError, ValueError, TypeError, EvidenceUnavailable):
                return 'unknown'
        checks={}
        if readback is not None:readback['ownershipChecks']=checks
        if fence is not None:
            owns=self._owns_round_fence
            owned=(owns(fence,diagnostic=checks) if readback is not None and
                getattr(owns,'__func__',None) is NativeRoundResources._owns_round_fence else owns(fence))
            if not owned:return 'round_fence_changed'
        if status is None:
            reader = getattr(self, 'population_status_reader', None)
            population = reader() if callable(reader) else None
            status = population if population is not None else self.status()
        checks['nativeGenerationMatches']=status.get('generation')==binding['generation']
        if not checks['nativeGenerationMatches']:
            return 'generation_changed'
        checked_at = time.time() if checked_at is None else checked_at
        if readback is not None:readback.update(self._guard_clock_readback(status,checked_at))
        if not fresh(status.get('observedAt'),now=checked_at):
            return 'source_not_fresh'
        if binding.get('sessionKey'):
            try:
                if status.get('schemaVersion') != V2:
                    checks['nativeSchemaVerified']=False
                    return 'schema_invalid'
                checks['nativeSchemaVerified']=True
                rows = [r for r in session_rows(status) if r['sessionKey'] == binding['sessionKey']]
                checks['nativeSessionPresent']=len(rows)==1
                if len(rows) != 1:
                    return 'session_missing'
                checks['nativeTrafficVerified']=rows[0].get('trafficVerified') is True
                if not checks['nativeTrafficVerified']:
                    return 'traffic_unverified'
                checks['nativeIdentityMatches']=all(rows[0].get(k)==binding.get(k) for k in IDENTITY_FIELDS)
                return 'verified' if checks['nativeIdentityMatches'] else 'identity_changed'
            except (ValueError, TypeError, KeyError):
                checks['nativeSchemaVerified']=False
                return 'schema_invalid'
        rows = [r for r in status.get('perUe', []) if r.get('supi') == binding['supi']]
        checks['nativeSessionPresent']=len(rows)==1
        if len(rows) != 1:
            return 'session_missing'
        checks['nativeTrafficVerified']=rows[0].get('trafficVerified') is True
        if not checks['nativeTrafficVerified']:
            return 'traffic_unverified'
        checks['nativeIdentityMatches']=all(rows[0].get(k) == binding[v] for k, v in (
            ('ip', 'ip'), ('sessionId', 'sessionId'), ('podUid', 'podUid'),
            ('interface', 'tun'), ('upf', 'upf')))
        return 'verified' if checks['nativeIdentityMatches'] else 'identity_changed'
