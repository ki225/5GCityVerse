"""Admit and retry native round startup against its readiness evidence."""
from __future__ import annotations
from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX
from backend.onprem.domain.scenarios.lifecycle import read_cleanup
import asyncio
from copy import deepcopy
from backend.onprem.core.errors import RoundConflict, RoundRuntimeBlocked


class _RoundStartupMixin:
    def _maintenance_guard(self):
        from backend.onprem.domain.scenarios.lifecycle import maintenance_pending
        if maintenance_pending(read_cleanup(self.ledger)):
            raise RoundConflict("Maintenance reservation is unresolved")

    def _baseline_fences_match(self, round_fence, resident_fence):
        latest_round = read_cleanup(self.ledger)
        current = getattr(self.resources, "current_generation", lambda: None)()
        latest_resident = None if current is None else (current.get("generation"), current.get("desired"))
        return (tuple(latest_round.get(key) for key in ("roundId", "stage", "sequence")) == round_fence
                and latest_resident == resident_fence)

    async def _pre_reserve_baseline(self, body, previous_round):
        """No PDU-established cohort prerequisite for registration-only residents."""
        raise RoundRuntimeBlocked("startup_executor_not_configured")

    async def start(self, body, *, trusted_lease=None, held_reservation=None,
                    allocation_scope=None, reserved_round_id=None, principal_id=None, queue_id=None):
        """Execute only the exact typed run admitted by the city authority."""
        if type(body) is dict and 'cityScenarioDefinition' not in body:
            raise RoundRuntimeBlocked('scenario.legacy_start_retired')
        import msgspec
        from backend.onprem.core.struct_digest import digest
        from backend.onprem.domain.city.scenario import ScenarioDefinition
        from backend.onprem.core.errors import ApplicationError
        if trusted_lease is not None or held_reservation is not None or allocation_scope is not None:
            raise RoundRuntimeBlocked('Legacy cohort activation is not a city startup request')
        definition = msgspec.convert(body.get('cityScenarioDefinition'), type=ScenarioDefinition, strict=True)
        if reserved_round_id != definition.scenario_run_id or body.get('cityScenarioDefinitionDigest') != digest(definition):
            raise RoundConflict('Exact immutable typed scenario required')
        context = getattr(self.resources, 'city_context', None)
        if context is None:
            raise RoundRuntimeBlocked('scenario.city_runtime_unavailable')
        async with self._lock:
            self._maintenance_guard()
            control = await asyncio.to_thread(self.ledger.authority.read)
            principal = control.get('principalId')
            if queue_id is not None and control.get('queueId') != queue_id:
                raise RoundConflict('Startup submission attempt changed')
            if (control.get('requestId') != body['requestId'] or not principal
                    or principal_id is not None and principal_id != principal):
                raise RoundConflict('Scenario admission owner changed')
            from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
            submission = await asyncio.to_thread(ScenarioScheduleRepository(
                self.ledger.database, initialize=False).replay, body)
            if submission is None or submission.get('roundId') != definition.scenario_run_id:
                raise RoundConflict('Exact admitted scenario submission required')
            old = await asyncio.to_thread(self.ledger.queries.live_snapshot)
            retry_probe = None
            resume_pdu = False
            compensate_unsent = False
            if old.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1' and old.get('roundId') == definition.scenario_run_id:
                if (old.get('requestId') != body['requestId']
                        or old.get('cityScenarioDefinitionDigest') != digest(definition)
                        or control.get('roundId') != definition.scenario_run_id):
                    raise RoundConflict('Durable startup ownership changed')
                demands = (old.get('startupReceipt') or {}).get('demands', [])
                from backend.onprem.storage.scenario.withdrawal import unsent_selector_commands
                compensate_unsent = (control['state'] in {'starting_traffic', 'recovery_required'}
                    and submission['status'] == 'active' and old.get('stage') == 'starting'
                    and any(unsent_selector_commands(row, cancelled=False) for row in demands))
                lookup = getattr(self.ledger.authority,'authorized_probe_retry',None)
                if any(row.get('probe') for row in demands) and callable(lookup):
                    retry_probe = await asyncio.to_thread(lookup,definition.scenario_run_id,principal)
                resume_pdu = (control['state'] in {'starting_traffic', 'recovery_required'}
                    and submission['status'] == 'active' and old.get('stage') == 'starting' and bool(demands)
                    and all(r.get('activation') and r.get('admission', {}).get('installation')
                            and not r.get('trafficRunIds') and (not r.get('probe') or retry_probe) for r in demands))
                if not resume_pdu and not compensate_unsent:
                    return dict(accepted=True, replayed=True, roundId=definition.scenario_run_id,
                        requestId=body['requestId'], startup=deepcopy(old['startupReceipt']),
                        ai=deepcopy(control.get('controlReceipt')))
            reason = 'scenario.startup_observation_failed'
            try:
                from backend.onprem.domain.city.definitions import CityModelError
                if compensate_unsent:
                    await asyncio.to_thread(self.ledger.authority.resume_city_pdu_startup,
                        definition.scenario_run_id, principal_id=principal, expected_sequence=old['sequence'],
                        compensate_unsent=True)
                if resume_pdu:
                    await asyncio.to_thread(self.ledger.authority.resume_city_pdu_startup,
                        definition.scenario_run_id, principal_id=principal, expected_sequence=old['sequence'],
                        **({'retry_probe': retry_probe} if retry_probe else {}))
                    unfinished_apps = [row for row in demands if row.get('applicationInstanceId')
                                       and row.get('sessionKey') and row.get('applicationReady') is not True]
                    if unfinished_apps:
                        await asyncio.to_thread(self.resources.continue_retained_city_applications,
                            definition, unfinished_apps)
                if not compensate_unsent:
                    opening = await asyncio.to_thread(self.resources.plan_city_startup, definition)
                    snapshot, frames, plan = opening
                    if isinstance(plan, CityModelError):
                        raise RoundRuntimeBlocked(plan.reason)
            except Exception as error:
                from backend.onprem.runtime.scenarios.diagnostics import log_failure
                log_failure(error, 'startup_observation')
                if resume_pdu or compensate_unsent:
                    raise ApplicationError(503, reason, 'Retained PDU startup observation unavailable') from error
                try:
                    await asyncio.to_thread(self.ledger.authority.release_startup_claim, submission['queueId'],
                                            reserved_round_id, principal, reason, failure_type=type(error).__name__)
                except RoundConflict as conflict:
                    raise ApplicationError(409, 'scenario.startup_release_unresolved', str(conflict)) from error
                raise ApplicationError(503, reason, 'Startup failed before dispatch; the city claim was released',
                                       limits={'queueId':submission['queueId'], 'claimReleased':True,
                                               'cause':type(error).__name__}) from error
            if resume_pdu or compensate_unsent:
                producer = old
            else:
                blockers = []
                for item in plan.data.demands:
                    if item.status == 'planned' and item.branch == 'reuse':
                        break
                    native_blocker = None
                    if (item.status == 'planned' and (
                            item.demand_id in body.get('pduCreationAuthorizedDemands', ())
                            and any(not candidate.requires_access_transition for candidate in item.attempts))):
                        native_blocker = await asyncio.to_thread(
                            self.resources.city_pdu_start_blocker, item.ue_id, frames)
                        if native_blocker is None:
                            break
                    issues = list(item.issues)
                    for gnb in item.gnb_candidates:
                        issues.extend(gnb.verdict.reasons)
                        for candidate in gnb.upf_candidates:
                            issues.extend(candidate.verdict.reasons)
                    blockers.append(dict(demandId=item.demand_id, ueId=item.ue_id, state='blocked',
                        reason=native_blocker or ' / '.join(dict.fromkeys(issue.reason for issue in issues))
                            or 'No authorized PDU creation or supported access path'))
                else:
                    try:
                        await asyncio.to_thread(self.ledger.authority.release_startup_claim, submission['queueId'],
                            reserved_round_id, principal, 'scenario.startup_candidate_unqualified', blockers=blockers)
                    except RoundConflict as conflict:
                        raise ApplicationError(409, 'scenario.startup_release_unresolved', str(conflict)) from None
                    return dict(accepted=False, roundId=reserved_round_id, startup=dict(status='blocked', demands=blockers))
                producer = await asyncio.to_thread(self.ledger.authority.begin_city_startup,
                    body['requestId'], principal_id=principal, definition_digest=digest(definition),
                    snapshot_revision=snapshot.snapshot_revision, queue_id=submission['queueId'])
            async def checkpoint(receipt):
                nonlocal producer
                from datetime import datetime, timezone, timedelta
                # This clock describes the runtime receipt, not a native PDU
                # or flow. Native readiness is joined independently by capture.
                now = datetime.now(timezone.utc)
                receipt.update(observedAt=now.isoformat(), validUntil=(now + timedelta(
                    milliseconds=context.bootstrap_commission.policy.observation_timeout_ms)).isoformat(),
                    evidenceRefs=['startup:' + definition.scenario_run_id + ':' + str(producer['sequence'] + 1)])
                producer = await asyncio.to_thread(self.ledger.authority.record_city_startup,
                    body['requestId'], principal_id=principal, startup_receipt=receipt,
                    expected_sequence=producer['sequence'])
                return producer
            resume_options = {'resume_pdu': True} if resume_pdu else {}
            if retry_probe:
                resume_options['retry_probe'] = retry_probe
            if compensate_unsent:
                receipt = deepcopy(old['startupReceipt'])
                from backend.onprem.storage.scenario.withdrawal import unsent_selector_commands as unsent
                # Withdraw only the demands whose selector was never sent; sent demands are untouched.
                for row in [r for r in receipt['demands'] if unsent(r, cancelled=False)]:
                    await self.resources.cancel_unsent_city_admission(definition, row, receipt, checkpoint)
            else:
                receipt = await self.resources.start_city_scenario(definition, producer, checkpoint,
                                                                  request=body, opening=opening, **resume_options)
            rows = receipt['demands']
            from backend.onprem.storage.scenario.withdrawal import is_predispatch_blocker
            if not resume_pdu and rows and all(is_predispatch_blocker(row) for row in rows):
                receipt['status'] = 'blocked'
                await checkpoint(receipt)
                try:
                    await asyncio.to_thread(self.ledger.authority.release_startup_claim, submission['queueId'],
                        reserved_round_id, principal, 'scenario.startup_candidate_unqualified',
                        blockers=[{key: row[key] for key in ('demandId','ueId','state','reason')} for row in rows])
                except RoundConflict as conflict:
                    raise ApplicationError(409, 'scenario.startup_release_unresolved', str(conflict)) from None
                return dict(accepted=False, roundId=reserved_round_id, startup=receipt)
            if compensate_unsent and rows and not all(is_predispatch_blocker(row) for row in rows):
                # Partial start: the unsent selectors are withdrawn; the run stays owned in
                # starting_traffic and is ended through the manual partial-start handoff.
                return dict(accepted=True, roundId=definition.scenario_run_id, requestId=body['requestId'],
                            startup=receipt, ai=dict(status='blocked', reason='scenario.partial_start_compensated'))
        runner = getattr(getattr(context, 'intent_service', None), 'run_scenario_iterations', None)
        if not definition.demands:
            ai = dict(status='blocked', reason='scenario.no_actual_workload')
        elif body['requestId'].startswith(CITY_START_REQUEST_PREFIX):
            # Traffic is running: schedule one AI round now under the system
            # identity. /ai/retry stays the manual entry point.
            ai = self.schedule_automatic_ai(runner, definition.scenario_run_id, principal,
                                            body['requestId'], body.get('aiIntentId'),
                                            receipt['snapshotRevision'])
        elif callable(runner):
            # The runner independently reads the pinned actual-workload census.
            # A receipt, application probe or PDU ACK never grants this gate.
            try:
                ai = await runner(scenario_run_id=definition.scenario_run_id, principal_id=principal,
                                  intent_id=body.get('aiIntentId'), snapshot_revision=receipt['snapshotRevision'])
            except Exception as exc:
                # Existing workload remains owned/running when AI is blocked.
                ai = dict(status='blocked', reason=getattr(exc, 'code', type(exc).__name__))
        else:
            ai = dict(status='blocked', reason='scenario.ai_runtime_unavailable')
        return dict(accepted=True, roundId=definition.scenario_run_id,
                    requestId=body['requestId'], startup=receipt, ai=ai)

    async def reconcile_city_startup(self, round_id, *, principal_id, command_key, recover_workload=False):
        """Explicit owner readback; no startup execution or AI continuation."""
        import msgspec
        from backend.onprem.domain.city.scenario import ScenarioDefinition
        from backend.onprem.core.struct_digest import digest
        from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
        if (not principal_id or type(command_key) is not str or not 1 <= len(command_key) <= 128):
            raise RoundConflict('Explicit authenticated reconciliation key required')
        async with self._lock:
            self._maintenance_guard()
            control = await asyncio.to_thread(self.ledger.authority.read)
            producer = await asyncio.to_thread(self.ledger.queries.live_snapshot)
            if (control.get('principalId') != principal_id or control.get('roundId') != round_id
                    or producer.get('roundId') != round_id
                    or producer.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                    or producer.get('stage') == 'completed' or producer.get('applicationHandoff')):
                raise RoundConflict('Reconciliation does not own current active typed scenario')
            saved = producer.get('workloadRecovery')
            if saved and saved['commandKey']==command_key:
                if not recover_workload or saved['actor']!=principal_id:
                    raise RoundConflict('Recovery command purpose or actor changed')
                return deepcopy(saved)
            for entry in producer.get('startupReconciliations', []):
                if entry['commandKey'] == command_key:
                    if entry['actor'] != principal_id or recover_workload:
                        raise RoundConflict('Reconciliation command actor changed')
                    return deepcopy(entry)
            submission = await asyncio.to_thread(ScenarioScheduleRepository(
                self.ledger.database, initialize=False).find, request_id=producer['requestId'])
            definition = msgspec.convert(submission['configuration']['cityScenarioDefinition'],
                                        type=ScenarioDefinition, strict=True)
            if (definition.scenario_run_id != round_id
                    or digest(definition) != producer['cityScenarioDefinitionDigest']):
                raise RoundConflict('Reconciliation immutable definition differs')
            if recover_workload:
                from backend.onprem.runtime.scenarios.workload_handoff import (
                    observers_detached,
                    recover_running_workload,
                )
                from backend.onprem.storage.scenario.recovery import recoverable, prove_unsubmitted_reservation
                runtime = self.resources.traffic_execution
                detached = control.get('state') in ('baseline_measuring','optimizing','steady') and observers_detached(runtime, producer)
                with self.ledger.database.readonly_connection() as db:
                    if not recoverable(db,producer,control,detached_baseline=detached):
                        raise RoundConflict('Recovery requires the original verified running workload')
                if detached:
                    runtime._detached_baseline_observation = (round_id, producer['sequence'])
                reserved=(control.get('controlReceipt') or {}).get('nativeIntentBinding')
                if reserved:
                    context=self.resources.city_context
                    tasks=context.intent_service.tasks
                    if round_id in tasks:
                        raise RoundConflict('A scenario decision is already running')
                    tasks[round_id]=asyncio.current_task()
                try:
                    if reserved:
                        await asyncio.to_thread(prove_unsubmitted_reservation,context,round_id,principal_id,reserved)
                    revision,reports = await recover_running_workload(self.resources,definition,producer)
                    if reserved:
                        await asyncio.to_thread(prove_unsubmitted_reservation,context,round_id,principal_id,reserved)
                    result = await asyncio.to_thread(self.ledger.authority.recovered_workload,round_id,
                        principal=principal_id,command_key=command_key,sequence=producer['sequence'],reports=reports,
                        snapshot_revision=revision,detached_baseline=detached)
                finally:
                    if reserved and tasks.get(round_id) is asyncio.current_task():
                        del tasks[round_id]
                if detached:
                    runtime._detached_baseline_observation = None
                return result
            result = await self.resources.reconcile_city_startup(definition, producer)
            return await asyncio.to_thread(self.ledger.authority.record_city_startup_reconciliation,
                round_id, principal_id=principal_id, command_key=command_key,
                expected_sequence=producer['sequence'], result=result)

    async def _retry_arguments(self, round_id, principal_id, command_key):
        """Ownership checks of an explicit retry; returns the runner call arguments."""
        self._maintenance_guard()
        control = await asyncio.to_thread(self.ledger.authority.read)
        producer = await asyncio.to_thread(self.ledger.queries.live_snapshot)
        if (control.get('principalId') != principal_id or producer.get('roundId') != round_id
                or producer.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                or producer.get('stage') == 'completed'):
            raise RoundConflict('Explicit retry does not own the current typed run')
        submission = await asyncio.to_thread(self.schedule.find, request_id=producer['requestId'])
        context = self.resources.city_context
        runner = context.intent_service.run_scenario_iterations
        return runner, dict(scenario_run_id=round_id, principal_id=principal_id,
            intent_id=submission['configuration'].get('aiIntentId'),
            snapshot_revision=producer.get('snapshotRevision'),
            manual_request={'actor': principal_id, 'requestRef': command_key})

    async def retry_city_iterations(self, round_id, *, principal_id, command_key):
        """Run one AI round and wait for it."""
        runner, arguments = await self._retry_arguments(round_id, principal_id, command_key)
        return await runner(**arguments)

    async def start_city_iterations_retry(self, round_id, *, principal_id, command_key):
        """Validate like a retry, then run the AI round in the background and return at once."""
        runner, arguments = await self._retry_arguments(round_id, principal_id, command_key)
        if not self._spawn_ai_round(round_id, runner, arguments):
            raise RoundConflict('An AI round is already running for this scenario')
        # Same envelope the frontend already parses; the outcome is read from the
        # existing discussion/observation state and WebSocket events.
        return dict(schemaVersion='cityverse.discussion-operation/v1', scenarioRunId=round_id, accepted=True)

    async def end_city_scenario(self, round_id, *, principal_id, command_key, next_run_id=None):
        async with self._lock:
            self._maintenance_guard()
            context = getattr(self.resources, 'city_context', None)
            if round_id in getattr(getattr(context,'intent_service',None),'tasks',{}):
                raise RoundConflict('Scenario decision is still running')
            handoff = getattr(context, 'scenario_application_handoff', None)
            if handoff is None:
                await asyncio.to_thread(self.resources.configure_city_application)
                handoff = getattr(context, 'scenario_application_handoff', None)
                if handoff is None:
                    raise RoundRuntimeBlocked('scenario.application_handoff_unavailable')
            result = await handoff.end(round_id, principal_id=principal_id,
                command_key=command_key, next_run_id=next_run_id)
            if result.get('stage') == 'completed' or result.get('phase') == 'complete':
                # A re-sent end intent under a new key was bound to the original handoff key.
                identity = (result.get('applicationHandoff') or result).get('identity') or {}
                await asyncio.to_thread(context.city_allocation_repository.close_application_demand,
                    round_id=round_id, principal_id=principal_id,
                    command_key=identity.get('commandKey', command_key),
                    round_authority=self.ledger.authority)
            return result

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
import json
import time


class _RoundStartupReadinessMixin:
    def configure_city_dispatch(self, authority):
        required = ('claim_city_native_dispatch','finish_city_native_dispatch','outstanding_city_native_dispatch')
        if not all(callable(getattr(authority,name,None)) for name in required):
            raise ValueError('Durable city native dispatch authority required')
        self.city_native_dispatch_authority = authority
        if self.service_routes is not None:
            self.service_routes.city_native_dispatch_authority = authority
            self.service_routes.city_round_reader = lambda: self.round_reader()

    def capture_city_startup(self, *, deadline=None, prepared=None):
        """Materialize a closed historical cut, not reusable current authority."""
        return self._consume_city_startup(lambda snapshot, model, frames: (snapshot, frames),
                                          deadline=deadline, prepared=prepared)

    def _consume_city_startup(self, consumer, *, deadline=None, prepared=None, publish=True):
        """Query the real model inside this operation; publish only after closure."""
        import inspect
        from backend.onprem.storage.city.topology import TopologyHistory
        context = self.city_context
        port = prepared if prepared is not None else getattr(context, 'city_observation_consume_current', None)
        if prepared is None:
            port = getattr(port, 'with_resident_inventory', port)
        if not callable(port) or not callable(consumer) or inspect.iscoroutinefunction(consumer):
            raise EvidenceIntegrityFault('Formal current city consumer required')
        captured = {}
        def query(snapshot, model, frames):
            result = consumer(snapshot, model, frames)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise EvidenceIntegrityFault('Current startup query cannot defer across closure')
            captured['snapshot'] = snapshot
            return result
        result = port(query, deadline=deadline)
        # The port completed its terminal native/journal closure before this
        # historical publication. No callback includes checkpoint or mutation.
        if publish:
            TopologyHistory(context.settings.round_state_file.with_name(
                'topology-health.sqlite3')).publish_city_snapshot(captured['snapshot'])
        return result

    def _plan_city_startup(self, definition, *, deadline=None):
        city = self.city_context.bootstrap_commission.city
        return self._consume_city_startup(lambda snapshot, model, frames:
            (snapshot, frames, model.plan_scenario_startup(city, snapshot.snapshot_revision, definition)),
            deadline=deadline)

    def plan_city_startup(self, definition):
        """Return the closed plan required before creating the runtime producer."""
        return self._plan_city_startup(definition)

    def city_pdu_start_blocker(self, ue_id, frames):
        """Check whether this resident offers the identity needed for an exact PDU send."""
        bindings = self.city_context.bootstrap_commission.bindings
        binding = next(b for b in bindings if b.ue_id == ue_id)
        members = [m for m in frames['population_frame'].evidence if m.proof.supi == binding.supi]
        if len(members) != 1:
            return 'Exact resident UE evidence unavailable'
        try:
            native, identity = self.controller.driver.registration_control.status(members[0].pod_identity[0], binding.supi)
        except (EvidenceUnavailable, OSError, TimeoutError, ValueError):
            return 'Native resident UE status unavailable'
        if tuple(identity[:2]) != tuple(members[0].pod_identity[:2]) or native['registrationState'] != 'registered':
            return 'Resident UE identity or registration changed'
        if native['sessionState'] != 'absent' or native['operationId']:
            return 'Native UE has a session or an unresolved activation'
        session_id = native.get('nextPduSessionId')
        if type(session_id) is not int or not 1 <= session_id <= 15:
            return 'Native UE status lacks nextPduSessionId required for exact SMF admission'
        return None

    def configure_city_handoff(self):
        context = self.city_context
        factory = getattr(self, 'city_handoff_factory', None)
        if not callable(factory):
            raise EvidenceIntegrityFault('Scenario handoff composition unavailable')
        def results(run):
            current = context.round_ledger.queries.live_snapshot()
            if current.get('roundId') != run:
                raise EvidenceConflict('Scenario result owner changed')
            receipt = deepcopy(current.get('startupReceipt') or {})
            return dict(results=receipt, diagnostics=receipt.get('demands', []))
        context.scenario_application_handoff = factory(
            context.round_ledger.authority, context.scenario_application_service,
            network_reader=self.city_retained_network, result_reader=results)

    async def reconcile_city_startup(self, definition, producer):
        """Observe saved operations only: no activation, deploy, probe or traffic send."""
        from backend.onprem.domain.scenarios.managed_handoff import (
            historical_readback_eligible,
            historical_readback_first,
        )
        old_rows = {r['demandId']: r for r in producer['startupReceipt'].get('demands', [])}
        eligible = bool(definition.demands) and all(historical_readback_eligible(old_rows.get(d.demand_id, {}))
                                                    for d in definition.demands)
        if eligible and all(historical_readback_first(old_rows[d.demand_id]) for d in definition.demands):
            return await self._reconcile_city_historical(definition, producer, old_rows)
        current = await self._reconcile_city_current(definition, producer, old_rows)
        if eligible and current.to_record()['status'] != 'reconciled':
            # Current proof was unobtainable (dead process, refused manager, unproven workload):
            # fall back to original-job receiver evidence, which grants no current authority.
            return await self._reconcile_city_historical(definition, producer, old_rows)
        return current

    async def _reconcile_city_current(self, definition, producer, old_rows):
        import msgspec
        from datetime import datetime, timedelta, timezone
        from backend.onprem.domain.city.definitions import CityModelError
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope, remaining_timeout
        context = self.city_context
        # Full-city reconciliation uses the same bounded observation as initial
        # admission, including fresh native reads from the entire resident roster.
        deadline = time.monotonic() + remaining_timeout(context.bootstrap_commission.observation_operation_timeout_ms / 1000)
        until = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
        rows = []
        with deadline_scope(NativeDeadline.at(time.time()+max(0, deadline-time.monotonic()), clock=time.time)):
            for demand in definition.demands:
                old = old_rows.get(demand.demand_id, {})
                row = dict(demandId=demand.demand_id, ueId=demand.ue_id, state='unknown',
                           reason='actual-readback-incomplete', trafficRunIds=[], applicationInstanceId=old.get('applicationInstanceId'))
                rows.append(row)
                activation = old.get('activation')
                if activation:
                    try:
                        target = activation['target']
                        native, identity = await asyncio.to_thread(self.controller.driver.registration_control.status,
                            target['podIdentity'][0], target['supi'])
                        if (list(identity) != target['podIdentity'] or native['incarnation'] != target['incarnation']
                                or native['operationId'] != target['operationId']
                                or native['sessionState'] != 'active'
                                or native.get('nextPduSessionId') != activation['request']['expectedPduSessionId']):
                            raise EvidenceUnavailable('Saved activation native identity remains unknown')
                        row['nativeActivation'] = dict(supi=target['supi'], incarnation=native['incarnation'],
                            operationId=native['operationId'], expectedPduSessionId=activation['request']['expectedPduSessionId'],
                            podIdentity=list(identity), revision=native['revision'], ueIp=native['ueIp'])
                        from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
                        installation = AdmissionInstallation.from_dict(old['admission']['installation'])
                        binding = await asyncio.to_thread(self.city_admission_call,
                            old['admission']['upfInstanceId'],'read_binding',installation)
                        if (binding is None or json.loads(binding.session_key)[:3] !=
                                [installation.admission.identity.network_scope, target['supi'],
                                 activation['request']['expectedPduSessionId']]):
                            raise EvidenceIntegrityFault('Saved activation has no native SMF binding')
                        row['nativeAdmissionBinding'] = __import__('dataclasses').asdict(binding)
                    except Exception as exc:
                        row['reason'] = 'activation-reconciliation-required'
                        row['diagnosticType'] = type(exc).__name__
                        continue
                if old.get('applicationInstanceId'):
                    try:
                        app = await asyncio.to_thread(self.configure_city_application)
                        owned = [r for r in app.journal.scenario_instances(definition.scenario_run_id)
                                 if r['demandId'] == demand.demand_id and r['instanceId'] == old['applicationInstanceId']]
                        if len(owned) != 1 or owned[0]['request']['allocationId'] != producer['allocationId']:
                            raise EvidenceConflict('Saved application owner changed')
                        actual = await asyncio.to_thread(app.reconcile, instance_id=old['applicationInstanceId'], deadline_at=until)
                        row['applicationState'] = actual['state']
                    except Exception as exc:
                        row['reason'] = 'application-reconciliation-required'
                        row['diagnosticType'] = type(exc).__name__
            try:
                def read_current(snapshot, model, frames):
                    city = context.bootstrap_commission.city
                    return (snapshot, model.plan_scenario_startup(city, snapshot.snapshot_revision, definition),
                        model.read_application_runtime(city, snapshot.snapshot_revision,
                            scenario_run_id=definition.scenario_run_id))
                snapshot, plan, runtime = await asyncio.to_thread(self._consume_city_startup,
                    read_current, deadline=deadline)
                if not snapshot.evidence.observed_at <= datetime.now(timezone.utc) < until:
                    raise EvidenceIntegrityFault('Startup reconciliation clock or operation deadline invalid')
                planned = {} if isinstance(plan, CityModelError) else {p.demand_id: p for p in plan.data.demands}
                actual = None if isinstance(runtime, CityModelError) else runtime.data
                for row in rows:
                    old = old_rows.get(row['demandId'], {})
                    candidate = planned.get(row['demandId'])
                    if candidate is None or candidate.branch != 'reuse' or candidate.status != 'planned':
                        continue
                    session = candidate.reused_binding
                    if old.get('activation') and 'nativeAdmissionBinding' not in row:
                        continue
                    if old.get('activation'):
                        _, boot, sm_context = json.loads(session.key.generation)
                        installation = old['admission']['installation']
                        if (row['nativeAdmissionBinding']['sm_context_ref'] != sm_context
                                or installation['native_boot_epoch'].replace('-', '') != boot
                                or session.key.pdu_session_id != old['activation']['request']['expectedPduSessionId']):
                            continue
                    row.update(state='session-active', sessionKey=msgspec.to_builtins(session.key),
                               reason='workload-not-proven')
                    if actual is None:
                        continue
                    verdicts = {v.object_ref: v for v in actual.verdicts}
                    runs = [r for r in actual.traffic_runs or () if r.demand_id == row['demandId']
                        and r.ue_id == row['ueId'] and r.session_key == session.key
                        and r.application_instance_id == row['applicationInstanceId']
                        and r.run_id in old.get('trafficRunIds', [])
                        and r.run_id in verdicts and verdicts[r.run_id].workload_active_proven]
                    if runs:
                        row.update(state='traffic-active', reason=None, trafficRunIds=[r.run_id for r in runs],
                                   evidenceRefs=[ref for r in runs for ref in r.evidence.evidence_refs])
                    elif actual.absence_proven:
                        row.update(state='application-absent', reason='complete-native-application-absence')
                observed, valid_until = snapshot.evidence.observed_at, None
                revision, refs = snapshot.snapshot_revision, list(snapshot.evidence.evidence_refs)
            except Exception as exc:
                # An unavailable source is unknown, never absence. This receipt
                # dates the failed read attempt, not any native success fact.
                observed = datetime.now(timezone.utc)
                valid_until = None
                revision, refs = None, []
                for row in rows:
                    row.update(state='unknown', reason='fresh-capture-unavailable', diagnosticType=type(exc).__name__)
        from backend.onprem.storage.rounds.round_workload_authority import CurrentStartupReconciliation
        return CurrentStartupReconciliation.create(dict(scenarioRunId=definition.scenario_run_id, snapshotRevision=revision,
            observedAt=observed.isoformat(), validUntil=None, evidenceRefs=refs,
            status='reconciled' if rows and all(r['state'] == 'traffic-active' for r in rows) else 'paused',
            executionResumed=False, reason='read-only-reconciliation-no-startup-retry-authority', demands=rows))

# Refresh the receiver windows before the (unchanged) 15 s running gate when the oldest is this old.
# The 7 s left to the gate must cover one cohort capture plus the checkpoint that re-evaluates it, so
# the threshold is deliberately well below 15; tests pin it between 7.5 s (kept) and 8.5 s (re-read).
STARTUP_REPORT_REFRESH_AFTER_SECONDS = 8


RETAINED_CAPTURE_ATTEMPTS = 3


RETAINED_CAPTURE_RETRY_SECONDS = 2


# Upper bound on the whole retry loop (a cluster capture itself takes tens of seconds).
RETAINED_CAPTURE_DEADLINE_SECONDS = 180


# A demand's startup (application + workload) and its window readback retry a transient capture
# failure this many times in total, inside the startup budget; see _transient_startup_failure.
STARTUP_WORKLOAD_ATTEMPTS = 3


STARTUP_WORKLOAD_RETRY_SECONDS = 2


STALE_CANDIDATE = 'candidate-no-longer-qualified'


def _consumed_attempts(row):
    """Attempts that count toward maxAttemptsPerDemand; a stale plan is not a native attempt."""
    return sum(1 for a in row['attempts'] if a.get('reason') != STALE_CANDIDATE)


class _StartupCandidateRejected(EvidenceUnavailable):
    def __init__(self, reason, *, reuse=False):
        super().__init__(reason)
        self.reuse = reuse


RESIDENT_FRESHNESS_ERRORS = frozenset({
    "Existing UE fleet lacks fresh identity, registration or PDU proof",
    "Existing UE fleet lacks fresh identity, registration, PDU or traffic proof",
})


def _transient_startup_failure(error):
    """True for a read that may succeed when taken again: the city inventory or a readback could
    not be settled (EvidenceUnavailable, runtime changed under the capture, inventory timeout).
    Ownership, release and recovery conflicts, a rejected candidate, policy and configuration
    refusals (ActuationBlocked, PolicyBlocked, RoundRuntimeBlocked, ValueError) are never retried."""
    from backend.onprem.core.errors import LocalRuntimeCaptureChanged
    return isinstance(error, (EvidenceUnavailable, LocalRuntimeCaptureChanged, TimeoutError))


def reject_startup_evidence(row, error):
    from backend.onprem.core.errors import evidence_response
    _, code, detail = evidence_response(error)
    row.update(state='blocked', reason=code, detail=detail, diagnosticType=type(error).__name__)

import hashlib
import re

from backend.onprem.runtime.traffic.manager import ConfiguredManagerCensusTransport


# The exclusive command directory outlives a lost kubectl exec stream in this UE incarnation.
# Re-reading an existing directory never sends another ICMP echo.
RUN_PING = r"""
set -eu
umask 077
d=/tmp/cityverse-readiness-"$1"
if mkdir "$d" 2>/dev/null; then
    rc=0
    LC_ALL=C ping -n -c 1 -I "$2" -W "$3" "$4" > "$d/output" 2>&1 || rc=$?
    printf '%s %s\n' "$1" "$rc" > "$d/result.tmp"
    mv "$d/result.tmp" "$d/result"
fi
test -f "$d/result" && cat "$d/result"
"""
READ_RESULT = 'f=/tmp/cityverse-readiness-"$1"/result; if test -f "$f"; then cat "$f"; fi'
CHECK_STOPPED = r"""
set -eu
for file in /proc/[0-9]*/comm; do
    cmd=$(cat "$file" 2>/dev/null) || { test ! -e "$file" && continue; exit 3; }
    case "$cmd" in ping|ping4|ping6) exit 4;; esac
done
printf 'no-live-ping\n'
"""

def reconcile_previous(runtime, *, original, previous, endpoint, route, ue_pod, native_pod, ue_uid):
    config = runtime.city_context.city_observation_configuration.read()['applications']
    if (previous.get('state') != 'pending' or previous.get('endpointRevision') != endpoint['endpoint_revision']
            or previous.get('sessionKey') != route.get('session_key')
            or route.get('application_pod_uid') != endpoint['pod_uid']):
        raise EvidenceConflict('Previous probe session and receiver must match')
    census = ConfiguredManagerCensusTransport(config['managerImage'])
    try:
        row = census.census(native_pod,timeout=8)
    finally:
        census.transport.close()
    if (row.get('complete') is not True or row.get('schemaVersion') != 'cityverse.traffic-manager-census/v1'
            or row.get('podUid') != ue_uid or not row.get('evidenceRef') or row.get('activeJobs') != 0
            or row.get('inflightJobs') != 0 or row.get('processes') != []):
        raise EvidenceUnavailable('Previous readiness probe requires idle native manager')
    wire = ['exec',ue_pod,'-c','ue','--','sh','-c']
    if runtime.traffic._run(wire+[CHECK_STOPPED,'readiness'],timeout=15).strip() != 'no-live-ping':
        raise EvidenceUnavailable('Previous readiness ping is still active')
    result = runtime.traffic._run(wire+[READ_RESULT,'readiness',original],timeout=15).strip()
    if result and re.fullmatch(re.escape(original)+r' [0-9]+',result) is None:
        raise EvidenceIntegrityFault('Previous readiness receipt is malformed')
    success = result == original+' 0'
    digest = hashlib.sha256(json.dumps([original,ue_uid,endpoint['pod_uid'],result],separators=(',',':')).encode()).hexdigest()
    ref = ('probe-result-' if success else 'probe-ended-') + digest
    runtime.city_context.round_ledger.authority.finish_city_native_dispatch(original,ref)
    return dict(previous,commandId=original,state='verified' if success else
                'no-reply' if result else 'ended-delivery-unknown',terminalReadbackRef=ref)
