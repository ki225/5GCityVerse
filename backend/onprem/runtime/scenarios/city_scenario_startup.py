from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
import asyncio
import json
import logging
import time
from backend.onprem.core.errors import EvidenceUnavailable, RoundRuntimeBlocked
from copy import deepcopy
from backend.onprem.domain.city.profiles import MAX_STARTUP_REPLANS, startup_budget_ms, startup_window_ms
from backend.onprem.runtime.scenarios.round_startup import (
    STALE_CANDIDATE,
    STARTUP_WORKLOAD_ATTEMPTS,
    STARTUP_WORKLOAD_RETRY_SECONDS,
    _StartupCandidateRejected,
    _consumed_attempts,
    reject_startup_evidence,
    _transient_startup_failure,
)


def _build_city_scenario_startup_mixin(logger_name, module_name):
    # This method logs under its original public module. Capture that name
    # without changing the module identity of the mixin itself.
    __name__ = logger_name

    class _CityScenarioStartupMixin:
        __module__ = module_name
        __qualname__ = "_CityScenarioStartupMixin"

        async def start_city_scenario(self, definition, producer, checkpoint, *, request, opening=None, resume_pdu=False, retry_probe=None):
            """Batched startup: one plan, serial gated dispatch, one shared verification capture.

        No cohort reset or implicit PDU rebuild. See domain/city/profiles.py for the budget rule."""
            import msgspec
            from datetime import datetime, timedelta, timezone
            from backend.onprem.domain.city.profiles import ProfileCatalog
            from backend.onprem.domain.city.definitions import CityModelError
            from backend.onprem.runtime.sources.observation_scope import retry_unsettled_capture_async
            context = self.city_context
            city = context.bootstrap_commission.city
            profiles = ProfileCatalog(self.city_context.bootstrap_commission.source_profiles)
            _, policy = profiles.resolve(definition.startup_policy_ref, 'startup')
            window_ms = startup_window_ms(policy)
            # The whole startup (opening inventory included) ends here; no send window may reach past it.
            budget_end = time.monotonic() + startup_budget_ms(policy, len(definition.demands)) / 1000
            self.__dict__['_startup_workload_jobs'] = {}
            self.__dict__['_startup_launch_attempted'] = set()
            self.__dict__['_startup_workload_started'] = {}
            snapshot, frames, planned = opening if opening is not None else await asyncio.to_thread(
                self._plan_city_startup, definition)
            if isinstance(planned, CityModelError):
                raise RoundRuntimeBlocked(planned.reason)
            receipt = deepcopy(producer.get('startupReceipt') or {})
            if not receipt.get('demands'):
                receipt = dict(scenarioRunId=definition.scenario_run_id,
                    configRevision=definition.config_revision, scenarioRevision=definition.scenario_revision,
                    inputSnapshotRevision=snapshot.snapshot_revision, snapshotRevision=snapshot.snapshot_revision,
                    aiAdjustmentEligible=False, expectedUes=len(definition.participants),
                    demands=[dict(demandId=p.demand_id, ueId=p.ue_id, branch=p.branch,
                        state='planned' if p.status == 'planned' else p.status,
                        reason=None if p.status == 'planned' else 'qualification-unavailable',
                        evidenceRefs=[], sessionKey=None, applicationInstanceId=None, trafficRunIds=[],
                        attempts=[], plan=msgspec.to_builtins(p)) for p in planned.data.demands])
                producer = await checkpoint(receipt)
            if {r['demandId'] for r in receipt['demands']} != {d.demand_id for d in definition.demands}:
                raise RoundRuntimeBlocked('Durable startup denominator changed')
            if not definition.demands:
                receipt.update(status='failed', reason='no-workload-demands', aiAdjustmentEligible=False,
                               control='wait-for-user')
                await checkpoint(receipt)
                return receipt
            # One inventory plans every demand. Dispatch stays serialized under the
            # existing host gate, CAS and journals; one shared capture then verifies
            # all outcomes. Only demands whose candidate went stale are planned
            # again (bounded by MAX_STARTUP_REPLANS), never one capture per demand.
            authorized = request.get('pduCreationAuthorizedDemands', ())
            states = {}
            for demand in definition.demands:
                row = next(r for r in receipt['demands'] if r['demandId'] == demand.demand_id)
                if resume_pdu and (not row.get('activation') or row.get('probe') and not retry_probe or row.get('trafficRunIds')):
                    raise RoundRuntimeBlocked('Retained PDU startup checkpoint changed')
                try:
                    self.city_workload_policy(definition, demand, request)
                    document = context.city_observation_configuration.read()['applications']
                    if document is None or not any(pin['ref'] == demand.application_profile_ref
                                                   for pin in document['profileBindings'].values()):
                        raise ValueError('Commissioned application profile required')
                except (ValueError, TypeError, KeyError, AttributeError):
                    row.update(state='blocked', stage='configuration', reason='explicit-workload-configuration-required')
                    producer = await checkpoint(receipt)
                    continue
                st = dict(demand=demand, row=row, plan=None, open=True, need_joint=False, joint_reason=None,
                          drift=False, dispatched=False, native=None, sent=bool(row.get('activation')),
                          frames=frames, snapshot=snapshot)
                # Persisted unknown sends are read, never dispatched again after restart.
                if row.get('activation'):
                    activation = row['activation']
                    target = activation['target']
                    try:
                        native, identity = await asyncio.to_thread(self.controller.driver.registration_control.status,
                            target['podIdentity'][0], target['supi'])
                        if (list(identity) != target['podIdentity'] or native['operationId'] != target['operationId']
                                or native['sessionState'] != 'active'
                                or native['registrationState'] != 'registered'
                                or native['incarnation'] != target['incarnation']):
                            raise EvidenceUnavailable('Activation outcome unresolved')
                        from backend.onprem.core.native_dispatch import KubeadmMutation, KubeadmMutationKind
                        driver = self.controller.driver
                        mutation = KubeadmMutation(KubeadmMutationKind.UE_SESSION_ACTIVATE,
                            driver.context, driver.namespace, json.dumps(target, sort_keys=True, separators=(',', ':')),
                            tuple(driver.registration_control.command(target['podIdentity'][0], 'activate')),
                            json.dumps(activation['request'], sort_keys=True, separators=(',', ':')),
                            target['operationId'])
                        proof = await asyncio.to_thread(driver._city_dispatch_readback, mutation, None)
                        if proof is None:
                            raise EvidenceUnavailable('Activation readback identity unresolved')
                        command = 'city-ue-' + mutation.request_sha256
                        outstanding = await asyncio.to_thread(
                            context.round_ledger.authority.outstanding_city_native_dispatch, definition.scenario_run_id)
                        if any(r['command_id'] == command for r in outstanding):
                            await asyncio.to_thread(context.round_ledger.authority.finish_city_native_dispatch, command, proof)
                    except (EvidenceConflict, EvidenceIntegrityFault) as error:
                        reject_startup_evidence(row, error)
                        producer = await checkpoint(receipt)
                        continue
                    except Exception:
                        row.update(state='unknown', reason='activation-reconciliation-required')
                        producer = await checkpoint(receipt)
                        continue
                    st['native'] = native
                    if not resume_pdu:
                        st.update(need_joint=True, joint_reason='fresh-capture-unavailable')
                states[demand.demand_id] = st

            def own_plan(plans, demand):
                return next(p for p in plans.data.demands if p.demand_id == demand.demand_id)

            async def dispatch(st, plans):
                """Select and send one demand's PDU from an already closed plan."""
                nonlocal producer
                demand, row = st['demand'], st['row']
                plan = st['plan'] = own_plan(plans, demand)
                row['plan'] = msgspec.to_builtins(plan)
                row['branch'] = plan.branch
                if plan.status != 'planned':
                    exhausted = any(i.code == 'capacity-exceeded' for i in plan.issues)
                    row.update(state=plan.status, reason='startup-capacity-exhausted' if exhausted
                               else 'fresh-qualification-unavailable')
                    producer = await checkpoint(receipt)
                    st['open'] = False
                    return
                if resume_pdu and plan.branch != 'reuse':
                    row.update(state='unknown', reason='retained-pdu-path-unverified')
                    producer = await checkpoint(receipt)
                    st['open'] = False
                    return
                if plan.branch != 'greedy' or row.get('activation'):
                    return
                if demand.demand_id not in authorized:
                    row.update(state='blocked', reason='explicit-pdu-creation-authorization-required')
                    producer = await checkpoint(receipt)
                    st['open'] = False
                    return
                # A demand's own window, cut by what is left of the startup budget. With the budget
                # spent, _activate_city_demand refuses (approved-native-timeout-exceeds-remaining-attempt).
                deadline = min(time.monotonic() + window_ms / 1000, budget_end)
                for candidate in plan.attempts:
                    # Once an activation exists the demand was (or may have been) sent: never another candidate.
                    if row.get('activation') or _consumed_attempts(row) >= policy.max_attempts_per_demand:
                        break
                    if candidate.requires_access_transition:
                        row['attempts'].append(dict(candidate=msgspec.to_builtins(candidate),
                                                    result='blocked', reason='access-transition-unsupported'))
                        producer = await checkpoint(receipt)
                        continue
                    try:
                        if not await self._activate_city_demand(definition, demand, row, producer,
                                st['frames'], receipt, checkpoint, candidate, deadline=deadline):
                            continue
                    except _StartupCandidateRejected as exc:
                        if exc.reuse:
                            st.update(need_joint=True, joint_reason='candidate-capture-unavailable')
                            return
                        if str(exc) == 'approved-native-timeout-exceeds-remaining-attempt':
                            row.update(state='unknown', reason=str(exc))
                            st['plan'] = None
                            return
                        row['attempts'].append(dict(candidate=msgspec.to_builtins(candidate),
                                                    result='blocked', reason=str(exc)))
                        st['drift'] = str(exc) == STALE_CANDIDATE
                        producer = await checkpoint(receipt)
                        continue
                    except (EvidenceConflict, EvidenceIntegrityFault) as error:
                        reject_startup_evidence(row, error)
                        producer = await checkpoint(receipt)
                        st['open'] = False
                        st['plan'] = None
                        return
                    except Exception as exc:
                        row.update(state='unknown', reason='native-absence-or-dispatch-unavailable',
                                   diagnosticType=type(exc).__name__)
                        producer = await checkpoint(receipt)
                        st['plan'] = None
                        return
                    if not row.get('activation'):
                        # No UE activation was prepared. Preserve the exact
                        # pre-dispatch or SMF reconciliation result.
                        st['plan'] = None
                        return
                    # Native single-session transport has no release/rebuild
                    # permission. Once sent, a different candidate is not a retry.
                    producer = context.round_ledger.queries.live_snapshot()
                    st.update(need_joint=True, dispatched=True, sent=True, drift=False,
                              joint_reason='activation-capture-unavailable')
                    return

            current_plans = planned
            batch = list(states.values()) if resume_pdu else [st for st in states.values() if not st['sent']]
            def replannable(st):
                return bool(st['drift'] and not st['row'].get('activation')
                            and st['row'].get('replans', 0) < MAX_STARTUP_REPLANS)

            for round_no in range(1 + MAX_STARTUP_REPLANS):
                for st in batch:
                    await dispatch(st, current_plans)
                live = [st for st in states.values() if st['open']]
                if not any(st['need_joint'] or replannable(st) for st in live):
                    break
                # The single shared inventory verifies every outcome of this round.
                # Demands that need no send read their plan from it too.
                reuse_ids = {st['demand'].demand_id for st in live
                             if st['plan'] is not None and st['plan'].branch == 'reuse'}
                observation = any(st['dispatched'] for st in live)
                deadline = time.monotonic() + (context.bootstrap_commission.observation_operation_timeout_ms
                                               if observation else window_ms) / 1000
                replanned = None
                try:
                    snapshot, frames, replanned = await retry_unsettled_capture_async(
                        lambda: asyncio.to_thread(self._plan_city_startup, definition, deadline=deadline),
                        deadline=deadline, retry_on=(EvidenceUnavailable,))
                except (EvidenceConflict, EvidenceIntegrityFault) as error:
                    for st in live:
                        reject_startup_evidence(st['row'], error)
                        st['open'] = False
                    producer = await checkpoint(receipt)
                except Exception:
                    for st in live:
                        if st['need_joint'] or replannable(st) or st['demand'].demand_id in reuse_ids:
                            st['row'].update(state='unknown', reason=st['joint_reason'] or 'fresh-capture-unavailable')
                            st['open'] = False
                    producer = await checkpoint(receipt)
                usable = replanned is not None and not isinstance(replanned, CityModelError)
                if replanned is not None:
                    for st in live:
                        st.update(frames=frames, snapshot=snapshot)
                        if st['need_joint'] or st['demand'].demand_id in reuse_ids:
                            if not usable:
                                st['row'].update(state='unknown', reason='fresh-qualification-unavailable')
                                st['open'] = False
                                continue
                            st['plan'] = own_plan(replanned, st['demand'])
                            st['row']['plan'] = msgspec.to_builtins(st['plan'])
                            st['row']['branch'] = st['plan'].branch
                        st['need_joint'] = False
                if usable:
                    current_plans = replanned
                batch = [st for st in states.values() if usable and st['open'] and replannable(st)]
                if not batch:
                    break
                for st in batch:
                    st['row']['replans'] = st['row'].get('replans', 0) + 1
                    st['drift'] = False
            for st in states.values():
                if not st['open']:
                    continue
                demand, row = st['demand'], st['row']
                plan, native, frames, snapshot = st['plan'], st['native'], st['frames'], st['snapshot']
                if st['drift']:
                    row.update(state='unknown', reason=STALE_CANDIDATE)
                if plan is None or plan.branch != 'reuse' or plan.status != 'planned':
                    if row.get('state') != 'unknown' and not (row.get('state') == 'blocked' and row.get('reason')):
                        row.update(state='unknown' if row.get('activation') else 'blocked',
                                   reason='session-path-not-verified')
                    producer = await checkpoint(receipt)
                    continue
                session = plan.reused_binding
                if row.get('trafficRunIds'):
                    # Launched already (a runId is recorded as soon as the launch is sent): never launch
                    # again; only the window readback may still be missing.
                    await self._finish_launched_startup(demand, row, receipt, checkpoint, budget_end)
                    producer = await checkpoint(receipt)
                    continue
                deadline = time.monotonic() + (context.bootstrap_commission.observation_operation_timeout_ms
                                               if resume_pdu or st['sent'] else window_ms) / 1000
                if row.get('activation'):
                    selected = row['attempts'][-1]['candidate']
                    activation_request = row['activation']['request']
                    if (session.key.pdu_session_id != activation_request['expectedPduSessionId']
                            or (session.dnn, session.sst, session.sd or '') != (
                                activation_request['dnn'], activation_request['sst'], activation_request['sd'])
                            or session.serving_gnb_instance_id != selected['gnbInstanceId']
                            or session.upf_path[0].instance_id != selected['upfInstanceId']
                            or resume_pdu and session.ue_ip != native['ueIp']):
                        row.update(state='unknown', reason='activated-native-selection-differs')
                        producer = await checkpoint(receipt)
                        continue
                    try:
                        from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
                        installation = AdmissionInstallation.from_dict(row['admission']['installation'])
                        if resume_pdu:
                            bound = await asyncio.to_thread(self._read_retained_pdu_binding,
                                installation, session, deadline=deadline)
                        else:
                            bound = await asyncio.to_thread(self.city_admission_call,
                                row['admission']['upfInstanceId'],'read_binding',installation, deadline=deadline)
                        _, boot, context_ref = json.loads(session.key.generation)
                        if (bound is None or bound.sm_context_ref != context_ref
                                or installation.native_boot_epoch.replace('-', '') != boot
                                or installation.admission.identity.pdu_session_id != session.key.pdu_session_id):
                            raise EvidenceIntegrityFault('Installed admission has no exact native session binding')
                        row['admission']['binding'] = __import__('dataclasses').asdict(bound)
                    except (EvidenceConflict, EvidenceIntegrityFault) as error:
                        reject_startup_evidence(row, error)
                        producer = await checkpoint(receipt)
                        continue
                    except Exception:
                        row.update(state='unknown', reason='native-admission-binding-unproven')
                        producer = await checkpoint(receipt)
                        continue
                row['sessionKey'] = msgspec.to_builtins(session.key)
                log = logging.getLogger(__name__)
                tries, last = [1], []

                def retriable(error):
                    last[:] = [error]
                    return _transient_startup_failure(error)

                def before_retry():
                    tries[0] += 1
                    # WARNING so the operator sees every retry (INFO is not emitted by the server configuration).
                    log.warning('Startup workload retry demand=%s attempt=%d/%d after %s', demand.demand_id, tries[0],
                        STARTUP_WORKLOAD_ATTEMPTS, type(last[0]).__name__ if last else None)

                def not_launched(row=row, demand=demand):
                    # Only a read that happened before anything was sent may be taken again.
                    return (not row.get('trafficRunIds') and demand.demand_id not in self._launch_attempted()
                            and (row.get('probe') or {}).get('state') in (None, 'verified'))

                async def start_demand(demand=demand, row=row, session=session):
                    nonlocal producer
                    deadline = time.monotonic() + (context.bootstrap_commission.observation_operation_timeout_ms
                                                   if resume_pdu or st['sent'] else window_ms) / 1000
                    if row.get('applicationReady') is not True:
                        row.update(state='pending', reason='application-deployment-pending')
                        producer = await checkpoint(receipt)
                    app = await asyncio.to_thread(self.prepare_city_application, definition, demand, producer,
                        deadline_at=datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic())))
                    row['applicationInstanceId'] = app['instanceId']
                    row['applicationReady'] = app['state'] == 'ready'
                    if app['state'] != 'ready':
                        row.update(state='blocked' if app['state'] == 'unmet' else 'unknown', reason=app['reason'])
                    else:
                        row.update(state='pending', reason='workload-observation-required')
                        row.pop('diagnosticType',None)
                        producer = await checkpoint(receipt)
                        if resume_pdu:
                            deadline = time.monotonic() + context.bootstrap_commission.observation_operation_timeout_ms / 1000
                        await self.start_city_workload(definition, demand, session, app, frames, producer,
                            row, request, receipt, checkpoint, deadline=deadline, snapshot=snapshot,
                            **({'retained_pdu': True} if resume_pdu else {}),
                            **({'retry_probe': retry_probe} if retry_probe else {}))

                try:
                    await retry_unsettled_capture_async(start_demand,
                        attempts=1 if retry_probe else STARTUP_WORKLOAD_ATTEMPTS, delay=STARTUP_WORKLOAD_RETRY_SECONDS,
                        deadline=budget_end, when=not_launched, monotonic=time.monotonic,
                        retry_on=retriable, on_retry=before_retry)
                except (EvidenceConflict, EvidenceIntegrityFault) as error:
                    reject_startup_evidence(row, error)
                    row['startupAttempts'] = tries[0]
                except Exception as exc:
                    from traceback import extract_tb
                    log.warning('Scenario workload readback failed type=%s attempts=%d source=%s',
                        type(exc).__name__, tries[0], [(frame.name, frame.lineno) for frame in extract_tb(exc.__traceback__)[-8:]])
                    if row.get('trafficRunIds') and demand.demand_id in getattr(self, '_startup_workload_jobs', {}):
                        # Launched and recorded: only the window readback is missing.
                        await self._finish_launched_startup(demand, row, receipt, checkpoint, budget_end)
                    else:
                        exhausted = _transient_startup_failure(exc) and not_launched()
                        row.update(state='unknown', reason='startup-retries-exhausted' if exhausted
                                   else 'application-or-workload-readback-required', startupAttempts=tries[0])
                        row['diagnosticType'] = type(exc).__name__
                producer = await checkpoint(receipt)
            producer = await self._refresh_stale_startup_reports(definition, receipt, checkpoint, producer)
            try:
                snapshot, summary = await asyncio.to_thread(self._consume_city_startup,
                    lambda current, model, frames: (current, model.read_scenario_startup(city,
                        current.snapshot_revision, definition.scenario_run_id)))
            except (EvidenceConflict, EvidenceIntegrityFault):
                raise
            except Exception:
                receipt.update(aiAdjustmentEligible=False, reason='final-capture-unavailable')
                await checkpoint(receipt)
                return receipt
            receipt['snapshotRevision'] = snapshot.snapshot_revision
            receipt['aiAdjustmentEligible'] = (not isinstance(summary, CityModelError)
                                              and summary.data.ai_adjustment_eligible is True)
            await checkpoint(receipt)
            return receipt

    _CityScenarioStartupMixin.start_city_scenario.__qualname__ = "_CityScenarioStartupMixin.start_city_scenario"
    return _CityScenarioStartupMixin


_CityScenarioStartupMixin = _build_city_scenario_startup_mixin(
    "backend.onprem.runtime.scenarios.native_round_resources", __name__
)
