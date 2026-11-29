"""Coordinate submission and admission monitoring for the intent service."""
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.errors import ApplicationError
from backend.onprem.intents.application.workflow_rules import document
from backend.onprem.domain.intents.contracts import compact_json_digest, spaced_json_digest
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent
import asyncio
from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.intents.contracts import IntentConflict


class _IntentSubmissionMixin:
    async def _materialize_deferred_admission(self,request,action,receipts,owner):
        if request.action!='assign_sessions' or not any('dependency_action_id' in value
                for value in request.parameters.get('pending_admissions',())):
            return request
        if self.deferred_admission_materializer is None:
            raise ContractError('deferred_admission_materializer_not_configured')
        operation=await invoke(self.repository.operation,request.operation_id,owner)
        if operation.get('intent_id')!=request.owner_id:
            raise ContractError('deferred_admission_intent_owner_mismatch')
        if (operation.get('pending_action') or any(r.get('action_id')==action.action_id for r in receipts)
                or operation.get('status') not in {'queued','running'}):
            raise ContractError('deferred_admission_dispatch_requires_readback')
        durable=dict(operation.get('admission_materializations',{}))
        materialized=await invoke(self.deferred_admission_materializer.materialize,request,action,receipts,
            user_owner=owner,previous_request=durable.get(action.action_id))
        durable[action.action_id]=document(materialized)
        # Same durable operation as pending_action/receipts. This is construction,
        # not a native dispatch; subsequent pending_action still precedes apply.
        await self._record(request.operation_id,admission_materializations=durable)
        return materialized

    async def _native_operation_anchor(self, operation_id, owner, actions, *, allow_capture=True):
        """Pin only the repository's original operation traffic to native scope."""
        validator = getattr(self.planner, 'validator', None)
        policies = getattr(validator, 'targets', {})
        selected = [action for action in actions if getattr(policies.get((action.kind, action.target_id)),
            'server_parameter_names', ())]
        if not selected:
            return None
        from backend.onprem.intents.application.policy import NativeOperationAnchor, native_snapshot_reader
        operation = await invoke(self.repository.operation, operation_id, owner)
        expected = operation.get('expected_traffic_request_id')
        if not expected:
            raise ContractError('native_operation_original_traffic_anchor_required')
        saved = operation.get('native_resource_anchor')
        if saved:
            anchor = NativeOperationAnchor(**saved)
        else:
            if not allow_capture:
                raise ContractError('native_operation_precheck_anchor_required')
            provider = validator.registry.get(selected[0].kind).provider
            reader = native_snapshot_reader(provider)
            if not callable(reader):
                raise ContractError('native_operation_scope_reader_required')
            current = await invoke(reader)
            if current.get('requestId') != expected:
                raise ContractError('native_operation_original_traffic_changed')
            anchor = NativeOperationAnchor(operation['intent_id'], operation_id, expected,
                current.get('roundId'), current.get('generation'))
            await self._record(operation_id, native_resource_anchor=document(anchor))
        if (anchor.intent_id, anchor.operation_id, anchor.traffic_request_id) != (
                operation['intent_id'], operation_id, expected):
            raise ContractError('native_operation_original_anchor_changed')
        return anchor

    async def _materialize_native_parameters(self, request, *, owner=None, action=None, receipts=()):
        materializer = getattr(getattr(self.planner, 'validator', None), 'materialize_native_parameters', None)
        if not callable(materializer):
            return request
        policy = getattr(self.planner.validator, 'targets', {}).get((request.action, request.target_id))
        if not getattr(policy, 'server_parameter_names', ()):
            return request
        if owner is None or action is None:
            raise ContractError('native_operation_dispatch_context_required')
        operation = await invoke(self.repository.operation, request.operation_id, owner)
        if operation.get('scenario_binding') and request.action == 'bind_application_endpoint':
            adapter = getattr(self.scenario_adapter, 'transition_adapter', None)
            if adapter is None:
                raise ContractError('scenario_endpoint_transition_not_configured')
            return await invoke(adapter.materialize, request, operation['scenario_binding'], owner)
        anchor = await self._native_operation_anchor(request.operation_id, owner, (action,), allow_capture=False)
        if action.cohort_from_action_id:
            # _materialize_bound_cohort already independently verified this exact
            # receipt and saved the operation's immutable selected native keys.
            operation = await invoke(self.repository.operation, request.operation_id, owner)
            materialized = operation.get('cohort_materializations', {}).get(action.action_id)
            prior = next((r for r in receipts if r.get('action_id') == action.cohort_from_action_id), None)
            if (not materialized or not prior or materialized.get('native_session_keys') != list(request.session_keys)
                    or materialized.get('source_action_id') != action.cohort_from_action_id
                    or prior['request']['action'] not in {'assign_sessions', 'reestablish_sessions'}
                    or prior['request']['owner_id'] != request.owner_id
                    or prior['request']['operation_id'] != request.operation_id
                    or prior.get('state') != 'installation_confirmed'):
                raise ContractError('native_operation_cohort_anchor_receipt_required')
            execution = prior.get('installed', {}).get('execution', prior.get('installed', {}))
            generation = execution.get('new_generation', execution.get('generation'))
            if type(generation) is not int or generation < 1:
                raise ContractError('native_operation_cohort_generation_required')
            from dataclasses import replace
            anchor = replace(anchor, generation=generation)
        return await invoke(materializer, request, anchor)

    async def _materialize_bound_cohort(self, request, action, receipts, owner):
        """Resolve only the typed predecessor's independently read native cohort."""
        if not action.cohort_from_action_id:
            return request
        from dataclasses import replace
        from backend.onprem.domain.intents.action_contracts import ActionReceipt
        envelope = next((r for r in receipts if r.get('action_id') == action.cohort_from_action_id), None)
        if envelope is None or envelope['request']['action'] not in {'assign_sessions', 'reestablish_sessions'}:
            raise ContractError('typed_cohort_dependency_receipt_missing')
        source = ActionReceipt.from_dict({k:v for k,v in envelope.items() if k != 'action_id'})
        if source.request.owner_id != request.owner_id or source.request.operation_id != request.operation_id:
            raise ContractError('typed_cohort_dependency_owner_changed')
        observed = await invoke(self.registry.readback, source)
        if observed.state != 'installation_confirmed':
            raise ContractError('typed_cohort_dependency_not_installed')
        provider = self.registry.get(source.request.action).provider
        resolver = getattr(provider, 'resolve_effect_session_keys', None)
        keys = await invoke(resolver, observed) if callable(resolver) else None
        if not keys or len(set(keys)) != len(keys):
            raise ContractError('typed_cohort_native_bindings_missing')
        execution = observed.installed.get('execution', observed.installed)
        mapping = execution.get('native_admission_bindings', ())
        if source.request.action == 'reestablish_sessions':
            pairs = {b.get('old_session_key'): b.get('new_session_key') for b in mapping}
            if (len(pairs) != len(mapping) or set(pairs) != set(source.request.session_keys)
                    or set(pairs.values()) != set(keys) or not set(request.session_keys) <= set(pairs)):
                raise ContractError('typed_cohort_rebuild_lineage_incomplete')
            selected = tuple(pairs[k] for k in request.session_keys)
        else:
            if request.session_keys:
                raise ContractError('typed_new_cohort_requires_empty_selector')
            selected = tuple(keys)
        parameters = dict(request.parameters)
        generation = execution.get('new_generation', execution.get('generation'))
        if generation is not None and 'generation' in parameters:
            if type(generation) is not int or generation < 1:
                raise ContractError('typed_cohort_native_generation_invalid')
            parameters['generation'] = generation
        materialized = replace(request, session_keys=selected, parameters=parameters)
        operation = await invoke(self.repository.operation, request.operation_id, owner)
        values = dict(operation.get('cohort_materializations', {}))
        value = dict(source_action_id=action.cohort_from_action_id, planned_session_keys=list(request.session_keys),
                     native_session_keys=list(selected), request=document(materialized))
        if action.action_id in values and values[action.action_id] != value:
            raise IntentConflict('Typed cohort materialization changed on replay')
        values[action.action_id] = value
        await self._record(request.operation_id, cohort_materializations=values)
        return materialized

    async def submit(self, payload, owner, key, *, kind='reconcile', expected_revision=None):
        """Accept only city demand user input; canonical authority is server-owned."""
        if kind == 'release':
            return await self._submit(payload, owner, key, kind=kind,
                                      expected_revision=expected_revision)
        if kind != 'reconcile' or expected_revision is not None:
            raise ApplicationError(409, 'intent.scenario_demand_frozen',
                                   'Submit a new scenario demand; in-run edits are not allowed')
        from backend.onprem.domain.intents.city_resolution import (
            parse_city_demand_request,
            CityDemandValidationError,
        )
        try:
            checked = parse_city_demand_request(payload)
        except CityDemandValidationError as error:
            raise ContractError(str(error)) from None
        if self.closed:
            raise IntentConflict('Runtime is draining')
        port = getattr(self, 'city_intents', None)
        if port is None or not callable(getattr(port, 'submit', None)):
            raise ApplicationError(503, 'intent.structured_resolver_not_configured',
                                   'Trusted city intent resolver is not configured')
        return await port.submit(checked, owner, key)

    async def _seal_attached_baseline(self,snapshot,binding,owner):
        from backend.onprem.intents.application.scenario_baseline import seal_scenario_baseline
        reader=getattr(self.scenario_adapter,'released_snapshot',None)
        if not callable(reader):
            raise ApplicationError(503,'SCENARIO_ATTACHMENT_NOT_CONFIGURED','Scenario baseline reader is unavailable')
        raw=await invoke(reader,binding['roundId'])
        return seal_scenario_baseline(snapshot,raw,owner,now=self.clock())

    async def _record_formal_started(self,operation,owner):
        if not operation.get('scenario_binding') or operation.get('status') not in {'queued','running'}:
            return
        callback=getattr(self.scenario_adapter,'record_formal_started',None)
        if not callable(callback):
            raise ApplicationError(503,'SCENARIO_ATTACHMENT_NOT_CONFIGURED',
                'Scenario authority recorder is unavailable')
        try:
            await invoke(callback,operation['scenario_binding'],owner,operation['operation_id'],
                baseline_ref=operation['baseline_ref'],operation_reader=self.repository.operation)
        except Exception:
            raise ApplicationError(409,'SCENARIO_BASELINE_CHANGED',
                'Scenario authority changed before AI work') from None

    async def _require_attached_baseline(self,operation_id,owner):
        operation=await invoke(self.repository.operation,operation_id,owner)
        binding=operation.get('scenario_binding')
        if not binding:
            return
        baseline_ref=operation.get('baseline_ref')
        if (not isinstance(baseline_ref,str) or len(baseline_ref)!=64
                or self.scenario_adapter is None):
            raise ApplicationError(409,'SCENARIO_BASELINE_UNAVAILABLE','Sealed scenario baseline is unavailable')
        async with self.scenario_adapter.attachment_guard(binding,owner) as snapshot:
            current=await self._seal_attached_baseline(snapshot,binding,owner)
        from backend.onprem.intents.application.scenario_baseline import require_same_live_cohort
        try:
            require_same_live_cohort(baseline_ref,operation.get('baseline_scope'),current)
        except ApplicationError:
            raise ApplicationError(409,'SCENARIO_BASELINE_CHANGED',
                'Original native PDU cohort changed before AI work') from None
        await self._record_formal_started(operation,owner)

    async def _submit(self, payload, owner, key, *, kind='release', expected_revision=None):
        """Retain the historical cleanup journal, never create a legacy demand."""
        if kind != 'release':
            raise ContractError('legacy_intent_submission_retired')
        if self.closed:
            raise IntentConflict('Runtime is draining')
        if type(payload) is not dict or any(name in payload for name in
                ('text', 'intent', 'city_traffic', 'scenario_binding', 'control_options')):
            raise ContractError('legacy_release_requires_existing_canonical_contract')
        if not isinstance(key, str) or not 1 <= len(key) <= 256:
            raise ContractError('Idempotency-Key is required (1..256 characters)')
        value = ServiceIntent.from_dict(payload).to_dict()
        fingerprint = spaced_json_digest({'payload': payload, 'kind': kind,
                                          'expected_revision': expected_revision})
        operation = await invoke(self.repository.submit, value, owner, key, fingerprint,
                                 kind=kind, expected_revision=expected_revision, metadata={})
        self._schedule(operation, owner)
        return dict(intent_id=operation['intent_id'], operation_id=operation['operation_id'],
                    status=operation['status'])

    async def _wait_for_evidence(self, context, reader, *, phase, deadline, deadline_key=None):
        from backend.onprem.intents.application.policy_planning import wait_for_evidence
        return await wait_for_evidence(self,context,reader,phase=phase,deadline=deadline,deadline_key=deadline_key)

    async def _attachment_snapshot(self, operation_id, owner):
        from backend.onprem.domain.intents.planning_window import PlanningObservationUnavailable
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope, remaining_timeout
        deadline=None
        original=None
        for attempt in range(16):
            operation=await invoke(self.repository.operation,operation_id,owner)
            binding=operation.get('scenario_binding')
            if original is not None and (binding,operation.get('intent_id'),operation.get('revision')) != original:
                raise ApplicationError(409, 'SCENARIO_ATTACHMENT_CONFLICT', 'Intent attachment ownership changed')
            if not binding:
                return None
            if original is None:
                original=(dict(binding),operation['intent_id'],operation['revision'])
            held=await invoke(self.repository.intent_scenario_attachment,operation['intent_id'],owner)
            if held != binding or self.scenario_adapter is None:
                raise ApplicationError(409, 'SCENARIO_ATTACHMENT_CONFLICT', 'Intent attachment ownership is unavailable')
            if deadline is not None and self.clock() >= deadline:
                break
            try:
                if deadline is None:
                    return await self.scenario_adapter.read_attachment(binding,owner)
                with deadline_scope(NativeDeadline.at(deadline,clock=self.clock)):
                    value=await self.scenario_adapter.read_attachment(binding,owner)
                if self.clock() >= deadline:
                    break
                return value
            except ApplicationError as error:
                if error.code != 'SCENARIO_OBSERVATION_PENDING':
                    raise
                if deadline is None:
                    intent=await self.get(operation['intent_id'],owner)
                    if intent['revision'] != operation['revision']:
                        raise IntentConflict('Intent revision changed during scenario readiness read')
                    deadline=min(intent['valid_until'],self.clock()+remaining_timeout(15))
                if self.clock() >= deadline or attempt == 15:
                    break
                # Only current readback is repeated. The model, traffic and
                # configuration commands are never replayed by this wait.
                await asyncio.sleep(min(1,deadline-self.clock()))
        raise PlanningObservationUnavailable('scenario_current_observation_unavailable')

    async def _apply_attached(self, request, owner):
        operation=await invoke(self.repository.operation,request.operation_id,owner)
        binding=operation.get('scenario_binding')
        if not binding:
            return await invoke(self.registry.apply,request)
        if request.action in {'start_service_flows','stop_service_flows'}:
            raise ApplicationError(409, 'SCENARIO_TRAFFIC_OWNERSHIP_REQUIRED', 'Scenario traffic lifecycle belongs to Part 1')
        if self.scenario_adapter is None:
            raise ApplicationError(503, 'SCENARIO_ATTACHMENT_NOT_CONFIGURED', 'Scenario attachment is unavailable')
        async with self.scenario_adapter.attachment_guard(binding,owner):
            held=await invoke(self.repository.intent_scenario_attachment,operation['intent_id'],owner)
            if held != binding:
                raise ApplicationError(409, 'SCENARIO_ATTACHMENT_CONFLICT', 'Intent attachment ownership changed')
            adapter = getattr(self.scenario_adapter, 'transition_adapter', None)
            if request.action == 'bind_application_endpoint':
                if adapter is None:
                    raise ApplicationError(503, 'SCENARIO_ENDPOINT_TRANSITION_NOT_CONFIGURED', 'Scenario-owned flow transition is unavailable')
                with adapter.scope(binding, owner, request.owner_id, request.operation_id):
                    return await invoke(self.registry.apply,request)
            return await invoke(self.registry.apply,request)

    async def get(self, intent_id, owner):
        value = await invoke(self.repository.get,intent_id,owner)
        value['latest_operation'] = await invoke(self.repository.latest_operation,intent_id,owner)
        return value

    async def update(self, intent_id, payload, owner, key, expected_revision):
        raise ApplicationError(409, 'intent.scenario_demand_frozen',
                               'Scenario demands are immutable; submit the next scenario')

    async def reconcile(self, intent_id, owner, key, *, release=False, expected_revision=None, control_options=None):
        if not release or control_options is not None:
            raise ApplicationError(409, 'intent.scenario_demand_frozen',
                                   'Legacy replanning and user control overrides are retired')
        current = await self.get(intent_id,owner)
        if current.get('purpose') == 'city_infrastructure':
            raise IntentConflict('Infrastructure requires private commissioned workflow')
        if expected_revision is not None and current['revision'] != expected_revision:
            raise IntentConflict('Intent revision changed before reconciliation')
        previous=current.get('latest_operation')
        if (previous and previous.get('pending') is True
                and previous.get('error',{}).get('code')=='continuous_receiver_measurement_not_configured'):
            previous=await self._recover_observation_dependency(previous,owner,current['revision'])
            if not release:
                # Recovery is bookkeeping only. A new Part2 submission is needed
                # to run a model; never replay the failed operation here.
                return {'intent_id':intent_id,'operation_id':previous['operation_id'],
                    'status':previous['status'],'observation_dependency_recovered':True}
        if release:
            blocked=await invoke(self.repository.blocking_release,intent_id,owner,current['revision'])
            if blocked is not None:
                await self._record(blocked['operation_id'],status='running',stage='recovering')
                resumed=await invoke(self.repository.operation,blocked['operation_id'],owner)
                self._schedule(resumed,owner,recover=True)
                return {'intent_id':intent_id,'operation_id':blocked['operation_id'],
                    'status':'running','resumed_cleanup':True}
        if release and previous and not await invoke(self.repository.current_intent_traffic,intent_id,owner):
            # Old finishers could close only round resources while preserving the
            # newly allocated UE fleet. Recover the SAME private typed lease and
            # original admission receipt; never manufacture new ownership.
            released=previous.get('traffic_release_receipt',{}).get('traffic',{})
            lease=released.get('service_intent_traffic_lease') if isinstance(released,dict) else None
            if (isinstance(lease,dict) and lease.get('intent_id')==intent_id
                    and lease.get('owner_id')==owner and lease.get('intent_revision')==current['revision']
                    and previous.get('traffic_drain_protocol')!='owned-native-ue-gone/v1'):
                start=await invoke(self.repository.operation,lease['operation_id'],owner)
                receipt=start.get('traffic_admission_receipt',{})
                if receipt.get('service_intent_traffic_lease')!=lease:
                    raise IntentConflict('Legacy traffic cleanup lease does not match original admission')
                await invoke(self.repository.confirm_traffic,lease['operation_id'],owner,receipt)
        if (release and previous and previous['status']=='recovery_required'
                and previous.get('revision')==current['revision']
                and (previous.get('pending_restoration') or previous.get('policy_restoration_complete'))
                and (previous.get('kind')=='release' or previous.get('failure_cleanup') is True)):
            await self._record(previous['operation_id'],status='running',stage='recovering')
            resumed=await invoke(self.repository.operation,previous['operation_id'],owner)
            self._schedule(resumed,owner,recover=True)
            return {'intent_id':intent_id,'operation_id':previous['operation_id'],'status':'running','resumed_cleanup':True}
        payload = {k:v for k,v in current.items() if k in ServiceIntent.__dataclass_fields__}
        if 'text' in current:
            raise IntentConflict('Define the service contract before reconciliation')
        if control_options is not None:
            payload = {'intent': payload, 'control_options': control_options}
        return await self.submit(payload,owner,key,kind='release' if release else 'reconcile')

    async def _recover_observation_dependency(self, operation, owner, revision):
        """Recover a legacy pre-plan flag using exact durable Part1 cleanup."""
        import math
        from backend.onprem.domain.intents.contracts import compact_json_digest as preparation_recovery_fingerprint
        scenario=self.scenario_adapter
        binding=operation.get('scenario_binding',{})
        if (operation.get('revision')!=revision or scenario is None
                or not callable(getattr(scenario,'released_snapshot',None))
                or not callable(getattr(scenario,'released_snapshot_matches',None))):
            raise IntentConflict('Observation recovery requires exact released scenario proof')
        try:
            snapshot=await invoke(scenario.released_snapshot,binding.get('roundId'))
        except Exception:
            raise IntentConflict('Observation recovery requires exact released scenario proof') from None
        proof=snapshot.get('releaseProof',{}) if isinstance(snapshot,dict) else {}
        if not isinstance(proof,dict):proof={}
        try: stamp=iso_datetime(proof['observedAt']).timestamp()
        except (KeyError,TypeError,ValueError,AttributeError): stamp=float('nan')
        if (not isinstance(snapshot,dict) or binding.get('scenarioId')!=binding.get('roundId')
                or any(snapshot.get(k)!=binding.get(k) for k in ('roundId','requestId','generation'))
                or snapshot.get('stage')!='completed' or snapshot.get('cleanupStatus')!='verified'
                or proof.get('generation')!=binding.get('generation')
                or proof.get('scope')!='round-resources-only'
                or any(proof.get(k) is not True for k in
                    ('ueLeaseReleased','fleetPreserved','trafficStopped','policiesAbsent','rulesRestored'))
                or not math.isfinite(stamp) or not operation['updated_at']<=stamp<=self.clock()+.001
                or not await invoke(scenario.released_snapshot_matches,snapshot)):
            raise IntentConflict('Observation recovery requires exact released scenario proof')
        summary={'source':'released-part1-preplan-observation/v1','observed_at':stamp,
            'binding':binding,'snapshot_sha256':compact_json_digest(snapshot)}
        return await invoke(self.repository.recover_observation_dependency,operation['operation_id'],owner,
            revision,preparation_recovery_fingerprint(operation),summary)

    async def capabilities(self):
        capabilities = [] if self.registry is None else [document(c) for c in await invoke(self.registry.capabilities)]
        value = {'actions':capabilities,'policy_catalog':document(self.authority),
                'observation_available':self.observer is not None,
                'planner_available':self.planner is not None,
                'identity_mode':'local-session-partition; not authentication'}
        from backend.onprem.domain.intents.attachment_contracts import TRAFFIC_LIFECYCLE_ACTIONS
        value['scenario_attachment']={'configured':self.scenario_adapter is not None,
            'actions':[c for c in capabilities if c.get('action') not in TRAFFIC_LIFECYCLE_ACTIONS],
            'unsupported_actions':sorted(TRAFFIC_LIFECYCLE_ACTIONS),
            'reason':'Scenario retains traffic flow lifetime ownership'}
        from backend.onprem.intents.application.calibration import resource_action_readiness
        readiness = resource_action_readiness(getattr(self, 'resource_configuration', {}), capabilities)
        # Public capabilities describe availability, never the private planner's
        # exact native resource identities or budget policy identifiers.
        value['resource_readiness'] = {'schema': readiness['schema'], 'actions': [
            {key: row[key] for key in ('action', 'provider', 'provider_configured',
                'native_capability_status', 'configured_authorized',
                'execution_requirements', 'native_execution_verified')} |
            {'authorized_target_count': len(row['authorized_targets']),
             'budget_authorized': bool(row['budget_ids']),
             'authority_configured':row.get('authority_configured') if type(row.get('authority_configured')) is bool else None,
             'capacity_commissioned':row.get('capacity_commissioned') if type(row.get('capacity_commissioned')) is bool else None}
            for row in readiness['actions']]}
        admission_capabilities = getattr(self.pre_traffic_admission, 'capabilities', None)
        if callable(admission_capabilities):
            value['device_admission'] = await invoke(admission_capabilities)
        return value

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
import logging


class _IntentAdmissionMonitorMixin:
    async def abort_before_traffic(self, operation_id, owner):
        await invoke(self.repository.abort_traffic,operation_id,owner)
        event = self.abort_events.get(operation_id)
        if event:
            event.set()

    async def _assert_traffic_admitted(self, operation_id, owner):
        current = await invoke(self.repository.operation,operation_id,owner)
        if current.get('traffic_admission_failed'):
            raise ContractError('traffic_admission_failed')

    async def confirm_traffic_admission(self, operation_id, owner, receipt):
        await invoke(self.repository.confirm_traffic,operation_id,owner,document(receipt))
        event = self.admission_events.get(operation_id)
        if event:
            event.set()

    async def _await_traffic_admission(self, operation_id, owner, deadline):
        while True:
            operation = await invoke(self.repository.operation,operation_id,owner)
            if operation.get('traffic_admission_failed'):
                raise ContractError('traffic_admission_failed')
            if not operation.get('expected_traffic_request_id') or operation.get('traffic_admission_state') == 'accepted':
                return
            remaining = deadline-self.clock()
            if remaining <= 0:
                raise ContractError('traffic_admission_timeout')
            accepted = asyncio.create_task(self.admission_events[operation_id].wait())
            failed = asyncio.create_task(self.abort_events[operation_id].wait())
            try:
                done,_ = await asyncio.wait((accepted,failed),timeout=remaining,return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    raise ContractError('traffic_admission_timeout')
            finally:
                accepted.cancel()
                failed.cancel()
                await asyncio.gather(accepted,failed,return_exceptions=True)

    async def _wait_current(self, function, intent, deadline, operation_id, arguments):
        event = self.abort_events.get(operation_id)
        if event is None:
            return await invoke(function,intent,deadline,**arguments)
        waiter = asyncio.create_task(invoke(function,intent,deadline,**arguments))
        aborted = asyncio.create_task(event.wait())
        try:
            done,_ = await asyncio.wait((waiter,aborted),return_when=asyncio.FIRST_COMPLETED)
            if aborted in done:
                waiter.cancel()
                await asyncio.gather(waiter,return_exceptions=True)
                raise ContractError('traffic_admission_failed')
            return await waiter
        finally:
            aborted.cancel()
            await asyncio.gather(aborted,return_exceptions=True)

    async def _snapshot(self, intent):
        if self.observer is None:
            raise ContractError('observation_not_configured')
        snapshot = await invoke(self.observer.snapshot,intent)
        if not 0 <= self.clock()-snapshot.observed_at <= snapshot.maximum_age_seconds:
            raise ContractError('observation_stale')
        return snapshot

    async def _prepare_session_admissions(self,intent,operation,owner):
        from backend.onprem.runtime.policy.pending_admission import PreparedSessionAdmissions
        op_id=operation['operation_id']
        if self.pre_traffic_admission is None:
            if self.requires_pre_traffic_admission:
                await self._record(op_id,stage='waiting_session_reservation')
                raise ContractError('session_reservation_not_configured')
            return None
        if self.requires_pre_traffic_admission and self.admission_coordinator is None:
            raise ContractError('native_admission_coordinator_not_configured')
        await self._record(op_id,stage='reserving_sessions',pending_session_preparation=True)
        try:
            from backend.onprem.intents.application.admission import BootstrapPreparationPending
            while True:
                try:
                    prepared=await invoke(self.pre_traffic_admission,intent,operation['city_traffic'],op_id,owner=owner)
                    break
                except BootstrapPreparationPending:
                    await self._record(op_id,stage='preparing_infrastructure',pending_session_preparation=True)
                    if self.stop.is_set():
                        raise ContractError('bootstrap_preparation_shutdown_requires_recovery')
                    if not intent.is_active(self.clock()):
                        await self._cleanup_bootstrap(op_id,owner)
                        await self._record(op_id,pending_session_preparation=None)
                        raise ContractError('bootstrap_preparation_expired')
                    await asyncio.sleep(self.readback_poll_seconds)
        except ContractError as error:
            if str(error).startswith(('needs_measurement:','needs_definition:')):
                await self._record(op_id,pending_session_preparation=None)
            raise
        if not isinstance(prepared,PreparedSessionAdmissions):
            raise ContractError('typed_native_session_reservation_required')
        prepared.validate(intent,op_id,operation['expected_traffic_request_id'],self.clock())
        if prepared.held_ue_allocation:
            from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
            held=HeldUEAllocation.from_dict(prepared.held_ue_allocation)
            if ((held.owner_id,held.operation_id,held.request_id)!=(owner,op_id,operation['expected_traffic_request_id'])
                    or not held.active(self.clock())):
                raise ContractError('held_launch_reservation_owner_or_validity_changed')
        if prepared.selection_required:
            if self.admission_coordinator is None:
                raise ContractError('native_admission_coordinator_not_configured')
            native=await invoke(self.admission_coordinator.read_bindings,prepared.installations)
            if native.bindings:
                raise ContractError('reserved_session_created_before_traffic_start')
            await invoke(self.repository.set_session_admissions,intent.intent_id,owner,op_id,intent.revision,prepared.to_dict())
        await self._record(op_id,pending_session_preparation=None,prepared_session_admissions=prepared.to_dict(),
                           session_admission_status='registered_not_bound' if prepared.selection_required else 'not_required')
        return prepared

    async def _cleanup_bootstrap(self,start_operation_id,owner,*,native_gone=False):
        preparer=self.pre_traffic_admission
        if not preparer or not getattr(preparer,'has_bootstrap',lambda *_:False)(start_operation_id,owner):
            return
        deadline=asyncio.get_running_loop().time()+self.cleanup_timeout_seconds
        while True:
            result=await invoke(preparer.compensate_bootstrap,start_operation_id,owner,native_gone=native_gone)
            if isinstance(result,dict) and result.get('restored') is True:
                return
            if asyncio.get_running_loop().time()>=deadline:
                raise ContractError('bootstrap_compensation_pending')
            await asyncio.sleep(self.readback_poll_seconds)

    async def _await_session_bindings(self,intent,prepared,operation_id,owner):
        deadline=min(intent.valid_until,min(h.admission.valid_until for h in prepared.installations))
        while True:
            await self._assert_traffic_admitted(operation_id,owner)
            current=await invoke(self.repository.get,intent.intent_id,owner)
            if current['revision']!=intent.revision or current['status']=='expired':
                raise IntentConflict('Intent changed while waiting for new native session')
            native=await invoke(self.admission_coordinator.read_bindings,prepared.installations)
            if native.complete:
                if len(set(native.session_keys))!=len(prepared.installations):
                    raise ContractError('native_bound_cohort_incomplete')
                await self._record(operation_id,session_admission_status='bound_not_traffic_verified',
                                   native_session_bindings=document(native))
                bind=getattr(self.observer,'bind_admissions',None)
                if bind:
                    await invoke(bind,intent,prepared,native)
                return native
            remaining=deadline-self.clock()
            if remaining<=0:
                raise ContractError('native_session_binding_timeout')
            event=self.abort_events[operation_id]
            try:
                await asyncio.wait_for(event.wait(),timeout=min(.5,remaining))
            except asyncio.TimeoutError:
                pass

    async def _cancel_session_admissions(self,prepared,operation_id):
        results=[]
        for handle in prepared.installations:
            current=await invoke(self.admission_coordinator.api.inspect,handle.admission.identity.nonce)
            if current is None:
                raise ContractError('native_admission_missing_during_compensation')
            cancelled=await invoke(self.admission_coordinator.release,handle,current.version)
            results.append({'nonce':handle.admission.identity.nonce,'status':cancelled.status,'version':cancelled.version})
        await self._record(operation_id,selection_compensation=results)
        if prepared.held_ue_allocation:
            from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
            from backend.onprem.storage.ue.generations import HeldUERepository
            controller=getattr(self.pre_traffic_admission,'controller',None)
            if controller is None:
                raise ContractError('held_reservation_controller_required_for_cleanup')
            held=HeldUEAllocation.from_dict(prepared.held_ue_allocation)
            current=await invoke(HeldUERepository(controller.store).current)
            if current and current.state=='held':
                await invoke(HeldUERepository(controller.store).release,held)
        if prepared.installations:
            original=prepared.installations[0]
            await invoke(self.repository.clear_session_admissions,original.admission.owner_id,original.operation_id)

    def _installation_deadline(self,intent,plan):
        reserve=self.post_installation_reserve
        measurement_plan=getattr(self.observer,'effect_measurement_plan',None)
        if callable(measurement_plan):
            from backend.onprem.domain.intents.contracts import finite
            protocol=measurement_plan(intent)
            reserve=max(reserve,finite(protocol['required_remaining_seconds'],'effect measurement reserve',.001))
        return min(intent.valid_until,plan.expires_at)-reserve

    def _require_verification_budget(self,intent,plan):
        if plan.actions and self.clock()>=self._installation_deadline(intent,plan):
            from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
            raise ReobserveBeforeWrite('insufficient_post_installation_verification_budget')

    async def _await_installation(self,intent,plan,action,receipt,operation_id,owner,receipts,index,started_at,budget=None):
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        deadline=min(self._installation_deadline(intent,plan),started_at+action.timeout_seconds)
        budget=budget or NativeDeadline.at(deadline,clock=self.clock)
        while True:
            if not intent.is_active(self.clock()) or self.clock()>=plan.expires_at:
                raise ContractError('intent_or_plan_expired_during_installation')
            current=await invoke(self.repository.get,intent.intent_id,owner)
            if current['revision']!=intent.revision or current['status']=='expired':
                raise IntentConflict('Intent changed during native installation')
            remaining=budget.remaining()
            if remaining<=0:
                raise ContractError('native_installation_timeout')
            await self._assert_traffic_admitted(operation_id,owner)
            try:
                with deadline_scope(budget):
                    receipt=await invoke(self.registry.readback,receipt)
            except Exception:
                # Read failures never justify replaying an uncertain native write.
                receipt.state='recovery_required'
                receipt.evidence['readback_status']='unavailable'
            value=document(receipt)|{'action_id':action.action_id}
            receipts[index]=value
            await self._record(operation_id,receipts=receipts)
            if receipt.state=='installation_confirmed':
                if not intent.is_active(self.clock()) or self.clock()>=plan.expires_at:
                    raise ContractError('intent_or_plan_expired_during_installation')
                if self.clock()>=deadline:raise ContractError('native_installation_timeout')
                return receipt
            remaining=budget.remaining()
            if remaining<=0:
                raise ContractError('native_installation_timeout')
            event=self.abort_events[operation_id]
            try:
                await asyncio.wait_for(event.wait(),timeout=min(self.readback_poll_seconds,remaining))
            except asyncio.TimeoutError:
                pass

    async def _monitor(self):
        """Bounded current-state reconciliation, never scanning historical reports."""
        while not self.stop.is_set():
            try:
                await asyncio.wait_for(self.stop.wait(),timeout=5)
                break
            except asyncio.TimeoutError:
                pass
            try:
                page = await invoke(self.repository.active,100,self.monitor_cursor)
            except (EvidenceConflict, EvidenceIntegrityFault) as error:
                logging.getLogger('backend.onprem.intents.application.intent_admission_monitor').error('Intent monitor cannot read active intents (%s)', type(error).__name__)
                continue
            except EvidenceUnavailable:
                # A commissioned host capture may hold the journal fence longer
                # than this poll's lock budget. Keep the cursor and defer reads;
                # no empty-page, successful reconciliation or mutation is inferred.
                continue
            self.monitor_cursor = page[-1][1]['intent_id'] if page else ''
            for owner, raw in page:
                if self.stop.is_set():
                    break
                try:
                    latest = await invoke(self.repository.latest_operation,raw['intent_id'],owner)
                    # Historical scenario expiry is readable, never an automatic
                    # restore/termination instruction for the current city run.
                    attached = await invoke(self.repository.intent_scenario_attachment, raw['intent_id'], owner)
                    if attached or (latest and latest.get('scenario_binding')):
                        continue
                    if latest and latest['status'] in {'queued','running','recovery_required'}:
                        continue
                    if latest and latest.get('kind')=='release' and latest['status']=='blocked':
                        await self._resume_blocked_release(latest,owner,raw)
                        continue
                    intent = ServiceIntent.from_dict({k:v for k,v in raw.items() if k in ServiceIntent.__dataclass_fields__})
                    if intent.validity_mode == 'scenario-managed' and latest and latest.get('scenario_iteration'):
                        # Its existing city owner performs run-terminal recovery;
                        # generic expiry/reconciliation cannot create a replay.
                        continue
                    if self.clock()>=intent.valid_until:
                        await self.reconcile(intent.intent_id,owner,f'expire:{intent.intent_id}:{intent.revision}',release=True)
                        continue
                    if not intent.is_active(self.clock()) or self.observer is None:
                        continue
                    snapshot = await self._snapshot(intent)
                    if (latest and latest.get('stage')=='needs_measurement' and latest.get('status')=='blocked'
                            and latest.get('measurement_requests')
                            and {r.get('request_id') for r in latest['measurement_requests']}<=
                                {r.request_id for r in snapshot.measurement_requests}):
                        # A typed request is not an automatic native benchmark or
                        # an endlessly resubmitted model operation.
                        continue
                    membership = document(self.membership.resolve(intent,snapshot.sessions))
                    changed = membership != raw.get('membership')
                    if (latest and latest['status']=='failed'
                            and latest.get('error',{}).get('code')=='model_proposal_unavailable'):
                        # Failure validity metadata is not a membership change.
                        # Do not turn a terminal bounded outage into an endless
                        # stream of new operations just because it is unverified.
                        previous=raw.get('membership') or {}
                        changed=any(value!=previous.get(key) for key,value in membership.items())
                    assess = getattr(self.observer,'needs_reconcile',None)
                    if (latest and latest.get('replan_required') is True
                            and snapshot.observation_id==latest.get('replan_observation_id')):
                        continue
                    retry_pending=(latest and latest.get('replan_required') is True
                        and snapshot.observation_id!=latest.get('replan_observation_id'))
                    if changed or retry_pending or (assess and await invoke(assess,intent,snapshot)):
                        await self.reconcile(intent.intent_id,owner,f'current:{intent.intent_id}:{intent.revision}:{snapshot.observation_id}')
                except Exception:
                    # One unavailable source must not stop unrelated service reconciliation.
                    continue
