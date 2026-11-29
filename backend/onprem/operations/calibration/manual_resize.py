import math
import time
from copy import deepcopy
from backend.onprem.domain.intents.contracts import spaced_json_digest as digest
from backend.onprem.runtime.scenarios.engine import remaining_timeout
from backend.onprem.domain.capacity.path_calibration import require


def _manual_resize_context(port):
    # configured_intent_service owns this runner/context composition. The
    # finite ScenarioAttachmentAdapter never exposed an application context.
    context = getattr(getattr(port.service, 'scenario_iteration_runner', None), 'context', None)
    require(context is not None, 'manual_resize_context_not_configured')
    return context


def _manual_resize_policy(service, intent, target, container, resources):
    """An explicit CPU-request experiment, NOT a calibrated AI prediction.

    Reuse commissioned target/budget authority without accepting a model's
    guarantee claim or requiring the experiment's not-yet-measured result.
    """
    from backend.onprem.domain.intents.proposal_policy import TargetPolicy, _flatten
    from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis
    config = service.resource_configuration
    policies = [row for row in config.get('targets', ())
                if row.get('action') == 'resize_nf' and row.get('target_id') == target]
    require(len(policies) == 1, 'manual_resize_target_policy_required')
    policy = TargetPolicy(**policies[0])
    budget = config.get('budgets', {}).get(intent.resource_budget_id, {})
    require('resize_nf' in budget.get('allowed_actions', ())
        and budget.get('maximum_cost', -1) >= policy.fixed_cost,
        'manual_resize_budget_policy_required')
    parameters = _flatten(dict(container=container, resources=resources))
    fixed = _flatten(policy.fixed_parameters)
    require(set(parameters) == set(fixed) | set(policy.numeric_bounds), 'manual_resize_parameter_allowlist')
    require(all(parameters[key] == expected for key, expected in fixed.items()), 'manual_resize_fixed_policy_changed')
    # No limit, RAM, alternate actuator, or arbitrary numeric experimental knob.
    require(set(policy.numeric_bounds) <= {'resources.requests.cpu'}, 'manual_resize_cpu_request_only')
    for key, (lower, upper) in policy.numeric_bounds.items():
        require(lower <= parse_cpu_millis(parameters[key])/1000 <= upper, 'manual_resize_outside_policy')
    return digest(policies[0])


def _manual_resize_result(operation, claim, *, replay):
    return dict(operation_id=operation['operation_id'], measurement_id=operation['manual_resize']['request']['measurement_id'],
        status=operation['status'], claim_id=claim['id'] if claim else None,
        allocation_state=claim['status'] if claim else 'not_admitted', replay=replay,
        installation_confirmed=bool(claim and claim['status'] == 'committed' and operation['status'] == 'completed'),
        preservation='unknown', reason='continuity_and_full_shared_service_measurement_not_yet_verified',
        native_execution_verified=False)


def _manual_resize_round(port, value, binding):
    """Current continuous city authority, never the retired finite attachment."""
    from datetime import datetime, timezone
    from backend.onprem.domain.intents.allocations import AllocationScope
    context = _manual_resize_context(port)
    current, producer = context.round_ledger.authority.iteration_context(binding['roundId'], port.owner)
    scope = AllocationScope.from_record(current['cityScope'])
    raw = context.round_ledger.queries.live_snapshot(binding['roundId'])
    allocation = context.city_allocation_repository.get_allocation(value['allocation_id'], port.owner)
    demand = context.city_allocation_repository.get_demand(scope.demand_id)
    require(not context.application_shutting_down and not context.maintenance_blocked()
        and current.get('roundId') == binding['roundId'] and current.get('principalId') == port.owner
        and all(raw.get(key) == binding[key] for key in ('roundId', 'generation', 'requestId'))
        and all(producer.get(key) == raw.get(key) for key in ('roundId', 'generation', 'requestId', 'sequence'))
        and raw.get('allocationMode') == 'continuous' and raw.get('stage') != 'completed'
        and not any(action.get('kind') == 'demand_traffic_drain_requested' for action in raw.get('actions', ()))
        and (raw.get('allocationId'), raw.get('demandId')) == (scope.allocation_id, scope.demand_id)
        and scope.principal_id == port.owner and scope.allocation_id == value['allocation_id']
        and (scope.valid_until is None or scope.valid_until > datetime.now(timezone.utc))
        and allocation['status'] == 'active' and allocation['revision'] == value['expected_allocation_revision']
        and demand['round_id'] == binding['roundId'] and demand['allocation_id'] == scope.allocation_id
        and demand['status'] in {'accepted', 'active'}, 'manual_resize_city_round_authority_changed')
    return scope, raw


def _manual_resize_universe(port, provider, target, uid):
    """Exact native SMF cohort; source clocks are not Pod resource versions."""
    from backend.onprem.intents.observations.native_sources import NativeNfServiceInventoryReader
    context = _manual_resize_context(port)
    reader = getattr(context, 'intent_nf_service_inventory_reader', None)
    require(isinstance(reader, NativeNfServiceInventoryReader), 'manual_resize_native_universe_required')
    proof = reader(target)
    # The reader's public contract intentionally has no Pod RV/annotations.
    # Those advance only through the separate exact two-CAS native writer.
    fields = {'source', 'complete', 'pod_uid', 'upf_epoch', 'smf_boot_epoch', 'observed_at',
              'census_revision', 'sessions', 'classification_scope'}
    require(fields <= set(proof) and not set(proof)-fields-{'registry_revision'}
        and proof['source'] == 'native-smf-active-sessions' and proof['complete'] is True
        and proof['pod_uid'] == uid and proof['upf_epoch'] and proof['smf_boot_epoch']
        and type(proof['observed_at']) in (int, float) and math.isfinite(proof['observed_at'])
        and 0 <= port.service.clock()-proof['observed_at'] <= reader.maximum_age,
        'manual_resize_native_universe_incomplete')
    rows = proof['sessions']
    require(isinstance(rows, list) and len(rows) <= 4096 and all(isinstance(row, dict)
        and isinstance(row.get('session_key'), str) and row['session_key']
        and isinstance(row.get('service_ids'), list) and row['service_ids']
        and all(isinstance(identifier, str) and identifier for identifier in row['service_ids'])
        and len(set(row['service_ids'])) == len(row['service_ids']) for row in rows),
        'manual_resize_native_sessions_incomplete')
    keys = sorted(row['session_key'] for row in rows)
    require(len(keys) == len(set(keys)), 'manual_resize_duplicate_native_session')
    identifiers = sorted({identifier for row in rows for identifier in row['service_ids']})
    seal = {key: deepcopy(proof[key]) for key in fields-{'observed_at'}}
    if 'registry_revision' in proof:
        seal['registry_revision'] = proof['registry_revision']
    return dict(proof=proof, seal=seal, session_keys=keys, service_ids=identifiers,
        valid_until=proof['observed_at']+reader.maximum_age)


def _manual_resize_capacity(context, commission, deadline):
    """Same full-city reader as active scenario application admission.

    Bootstrap's CREATE-only ownership guard intentionally rejects active rounds;
    the manual caller instead proves its exact continuous city round authority.
    Source pins, all six journals, fixed caps and population fences are retained.
    """
    from datetime import datetime, timedelta, timezone
    context.city_deployment_authority(ownership=False)
    sources = context.city_deployment_sources
    deadline_at = min(datetime.fromtimestamp(deadline, timezone.utc),
        datetime.now(timezone.utc)+timedelta(milliseconds=commission.policy.observation_timeout_ms))
    return sources['inventory'].deployment_capacity(commission=commission,
        journal_sources=sources['journal_sources'], repository=context.city_allocation_repository,
        manifest_binding=sources['manifest_binding'], accounting_policy=sources['accounting_policy'],
        admission_profile=sources['admission_profile'], deadline_at=deadline_at,
        bootstrap_parent_bindings=context.city_deployment_parent_bindings,
        population_reader=sources.get('population_reader'), population_bindings=sources.get('population_bindings', ()))


def _manual_resize_reconcile(port, operation):
    """A reopened persistent operation can only read, never mint a writer."""
    from backend.onprem.domain.intents.action_contracts import ActionReceipt
    context = _manual_resize_context(port)
    repository = context.city_allocation_repository
    measurement = operation['manual_resize']
    claim = repository.resize_claim(operation['operation_id']+':manual-resize')
    if claim and claim['status'] == 'committed' and operation['status'] == 'completed':
        return _manual_resize_result(operation, claim, replay=True)
    if claim and claim['status'] in {'dispatch_unknown', 'committed'} and measurement.get('receipt'):
        receipt = ActionReceipt.from_dict(measurement['receipt'])
        receipt = port.service.registry.readback(receipt)
        measurement = dict(measurement, receipt=receipt.to_dict())
        if receipt.state == 'installation_confirmed':
            claim = repository.commit_resize(claim['id'], receipt)
            context.round_ledger.authority.finish_city_native_dispatch(claim['id'],
                digest(claim['payload']['nativeReceipt']))
            port.service.repository.update_operation(operation['operation_id'], status='completed',
                stage='manual_resize_installed', manual_resize=measurement)
            port.service.repository.release_leases(operation['operation_id'])
        else:
            port.service.repository.update_operation(operation['operation_id'], status='recovery_required',
                stage='manual_resize_unknown', manual_resize=measurement)
    operation = port.service.repository.operation(operation['operation_id'], port.owner)
    return _manual_resize_result(operation, claim, replay=True)


def _dispatch_manual_resize(port, value, intent, binding, fingerprint):
    """One thread owns fence/admission/send CAS; native leaf workers own no DB."""
    from copy import copy
    import msgspec
    from backend.onprem.domain.intents.action_contracts import ActionRequest, ActionReceipt
    from backend.onprem.intents.application.execution import build_registry
    from backend.onprem.runtime.resources.providers import KubernetesResourceProvider
    from backend.onprem.runtime.resources.native_city_census import _census_pod
    from backend.onprem.domain.capacity.pod_requests import pod_requests
    service = port.service
    started = time.monotonic()
    context = _manual_resize_context(port)
    commission = getattr(context, 'bootstrap_commission', None)
    gate = getattr(context, 'city_deployment_host_gate', None)
    authority_reader = getattr(context, 'city_deployment_authority', None)
    require(gate is not None and commission is not None and callable(authority_reader)
        and isinstance(getattr(context, 'city_deployment_sources', None), dict), 'manual_resize_commission_required')
    provider = service.registry.get('resize_nf').provider
    require(type(provider) is KubernetesResourceProvider and provider.in_place_resize
        and callable(provider.memory_reader) and callable(provider.service_reader)
        and (provider.client.context, provider.client.namespace) == (commission.context, commission.namespace),
        'manual_resize_native_provider_not_configured')
    operation = None
    claim = None
    # This is the existing commissioned host fence, not a new experiment lock.
    authority_reader(ownership=False)
    with gate.enter(mutation=True, commission_digest=commission.digest,
                    context=commission.context, namespace=commission.namespace):
        authority_reader(ownership=False)
        previous = service.repository.idempotent_operation(port.owner, 'manual-resize:'+value['measurement_id'], fingerprint)
        if previous is not None:
            return _manual_resize_reconcile(port, previous)
        city_scope, round_snapshot = _manual_resize_round(port, value, binding)
        snapshot, _ = context.city_observation_capture()
        require(snapshot.evidence.completeness == 'complete', 'manual_resize_complete_city_required')
        selected = [nf for nf in snapshot.nf_instances if nf.instance_id == value['target_id'] and nf.nf_type.lower() == 'upf']
        require(len(selected) == 1 and len(selected[0].pod_uids) == 1, 'manual_resize_exact_commissioned_upf_required')
        nf = selected[0]
        pods = provider.client.call('get', 'pods', '-o', 'json').get('items', [])
        pods = [pod for pod in pods if pod.get('metadata', {}).get('uid') == nf.pod_uids[0]]
        require(len(pods) == 1 and pods[0]['metadata']['name'] in provider.pods,
            'manual_resize_commissioned_pod_allowlist_required')
        pod = pods[0]
        target = pod['metadata']['name']
        rows = [row for row in service.resource_configuration.get('targets', ())
                if row.get('action') == 'resize_nf' and row.get('target_id') == target]
        require(len(rows) == 1, 'manual_resize_target_policy_required')
        container = rows[0].get('fixed_parameters', {}).get('container')
        containers = [c for c in pod['spec']['containers'] if c['name'] == container]
        require(len(containers) == 1, 'manual_resize_exact_container_required')
        old = deepcopy(containers[0]['resources'])
        desired = deepcopy(old)
        desired['requests']['cpu'] = value['cpu_request']
        require(old != desired, 'manual_resize_requires_real_change')
        policy_digest = _manual_resize_policy(service, intent, target, container, desired)
        # The production complete native reader classifies ALL users, not the
        # intent selector. No service subset is accepted from this command.
        universe = _manual_resize_universe(port, provider, target, nf.pod_uids[0])
        impacted = list(provider.service_reader(target))
        require(len(set(impacted)) == len(impacted) and sorted(impacted) == universe['service_ids'],
            'manual_resize_service_scope_changed')
        capacity = _manual_resize_capacity(context, commission, min(value['deadline'], intent.valid_until))
        native = _census_pod(pod, namespace=commission.namespace)
        changed = deepcopy(pod)
        next(c for c in changed['spec']['containers'] if c['name'] == container)['resources'] = desired
        after = _census_pod(changed, namespace=commission.namespace)
        old_amount, new_amount = pod_requests(native), pod_requests(after)
        scopes = ['intent:'+intent.intent_id, 'resource:'+target, 'resource:'+value['target_id'],
            'capacity:node:'+pod['spec']['nodeName'], *('session:'+key for key in universe['session_keys'])]

        def pack(operation_id, canonical_metadata):
            from backend.onprem.domain.intents.allocation_ports import ManualResizeAccounting
            require(canonical_metadata.get('scenario_binding') == binding, 'manual_resize_metadata_binding_changed')
            exact_request = ActionRequest('resize_nf', target, intent.intent_id, operation_id,
                pod['metadata']['resourceVersion'], dict(container=container, resources=desired, impacted_service_ids=impacted), ())
            authority = dict(target=target, namespace=commission.namespace, podUid=native['uid'],
                resourceVersion=exact_request.expected_version, container=container, nodeName=native['node_name'],
                nodeUid=capacity.node_uid, siteId=nf.site_ref, beforeResources=old, afterResources=desired,
                beforeAmount=[old_amount.cpu_millicores, old_amount.memory_bytes],
                afterAmount=[new_amount.cpu_millicores, new_amount.memory_bytes],
                beforeLeaves=native['spec_leaves'], afterLeaves=after['spec_leaves'],
                configurationDigest=native['configuration_digest'], afterConfigurationDigest=after['configuration_digest'],
                nativeEpoch=native['native_epoch'], actionRequest=exact_request.to_dict(), policyDigest=policy_digest)
            accounting = ManualResizeAccounting.from_wire(dict(schemaVersion='cityverse.manual-resize-accounting/v1',
                operationId=operation_id, principalId=port.owner, intentId=intent.intent_id, intentRevision=intent.revision,
                request=value, requestDigest=fingerprint, binding=binding, roundSequence=round_snapshot['sequence'],
                cityScope=city_scope.to_record(), authority=authority, universe=universe, leaseScopes=scopes,
                commissionDigest=commission.digest, configRevision=commission.city.config_revision)).to_wire()
            return dict(manual_resize=dict(schema='cityverse.manual-resize-measurement/v1', request=value,
                policy_digest=policy_digest, before_city=msgspec.to_builtins(snapshot), preservation='unknown',
                accounting=accounting))

        operation = service.repository.submit(intent.to_dict(), port.owner, 'manual-resize:'+value['measurement_id'],
            fingerprint, kind='manual_resize_measurement', metadata_for_operation=pack)
        operation_id = operation['operation_id']
        measurement = operation['manual_resize']
        authority = measurement['accounting']['authority']
        request = ActionRequest.from_dict(authority['actionRequest'])
        # Only this explicit operator experiment gets a separate provider
        # instance. AI's original calibration_guard and registry are untouched.
        experiment = copy(provider)
        experiment.calibration_guard = None
        registry = build_registry({'kubernetes': experiment}, clock=service.clock)
        try:
            service.repository.acquire(operation_id, scopes, intent_id=intent.intent_id)
            closing_universe = _manual_resize_universe(port, provider, target, nf.pod_uids[0])
            require(closing_universe['seal'] == universe['seal'], 'manual_resize_universe_changed_during_claim')
            require(service.clock() < universe['valid_until'], 'manual_resize_universe_expired')
            checked = registry.preflight(request)
            before = checked['before']
            require(before['uid'] == nf.pod_uids[0], 'manual_resize_native_uid_changed')
            claim = context.city_allocation_repository.admit_resize(claim_id=operation_id+':manual-resize',
                principal_id=port.owner, allocation_id=value['allocation_id'], round_id=binding['roundId'],
                operation_id=operation_id, expected_allocation_revision=value['expected_allocation_revision'],
                request=authority, capacity=capacity)
            receipt = ActionReceipt(request, 'applying', before, started_at=service.clock())
            measurement = dict(measurement, claim_id=claim['id'], receipt=receipt.to_dict(),
                round_dispatch_id=claim['id'], native_universe=universe, lease_scopes=scopes,
                round_sequence=round_snapshot['sequence'])
            service.repository.update_operation(operation_id, status='running', stage='manual_resize_admitted',
                manual_resize=measurement)

            def guard():
                remaining_timeout(1)
                current = service.repository.get(intent.intent_id, port.owner)
                require(current['revision'] == intent.revision and service.clock() < current['valid_until']
                    and service.repository.intent_scenario_attachment(intent.intent_id, port.owner) == binding,
                    'manual_resize_attachment_changed')
                _, current_round = _manual_resize_round(port, value, binding)
                require(current_round['sequence'] == round_snapshot['sequence'], 'manual_resize_round_sequence_changed')
                current_universe = _manual_resize_universe(port, provider, target, nf.pod_uids[0])
                require(current_universe['seal'] == universe['seal'] and service.clock() < universe['valid_until'],
                    'manual_resize_native_universe_changed')
                with service.repository.connect() as db:
                    leases = {row['scope']: row['operation_id'] for row in db.execute(
                        'SELECT scope,operation_id FROM leases WHERE operation_id=?', (operation_id,))}
                require(all(leases.get(scope) == operation_id for scope in scopes), 'manual_resize_native_scope_lost')
                held = context.city_allocation_repository.resize_claim(claim['id'])
                require(held['status'] == 'dispatch_unknown' and held['revision'] == claim['revision']+1
                    and held['payload'] == claim['payload'], 'manual_resize_dispatch_claim_changed')

            def dispatch(exact_request, exact_before):
                require(exact_request.to_dict() == request.to_dict() and exact_before == before,
                    'manual_resize_dispatch_request_changed')
                _manual_resize_round(port, value, binding)
                sent = context.round_ledger.authority.claim_city_native_dispatch(binding['roundId'],
                    city_scope.allocation_id, city_scope.demand_id, binding['generation'], claim['id'],
                    'nf_resize_measurement', round_snapshot['sequence'])
                require(sent['dispatch_permitted'] is True, 'manual_resize_round_already_dispatched')
                context.city_allocation_repository.claim_resize_dispatch(claim['id'], claim['revision'])
                return provider.client.resize_writer(request, before, commission_digest=commission.digest, guard=guard)

            receipt = registry.apply(request, before_resize_dispatch=dispatch)
            measurement = dict(measurement, receipt=receipt.to_dict())
            if receipt.state == 'installation_confirmed':
                claim = context.city_allocation_repository.commit_resize(claim['id'], receipt)
                context.round_ledger.authority.finish_city_native_dispatch(claim['id'],
                    digest(claim['payload']['nativeReceipt']))
                service.repository.update_operation(operation_id, status='completed', stage='manual_resize_installed',
                    manual_resize=measurement)
                service.repository.release_leases(operation_id)
            else:
                claim = context.city_allocation_repository.resize_claim(claim['id'])
                service.repository.update_operation(operation_id, status='recovery_required', stage='manual_resize_unknown',
                    manual_resize=measurement)
        except Exception as error:
            claim = context.city_allocation_repository.resize_claim(operation_id+':manual-resize')
            service.repository.update_operation(operation_id, status='recovery_required' if claim else 'failed',
                stage='manual_resize_unknown' if claim else 'manual_resize_not_dispatched', manual_resize=measurement)
            if claim is None:
                service.repository.release_leases(operation_id)
                # No admission means this call could not mint a native writer.
                # Preserve the failed operation, then let the existing private
                # operator quarantine diagnose the original error. IPC remains
                # the same fixed, opaque operator_request_rejected response.
                raise
            # Preserve the unknown result/holds regardless of diagnostics IO.
            # The existing owner-only sink can retain the original context
            # chain without serializing it to the operator socket response.
            try:
                port._private_failure(error, started)
            except Exception:
                pass
        operation = service.repository.operation(operation_id, port.owner)
        return _manual_resize_result(operation, claim, replay=False)
