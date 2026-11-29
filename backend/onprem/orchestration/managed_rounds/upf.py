"""Prepare and apply UPF placement actions on the enrolled host."""
from dataclasses import replace

from backend.onprem.domain.intents import managed_actions as catalog
from backend.onprem.domain.intents.managed_actions import LATE_BOUND_VERSION
from backend.onprem.domain.scenarios.iteration import _need, action_key
from backend.onprem.orchestration.managed_rounds.common import (
    action_request, configured_provider, explicit_codes, host_gate)


def prepare_upf(runner, run_id, owner, intent, formal_id, action):
    """Bind and preflight now; a same-plan dependency is bound after its receipt."""
    runner._current_managed_intent(intent)
    provider = configured_provider(runner, action.kind, catalog.UPF_NOT_CONFIGURED)
    request = action_request(intent, formal_id, action)
    if action.kind == 'add_upf' and 'facility_id' in request.parameters:
        sites = runner.context.bootstrap_commission.compiled['city']['sites']
        site = sites.get(request.parameters['facility_id'], {})
        _need(site.get('tier') in {'central', 'distributed', 'edge'}, 'scenario.ai_upf_facility_unknown')
        from backend.onprem.runtime.resources.clients import FixedOriginUpfControlApi
        if isinstance(provider.api, FixedOriginUpfControlApi):
            _need(managed_upf_sites(runner.service).get(request.target_id) == request.parameters['facility_id'],
                  'scenario.ai_upf_local_placement_not_commissioned')
    if action.kind == 'assign_sessions':
        mode = request.parameters.get('mode', 'new_sessions')
        if mode == 'reestablish':
            from .replacement_admission import ReplacementAdmissionPort
            import json
            from backend.onprem.orchestration.managed_rounds.reattach import (
                check_workload_scope,
                require_handoff,
            )
            require_handoff(runner, intent)
            port = ReplacementAdmissionPort.from_service(runner.service)
            _need(len(request.session_keys) == 1 and request.target_id in port.grants,
                  catalog.UPF_MIGRATION_UNSUPPORTED)
            key, = request.session_keys
            check_workload_scope(runner, run_id, owner, json.loads(key)[1], session_key=key)
            if request.expected_version.startswith('dependency:'):
                dependency = action_key(formal_id, request.expected_version.removeprefix('dependency:'))
                return request, {'dependencyOperationId': dependency}, None
            current = provider.inspect(request)
            if request.expected_version == LATE_BOUND_VERSION:
                request = replace(request, expected_version=str(current['version']))
            _need(request.expected_version == str(current['version']), 'scenario.ai_upf_native_identity_changed')
            return request, {'expectedTarget':current}, None
        # Refuse the whole plan before any add_upf write when migration is not commissioned.
        capabilities = getattr(getattr(provider, 'api', None), 'capabilities', lambda: {})()
        _need(mode == 'migrate' and request.session_keys and capabilities.get('session_migration') is True,
              catalog.UPF_MIGRATION_UNSUPPORTED)
    if request.expected_version.startswith('dependency:'):
        dependency = action_key(formal_id, request.expected_version.removeprefix('dependency:'))
        return request, {'deferred': True, 'dependencyOperationId': dependency}, None
    with explicit_codes():
        before = provider.inspect(request)
        if request.expected_version == LATE_BOUND_VERSION:
            request = replace(request, expected_version=str(before['version']))
        _need(str(before['version']) == request.expected_version, 'scenario.ai_upf_native_identity_changed')
        provider.preflight(request, before)
    return request, before, None


def _verify_upf_latency(snapshot, receipt, commission):
    import json
    from backend.onprem.domain.intents.contracts import SessionKey
    request = receipt.request
    pods = snapshot['pods']
    uid = receipt.installed.get('pod_uid')
    pod_name = request.target_id
    if request.action == 'assign_sessions' and request.session_keys:
        # Existing commissioned Deployments may have a generated Pod name.
        matches = [name for name, pod in pods.items() if uid and pod.get('podUid') == uid]
        if len(matches) != 1:
            raise ValueError('Exact target UPF Pod UID and interface readback required')
        pod_name, = matches
    target = pods.get(pod_name) or {}
    if (not uid or target.get('podUid') != uid or target.get('pod') != pod_name
            or target.get('role') != 'upf' or target.get('applied') is not True
            or not all((target.get('observed') or {}).get(dev, {}).get('present') is True for dev in ('n3', 'n6'))):
        raise ValueError('Exact target UPF Pod UID and interface readback required')
    ue_ids = {b.supi: b.ue_id for b in commission.bindings}
    for token in request.session_keys:
        key = SessionKey(*json.loads(token))
        rows = [u for u in snapshot['ues'] if u['ueId'] == ue_ids.get(key.supi)]
        if (len(rows) != 1 or rows[0].get('reason') or rows[0].get('upfId') != request.target_id
                or token not in rows[0].get('sessionKeys', ())):
            raise ValueError('Exact moved session is absent from the reconciled UE path')
        segments = rows[0].get('segments') or ()
        if (not any(s['pod'] == pod_name for s in segments)
                or any(not pods.get(s['pod'], {}).get('applied') or
                       not (pods[s['pod']].get('observed') or {}).get(s['interface'], {}).get('present')
                       for s in segments)):
            raise ValueError('Reconciled UE path lacks observed segment rules')


def apply_upf(runner, run_id, owner, intent, request, before, admit, *, completed=None, dependency_receipts=None):
    """completed maps operation id -> confirmed native receipt state of this round."""
    provider = configured_provider(runner, request.action, catalog.UPF_NOT_CONFIGURED)
    if request.action == 'assign_sessions' and request.parameters.get('mode') == 'reestablish':
        dependency = before.get('dependencyOperationId')
        _need(not dependency or (completed or {}).get(dependency) == 'installation_confirmed',
              catalog.UPF_DEPENDENCY_NOT_READY)
        from backend.onprem.orchestration.managed_rounds.reattach import run_workload_handoff
        pin = before.get('expectedTarget')
        if dependency:
            added = (dependency_receipts or {}).get(dependency)
            _need(added and added.request.action == 'add_upf' and added.request.target_id == request.target_id
                  and added.state == 'installation_confirmed', catalog.UPF_DEPENDENCY_NOT_READY)
            pin = added.installed
        _need(pin and pin.get('pod_uid') and pin.get('version'), 'scenario.ai_upf_native_identity_changed')
        return run_workload_handoff(runner, run_id, owner, intent, request, target_upf_id=request.target_id,
                                    expected_target=pin)
    if before.get('deferred'):
        _need((completed or {}).get(before['dependencyOperationId']) == 'installation_confirmed',
              catalog.UPF_DEPENDENCY_NOT_READY)
        runner._current_managed_intent(intent)
        with explicit_codes():
            current = provider.inspect(request)
            request = replace(request, expected_version=str(current['version']))
            provider.preflight(request, current)
    runner._current_managed_intent(intent)
    with host_gate(runner):
        from backend.onprem.runtime.resources.clients import FixedOriginUpfControlApi
        if request.action == 'add_upf' and 'facility_id' in request.parameters and isinstance(provider.api,FixedOriginUpfControlApi):
            receipt = apply_local_upf(runner,run_id,owner,intent,request,provider)
        else:
            receipt = runner.service.registry.apply(request)
        controller = getattr(runner.context, 'ue_controller', None)
        driver = getattr(controller, 'driver', None)
        placed = getattr(driver, 'latency_placed_upfs', None)
        grants = getattr(runner.service, 'resource_configuration', {}).get('targets', ())
        facility_pinned = (bool(request.parameters.get('facility_id')) or
                placed is not None and request.target_id in placed.targets or
                any(g['action'] == 'add_upf' and g['target_id'] == request.target_id and
                    g.get('fixed_parameters',{}).get('facility_id') for g in grants))
        if receipt.state == 'installation_confirmed' and facility_pinned:
            from backend.onprem.runtime.ue.latency_reconcile import reconcile_topology
            try:
                from backend.onprem.runtime.ue.latency_model import load_latency_model
                enabled = load_latency_model(runner.context.bootstrap_commission.compiled)[1]
                if enabled and (placed is None or request.target_id not in placed.targets):
                    raise ValueError('Commissioned UPF topology source unavailable')
                snapshot = reconcile_topology(driver, runner.context.bootstrap_commission) if placed else None
                if enabled:
                    if not snapshot or snapshot.get('enabled') is not True:
                        raise ValueError('UPF latency reconciliation evidence unavailable')
                    _verify_upf_latency(snapshot, receipt, runner.context.bootstrap_commission)
            except Exception as error:
                receipt.state = 'recovery_required'
                receipt.installation_confirmed_at = None
                receipt.evidence['latency_failure'] = str(error)[:200]
        return receipt

from copy import copy, deepcopy
import json

from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.intents.application.execution import ResourceActuator
from backend.onprem.runtime.sources.bootstrap_configuration import observation_document
from backend.onprem.runtime.resources.clients import FixedOriginSessionQerApi
from backend.onprem.runtime.resources.upf import OWNER, OPERATION


def _require_local_upf(condition, message):
    if not condition:
        raise ActuationBlocked(message)


def _catalog(service):
    context = service.scenario_iteration_runner.context
    commission = context.bootstrap_commission
    context.city_deployment_authority(ownership=False)
    source = context.city_observation_configuration.read()['pendingSources']['upf-journal']
    doc = observation_document(source['controllerConfig'])
    host = context.city_deployment_host_gate._policy()
    qos = service.registry.get('update_qos').provider.api
    _require_local_upf(isinstance(qos, FixedOriginSessionQerApi) and doc.get('smf_origin','').rstrip('/') == qos.origin
          and doc.get('schema') == 'cityverse.upf-controller/v1' and
          (doc.get('context'),doc.get('namespace'),doc.get('journal')) ==
          (commission.context,commission.namespace,host['journalPaths']['upf-journal']) and
          (host['context'],host['namespace'],host['commissionDigest']) ==
          (commission.context,commission.namespace,commission.digest), 'Local UPF writer scope differs')
    return doc, source['targetSites']


def _sites(service, doc, sites):
    found = {}
    for row in service.resource_configuration.get('targets', ()):
        if row['action'] != 'add_upf':
            continue
        fixed = row.get('fixed_parameters') or {}
        template = doc.get('templates', {}).get(fixed.get('template_id'), {})
        meta = template.get('pod', {}).get('metadata', {})
        name, facility = row['target_id'], fixed.get('facility_id')
        if (facility and meta.get('name') == name and sites.get(name) == facility
                and meta.get('labels', {}).get('cityverse.io/compute-site-id') == facility
                and fixed.get('node_id') in template.get('node_ids', ())):
            found[name] = facility
    return found


def managed_upf_sites(service):
    return _sites(service,*_catalog(service))


def _bind_creates(client, template, request, guard, fence):
    """Mint one ordered create per exact pinned object and no other mutation."""
    expected = []
    for raw in (*template.get('configmaps', ()),template['pod']):
        obj = deepcopy(raw)
        meta = obj['metadata']
        meta['namespace'] = client.namespace
        meta.setdefault('annotations',{}).update({OWNER:request.owner_id,OPERATION:request.operation_id})
        if obj['kind'] == 'Pod':
            obj['spec']['nodeName'] = request.parameters['node_id']
        expected.append(obj)
    read = client.call
    def call(*args, body=None):
        if args and args[0]=='get' and body is None:
            return read(*args)
        with fence():
            guard()
            _require_local_upf(args == ('create','-f','-','-o','json') and expected and body == expected[0],
                  'UPF write differs from commissioned object')
            expected.pop(0)
            return client._call_unfenced(*args,body=body)
    client.call = call


def _bind_smf(smf, request, guard, fence):
    """Only the register and accepting=true writes of this deployment can be sent."""
    native = smf._call
    phases = ['upf-control/register','upf-control/selection']
    def call(route, value=None):
        if route in {'upf-control-capability','upf-control/read','session-active-inventory'}:
            return native(route,value)
        with fence():
            guard()
            _require_local_upf(phases and phases[0] == route and isinstance(value,dict) and value.get('expectedVersion'),
                  'UPF SMF write phase changed')
            expected = dict(targetId=request.target_id,ownerId=request.owner_id,operationId=request.operation_id,
                            expectedVersion=value['expectedVersion'])
            if route == 'upf-control/selection':
                expected['accepting'] = True
            _require_local_upf(value == expected, 'UPF SMF write identity changed')
            phases.pop(0)
            return native(route,value)
    smf._call = call


def apply_local_upf(runner, run_id, owner, intent, request, provider):
    from backend.onprem.orchestration.composition.resource_providers import resource_controller_from_document
    doc, sites = _catalog(runner.service)
    _require_local_upf(request.action == 'add_upf' and _sites(runner.service,doc,sites).get(request.target_id) ==
          request.parameters.get('facility_id') and request.parameters.get('facility_id'),
          'Exact UPF facility and local writer required')
    def guard():
        runner._current_managed_intent(intent)
        current = runner.authority.read()
        control = current.get('controlReceipt') or {}
        rounds = control.get('rounds') or []
        last = rounds[-1] if rounds else {}
        op = last.get('operations',{}).get(request.operation_id,{})
        recorded = (op.get('dispatch') or {}).get('request')
        from backend.onprem.domain.scenarios.managed_plan import prepared_operation
        _require_local_upf((current.get('roundId'),current.get('principalId'),control.get('phase')) == (run_id,owner,'applying')
              and prepared_operation(last,request.operation_id,recorded) and op.get('state') == 'in-flight'
              and recorded == json.loads(json.dumps(request.to_dict())) and _catalog(runner.service) == (doc,sites),
              'UPF dispatch owner, journal or template changed')
    with host_gate(runner):
        guard()
        local = resource_controller_from_document(doc,initialize_journal=False)
        template = local.templates[request.parameters['template_id']]
        _bind_creates(local.client,template,request,guard,lambda:host_gate(runner))
        _bind_smf(local.smf,request,guard,lambda:host_gate(runner))
        scoped = copy(provider)
        scoped.api = local
        receipt = ResourceActuator(request.action,scoped).apply(request)
        if receipt.state == 'installation_confirmed':
            # The separately configured read controller must see this exact incarnation.
            try:
                observed = provider.inspect(request)
                _require_local_upf(provider.confirmed(request,observed) and
                      all(observed.get(k) and observed[k] == receipt.installed.get(k)
                          for k in ('pod_uid','native_upf_id','kernel_epoch','smf_boot_epoch','facility_id')),
                      'Remote UPF readback differs from local deployment')
            except Exception as exc:
                receipt.state = 'recovery_required'
                receipt.installation_confirmed_at = None
                receipt.evidence['placement_failure'] = str(exc)[:200]
        return receipt
