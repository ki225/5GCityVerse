"""Prepare and apply bounded resource changes to commissioned NF deployments."""
from copy import deepcopy
from datetime import datetime, timezone, timedelta

from backend.onprem.domain.scenarios.iteration import _need, action_key
from backend.onprem.domain.intents.action_contracts import ActionRequest
from backend.onprem.domain.intents.allocations import AllocationScope
from backend.onprem.domain.capacity.pod_requests import pod_requests
from backend.onprem.runtime.resources.native_city_census import _census_pod


def resize_effect_continuity(before, after, native):
    """Join the exact resized Pod back to its unchanged native session path."""
    target = native.request.target_id
    old = before.spatial_context.get('nativeTargetBindings', {}).get('targets', {}).get(target, {})
    new = after.spatial_context.get('nativeTargetBindings', {}).get('targets', {}).get(target, {})
    fields = ('logicalNfId','pod','podUid','container','incarnation')
    if (not all(old.get(k) and old.get(k) == new.get(k) for k in fields)
            or old['podUid'] != native.before.get('uid')
            or old['podUid'] != native.installed.get('uid')
            or old['container'] != native.request.parameters.get('container')
            or not before.path_bindings_ref or before.path_bindings_ref != after.path_bindings_ref):
        return False
    old_sessions = {s.key.token:s for s in before.sessions if s.upf_id == old['logicalNfId']}
    new_sessions = {s.key.token:s for s in after.sessions if s.upf_id == old['logicalNfId']}
    return bool(old_sessions) and old_sessions == new_sessions


def prepare_resize(runner, run_id, owner, intent, formal_id, action):
    commission = runner.context.bootstrap_commission
    with runner.context.city_deployment_host_gate.enter(mutation=True,commission_digest=commission.digest,
            context=commission.context,namespace=commission.namespace):
        return _prepare_resize(runner, run_id, owner, intent, formal_id, action)


def _prepare_resize(runner, run_id, owner, intent, formal_id, action):
    context, service = runner.context, runner.service
    runner._current_managed_intent(intent)
    commission = context.bootstrap_commission
    context.city_deployment_authority(ownership=False)
    provider = service.registry.get('resize_nf').provider
    _need((provider.client.context, provider.client.namespace) == (commission.context, commission.namespace),
        'scenario.ai_resize_commission_changed')
    current, _ = runner.authority.iteration_context(run_id, owner)
    scope = AllocationScope.from_record(current['cityScope'])
    repository = context.city_allocation_repository
    allocation = repository.get_allocation(scope.allocation_id, owner)
    request = ActionRequest(action.kind, action.target_id, intent.intent_id,
        action_key(formal_id, action.action_id), action.expected_version, deepcopy(action.parameters), action.session_keys)
    # The selected proposal already passed native preflight. Admission needs
    # the current Pod identity, and apply runs preflight again before sending.
    before = provider.inspect(request)
    _need(str(before.get('version')) == request.expected_version,
          'scenario.ai_resize_native_identity_changed')
    pod = provider.client.call('get', 'pod', action.target_id, '-o', 'json')
    _need(pod['metadata'].get('uid') == before['uid'] and pod['metadata'].get('name') == action.target_id,
          'scenario.ai_resize_native_identity_changed')

    native = _census_pod(pod, namespace=commission.namespace)
    changed = deepcopy(pod)
    containers = [c for c in changed['spec']['containers'] if c['name'] == request.parameters['container']]
    _need(len(containers) == 1, 'scenario.ai_resize_exact_container_required')
    old_resources = deepcopy(containers[0]['resources'])
    # Shrinking is allowed down to the commissioned manifest requests (never 0).
    # The provider preflight still refuses a memory limit below the working set.
    check_resize_floor(context, pod, request.parameters['container'], request.parameters['resources'], old_resources)
    containers[0]['resources'] = deepcopy(request.parameters['resources'])
    desired = _census_pod(changed, namespace=commission.namespace)
    old, new = pod_requests(native), pod_requests(desired)
    authority = dict(target=action.target_id,namespace=commission.namespace,podUid=native['uid'],
        resourceVersion=action.expected_version,container=request.parameters['container'],
        nodeName=native['node_name'],
        beforeResources=old_resources,afterResources=request.parameters['resources'],
        beforeAmount=[old.cpu_millicores,old.memory_bytes],afterAmount=[new.cpu_millicores,new.memory_bytes],
        beforeLeaves=native['spec_leaves'],afterLeaves=desired['spec_leaves'],
        configurationDigest=native['configuration_digest'],afterConfigurationDigest=desired['configuration_digest'],
        nativeEpoch=native['native_epoch'],actionRequest=request.to_dict(),
        policyDigest=runner.authority.read_control(run_id)['nativeIntentBinding']['policyDigest'])
    def admit():
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        sources = context.city_deployment_sources
        budget = remaining_timeout(commission.policy.observation_timeout_ms / 1000)
        deadline = datetime.now(timezone.utc) + timedelta(seconds=budget)
        capacity = sources['inventory'].deployment_capacity(commission=commission,
            journal_sources=sources['journal_sources'], repository=repository,
            manifest_binding=sources['manifest_binding'], accounting_policy=sources['accounting_policy'],
            admission_profile=sources['admission_profile'], deadline_at=deadline,
            bootstrap_parent_bindings=context.city_deployment_parent_bindings,
            population_reader=sources.get('population_reader'), population_bindings=sources.get('population_bindings', ()))
        site = next((site for uid, site, _, _ in capacity.native_pods if uid == before['uid']), None)
        _need(site is not None, 'scenario.ai_resize_complete_upf_census_required')
        return repository.admit_resize(claim_id=request.operation_id,principal_id=owner,
            allocation_id=scope.allocation_id,round_id=run_id,operation_id=request.operation_id,
            expected_allocation_revision=allocation['revision'],
            request=dict(authority, nodeUid=capacity.node_uid, siteId=site),capacity=capacity)

    return request, before, admit


def apply_resize(runner, run_id, owner, intent, request, before, admit):
    context, service = runner.context, runner.service
    repository = context.city_allocation_repository
    commission = context.bootstrap_commission
    provider = service.registry.get('resize_nf').provider
    claim = None

    def guard():
        runner._current_managed_intent(intent)
        current = repository.resize_claim(claim['id'])
        _need(current['status'] == 'dispatch_unknown' and current['revision'] == claim['revision']+1
            and current['payload'] == claim['payload'], 'scenario.ai_resize_dispatch_claim_changed')
        context.city_deployment_authority(ownership=False)

    def dispatch(exact_request, exact_before):
        nonlocal claim
        _need(exact_request.to_dict() == request.to_dict() and exact_before == before,
            'scenario.ai_resize_request_changed')
        runner._current_managed_intent(intent)
        # Reserve only after native preflight has closed the service census.
        claim = admit()
        repository.claim_resize_dispatch(claim['id'], claim['revision'])
        return provider.client.resize_writer(request,before,commission_digest=commission.digest,guard=guard)

    with context.city_deployment_host_gate.enter(mutation=True,commission_digest=commission.digest,
            context=commission.context,namespace=commission.namespace):
        receipt = service.registry.apply(request,before_resize_dispatch=dispatch)
        if receipt.state == 'installation_confirmed':
            repository.commit_resize(claim['id'],receipt)
        return receipt

from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis, parse_memory_bytes
from backend.onprem.domain.intents import managed_actions as catalog


def commissioned_manifests(context):
    """Workload documents created by the commissioned deployment plan."""
    from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan
    _, _, creates, _ = deployment_plan(context.city_deployment_configuration)
    return [document for _, document in creates]


def declared_requests(documents, pod, container):
    """Exact owning workload's declared requests for one container, else None."""
    meta = pod.get('metadata', {})
    owners = meta.get('ownerReferences') or []
    names = set()
    for owner in owners:
        if owner.get('kind') == 'ReplicaSet' and '-' in owner.get('name', ''):
            names.add(('Deployment', owner['name'].rsplit('-', 1)[0]))
        elif owner.get('kind') in {'StatefulSet', 'Deployment'}:
            names.add((owner['kind'], owner.get('name')))
    if meta.get('name') and not owners:
        names.add(('Pod', meta['name']))
    rows = [d for d in documents if (d.get('kind'), d.get('metadata', {}).get('name')) in names]
    if len(rows) != 1:
        return None
    document = rows[0]
    spec = document['spec'] if document['kind'] == 'Pod' else document['spec']['template']['spec']
    match = [c for c in spec.get('containers', []) if c.get('name') == container]
    if len(match) != 1:
        return None
    requests = match[0].get('resources', {}).get('requests', {})
    if not requests.get('cpu') or not requests.get('memory'):
        return None
    return {'cpu_millicores': parse_cpu_millis(requests['cpu']), 'memory_bytes': parse_memory_bytes(requests['memory'])}


def check_resize_floor(context, pod, container, desired, current, *, manifests=None):
    """Grow freely (budget/capacity are checked elsewhere); shrink only down to the floor."""
    for category in ('requests', 'limits'):
        _need(parse_cpu_millis(desired[category]['cpu']) > 0 and parse_memory_bytes(desired[category]['memory']) > 0,
              catalog.RESIZE_NONPOSITIVE)
    reduction = any(parse_cpu_millis(desired[c]['cpu']) < parse_cpu_millis(current[c]['cpu'])
                    or parse_memory_bytes(desired[c]['memory']) < parse_memory_bytes(current[c]['memory'])
                    for c in ('requests', 'limits'))
    if not reduction:
        return None
    try:
        documents = manifests if manifests is not None else commissioned_manifests(context)
        floor = declared_requests(documents, pod, container)
    except Exception:
        floor = None
    _need(floor is not None, catalog.RESIZE_FLOOR_UNAVAILABLE)
    _need(parse_cpu_millis(desired['requests']['cpu']) >= floor['cpu_millicores']
          and parse_memory_bytes(desired['requests']['memory']) >= floor['memory_bytes'],
          f"{catalog.RESIZE_BELOW_FLOOR}:cpu>={floor['cpu_millicores']}m,memory>={floor['memory_bytes']}")
    return floor

from dataclasses import replace
import json
import time

from backend.onprem.domain.intents.action_contracts import Capability
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.managed_actions import LATE_BOUND_VERSION
from backend.onprem.orchestration.managed_rounds.common import (
    action_request, configured_provider, dispatch_guard, explicit_codes, host_gate)


def _requests(spec):
    from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis, parse_memory_bytes
    cpu = memory = 0
    for row in spec.get('containers', []) + spec.get('initContainers', []):
        used = row.get('resources', {}).get('requests', {})
        cpu += parse_cpu_millis(used.get('cpu', '0'))
        memory += parse_memory_bytes(used.get('memory', '0'))
    return cpu, memory


READY_TIMEOUT_SECONDS = 120


class DeploymentScaleProvider:
    """Absolute replica target with resourceVersion CAS and readyReplicas confirmation."""
    owner_annotation = 'cityverse.io/intent-owner'
    operation_annotation = 'cityverse.io/intent-operation'

    def __init__(self, client, *, deployments, min_replicas=catalog.DEFAULT_MIN_REPLICAS,
                 max_replicas=catalog.DEFAULT_MAX_REPLICAS, ready_timeout_seconds=READY_TIMEOUT_SECONDS,
                 poll_seconds=2, sleep=time.sleep, clock=time.monotonic):
        self.client, self.deployments = client, dict(deployments)
        self.min_replicas, self.max_replicas = min_replicas, max_replicas
        self.ready_timeout_seconds, self.poll_seconds = ready_timeout_seconds, poll_seconds
        self.sleep, self.clock = sleep, clock

    def capabilities(self):
        configured = any(catalog.scale_rejection(v) is None for v in self.deployments.values())
        return (Capability('scale_nf', 'configured' if configured else 'not_configured',
                           'Requires commissioned stateless SBI NF Deployments'),)

    def inspect(self, request):
        if request.target_id not in self.deployments:
            raise ActuationBlocked(catalog.SCALE_TARGET_NOT_COMMISSIONED)
        value = self.client.call('get', 'deployment', request.target_id, '-o', 'json')
        meta, spec, status = value['metadata'], value.get('spec', {}), value.get('status', {})
        if meta.get('name') != request.target_id or not meta.get('uid') or not meta.get('resourceVersion'):
            raise ActuationBlocked(catalog.SCALE_IDENTITY_CHANGED)
        annotations = meta.get('annotations') or {}
        cpu, memory = _requests(spec.get('template', {}).get('spec', {}))
        return {'version': meta['resourceVersion'], 'uid': meta['uid'],
                'nf_type': self.deployments[request.target_id],
                'replicas': spec.get('replicas', 1), 'ready_replicas': status.get('readyReplicas', 0),
                'updated_replicas': status.get('updatedReplicas', 0),
                'generation': meta.get('generation'), 'observed_generation': status.get('observedGeneration'),
                'owner_id': annotations.get(self.owner_annotation),
                'operation_id': annotations.get(self.operation_annotation),
                'pod_requests': {'cpu_millicores': cpu, 'memory_bytes': memory}}

    def _replicas(self, request):
        value = request.parameters.get('replicas')
        if type(value) is float and value.is_integer():
            value = int(value)
        if type(value) is not int or not self.min_replicas <= value <= self.max_replicas:
            raise ActuationBlocked(f'{catalog.SCALE_REPLICAS_OUT_OF_RANGE}:{self.min_replicas}..{self.max_replicas}')
        return value

    def preflight(self, request, before):
        rejection = catalog.scale_rejection(self.deployments.get(request.target_id))
        if rejection:
            raise ActuationBlocked(rejection)
        if set(request.parameters) - {'replicas', 'nf_type'} or request.session_keys:
            raise ActuationBlocked('scale_nf accepts only replicas and nf_type parameters')
        if request.parameters.get('nf_type', before['nf_type']) != before['nf_type']:
            raise ActuationBlocked(catalog.SCALE_IDENTITY_CHANGED)
        if before.get('owner_id') not in (None, request.owner_id):
            raise ActuationBlocked('NF Deployment has a foreign effective owner')
        replicas = self._replicas(request)
        if replicas == before['replicas']:
            raise ActuationBlocked(catalog.SCALE_REPLICAS_UNCHANGED)
        added = max(0, replicas - before['replicas'])
        if added:
            self._check_capacity(added, before['pod_requests'])
        return {'uid': before['uid'], 'from_replicas': before['replicas'], 'to_replicas': replicas,
                'capacity_checked': True}

    def _check_capacity(self, added, per_pod):
        """Conservative cluster headroom over Ready, schedulable, pressure-free nodes."""
        from backend.onprem.domain.capacity.pod_requests import parse_cpu_millis, parse_memory_bytes
        nodes = self.client.call('get', 'nodes', '-o', 'json').get('items', [])
        pods = self.client.call('get', 'pods', '--all-namespaces', '-o', 'json').get('items', [])
        usable = {}
        for node in nodes:
            conditions = {c.get('type'): c.get('status') for c in node.get('status', {}).get('conditions', [])}
            if (conditions.get('Ready') != 'True' or node.get('spec', {}).get('unschedulable')
                    or any(conditions.get(k) == 'True' for k in ('MemoryPressure', 'DiskPressure', 'PIDPressure'))):
                continue
            total = node['status']['allocatable']
            usable[node['metadata']['name']] = [parse_cpu_millis(total['cpu']), parse_memory_bytes(total['memory'])]
        for pod in pods:
            name = pod.get('spec', {}).get('nodeName')
            if name in usable and pod.get('status', {}).get('phase') not in {'Succeeded', 'Failed'}:
                cpu, memory = _requests(pod.get('spec', {}))
                usable[name][0] -= cpu
                usable[name][1] -= memory
        # Place each new replica on one node (no fractional packing).
        free = sorted(usable.values(), reverse=True)
        for _ in range(added):
            slot = next((row for row in free if row[0] >= per_pod['cpu_millicores']
                         and row[1] >= per_pod['memory_bytes']), None)
            if slot is None:
                raise ActuationBlocked(catalog.SCALE_CAPACITY_INSUFFICIENT)
            slot[0] -= per_pod['cpu_millicores']
            slot[1] -= per_pod['memory_bytes']

    def _ready(self, request, observed):
        replicas = self._replicas(request)
        return (observed['replicas'] == replicas and observed['ready_replicas'] == replicas
                and observed['updated_replicas'] >= replicas
                and (observed['generation'] is None or observed['observed_generation'] == observed['generation']))

    def mutate(self, request, before, *, guard=None):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        self.preflight(request, before)
        current = self.inspect(request)
        if current['uid'] != before['uid'] or current['version'] != before['version']:
            raise ActuationBlocked(catalog.SCALE_IDENTITY_CHANGED)
        patch = {'metadata': {'resourceVersion': before['version'], 'uid': before['uid'],
                              'annotations': {self.owner_annotation: request.owner_id,
                                              self.operation_annotation: request.operation_id}},
                 'spec': {'replicas': self._replicas(request)}}
        if guard is not None:
            guard()
        acknowledged = self.client.call('patch', 'deployment', request.target_id, '--type=merge',
                                        '--patch', json.dumps(patch, sort_keys=True), '-o', 'json')
        if acknowledged.get('metadata', {}).get('uid') != before['uid']:
            raise ActuationBlocked(catalog.SCALE_IDENTITY_CHANGED)
        deadline = self.clock() + remaining_timeout(self.ready_timeout_seconds)
        while True:
            observed = self.inspect(request)
            if self._ready(request, observed):
                return {'phase': 'ready', 'uid': before['uid'], 'ready_replicas': observed['ready_replicas']}
            if self.clock() >= deadline:
                return {'phase': catalog.SCALE_READY_TIMEOUT, 'uid': before['uid'],
                        'ready_replicas': observed['ready_replicas']}
            self.sleep(min(self.poll_seconds, max(0.0, deadline - self.clock())))

    def observe(self, request, mutation):
        return self.inspect(request)

    def confirmed(self, request, observed):
        return (observed.get('owner_id') == request.owner_id and observed.get('operation_id') == request.operation_id
                and self._ready(request, observed))

    def identity_preserved(self, before, after):
        return before['uid'] == after['uid']

    def restore(self, request, before, installed):
        current = self.inspect(request)
        if current['uid'] != before['uid'] or current.get('operation_id') not in (request.operation_id,
                                                                                    before.get('operation_id')):
            raise ActuationBlocked('Deployment ownership changed; compensation blocked')
        if current['replicas'] != before['replicas']:
            patch = {'metadata': {'resourceVersion': current['version'], 'uid': current['uid'],
                                  'annotations': {self.owner_annotation: before.get('owner_id'),
                                                  self.operation_annotation: before.get('operation_id')}},
                     'spec': {'replicas': before['replicas']}}
            self.client.call('patch', 'deployment', request.target_id, '--type=merge',
                             '--patch', json.dumps(patch, sort_keys=True), '-o', 'json')
        # Same readiness observation and timeout as the forward action.
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        deadline = self.clock() + remaining_timeout(self.ready_timeout_seconds)
        while True:
            state = self.restoration_state(request, before, installed)
            if state['restored'] or self.clock() >= deadline:
                return state
            self.sleep(min(self.poll_seconds, max(0.0, deadline - self.clock())))

    def restoration_state(self, request, before, installed):
        current = self.inspect(request)
        restored = (current['uid'] == before['uid'] and current['replicas'] == before['replicas']
                    and current['ready_replicas'] == before['replicas'])
        return {'restored': restored, 'pending': not restored and current['replicas'] == before['replicas'],
                'source': 'kubernetes-deployment-scale'}


def prepare_scale(runner, run_id, owner, intent, formal_id, action):
    """Bind the late native version, then run the full native preflight."""
    runner._current_managed_intent(intent)
    provider = configured_provider(runner, 'scale_nf', catalog.SCALE_NOT_CONFIGURED)
    commission = runner.context.bootstrap_commission
    _need((provider.client.context, provider.client.namespace) == (commission.context, commission.namespace),
          'scenario.ai_scale_nf_commission_changed')
    request = action_request(intent, formal_id, action)
    with explicit_codes():
        before = provider.inspect(request)
        if request.expected_version == LATE_BOUND_VERSION:
            request = replace(request, expected_version=str(before['version']))
        _need(str(before['version']) == request.expected_version, catalog.SCALE_IDENTITY_CHANGED)
        provider.preflight(request, before)
    return request, before, None


def apply_scale(runner, run_id, owner, intent, request, before, admit):
    with host_gate(runner):
        return runner.service.registry.apply(request, dispatch_guard=dispatch_guard(runner, intent))


def scale_failure_code(receipt):
    phase = (receipt.evidence.get('mutation') or {}).get('phase') if receipt is not None else None
    return phase if isinstance(phase, str) and phase.startswith('scenario.ai_') else None


__all__ = ['DeploymentScaleProvider', 'prepare_scale', 'apply_scale', 'scale_failure_code']
