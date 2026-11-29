"""Construct placement readers from the commissioned topology."""
from backend.onprem.core.errors import ContractError
from backend.onprem.intents.planning.placement import CityTopology


class NativeCityTopologyReader:
    """Read Helm's city inventory and the actual nodes selected by its placement.

    ConfigMap resourceVersion is only an opaque read fence, not city authority.
    Compiler configRevision/configDigest identify the city, while the native
    ConfigMap and node cuts independently fence an actual host remap.
    """
    def __init__(self, client, configmap='cityverse-city-inventory'):
        import re
        if not isinstance(configmap, str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', configmap):
            raise ContractError('invalid city inventory ConfigMap name')
        self.client, self.configmap = client, configmap

    def __call__(self):
        import json
        from backend.onprem.core.config_files import compiled_values
        from backend.onprem.domain.city.projections import city_projection
        from backend.onprem.core.struct_digest import digest
        from backend.onprem.core.errors import EvidenceUnavailable
        try:
            expected = compiled_values()
            city = city_projection(expected)
        except EvidenceUnavailable as exc:
            raise PlacementUnavailable('Trusted metre city authority unavailable') from exc
        value = self.client.call('get', 'configmap', self.configmap, '-o', 'json')
        try:
            revision = value['metadata']['resourceVersion']
            if type(revision) is not str or not revision:
                raise ValueError()
            raw_city = json.loads(value['data']['city.json'])
            if digest(raw_city) != digest(expected['city']):
                raise PlacementUnavailable('Native city inventory differs from trusted compiler authority')
            placement = city['placement']
            mode = placement['mode']
            if mode != 'colocated':
                raise ValueError()
            nodes = self.client.call('get', 'nodes', '-o', 'json')['items']
            mapping = {}
            for site in city['sites']:
                selector = placement.get('nodeSelector')
                if not isinstance(selector, dict) or not selector:
                    raise ValueError()
                mapping[site] = [n['metadata']['name'] for n in nodes
                    if not n['metadata'].get('deletionTimestamp') and
                    all(n['metadata'].get('labels', {}).get(k) == v for k, v in selector.items())]
                # A declared virtual site may have no backing node yet.
            closing = self.client.call('get', 'configmap', self.configmap, '-o', 'json')
            closing_nodes = self.client.call('get', 'nodes', '-o', 'json')['items']
            def node_scope(rows):
                return sorted((n['metadata']['name'], n['metadata'].get('uid'),
                    json.dumps(n['metadata'].get('labels', {}), sort_keys=True),
                    n['metadata'].get('deletionTimestamp')) for n in rows)
            if (closing.get('metadata', {}).get('resourceVersion') != revision
                    or closing.get('data') != value.get('data') or node_scope(closing_nodes) != node_scope(nodes)):
                raise PlacementUnavailable('Native city inventory changed during topology observation')
            if digest(compiled_values()) != digest(expected):
                raise PlacementUnavailable('Trusted city authority changed during topology observation')
            return CityTopology.from_city_inventory(city, revision=city['configRevision'], node_ids_by_site=mapping,
                placement_mode='colocated' if mode == 'colocated' else 'physical_nodes').to_dict()
        except (KeyError, TypeError, ValueError) as error:
            raise PlacementUnavailable('Native city inventory is incomplete or malformed') from error


def configured_topology_reader(context):
    explicit = getattr(context, 'placement_topology_reader', None)
    if explicit is not None:
        return explicit
    from backend.onprem.intents.interfaces.configuration import load_configuration
    config = getattr(context, 'placement_topology_config', None)
    if config is None:
        config = load_configuration().get('placement_topology')
    if not config:
        return None
    from backend.onprem.domain.intents.contracts import strict_fields
    strict_fields(config, {'context', 'namespace', 'configmap'})
    from backend.onprem.runtime.resources.clients import KubectlResourceClient
    return NativeCityTopologyReader(KubectlResourceClient(context=config['context'], namespace=config['namespace']),
        config.get('configmap', 'cityverse-city-inventory'))


"""Placement facade backed by the existing intent operation journal and actuators.

No controller is enabled by geography alone. A commissioned context reader supplies
native instance census (including absent slots), and a ResourceActuator registry
performs bounded native operations. Unknown dispatch outcomes are read back only.
"""


class PlacementUnavailable(NotImplementedError):
    pass

from backend.onprem.storage.core import sql_intent as sql_records
from backend.onprem.storage.core.sql import execute as execute_statement
from backend.onprem.domain.intents.managed_actions import action_operation_key
from backend.onprem.domain.intents.contracts import canonical_json, compact_json_digest, timestamp, IntentConflict
from copy import deepcopy
import json
import time
import asyncio
import inspect
from backend.onprem.core.errors import IntentNotFound
from backend.onprem.domain.intents.action_contracts import ActionReceipt, ActionRequest
from backend.onprem.intents.application.execution import build_registry
from backend.onprem.intents.planning.placement import PlacementContext, PlacementPlan, PlacementPlanner




def configured_placement_reader(context, repository, registry):
    """Use the existing intent configuration path+SHA256 boundary.

    JSON contains allowlisted slot identities and demand assignments, never
    readiness, native versions or session counts. Those come from inspect().
    Geography may be read from the commissioned Kubernetes city inventory;
    without that source the authenticated city-topology PUT remains available.
    """
    from backend.onprem.intents.interfaces.configuration import load_configuration
    configured = getattr(context, 'placement_config', None)
    if configured is None:
        configured = load_configuration().get('placement')
    if not configured:
        return None
    if not isinstance(configured, dict):
        raise ContractError('placement configuration must map intent IDs to commissioned catalogs')
    from backend.onprem.domain.scenarios.lifecycle import current_reader
    ledger = getattr(context, 'round_ledger', None)
    reader = current_reader(ledger) if ledger is not None else None
    return NativePlacementContextReader(deepcopy(configured), registry, repository, scenario_reader=reader)


async def _invoke(function, *args, **kwargs):
    result = (function(*args, **kwargs) if inspect.iscoroutinefunction(function)
              else await asyncio.to_thread(function, *args, **kwargs))
    return await result if inspect.isawaitable(result) else result


_json = canonical_json


def _validate_fresh_plan(plan, context, now):
    try:
        PlacementPlanner().validate_context(plan, context, now=now)
    except ContractError as error:
        if str(error) == 'stale_placement_context':
            raise IntentConflict('Placement evidence changed or expired; replan required') from error
        raise


class NativePlacementContextReader:
    """Read exact commissioned slots and retain unchanged evidence snapshots.

    Configuration maps intent IDs to workloads/slots/demands. Every absent slot
    needs a controller readback; controller errors never become a zero census.
    """
    def __init__(self, config, registry, repository, *, clock=time.time, scenario_reader=None):
        self.config, self.registry, self.repository, self.clock = config, registry, repository, clock
        self.scenario_reader = scenario_reader
        self._snapshots = {}

    def assert_spatial_scope(self, intent_id, owner, topology, expected):
        if expected is None:
            return
        if not callable(self.scenario_reader):
            raise PlacementUnavailable('Current spatial scenario reader is unavailable')
        traffic = self.repository.current_intent_traffic(intent_id, owner)
        if traffic is None:
            raise IntentConflict('Owned spatial scenario traffic was released')
        from backend.onprem.domain.intents.scope import placement_demands
        _, actual = placement_demands(self.scenario_reader(), traffic, self.config[intent_id], topology)
        if actual != expected:
            raise IntentConflict('Spatial scenario scope changed before placement dispatch')

    def __call__(self, intent_id, owner, topology):
        intent = self.repository.get(intent_id, owner)
        config = self.config.get(intent_id)
        if not isinstance(config, dict):
            raise PlacementUnavailable('No commissioned placement catalog for this intent')
        workloads = {w['workload_id']: w for w in config['workloads']}
        instances, now = [], self.clock()
        for slot in config['slots']:
            workload = workloads[slot['workload_id']]
            action = 'place_nf' if workload['kind'] == 'nf' else 'place_application'
            adapter = self.registry.get(action)
            if adapter.provider is None:
                raise PlacementUnavailable('Native placement controller is not configured')
            request = ActionRequest(action, slot['instance_id'], intent_id, 'placement-census', 'inspect-only',
                                    {'node_id': slot['node_id'], 'template_id': workload['template_id']})
            value = adapter.provider.inspect(request)
            if type(value.get('exists')) is not bool or type(value.get('ready')) is not bool:
                raise PlacementUnavailable('Native slot existence/readiness is unknown')
            if value['exists'] and value.get('node_id') != slot['node_id']:
                raise IntentConflict('Native instance moved outside commissioned slot')
            if action == 'place_nf':
                active = value.get('active_session_keys')
                count = len(active) if isinstance(active, list) else None
                ready = (value['ready'] is True and all(value.get(k) is True for k in
                         ('pfcp_associated', 'path_verified', 'smf_selected', 'accepting'))
                         and bool(value.get('pod_uid')))
            else:
                connections, references = value.get('active_connections'), value.get('endpoint_references')
                count = connections + references if type(connections) is int and type(references) is int else None
                ready = value['ready'] is True and value.get('endpoint_verified') is True and bool(value.get('pod_uid'))
            instances.append(dict(instance_id=slot['instance_id'], workload_id=slot['workload_id'],
                node_id=slot['node_id'], version=value['version'], exists=value['exists'], ready=ready,
                owner_id=value.get('owner_id'), active_sessions=count, observed_at=now,
                pod_uid=value.get('pod_uid'), native_id=value.get('native_upf_id'),
                **({'site_id': slot['site_id']} if 'site_id' in slot else {})))
        demands, spatial_evidence = config.get('demands', []), None
        traffic = self.repository.current_intent_traffic(intent_id, owner)
        if traffic is not None:
            if not callable(self.scenario_reader):
                raise PlacementUnavailable('Current scenario reader is required for owned city traffic')
            from backend.onprem.domain.intents.scope import placement_demands
            demands, spatial_evidence = placement_demands(self.scenario_reader(), traffic, config, topology)
        cells = {row['cell_id']: row for row in topology['cells']}
        pending_demands = [d for d in demands if d['serving_cell_id'] in cells
                           and not cells[d['serving_cell_id']]['serving_enabled']]
        demands = [d for d in demands if d not in pending_demands]
        data = dict(intent_id=intent_id, intent_revision=intent['revision'], topology=topology,
                    workloads=config['workloads'], instances=instances, demands=demands,
                    configured_actions=sorted(c.action for c in self.registry.capabilities() if c.status == 'configured'),
                    census_complete=True, maximum_age_seconds=60)
        if pending_demands:
            data['pending_demands'] = pending_demands
        if spatial_evidence is not None:
            data['spatial_evidence'] = spatial_evidence
        identity = dict(data, instances=[{k: v for k, v in row.items() if k != 'observed_at'} for row in instances])
        digest = compact_json_digest(identity)
        old = self._snapshots.get((intent_id, owner))
        if old and old['observation_id'] == digest and now - old['observed_at'] < 60:
            return json.loads(_json(old))
        data.update(observation_id=digest, observed_at=now)
        self._snapshots[(intent_id, owner)] = data
        return json.loads(_json(data))


class PlacementRuntime:
    def __init__(self, repository, registry=None, context_reader=None, *, clock=time.time, formal_service=None, topology_reader=None, initialize=True):
        self.repository = repository
        self.registry = registry or build_registry()
        self.context_reader = context_reader
        self.clock = clock
        self.formal_service = formal_service
        self.topology_reader = topology_reader
        self._lock = asyncio.Lock()
        if initialize:
            self.initialize()

    def initialize(self):
        self.repository.initialize()
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.PLACEMENT_728)

    async def topology(self):
        native = await _invoke(self.topology_reader) if self.topology_reader is not None else None
        return await asyncio.to_thread(self.read_topology, native)

    def read_topology(self, native=None):
        if self.topology_reader is not None:
            value = native if native is not None else self.topology_reader()
            if inspect.isawaitable(value):
                raise PlacementUnavailable('Synchronous native city inventory reader is required by the observer')
            normalized = CityTopology.from_dict(value).to_dict()
            with self.repository.connect() as db:
                execute_statement(db, sql_records.Query.PLACEMENT_747)
                row = execute_statement(db, sql_records.Query.PLACEMENT_748).fetchone()
                if row and row['revision'] > normalized['revision']:
                    raise IntentConflict('Commissioned city inventory revision moved backwards')
                if row and row['revision'] == normalized['revision'] and json.loads(row['value']) != normalized:
                    raise IntentConflict('City inventory content changed without a revision')
                execute_statement(db, sql_records.Query.PLACEMENT_753,
                           (normalized['revision'], _json(normalized)))
            return normalized
        with self.repository.connect() as db:
            row = execute_statement(db, sql_records.Query.PLACEMENT_757).fetchone()
        if row:
            return CityTopology.from_dict(dict(json.loads(row['value']), revision=row['revision'])).to_dict()
        raise PlacementUnavailable('Explicit commissioned metre topology required; default city retired')

    async def update_topology(self, body, expected_revision):
        if self.topology_reader is not None:
            raise IntentConflict('City geography is managed by the commissioned infra inventory')
        current = await self.topology()
        revision = current.get('revision', 1)
        if expected_revision != revision:
            raise IntentConflict('City topology revision changed')
        value = CityTopology.from_dict(dict(body, revision=revision + 1)).to_dict()
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.PLACEMENT_771)
            row = execute_statement(db, sql_records.Query.PLACEMENT_772).fetchone()
            if (row['revision'] if row else 1) != expected_revision:
                raise IntentConflict('City topology revision changed')
            execute_statement(db, sql_records.Query.PLACEMENT_775, (revision + 1, _json(value)))
        return value

    async def context(self, intent_id, owner):
        intent = self.repository.get(intent_id, owner)
        if self.context_reader is None:
            raise PlacementUnavailable('Native placement census and node commissioning are not configured')
        topology = await self.topology()
        raw = await _invoke(self.context_reader, intent_id, owner, topology)
        value = raw.to_dict() if hasattr(raw, 'to_dict') else dict(raw)
        if value.get('intent_id') != intent_id or value.get('intent_revision') != intent['revision']:
            raise IntentConflict('Placement context belongs to another intent revision')
        if value.get('topology') != topology:
            raise IntentConflict('Native placement context uses an obsolete topology')
        # Configured actions come from the actual adapter, never the model/context input.
        configured = {c.action for c in self.registry.capabilities() if c.status == 'configured'}
        value['configured_actions'] = sorted(set(value.get('configured_actions', ())) & configured)
        value.pop('context_ref', None)
        return PlacementContext.from_dict(value).to_dict()

    async def plan(self, intent_id, body, owner):
        context = PlacementContext.from_dict(await self.context(intent_id, owner))
        result = PlacementPlanner().build(context, body, now=self.clock())
        value = result.to_dict()
        with self.repository.connect() as db:
            prior = execute_statement(db, sql_records.Query.PLACEMENT_800, (result.resource_plan.plan_id,)).fetchone()
            if prior:
                if prior['owner'] != owner or prior['intent_id'] != intent_id or prior['value'] != _json(value):
                    raise IntentConflict('Placement plan identity already exists with different content')
            else:
                execute_statement(db, sql_records.Query.PLACEMENT_805,
                           (result.resource_plan.plan_id, intent_id, owner, _json(context.to_dict()), _json(value)))
        return value

    async def get_plan(self, intent_id, plan_id, owner):
        self.repository.get(intent_id, owner)
        with self.repository.connect() as db:
            row = execute_statement(db, sql_records.Query.PLACEMENT_812,
                             (plan_id, intent_id, owner)).fetchone()
        if row is None:
            raise IntentNotFound('Placement plan not found')
        value = json.loads(row['value'])
        if 'weighted_geographic_chain_km' in value or value.get('distance_model') == 'euclidean_km':
            value['migrationStatus'] = 'legacy-unsupported-kilometre-plan'
        return value

    async def execute(self, intent_id, plan_id, owner, key):
        from backend.onprem.domain.intents.resource_plan import ResourcePlan
        if not isinstance(key, str) or not key or len(key) > 256:
            raise ContractError('Idempotency-Key is required')
        async with self._lock:
            value = await self.get_plan(intent_id, plan_id, owner)
            if value.get('migrationStatus'):
                raise PlacementUnavailable('Legacy kilometre plan requires explicit migration')
            resource = ResourcePlan.from_dict(value['resource_plan'])
            fingerprint = compact_json_digest({'placement_plan': value})
            # Idempotent replay precedes observation validation: actions may have changed it.
            with self.repository.connect() as db:
                previous = execute_statement(db, sql_records.Query.PLACEMENT_828, (owner, key)).fetchone()
            if previous:
                if previous['fingerprint'] != fingerprint:
                    raise IntentConflict('Idempotency key reused with different placement plan')
                return await self._resume(self.repository.operation(previous['id'], owner), owner)
            context = PlacementContext.from_dict(await self.context(intent_id, owner))
            _validate_fresh_plan(PlacementPlan.from_dict(value), context, self.clock())
            intent = self.repository.get(intent_id, owner)
            operation = self.repository.submit(intent, owner, key, fingerprint, kind='placement',
                metadata={'placement_plan': value, 'placement_receipts': [], 'service_effect_verified': False})
            return await self._resume(operation, owner)

    async def validate_plan(self, intent_id, plan_id, owner):
        value = await self.get_plan(intent_id, plan_id, owner)
        plan = PlacementPlan.from_dict(value)
        context = PlacementContext.from_dict(await self.context(intent_id, owner))
        _validate_fresh_plan(plan, context, self.clock())
        for action in plan.resource_plan.actions:
            if action.expected_version.startswith('dependency:'):
                from backend.onprem.intents.planning.bounded_planner import staged_precondition
                staged_precondition(plan.resource_plan, action)
                continue
            request = ActionRequest(action.kind, action.target_id, intent_id,
                action_operation_key('precheck:' + plan_id, action.action_id), action.expected_version,
                dict(action.parameters), action.session_keys)
            await _invoke(self.registry.preflight, request)
        return {'plan_id': plan_id, 'validated': True, 'observation_id': context.data['observation_id']}

    async def reconcile_ai(self, intent_id, body, owner, key):
        if self.formal_service is not None:
            if not isinstance(body, dict) or set(body) - {'constraints'}:
                raise ContractError('placement_reconcile_requires_constraints_only')
            return await self.formal_service.reconcile(intent_id, owner, key, control_options={
                'allowed_actions': ['place_nf', 'place_application', 'drain_and_remove', 'remove_application',
                    'bind_application_endpoint', 'drain_application_endpoint', 'assign_sessions'],
                'constraints': body.get('constraints', {})})
        raise PlacementUnavailable('Formal Intent service is required for placement reconciliation')

    async def check_execution(self, intent_id, plan_id, owner, operation_id):
        operation = self.repository.operation(operation_id, owner)
        if (operation['intent_id'] != intent_id or operation.get('placement_plan', {}).get('plan_id') != plan_id):
            raise IntentConflict('Placement operation scope changed')
        if operation.get('placement_pending') or operation['status'] != 'completed':
            return {'pending': True, 'execution_verified': False, 'service_effect_verified': False}
        plan = operation['placement_plan']['resource_plan']
        receipts = operation.get('placement_receipts', ())
        if len(receipts) != len(plan['actions']):
            raise IntentConflict('Placement receipt coverage incomplete')
        for envelope in receipts:
            receipt = ActionReceipt.from_dict({k: v for k, v in envelope.items() if k != 'action_id'})
            actual = await _invoke(self.registry.readback, receipt)
            if actual.state != 'installation_confirmed':
                return {'pending': False, 'execution_verified': False, 'service_effect_verified': False,
                        'replan_required': True}
        current = await self.context(intent_id, owner)
        now = self.clock()
        if (current.get('census_complete') is not True
                or current['intent_revision'] != plan['intent_revision']
                or current['topology']['revision'] != operation['placement_plan']['topology_revision']
                or not 0 <= now - current['observed_at'] <= current['maximum_age_seconds']
                or any(not 0 <= now - row['observed_at'] <= current['maximum_age_seconds'] for row in current['instances'])):
            return {'pending': True, 'execution_verified': False, 'service_effect_verified': False}
        node_site = {n: s['site_id'] for s in current['topology']['sites'] for n in s['node_ids']}
        actual_counts, ready_counts = {}, {}
        for instance in current['instances']:
            if instance['exists']:
                target = (instance['workload_id'], instance['site_id'])
                actual_counts[target] = actual_counts.get(target, 0) + 1
                ready_counts[target] = ready_counts.get(target, 0) + int(instance['ready'])
        desired = {(p['workload_id'], p['site_id']): p['desired_count']
                   for p in operation['placement_plan']['desired_placements']}
        if any(actual_counts.get(k, 0) != desired.get(k, 0) or ready_counts.get(k, 0) != desired.get(k, 0)
               for k in set(actual_counts) | set(desired)):
            return {'pending': False, 'execution_verified': False, 'service_effect_verified': False,
                    'replan_required': True}
        return {'pending': False, 'execution_verified': True, 'service_effect_verified': False,
                'operation_id': operation_id}

    async def _resume(self, operation, owner):
        from backend.onprem.domain.intents.resource_plan import ResourcePlan
        if operation['kind'] != 'placement':
            raise IntentConflict('Operation is not a placement operation')
        if operation['status'] == 'completed':
            return operation
        resource = ResourcePlan.from_dict(operation['placement_plan']['resource_plan'])
        op_id = operation['operation_id']
        scopes = ['intent:' + resource.intent_id] + ['resource:' + a.target_id for a in resource.actions]
        self.repository.acquire(op_id, scopes)
        self.repository.assert_fleet_open(resource.intent_id, op_id)
        receipts = list(operation.get('placement_receipts', ()))
        try:
            for action in resource.actions:
                # Action identity is kept in the journal envelope; never injected into native parameters.
                if any(r.get('action_id') == action.action_id for r in receipts):
                    continue
                pending = operation.get('placement_pending')
                if pending:
                    if pending['action_id'] != action.action_id:
                        raise IntentConflict('Placement journal action order changed')
                    receipt = await _invoke(self.registry.readback, ActionReceipt.from_dict(pending['receipt']))
                else:
                    current = self.repository.get(resource.intent_id, owner)
                    topology = await self.topology()
                    now = self.clock()
                    if (current['revision'] != resource.intent_revision
                            or current.get('status') == 'expired'
                            or now >= resource.expires_at
                            or (current.get('valid_until') is not None and now >= timestamp(current['valid_until']))
                            or (current.get('valid_from') is not None and now < timestamp(current['valid_from']))
                            or topology['revision'] != operation['placement_plan']['topology_revision']):
                        raise IntentConflict('Placement authority changed or expired before native dispatch')
                    self.repository.assert_fleet_open(resource.intent_id, op_id)
                    await self._spatial_fence(resource, owner, topology)
                    for dependency in action.depends_on:
                        envelope = next((r for r in receipts if r.get('action_id') == dependency), None)
                        if envelope is None:
                            raise IntentConflict('Placement dependency has no confirmed receipt')
                        observed = await _invoke(self.registry.readback, ActionReceipt.from_dict(
                            {k: v for k, v in envelope.items() if k != 'action_id'}))
                        if observed.state != 'installation_confirmed':
                            raise IntentConflict('Placement dependency is no longer installed; keeping old instance')
                    version = action.expected_version
                    if version.startswith('dependency:'):
                        source = next((r for r in receipts if r.get('action_id') == version.removeprefix('dependency:')), None)
                        if (source is None or source['request']['target_id'] != action.target_id
                                or source.get('state') != 'installation_confirmed'
                                or version.removeprefix('dependency:') not in action.depends_on):
                            raise IntentConflict('Placement dependency version is not confirmed')
                        version = source['installed']['version']
                    request = ActionRequest(action.kind, action.target_id, resource.intent_id,
                        action_operation_key(op_id, action.action_id), version, dict(action.parameters), action.session_keys)
                    checked = await _invoke(self.registry.preflight, request)
                    receipt = ActionReceipt(request, 'applying', checked['before'], started_at=self.clock())
                    # Durable dispatch barrier. No replay path invokes mutate again.
                    envelope = {'action_id': action.action_id, 'receipt': receipt.to_dict()}
                    with self.repository.connect() as db:
                        execute_statement(db, sql_records.Query.PLACEMENT_972)
                        self._assert_dispatch_authority(db, operation, resource, owner)
                        row = execute_statement(db, sql_records.Query.PLACEMENT_974, (op_id,)).fetchone()
                        saved = json.loads(row['value'])
                        if saved.get('placement_pending') or len(saved.get('placement_receipts', ())) != len(receipts):
                            raise IntentConflict('Placement dispatch already claimed; readback required')
                        saved['placement_pending'] = envelope
                        saved['pending_action'] = request.to_dict()
                        saved['pending_before'] = receipt.before
                        execute_statement(db, sql_records.Query.PLACEMENT_981,
                                   (_json(saved), 'running', 'placement_dispatch', self.clock(), op_id))
                    operation['placement_pending'] = envelope
                    adapter = self.registry.get(request.action)
                    deploy = getattr(adapter.provider, 'deploy_for_placement', None)
                    mutate = deploy if callable(deploy) and request.action in {'place_nf', 'add_upf'} else adapter.provider.mutate
                    mutation = await _invoke(mutate, request, receipt.before)
                    receipt.evidence['mutation'] = mutation
                    receipt = await _invoke(self.registry.readback, receipt)
                if receipt.state != 'installation_confirmed':
                    receipt = await self._continue_activation(operation, owner, resource, action, receipt)
                envelope = dict(receipt.to_dict(), action_id=action.action_id)
                if receipt.state != 'installation_confirmed':
                    self.repository.update_operation(op_id, status='recovery_required', stage='placement_readback',
                        placement_pending={'action_id': action.action_id, 'receipt': receipt.to_dict()})
                    return self.repository.operation(op_id, owner)
                receipts.append(envelope)
                operation['placement_pending'] = None
                self._commit_receipt(op_id, owner, resource.intent_id, envelope, receipts)
            self.repository.update_operation(op_id, status='completed', stage='placement_installation_confirmed',
                                             installation_confirmed=True, service_effect_verified=False)
            self.repository.release_leases(op_id)
        except Exception:
            self.repository.update_operation(op_id, status='recovery_required', stage='placement_recovery_required')
            raise
        return self.repository.operation(op_id, owner)

    async def _spatial_fence(self, resource, owner, topology):
        with self.repository.connect() as db:
            row = execute_statement(db, sql_records.Query.PLACEMENT_1010,
                             (resource.plan_id, owner)).fetchone()
        expected = json.loads(row['context']).get('spatial_evidence') if row else None
        if expected is not None:
            check = getattr(self.context_reader, 'assert_spatial_scope', None)
            if not callable(check):
                raise PlacementUnavailable('Spatial placement dispatch scope checker is unavailable')
            await _invoke(check, resource.intent_id, owner, topology, expected)

    async def _continue_activation(self, operation, owner, resource, action, receipt):
        """Executor-only durable second phase; a deployed UPF is never redeployed."""
        provider = self.registry.get(receipt.request.action).provider
        prepare = getattr(provider, 'activation_preflight', None)
        activate = getattr(provider, 'activate_deployed', None)
        if not callable(prepare) or not callable(activate) or receipt.evidence.get('activation_dispatch'):
            return receipt
        proof = prepare(receipt.request, receipt.installed)
        if proof is None:
            return receipt
        current = self.repository.get(resource.intent_id, owner)
        topology = await self.topology()
        now = self.clock()
        if (current['revision'] != resource.intent_revision or current.get('status') == 'expired'
                or now >= resource.expires_at
                or current.get('valid_until') is not None and now >= timestamp(current['valid_until'])
                or current.get('valid_from') is not None and now < timestamp(current['valid_from'])
                or topology['revision'] != operation['placement_plan']['topology_revision']):
            raise IntentConflict('Placement authority changed before UPF activation')
        self.repository.assert_fleet_open(resource.intent_id, operation['operation_id'])
        await self._spatial_fence(resource, owner, topology)
        receipt.evidence['activation_dispatch'] = proof
        envelope = {'action_id': action.action_id, 'receipt': receipt.to_dict()}
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.PLACEMENT_1043)
            self._assert_dispatch_authority(db, operation, resource, owner)
            row = execute_statement(db, sql_records.Query.PLACEMENT_1045,
                             (operation['operation_id'], owner)).fetchone()
            value = json.loads(row['value'])
            pending = value.get('placement_pending')
            if (not pending or pending['action_id'] != action.action_id
                    or pending['receipt']['evidence'].get('activation_dispatch')):
                raise IntentConflict('UPF activation dispatch already claimed; readback required')
            value['placement_pending'] = envelope
            execute_statement(db, sql_records.Query.PLACEMENT_1053,
                       (_json(value), 'placement_upf_activation_dispatch', now, operation['operation_id']))
        await _invoke(activate, receipt.request, proof)
        return await _invoke(self.registry.readback, receipt)

    def _assert_dispatch_authority(self, db, operation, resource, owner):
        """Fence mutable authority in the same transaction as dispatch intent."""
        row = execute_statement(db, sql_records.Query.PLACEMENT_1060,
                         (resource.intent_id, owner)).fetchone()
        if row is None:
            raise IntentConflict('Placement intent authority is no longer owned')
        current = json.loads(row['value'])
        topology = execute_statement(db, sql_records.Query.PLACEMENT_1065).fetchone()
        now = self.clock()
        if (row['revision'] != resource.intent_revision or row['state'] == 'expired'
                or now >= resource.expires_at
                or current.get('valid_until') is not None and now >= timestamp(current['valid_until'])
                or current.get('valid_from') is not None and now < timestamp(current['valid_from'])
                or (topology['revision'] if topology else 1) != operation['placement_plan']['topology_revision']):
            raise IntentConflict('Placement authority changed before durable dispatch claim')
        self.repository._assert_fleet_open(db, resource.intent_id, operation['operation_id'])

    def _commit_receipt(self, operation_id, owner, intent_id, envelope, receipts):
        """Keep generic release ownership; intentional deletion retires creations.

        A confirmed absence is the terminal state of an owned creation. It must
        not become a compensation instruction to recreate a deliberately removed
        NF. Preserve the full deletion receipt in the placement journal instead.
        """
        removing = envelope['request']['action'] in {'drain_and_remove', 'remove_application'}
        target = envelope['request']['target_id']
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.PLACEMENT_1085)
            if removing:
                rows = execute_statement(db, sql_records.Query.PLACEMENT_1087,
                                  (owner, intent_id, 'placement')).fetchall()
                for row in rows:
                    value = json.loads(row['value'])
                    released = list(value.get('released', ()))
                    changed = False
                    for creation in value.get('receipts', ()):
                        request = creation['request']
                        if (request['target_id'] != target or request['owner_id'] != intent_id
                                or request['action'] not in {'place_nf', 'place_application'}
                                or creation.get('before', {}).get('exists') is not False):
                            continue
                        if any(r.get('request') == request and r.get('state') == 'released' for r in released):
                            continue
                        retired = deepcopy(creation)
                        retired['state'] = 'released'
                        retired.setdefault('evidence', {})['intentional_removal'] = {
                            'operation_id': envelope['request']['operation_id'],
                            'native_version': envelope['installed'].get('version'),
                            'native_source': envelope['installed'].get('source'),
                            'exists': False, 'installation_confirmed_at': envelope['installation_confirmed_at']}
                        released.append(retired)
                        changed = True
                    if changed:
                        value['released'] = released
                        execute_statement(db, sql_records.Query.PLACEMENT_1112,
                                   (_json(value), self.clock(), row['id']))
            current = execute_statement(db, sql_records.Query.PLACEMENT_1114, (operation_id, owner)).fetchone()
            value = json.loads(current['value'])
            value.update(placement_pending=None, placement_receipts=receipts, pending_action=None, pending_before=None,
                         receipts=[r for r in receipts if r['request']['action'] in {'place_nf', 'place_application'}])
            execute_statement(db, sql_records.Query.PLACEMENT_1118, (_json(value), self.clock(), operation_id))


def configured_placement_service(context):
    existing = getattr(context, 'placement_service', None)
    if existing is not None:
        if isinstance(existing, PlacementRuntime):
            existing.formal_service = getattr(context, 'intent_service', None)
        return existing
    service = getattr(context, 'intent_service', None)
    repository = getattr(service, 'repository', None)
    if repository is None:
        return None
    registry = getattr(context, 'placement_registry', None) or getattr(service, 'registry', None) or build_registry()
    reader = getattr(context, 'placement_context_reader', None)
    if reader is None:
        reader = configured_placement_reader(context, repository, registry)
    return PlacementRuntime(repository, registry, reader,
                            formal_service=service,
                            topology_reader=configured_topology_reader(context), initialize=False)
