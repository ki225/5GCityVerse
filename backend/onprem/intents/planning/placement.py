"""Qualify deployable locations and plan placement on the city topology."""
from backend.onprem.domain.city.definitions import distance_m
from copy import deepcopy
from dataclasses import dataclass
from functools import wraps
import time
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import finite, required, strict_fields, compact_json_digest as _digest
from backend.onprem.domain.intents.resource_plan import PlanAction, ResourcePlan




def _contract_input(function):
    @wraps(function)
    def checked(*args, **kwargs):
        try:
            return function(*args, **kwargs)
        except ContractError:
            raise
        except (KeyError, TypeError, IndexError, ValueError) as error:
            raise ContractError('missing or malformed placement fields') from error
    return checked


def _count(value, name, maximum=256):
    if type(value) is not int or not 0 <= value <= maximum:
        raise ContractError(name + ' must be an integer in 0..' + str(maximum))
    return value


def _position(value):
    strict_fields(value, {'x', 'y'})
    return {axis: finite(value[axis], axis) for axis in ('x', 'y')}


def validate_resource_plan_placement(plan, spatial_context, constraints, now=None):
    """Project mixed-plan deployment actions onto the server's native census."""
    try:
        context = PlacementContext.from_dict(spatial_context)
        data = context.data
        now = time.time() if now is None else now
        if not data['census_complete'] or not 0 <= now - data['observed_at'] <= data['maximum_age_seconds']:
            return ('placement_evidence_missing_or_stale',)
        if plan.intent_id != data['intent_id'] or plan.intent_revision != data['intent_revision']:
            return ('placement_intent_scope_mismatch',)
        slots = {s['instance_id']: dict(s) for s in data['instances']}
        workloads = {w['workload_id']: w for w in data['workloads']}
        sites = {s['site_id']: s for s in data['topology']['sites']}
        for slot in slots.values():
            if not 0 <= now - slot['observed_at'] <= data['maximum_age_seconds']:
                return ('placement_instance_evidence_stale',)
        for action in plan.actions:
            if action.kind not in {'place_nf', 'add_upf', 'place_application', 'drain_and_remove', 'remove_application'}:
                continue
            slot = slots.get(action.target_id)
            if slot is None:
                return ('placement_target_not_commissioned',)
            workload = workloads[slot['workload_id']]
            expected_kind = 'application' if action.kind in {'place_application', 'remove_application'} else 'nf'
            if workload['kind'] != expected_kind or expected_kind == 'nf' and workload.get('nf_type') != 'UPF':
                return ('placement_action_workload_kind_mismatch',)
            if not action.expected_version.startswith('dependency:') and action.expected_version != slot['version']:
                return ('placement_native_version_mismatch',)
            if slot.get('owner_id') not in (None, data['intent_id']):
                return ('placement_owner_changed',)
            if action.kind in {'place_nf', 'add_upf', 'place_application'}:
                if (action.kind == 'add_upf' and 'facility_id' in action.parameters
                        and action.parameters['facility_id'] != slot['site_id']):
                    return ('placement_facility_mismatch',)
                if (slot['exists'] or action.parameters.get('node_id') != slot['node_id']
                        or action.parameters.get('template_id') != workload['template_id']
                        or slot['site_id'] not in workload['allowed_site_ids']
                        or workload['kind'] not in sites[slot['site_id']]['allowed_workload_types']):
                    return ('placement_candidate_mismatch',)
                slot['exists'] = True
            else:
                if slot.get('owner_id') != data['intent_id'] or slot.get('active_sessions') != 0:
                    return ('placement_removal_not_quiescent',)
                slot['exists'] = False
        counts = {}
        for slot in slots.values():
            if slot['exists']:
                key = (slot['workload_id'], slot['site_id'])
                counts[key] = counts.get(key, 0) + 1
        strict_fields(constraints, {'max_total_instances', 'max_geographic_chain_m'})
        maximum = _count(constraints.get('max_total_instances', 256), 'max_total_instances')
        if sum(counts.values()) > maximum:
            return ('placement_total_instance_budget_exceeded',)
        for name, workload in workloads.items():
            total = sum(v for (wid, _), v in counts.items() if wid == name)
            if not workload['min_instances'] <= total <= workload['max_instances']:
                return ('placement_workload_instance_bounds_violated',)
        distances = PlacementPlanner._distances(data, counts)
        limit = constraints.get('max_geographic_chain_m')
        if limit is not None:
            finite(limit, 'max_geographic_chain_m')
        if any(d['geographic_chain_m'] is None or limit is not None and d['geographic_chain_m'] > limit for d in distances):
            return ('placement_geographic_chain_constraint_violated',)
        return ()
    except (ContractError, KeyError, TypeError, ValueError):
        return ('placement_context_or_constraints_invalid',)


@dataclass(frozen=True)
class CityTopology:
    data: 'dict'

    @classmethod
    @_contract_input
    def from_dict(cls, raw):
        strict_fields(raw, {'revision', 'coordinate_system', 'city_bounds', 'sites', 'cells', 'placement_mode', 'config_revision', 'city_id', 'config_digest'})
        data = deepcopy(raw)
        if not ((type(data.get('revision')) is int and data['revision'] >= 1)
                or (type(data.get('revision')) is str and data['revision'].strip()==data['revision'] and data['revision'])):
            raise ContractError('Explicit topology source revision required')
        expected = {'unit': 'm', 'origin': 'top_left', 'x_direction': 'right', 'y_direction': 'down'}
        if data.get('coordinate_system') != expected:
            raise ContractError('unsupported coordinate_system')
        bounds = data.get('city_bounds')
        from backend.onprem.domain.city.definitions import bounds as check_bounds, position as check_position
        if type(bounds) is not dict or set(bounds) != {'min_x', 'max_x', 'min_y', 'max_y'}:
            raise ContractError('Explicit metre city_bounds required')
        coordinates = dict(system='local-cartesian', unit='m', displayBounds='same-as-city-bounds',
            bounds={k: bounds[v] for k, v in {'xMin':'min_x','xMax':'max_x','yMin':'min_y','yMax':'max_y'}.items()})
        try:
            check_bounds(coordinates)
        except ValueError as exc:
            raise ContractError(str(exc)) from exc
        mode = data.setdefault('placement_mode', 'physical_nodes')
        if mode not in {'physical_nodes', 'colocated'}:
            raise ContractError('unsupported placement_mode')
        if not isinstance(data.get('sites'), list) or not 1 <= len(data['sites']) <= 256:
            raise ContractError('topology requires a bounded site catalog')
        sites, nodes = {}, set()
        for site in data.get('sites', ()):
            strict_fields(site, {'site_id', 'tier', 'position', 'node_ids', 'allowed_workload_types'})
            name = required(site.get('site_id'), 'site_id')
            if name in sites or site.get('tier') not in {'edge', 'distributed', 'central'}:
                raise ContractError('duplicate site or unsupported tier')
            site['position'] = _position(site['position'])
            check_position(site['position'], coordinates)
            ids = site.get('node_ids', [])
            if not isinstance(ids, list) or len(ids) != len(set(ids)):
                raise ContractError('node_ids requires unique IDs')
            for node in ids:
                required(node, 'node_id')
                if node in nodes and mode != 'colocated':
                    raise ContractError('node belongs to multiple sites')
                nodes.add(node)
            if not set(site.get('allowed_workload_types', ())) <= {'nf', 'application'}:
                raise ContractError('unsupported workload kind')
            sites[name] = site
        if 'cells' not in data:
            raise ContractError('Provide explicit commissioned cells')
        cells = []
        if 'cells' in data:
            supplied = data['cells']
            if not isinstance(supplied, list) or not 1 <= len(supplied) <= 1024:
                raise ContractError('invalid commissioned cell catalog')
            seen = set()
            for index, actual in enumerate(supplied):
                strict_fields(actual, {'cell_id', 'position', 'serving_enabled', 'site_id'})
                name = required(actual.get('cell_id'), 'cell_id')
                position = _position(actual['position'])
                if (name in seen or type(actual.get('serving_enabled')) is not bool
                        or ('site_id' in actual and actual['site_id'] not in sites)):
                    raise ContractError('invalid commissioned cell')
                check_position(position, coordinates)
                seen.add(name)
            cells = supplied
        data['cells'] = cells
        return cls(data)

    @classmethod
    def from_city_inventory(cls, city, *, revision, node_ids_by_site, placement_mode):
        if city.get('schemaVersion') != 'cityverse.city-infra/v2':
            raise ContractError('unsupported native city inventory')
        sites = [{'site_id': name, 'tier': value['tier'],
                  'position': dict(zip(('x', 'y'), value['position'])),
                  'node_ids': list(node_ids_by_site.get(name, ())),
                  'allowed_workload_types': (['nf'] if value['allowedNfTypes'] else []) +
                    (['application'] if 'application' in value['allowedWorkloadKinds'] else [])}
                 for name, value in city['sites'].items()]
        cells = [{'cell_id': gnb['id'], 'position': dict(zip(('x', 'y'), gnb['position'])),
                  'serving_enabled': False} for gnb in city['gnbs']]
        b = city['coordinates']['bounds']
        return cls.from_dict({'revision': revision,
            'coordinate_system': {'unit': 'm', 'origin': 'top_left', 'x_direction': 'right', 'y_direction': 'down'},
            'city_bounds': {'min_x': b['xMin'], 'min_y': b['yMin'], 'max_x': b['xMax'], 'max_y': b['yMax']},
            'sites': sites, 'cells': cells, 'placement_mode': placement_mode,
            'config_revision': city['configRevision'], 'city_id': city['cityId'],
            'config_digest': city['configDigest']})

    @property
    def revision(self):
        return self.data['revision']

    def to_dict(self):
        return deepcopy(self.data)


@dataclass(frozen=True)
class PlacementContext:
    data: 'dict'

    @classmethod
    @_contract_input
    def from_dict(cls, raw):
        strict_fields(raw, {'intent_id', 'intent_revision', 'observation_id', 'observed_at', 'maximum_age_seconds',
            'topology', 'workloads', 'instances', 'demands', 'pending_demands', 'configured_actions', 'census_complete', 'context_ref', 'placement_counts', 'spatial_evidence'})
        data = deepcopy(raw)
        supplied_ref = data.pop('context_ref', None)
        data.pop('placement_counts', None)
        required(data.get('intent_id'), 'intent_id')
        required(data.get('observation_id'), 'observation_id')
        if _count(data.get('intent_revision'), 'intent_revision', 2**31) == 0:
            raise ContractError('intent_revision must be positive')
        finite(data.get('observed_at'), 'observed_at')
        finite(data.get('maximum_age_seconds'), 'maximum_age_seconds', .001)
        data['topology'] = CityTopology.from_dict(data['topology']).to_dict()
        for name in ('workloads', 'instances', 'demands', 'configured_actions'):
            if not isinstance(data.get(name), list):
                raise ContractError(name + ' must be an array')
        if 'pending_demands' in data and not isinstance(data['pending_demands'], list):
            raise ContractError('pending_demands must be an array')
        if type(data.get('census_complete')) is not bool:
            raise ContractError('census_complete must be boolean')
        sites = {v['site_id']: v for v in data['topology']['sites']}
        nodes = {n: s for s in sites.values() for n in s['node_ids']}
        workloads = {}
        for workload in data['workloads']:
            strict_fields(workload, {'workload_id', 'kind', 'nf_type', 'template_id', 'allowed_site_ids', 'min_instances', 'max_instances', 'slice_scope'})
            name = required(workload.get('workload_id'), 'workload_id')
            if name in workloads or workload.get('kind') not in {'nf', 'application'}:
                raise ContractError('invalid workload')
            if workload['kind'] == 'nf' and workload.get('nf_type') != 'UPF':
                raise ContractError('only commissioned UPF NF placement is supported')
            required(workload.get('template_id'), 'template_id')
            if not isinstance(workload.get('allowed_site_ids'), list) or not workload['allowed_site_ids'] or not set(workload['allowed_site_ids']) <= sites.keys():
                raise ContractError('invalid allowed_site_ids')
            low, high = workload.setdefault('min_instances', 0), workload.setdefault('max_instances', 16)
            if _count(low, 'min_instances') > _count(high, 'max_instances'):
                raise ContractError('min_instances exceeds max_instances')
            workloads[name] = workload
        seen = set()
        for instance in data['instances']:
            strict_fields(instance, {'instance_id', 'workload_id', 'node_id', 'version', 'exists', 'ready', 'owner_id',
                'active_sessions', 'observed_at', 'pod_uid', 'native_id', 'site_id'})
            name = required(instance.get('instance_id'), 'instance_id')
            if name in seen or instance.get('workload_id') not in workloads or instance.get('node_id') not in nodes:
                raise ContractError('invalid instance slot')
            possible = [s['site_id'] for s in sites.values() if instance['node_id'] in s['node_ids']]
            if 'site_id' not in instance:
                if len(possible) != 1:
                    raise ContractError('colocated instance requires an explicit commissioned site_id')
                instance['site_id'] = possible[0]
            if instance['site_id'] not in possible:
                raise ContractError('instance site and native node mapping differ')
            seen.add(name)
            required(instance.get('version'), 'native version')
            if type(instance.get('exists')) is not bool or type(instance.get('ready')) is not bool:
                raise ContractError('instance census requires explicit exists/ready')
            if instance['ready'] and not instance['exists']:
                raise ContractError('absent instance cannot be ready')
            finite(instance.get('observed_at'), 'instance observed_at')
            if instance.get('active_sessions') is not None:
                _count(instance['active_sessions'], 'active_sessions', 2**31)
        cells = {v['cell_id']: v for v in data['topology']['cells']}
        groups = set()
        pending_ids = {id(d) for d in data.get('pending_demands', ())}
        for demand in (*data['demands'], *data.get('pending_demands', ())):
            strict_fields(demand, {'group_id', 'serving_cell_id', 'weight', 'upf_workload_id', 'application_workload_id',
                'parent_group_id', 'requested_ue_count', 'requested_ul_mbps', 'requested_dl_mbps', 'weight_basis'})
            group = required(demand.get('group_id'), 'group_id')
            if group in groups or demand.get('serving_cell_id') not in cells:
                raise ContractError('invalid demand group or serving cell')
            pending = id(demand) in pending_ids
            if cells[demand['serving_cell_id']]['serving_enabled'] is pending:
                raise ContractError('demand serving cell readiness classification is inconsistent')
            groups.add(group)
            finite(demand.get('weight'), 'demand weight', .001)
            if 'parent_group_id' in demand:
                required(demand['parent_group_id'], 'parent_group_id')
                count = _count(demand.get('requested_ue_count'), 'requested_ue_count', 2**31)
                if count == 0 or demand.get('weight_basis') != 'requested_ul_plus_dl_mbps':
                    raise ContractError('invalid spatial demand weight basis')
                ul = finite(demand.get('requested_ul_mbps'), 'requested_ul_mbps', .001)
                dl = finite(demand.get('requested_dl_mbps'), 'requested_dl_mbps', .001)
                if abs(demand['weight'] - ul - dl) > 1e-9:
                    raise ContractError('spatial demand directional weight mismatch')
            upf, app = workloads.get(demand.get('upf_workload_id')), workloads.get(demand.get('application_workload_id'))
            if not upf or not app or upf['kind'] != 'nf' or app['kind'] != 'application':
                raise ContractError('demand requires an approved UPF/application pair')
        result = cls(data)
        if supplied_ref is not None and supplied_ref != result.context_ref:
            raise ContractError('context_ref_mismatch')
        return result

    @property
    def context_ref(self):
        return _digest(self.data)

    def to_dict(self):
        return {**deepcopy(self.data), 'context_ref': self.context_ref,
                'placement_counts': self.placement_counts()}

    def placement_counts(self, now=None):
        now = time.time() if now is None else now
        node_site = {node: s['site_id'] for s in self.data['topology']['sites'] for node in s['node_ids']}
        result = []
        for workload in self.data['workloads']:
            for site_id in workload['allowed_site_ids']:
                values = [v for v in self.data['instances'] if v['workload_id'] == workload['workload_id'] and v['site_id'] == site_id]
                known = (self.data['census_complete']
                    and 0 <= now - self.data['observed_at'] <= self.data['maximum_age_seconds']
                    and all(0 <= now - v['observed_at'] <= self.data['maximum_age_seconds'] for v in values))
                result.append({'workload_id': workload['workload_id'], 'site_id': site_id,
                    'observed_count': sum(v['exists'] for v in values) if known else None,
                    'ready_count': sum(v['exists'] and v['ready'] for v in values) if known else None})
        return result


@dataclass(frozen=True)
class PlacementPlan:
    resource_plan: 'ResourcePlan'
    details: 'dict'

    @classmethod
    @_contract_input
    def from_dict(cls, raw):
        strict_fields(raw, {'resource_plan', 'plan_id', 'status', 'context_ref', 'topology_revision',
            'distance_model', 'desired_placements', 'constraints', 'distance_estimates',
            'weighted_geographic_chain_m', 'routing_impact', 'violations'})
        if raw.get('distance_model') != 'euclidean_m':
            raise ContractError('Explicit metre distance model required')
        value = deepcopy(raw)
        resource = ResourcePlan.from_dict(value.pop('resource_plan'))
        if value.get('plan_id') != resource.plan_id:
            raise ContractError('placement plan identity mismatch')
        return cls(resource, value)

    def to_dict(self):
        return {**deepcopy(self.details), 'resource_plan': self.resource_plan.to_dict()}


class PlacementPlanner:
    @staticmethod
    def validate_context(plan, context, now=None):
        now = time.time() if now is None else now
        data = context.data
        if (plan.details['context_ref'] != context.context_ref or now >= plan.resource_plan.expires_at
                or not 0 <= now - data['observed_at'] <= data['maximum_age_seconds']):
            raise ContractError('stale_placement_context')

    @_contract_input
    def build(self, context, request, now=None):
        now = time.time() if now is None else now
        strict_fields(request, {'request_id', 'context_ref', 'topology_revision', 'desired_placements', 'constraints'})
        data = context.data
        required(request.get('request_id'), 'request_id')
        if (request.get('context_ref') != context.context_ref or request.get('topology_revision') != data['topology']['revision']
                or not 0 <= now - data['observed_at'] <= data['maximum_age_seconds']):
            raise ContractError('stale_placement_context')
        if not data['census_complete']:
            raise ContractError('instance_census_not_configured')
        if any(not 0 <= now - v['observed_at'] <= data['maximum_age_seconds'] for v in data['instances']):
            raise ContractError('stale_instance_census')
        sites = {v['site_id']: v for v in data['topology']['sites']}
        node_site = {n: s['site_id'] for s in sites.values() for n in s['node_ids']}
        workloads = {v['workload_id']: v for v in data['workloads']}
        desired = {}
        if not isinstance(request.get('desired_placements'), list):
            raise ContractError('desired_placements must be an array')
        for target in request['desired_placements']:
            strict_fields(target, {'workload_id', 'site_id', 'desired_count'})
            key = (target.get('workload_id'), target.get('site_id'))
            workload = workloads.get(key[0])
            if key in desired or not workload or key[1] not in workload['allowed_site_ids'] or workload['kind'] not in sites[key[1]]['allowed_workload_types']:
                raise ContractError('duplicate or unauthorized placement')
            desired[key] = _count(target.get('desired_count'), 'desired_count')
        # A proposal is a complete desired state, so omission cannot silently retain resources.
        for workload in workloads.values():
            count = sum(v for (wid, _), v in desired.items() if wid == workload['workload_id'])
            if not workload['min_instances'] <= count <= workload['max_instances']:
                raise ContractError('workload_instance_bounds_violated')
        constraints = request.get('constraints', {})
        strict_fields(constraints, {'max_total_instances', 'max_geographic_chain_m'})
        if sum(desired.values()) > _count(constraints.get('max_total_instances', 256), 'max_total_instances'):
            raise ContractError('total_instance_budget_exceeded')
        distance_limit = constraints.get('max_geographic_chain_m')
        if distance_limit is not None:
            finite(distance_limit, 'max_geographic_chain_m')
        existing = {}
        for instance in data['instances']:
            if instance['exists']:
                key = (instance['workload_id'], instance['site_id'])
                existing[key] = existing.get(key, 0) + 1
        before = self._distances(data, existing)
        proposed = self._distances(data, desired)
        if any(v['geographic_chain_m'] is None or distance_limit is not None and v['geographic_chain_m'] > distance_limit for v in proposed):
            raise ContractError('geographic_chain_constraint_violated')
        actions, additions, removals = [], [], []
        for key in sorted(set(existing) | set(desired)):
            workload = workloads[key[0]]
            slots = sorted((v for v in data['instances'] if (v['workload_id'], v['site_id']) == key), key=lambda v: v['instance_id'])
            delta = desired.get(key, 0) - existing.get(key, 0)
            selected = [v for v in slots if v['exists'] is (delta < 0)]
            if len(selected) < abs(delta):
                raise ContractError('commissioned_instance_slots_exhausted')
            for slot in selected[:abs(delta)]:
                if slot.get('owner_id') not in (None, data['intent_id']):
                    raise ContractError('instance_owned_by_another_intent')
                if delta < 0 and (slot.get('owner_id') != data['intent_id'] or slot.get('active_sessions') != 0):
                    raise ContractError('instance_not_safe_to_remove')
                kind = ('place_nf' if workload['kind'] == 'nf' else 'place_application') if delta > 0 else ('drain_and_remove' if workload['kind'] == 'nf' else 'remove_application')
                if kind not in data['configured_actions']:
                    raise ContractError('not_configured:' + kind)
                value = (kind, slot, workload)
                (additions if delta > 0 else removals).append(value)
        for kind, slot, workload in additions + removals:
            removing = kind in {'drain_and_remove', 'remove_application'}
            parameters = {} if removing else {'node_id': slot['node_id'], 'template_id': workload['template_id']}
            dependencies = tuple(a.action_id for a in actions if a.kind in {'place_nf', 'place_application'}) if removing else ()
            expected_version = slot['version']
            if kind == 'remove_application' and 'drain_application' in data['configured_actions']:
                drain_id = 'placement-' + str(len(actions))
                actions.append(PlanAction(action_id=drain_id, kind='drain_application', target_id=slot['instance_id'],
                    parameters={}, expected_version=slot['version'], depends_on=dependencies))
                dependencies = (*dependencies, drain_id)
                expected_version = 'dependency:' + drain_id
            actions.append(PlanAction(action_id='placement-' + str(len(actions)), kind=kind, target_id=slot['instance_id'],
                parameters=parameters, expected_version=expected_version, depends_on=dependencies))
        if len(actions) > 256:
            raise ContractError('placement_action_budget_exceeded')
        plan_id = 'placement-' + _digest({'context': context.context_ref, 'request': request})[:24]
        expires_at = min([data['observed_at']] + [v['observed_at'] for v in data['instances']]) + data['maximum_age_seconds']
        resource = ResourcePlan(plan_id, data['intent_id'], data['intent_revision'], data['observation_id'], tuple(actions),
            (context.context_ref,), ('Geographic estimate does not prove traffic routing or latency improvement.',),
            0, float(sum(desired.values())), 0, float(len(actions)), True, expires_at)
        details = {'plan_id': plan_id, 'status': 'validated', 'context_ref': context.context_ref,
            'topology_revision': data['topology']['revision'], 'distance_model': 'euclidean_m',
            'desired_placements': deepcopy(request['desired_placements']), 'constraints': deepcopy(constraints),
            'distance_estimates': {'before': before, 'proposed': proposed},
            'weighted_geographic_chain_m': {'before': self._weighted(before), 'proposed': self._weighted(proposed)},
            'routing_impact': 'requires_session_and_endpoint_binding', 'violations': []}
        return PlacementPlan(resource, details)

    @staticmethod
    def _weighted(values):
        if not values or any(v['geographic_chain_m'] is None for v in values):
            return None
        return sum(v['weight'] * v['geographic_chain_m'] for v in values) / sum(v['weight'] for v in values)

    @staticmethod
    def _distances(data, counts):
        sites = {v['site_id']: v['position'] for v in data['topology']['sites']}
        cells = {v['cell_id']: v['position'] for v in data['topology']['cells']}
        def distance(a, b):
            return distance_m(a, b, axes=('x', 'y'))
        result = []
        for demand in data['demands']:
            candidates = [(distance(cells[demand['serving_cell_id']], sites[upf]) + distance(sites[upf], sites[app]), upf, app)
                for (wid, upf), n in counts.items() if wid == demand['upf_workload_id'] and n > 0
                for (aid, app), m in counts.items() if aid == demand['application_workload_id'] and m > 0]
            best = min(candidates) if candidates else (None, None, None)
            result.append({'group_id': demand['group_id'], 'geographic_chain_m': best[0],
                'upf_site_id': best[1], 'application_site_id': best[2], 'weight': demand['weight'],
                'basis': 'nearest_feasible_placement_estimate'})
        return result

MAX_FACILITY_ID_LENGTH = 128
UPF_TIERS = ('central', 'distributed', 'edge')
WORKLOAD_KINDS = ('gnb', 'upf')
DECLARED_WORKLOAD_PREFIX = 'gnb-declared-'
LOCATION_REFUSAL_PREFIX = 'location_rejected:'

# Reason codes (stable; part of the validator contract).
OK = 'ok'
UNSUPPORTED_KIND = 'unsupported_workload_kind'
INVALID_ID = 'invalid_facility_id'
NOT_IN_CATALOG = 'facility_not_in_catalog'
KIND_MISMATCH = 'facility_kind_mismatch'
GNB_ALREADY_DEPLOYED = 'gnb_already_deployed'
GNB_STATE_UNKNOWN = 'gnb_deployment_state_unknown'
PARAMETER_MISMATCH = 'facility_parameter_mismatch'


@dataclass(frozen=True)
class LocationCheck:
    ok: bool
    reason_code: str
    facility_id: object = None
    facility_tier: str | None = None


def catalog_facilities(city_catalog):
    """Facility id -> tier ('central'/'distributed'/'edge'/'gnb').

    Accepts a city catalog v2 (sites/gnbs) or a city definition / facility list
    (rows of id + kind), the two shapes that describe the same facilities.
    """
    rows = city_catalog.get('facilities') if isinstance(city_catalog, dict) else city_catalog
    if isinstance(rows, (list, tuple)):
        return {row['id']: row['kind'] for row in rows
            if isinstance(row, dict) and isinstance(row.get('id'), str) and isinstance(row.get('kind'), str)}
    if not isinstance(city_catalog, dict):
        return {}
    result = {row['siteId']: row['tier'] for row in city_catalog.get('sites') or ()
        if isinstance(row, dict) and isinstance(row.get('siteId'), str)}
    for row in city_catalog.get('gnbs') or ():
        if isinstance(row, dict) and isinstance(row.get('cellId'), str):
            result[row['cellId']] = 'gnb'
    return result


def deployed_gnb_ids(placement_options):
    """Deployed gNB facility ids from placementOptions, or None when any gNB state is not known."""
    rows = placement_options.get('facilities') if isinstance(placement_options, dict) else None
    if not isinstance(rows, (list, tuple)) or placement_options.get('truncated') is not False:
        return None
    gnbs = [row for row in rows if isinstance(row, dict) and row.get('kind') == 'gnb']
    if any(row.get('deploymentStatus') not in ('deployed', 'not-deployed') for row in gnbs):
        return None
    return {row['facilityId'] for row in gnbs if row['deploymentStatus'] == 'deployed'}


def validate_deployable_location(city_catalog, kind, facility_id, *, deployed_gnb_ids=None):
    """Accept only a catalog facility of the right tier; gNB also must be undeployed.

    `deployed_gnb_ids` is the observed set of deployed gNB facility ids (the
    static catalog carries no deployment flag). None means unknown: a gNB
    location is then refused rather than assumed free. Ids match exactly:
    case and whitespace variants are not facilities.
    """
    def refuse(code, tier=None):
        return LocationCheck(False, code, facility_id if isinstance(facility_id, str) else None, tier)
    if kind not in WORKLOAD_KINDS:
        return refuse(UNSUPPORTED_KIND)
    if (not isinstance(facility_id, str) or not facility_id.strip()
            or len(facility_id) > MAX_FACILITY_ID_LENGTH):
        return refuse(INVALID_ID)
    facilities = catalog_facilities(city_catalog)
    tier = facilities.get(facility_id)
    # Workload names (e.g. gnb-declared-<hash>, gnb-embb) are not facility ids, even if a catalog row repeats one.
    if tier is None or facility_id.startswith(DECLARED_WORKLOAD_PREFIX):
        return refuse(NOT_IN_CATALOG)
    if kind == 'gnb':
        if tier != 'gnb':
            return refuse(KIND_MISMATCH, tier)
        gnb_ids = {fid for fid, t in facilities.items() if t == 'gnb'}
        if deployed_gnb_ids is None or not set(deployed_gnb_ids) <= gnb_ids:
            # An id outside the catalog's gNB facilities (a workload name) makes the deployed set unreadable.
            return refuse(GNB_STATE_UNKNOWN, tier)
        if facility_id in deployed_gnb_ids:
            return refuse(GNB_ALREADY_DEPLOYED, tier)
    elif tier not in UPF_TIERS:
        return refuse(KIND_MISMATCH, tier)
    return LocationCheck(True, OK, facility_id, tier)


def context_check(context, kind, facility_id):
    """validate_deployable_location over a city decision context (cityDefinition + placementOptions)."""
    context = context if isinstance(context, dict) else {}
    placement = (context.get('derivedViews') or {}).get('placementOptions')
    return validate_deployable_location(context.get('cityDefinition') or {}, kind, facility_id,
        deployed_gnb_ids=deployed_gnb_ids(placement))


def plan_location_refusals(actions, targets, context):
    """Reason strings ('location_rejected:<code>:<facility>') for every illegal deployment location.

    deploy_gnb locates at its target_id (which must equal parameters.facility_id);
    add_upf locates at parameters.facility_id, else at the grant's fixed facility_id.
    An add_upf without any facility pin has no AI-chosen location and is not judged here.
    """
    refusals = []
    for action in actions:
        parameters = action.parameters if isinstance(action.parameters, dict) else {}
        if action.kind == 'deploy_gnb':
            kind, facility = 'gnb', action.target_id
            if parameters.get('facility_id', facility) != facility:
                refusals.append(f'{LOCATION_REFUSAL_PREFIX}{PARAMETER_MISMATCH}:{facility}')
                continue
        elif action.kind == 'add_upf':
            policy = targets.get((action.kind, action.target_id))
            pinned = parameters.get('facility_id', (getattr(policy, 'fixed_parameters', None) or {}).get('facility_id'))
            if pinned is None:
                continue
            kind, facility = 'upf', pinned
        else:
            continue
        check = context_check(context, kind, facility)
        if not check.ok:
            refusals.append(f'{LOCATION_REFUSAL_PREFIX}{check.reason_code}:{facility}')
    return refusals
