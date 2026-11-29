"""Read-only proof that this demand's policies were restored, preserving its PDUs.

All readers are private composition ports. No dispatch, deletion, rollback, or
claim release is available here. A digest names independently re-readable native
state and its durable command lineage; a journal status alone is never proof.
"""
from __future__ import annotations

from backend.onprem.core.time_codec import NO_SKEW_WINDOW, is_fresh
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import math
import json
import re
import time

from backend.onprem.domain.intents.action_contracts import QER_IDENTITY_FIELDS
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.core.time_codec import instant


@dataclass(frozen=True)
class CityReleaseSessionCohort:
    """Private release-only native census, never a published serving snapshot."""
    native_command_id: str
    operation_id: str
    principal_id: str
    allocation_id: str
    demand_id: str
    round_id: str
    request_id: str
    expected_round_sequence: int
    generation: int
    observed_at: datetime
    sessions: tuple[dict, ...]


class CityPolicyReleaseReader:
    SOURCE = 'native-city-policy-release/v1'

    def __init__(self, *, command_authority_reader, scenario_operations, operation_reader,
                 qos_state, current_policy, round_reader, af_inventory_reader, clock=time.time):
        ports = (command_authority_reader, scenario_operations, operation_reader,
                 qos_state, current_policy, round_reader, af_inventory_reader, clock)
        if not all(callable(port) for port in ports):
            raise ValueError('Complete read-only city policy evidence ports required')
        self.command_authority_reader = command_authority_reader
        self.scenario_operations, self.operation_reader = scenario_operations, operation_reader
        self.qos_state, self.current_policy = qos_state, current_policy
        self.round_reader, self.af_inventory_reader, self.clock = round_reader, af_inventory_reader, clock

    def _fresh(self, value):
        if isinstance(value, datetime):
            stamp = instant(value).timestamp()
        elif type(value) in (int, float) and math.isfinite(value):
            stamp = value
        else:
            raise ValueError('Native policy source timestamp missing')
        if not is_fresh(stamp, self.clock(), NO_SKEW_WINDOW):
            raise ValueError('Native policy source timestamp stale or future')
        return stamp

    def _authority(self, snapshot, authority):
        if not isinstance(authority, dict):
            raise ValueError('Original release command authority required')
        original = self.command_authority_reader(authority['native_command_id'])
        if original != authority:
            raise ValueError('Original policy release command changed')
        # This port cannot dispatch writes. Recovery may observe an already
        # restored original command after its write-admission deadline.
        instant(original['deadline_at'])
        if (snapshot.get('stage') != 'cleaning' or snapshot.get('allocationMode') != 'continuous'
                or snapshot.get('sequence') != original['expected_round_sequence']
                or any(snapshot.get(public) != original[private] for public, private in (
                    ('roundId','round_id'),('allocationId','allocation_id'),('demandId','demand_id')))
                or not snapshot.get('requestId') or type(snapshot.get('generation')) is not int):
            raise ValueError('Exact city policy release round changed')
        markers = [row for row in snapshot.get('actions', ())
                   if isinstance(row, dict) and row.get('kind') == 'demand_traffic_drain_requested']
        if (len(markers) != 1 or markers[0].get('commandKey') != original['idempotency_key']
                or markers[0].get('schema') != 'cityverse.demand-traffic-drain/v1'
                or any(markers[0].get(key) != snapshot.get(key) for key in
                    ('roundId','requestId','allocationId','demandId','generation'))):
            raise ValueError('Original demand drain fence missing')
        if self.round_reader(original['round_id']) != snapshot:
            raise ValueError('Durable policy release snapshot changed')
        return original

    def _operations(self, snapshot, authority):
        index = self.scenario_operations(snapshot['roundId'], snapshot['requestId'])
        if not isinstance(index, list) or len(index) > 10000:
            raise ValueError('Complete bounded scenario operation census required')
        ids = [row['operation_id'] for row in index]
        if len(set(ids)) != len(ids):
            raise ValueError('Scenario operation lineage is ambiguous')
        operations = []
        pending = ('pending','recovery_required','pending_action','pending_release',
            'pending_restoration','pending_native_write','pending_traffic_start',
            'pending_traffic_release','pending_qos_removal','pending_session_preparation')
        for row in index:
            operation = self.operation_reader(row['operation_id'], authority['principal_id'])
            if (not isinstance(operation, dict)
                    or any(operation.get(field) != row.get(field) for field in
                        ('operation_id','intent_id','revision','kind','status','stage'))
                    or operation.get('status') != 'completed'
                    or any(operation.get(field) for field in pending)):
                raise ValueError('Scenario policy operation remains unresolved')
            binding = operation.get('scenario_binding')
            if binding is not None:
                if binding.get('roundId') != snapshot['roundId']:
                    raise ValueError('Scenario policy operation has foreign binding')
                if binding.get('requestId', snapshot['requestId']) != snapshot['requestId']:
                    raise ValueError('Scenario policy request changed')
            elif operation.get('expected_traffic_request_id') != snapshot['requestId']:
                raise ValueError('Scenario policy operation has no durable lineage')
            operations.append(operation)
        latest = {}
        for operation in operations:
            latest[operation['intent_id']] = operation
        if any(op.get('kind') != 'release' or op.get('scenario_detached') is not True
               for op in latest.values()):
            raise ValueError('Scenario intent has not completed policy release and detach')
        return operations

    @staticmethod
    def _row_state(row):
        if (not isinstance(row, dict) or any(row.get(field) in (None, '') for field in QER_IDENTITY_FIELDS)
                or not isinstance(row.get('qers'), list) or not row['qers'] or not row.get('version')):
            raise ValueError('Complete exact native QER state required')
        return {field: deepcopy(row.get(field)) for field in
                (*QER_IDENTITY_FIELDS, 'qers', 'owner_id', 'operation_id')}

    def _restored_baselines(self, operations, keys):
        """The first before-image and final restored receipt cover the complete chain."""
        ids = {row['operation_id'] for row in operations}
        intents = {row['intent_id'] for row in operations}
        baselines, changed, terminal = {}, {}, {}
        owners = set(intents)
        for operation in operations:
            # A non-QER resource action needs a different independent verifier.
            for action in (operation.get('plan') or {}).get('actions', ()):
                if action.get('action') not in (None, 'update_qos'):
                    raise ValueError('Unsupported scenario policy action requires native proof')
            for field in ('receipts','released','policy_released','compensation'):
                values = operation.get(field, ())
                if not isinstance(values, (list, tuple)):
                    raise ValueError('Malformed policy receipt census')
                for receipt in values:
                    request = receipt.get('request', {})
                    if request.get('action') != 'update_qos':
                        raise ValueError('Non-QER action lacks commissioned release proof')
                    owner, op_id = request.get('owner_id'), request.get('operation_id')
                    if (op_id not in ids or not isinstance(owner, str)
                            or (owner not in intents and not owner.startswith('policy:'))):
                        raise ValueError('Policy receipt is outside original operation lineage')
                    owners.add(owner)
                    selected = request.get('session_keys')
                    before = receipt.get('before', {}).get('sessions')
                    if (not isinstance(selected, (list, tuple)) or not selected
                            or len(set(selected)) != len(selected) or not set(selected) <= keys
                            or not isinstance(before, dict) or set(before) != set(selected)):
                        raise ValueError('Policy receipt does not cover exact demand sessions')
                    for key in selected:
                        baseline = self._row_state(before[key])
                        if baseline['session_key'] != key:
                            raise ValueError('Policy before-image session identity changed')
                        baselines.setdefault(key, baseline)
                        identity = (request['action'],request['target_id'],owner,op_id,tuple(selected))
                        if field == 'receipts' and receipt.get('state') not in ('released','compensated'):
                            changed[key] = identity
                        if receipt.get('state') in ('released','compensated'):
                            terminal[key] = (identity, baseline)
        for key, last_identity in changed.items():
            if key not in terminal or terminal[key][0] != last_identity or terminal[key][1] != baselines[key]:
                raise ValueError('Original policy chain lacks its exact final baseline restoration')
        return baselines, intents, owners

    def _claims(self, keys, intents):
        # intent_id additionally retrieves claims outside the supplied cohort.
        values = [self.qos_state(tuple(sorted(keys)))]
        values.extend(self.qos_state(tuple(sorted(keys)), intent_id=intent_id) for intent_id in sorted(intents))
        for claims, effective in values:
            if not isinstance(claims, list) or not isinstance(effective, dict):
                raise ValueError('Complete durable QoS claim census unavailable')
            if any(row.get('claim', {}).get('intent_id') in intents for row in claims):
                raise ValueError('Released scenario intent retains a QoS claim')
        return values

    def _af(self):
        value = self.af_inventory_reader()
        if (not isinstance(value, dict) or value.get('source') != 'registered-af-policy-journals/v1'
                or value.get('complete') is not True or not isinstance(value.get('journals'), list)
                or not value['journals'] or not isinstance(value.get('records'), list)
                or not isinstance(value.get('manifest_digest'), str)):
            raise ValueError('Complete registered AF journal census unavailable')
        journals = value['journals']
        if (len({row.get('identity') for row in journals}) != len(journals)
                or any(not row.get('identity') or not row.get('digest')
                       or type(row.get('record_count')) is not int or row['record_count'] < 0 for row in journals)
                or sum(row['record_count'] for row in journals) != len(value['records'])):
            raise ValueError('Registered AF journal census is incomplete')
        stamp = self._fresh(value['observed_at'])
        if value['records']:
            # Even released history needs a commissioned exact-URI native reader.
            # This initial baseline slice does not claim that unused capability.
            raise ValueError('AF records require exact URI native absence; not commissioned')
        return {key:deepcopy(value[key]) for key in ('manifest_digest','journals','records')}, stamp

    def _cohort(self, snapshot, authority, retained_sessions):
        rows = snapshot.get('perSession')
        cohort_at = None
        if retained_sessions is not None:
            cohort = retained_sessions
            if rows is not None and not isinstance(rows,list):
                raise ValueError('Published session evidence has malformed type')
            if rows:
                raise ValueError('Release-only fallback cannot replace published session evidence')
            if type(cohort) is not CityReleaseSessionCohort or any(
                    getattr(cohort, name) != authority[name] for name in (
                    'native_command_id','operation_id','principal_id','allocation_id',
                    'demand_id','round_id','expected_round_sequence')):
                raise ValueError('Release-only cohort original command changed')
            cohort = replace(cohort, sessions=deepcopy(cohort.sessions))
            if (cohort.request_id != snapshot['requestId']
                    or type(cohort.generation) is not int or cohort.generation != snapshot['generation']
                    or type(cohort.expected_round_sequence) is not int
                    or not isinstance(cohort.observed_at, datetime)
                    or type(cohort.sessions) is not tuple or not cohort.sessions
                    or len(cohort.sessions) > 2000):
                raise ValueError('Release-only cohort generation or bounded membership changed')
            cohort_at = self._fresh(cohort.observed_at)
            fixed = snapshot.get('fixedPopulation') or {}
            allocations = fixed.get('allocations')
            if (fixed.get('owner') != snapshot['requestId']
                    or not isinstance(allocations,list) or not allocations):
                raise ValueError('Original fixed resident roster required for release-only cohort')
            roster = {row.get('deviceId'):row for row in allocations if isinstance(row,dict)}
            if (None in roster or len(roster) != len(allocations)
                    or any(not isinstance(row,dict) for row in cohort.sessions)
                    or {row.get('deviceId') for row in cohort.sessions} != set(roster)):
                raise ValueError('Release-only cohort does not cover exact original resident roster')
            for row in cohort.sessions:
                resident = roster[row['deviceId']]
                if (row.get('supi') != resident.get('supi') or not resident.get('supi')
                        or row.get('generation') != cohort.generation
                        or not row.get('podUid') or not row.get('containerId')
                        or not row.get('sessionKey')):
                    raise ValueError('Release-only resident native incarnation changed')
                decoded = json.loads(row['sessionKey'])
                if (not isinstance(decoded,list) or len(decoded) != 4
                        or decoded[0] != resident.get('networkScope')
                        or decoded[1] != resident['supi']):
                    raise ValueError('Release-only resident network identity changed')
            # Keep the original durable snapshot untouched. This separate
            # census authorizes readback only, never serving/publication.
            rows = deepcopy(list(cohort.sessions))
        if not isinstance(rows, list) or not rows or len(rows) > 2000:
            raise ValueError('Complete retained native session cohort required')
        return rows, cohort_at

    def read(self, snapshot, authority, *, retained_sessions=None):
        original = self._authority(snapshot, authority)
        rows, cohort_at = self._cohort(snapshot, original, retained_sessions)
        by_key = {row.get('sessionKey'): row for row in rows}
        if None in by_key or len(by_key) != len(rows):
            raise ValueError('Retained session cohort is ambiguous')
        keys = set(by_key)
        operations = self._operations(snapshot, original)
        baselines, intents, owners = self._restored_baselines(operations, keys)
        if any(action.get('kind') == 'policy_plan' and action.get('applied') for action in snapshot['actions']):
            raise ValueError('Legacy AF policy plan lacks exact URI native release proof')
        claims = self._claims(keys, intents)
        af, af_at = self._af()
        native = self.current_policy(tuple(sorted(keys)))
        if (not isinstance(native, dict) or native.get('source') != 'native-upf-qer'
                or not isinstance(native.get('sessions'), dict) or set(native['sessions']) != keys
                or not native.get('version') or set(native.get('session_versions', {})) != keys):
            raise ValueError('Fresh complete native QER cohort required')
        native_at = self._fresh(native['observed_at'])
        sessions = {}
        for key, row in native['sessions'].items():
            state = self._row_state(row)
            frozen = by_key[key]
            if any(str(state[name]) != str(frozen.get(name)) for name in
                   ('supi','sessionId','establishedEpoch','smContextRef','pfcpSeid','upfEpoch','dnn')):
                raise ValueError('Native policy session incarnation changed')
            if state['session_key'] != key:
                raise ValueError('Native policy session key changed')
            decoded = json.loads(key)
            if (not isinstance(decoded, list) or len(decoded) != 4
                    or state['networkScope'] != decoded[0]
                    or frozen.get('networkScope', decoded[0]) != decoded[0]):
                raise ValueError('Native policy session network scope changed')
            snssai = re.fullmatch(r'([1-9][0-9]{0,2})-([0-9a-f]{6})', str(frozen.get('snssai')))
            if (snssai is None or int(snssai[1]) > 255
                    or type(state['sst']) is not int or state['sst'] != int(snssai[1])
                    or state['sd'] not in (snssai[2], int(snssai[2],16))
                    or frozen.get('sst',int(snssai[1])) != int(snssai[1])
                    or frozen.get('sd',snssai[2]) not in (snssai[2],int(snssai[2],16))):
                raise ValueError('Native policy session slice changed')
            expected = baselines.get(key)
            if expected is not None:
                if state != expected:
                    raise ValueError('Native QER does not match exact original before-image')
            elif state['owner_id'] not in (None, '') or state['operation_id'] not in (None, ''):
                raise ValueError('Native session retains unaccounted policy ownership')
            if state['owner_id'] in owners or state['operation_id'] in {op['operation_id'] for op in operations}:
                raise ValueError('Native policy still belongs to this demand operation')
            sessions[key] = dict(state, version=row['version'], readback_version=native['session_versions'][key])
        # Closing reads prevent a claimed empty set from racing a new attachment.
        if self._operations(snapshot, original) != operations or self._claims(keys, intents) != claims:
            raise ValueError('Policy operation or QoS claims changed during readback')
        closing_af, closing_af_at = self._af()
        if closing_af != af:
            raise ValueError('AF journal census changed during native readback')
        self._authority(snapshot, original)
        stamps = (native_at, af_at, closing_af_at) + (() if cohort_at is None else (cohort_at,))
        for stamp in stamps:
            self._fresh(stamp)
        scope = {key:original[key] for key in ('native_command_id','operation_id','principal_id',
            'round_id','allocation_id','demand_id','expected_round_sequence')}
        scope.update(request_id=snapshot['requestId'],generation=snapshot['generation'])
        lineage = [{key:value for key,value in op.items() if key not in ('created_at','updated_at')} for op in operations]
        lineage_ref = digest({'scope':scope,'operations':lineage,'claims':claims})
        qer_ref = digest({'scope':scope,'sessions':sessions,'baselines':baselines})
        af_ref = digest({'scope':scope,'census':af})
        return dict(source=self.SOURCE, complete=True, **scope,
            evidence_ref=digest({'scope':scope,'lineage_ref':lineage_ref,'qer_ref':qer_ref,'af_ref':af_ref}),
            lineage_ref=lineage_ref,qer_ref=qer_ref,af_ref=af_ref,lineage=lineage,sessions=sessions,af=af,
            observed_at=datetime.fromtimestamp(min(stamps),timezone.utc))
