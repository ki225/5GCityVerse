# Pure durable bootstrap continuation and maintenance read-cut contracts.
# No file, model, native, repository or orchestration dependencies.
from dataclasses import dataclass
import hashlib
import json
import re

import msgspec

from backend.onprem.core.json_codec import canonical_sha256


def _document_digest(value):
    """Keep the historical typed-value hash without loading city composition."""
    return canonical_sha256(msgspec.to_builtins(value))


def require(value, reason):
    if not value:
        raise ValueError(reason)

def resident_profile_transition(previous, current):
    """Permit staging a scenario-profile change with the resident contract intact."""
    mutable = {'configDigest', 'configRevision', 'digest', 'profilePins'}
    if (not isinstance(previous, dict) or not isinstance(current, dict)
            or set(previous) != set(current) or not mutable <= set(previous)
            or not previous.get('residents') or previous['digest'] == current['digest']
            or any(previous[k] != current[k] for k in previous.keys() - mutable)):
        return False
    allowed = {'identity', 'applications', 'application', 'application-execution', 'traffic', 'admission', 'startup'}
    old, new = previous['profilePins'], current['profilePins']
    if all(previous[k] == current[k] for k in previous if k != 'digest'):
        # The separate operational delta and per-object native closure still
        # validate changes to artifacts outside the resident/city definition.
        return True
    return (old != new and previous['configRevision'] != current['configRevision']
            and previous['configDigest'] != current['configDigest']
            and [p for p in old if p['kind'] not in allowed] ==
                [p for p in new if p['kind'] not in allowed])






def validate_continuation_history(history):
    """Validate immutable configuration transitions; code revisions grant nothing."""
    require(type(history) is list, 'Continuation history must be a list')
    origin = None
    for index, entry in enumerate(history):
        require(type(entry) is dict and set(entry) == {'approvalDigest','document','bindingRevision'},
                'Continuation history entry incomplete')
        document = BootstrapContinuation.from_document(entry['document'], expected_digest=entry['approvalDigest']).document()
        require(type(entry['bindingRevision']) is int and entry['bindingRevision'] == index+1,
                'Continuation history revision differs')
        if index == 0:
            require(document['previousDigest'] == document['executionDigest'], 'Continuation history origin differs')
            origin = document['executionDigest']
        else:
            require(document['previousBinding'] == history[index-1]['document']['currentBinding'],
                    'Continuation history binding chain differs')
        require(document['executionDigest'] == origin, 'Continuation history execution identity differs')
    return history[-1]['document'] if history else None


@dataclass(frozen=True)
class BootstrapContinuation:
    """Pinned approval for one closed transition, not a configurable owner alias.

    The repository supplies the execution anchor from its durable history. This
    value alone never authorizes native dispatch or changes a commission digest.
    """
    document_json: bytes
    approval_digest: str

    @classmethod
    def from_document(cls, document, *, expected_digest):
        result = cls(msgspec.json.encode(document), expected_digest)
        result.document()
        return result

    def document(self):
        value = json.loads(self.document_json)
        fields = {'schemaVersion', 'previousDigest', 'currentDigest', 'executionDigest',
                  'previousBinding', 'currentBinding', 'expectedCommands', 'preservedClaims',
                  'scope', 'parentPlans', 'rosterDigest',
                  'sourcePins', 'expectedRevisions'}
        optional = {'operationalRevision','configRevisionPins'}
        require(type(value) is dict and fields <= set(value) and not set(value)-fields-optional
                and value['schemaVersion'] == 'cityverse.bootstrap-continuation/v2'
                and _document_digest(value) == self.approval_digest, 'Continuation approval digest or fields differ')
        for name in ('previousDigest', 'currentDigest', 'executionDigest', 'rosterDigest'):
            require(type(value[name]) is str and re.fullmatch('[0-9a-f]{64}', value[name]),
                    'Continuation digest invalid')
        require(all(type(value[key]) is dict and value[key].get('digest') == value[field]
                    for key,field in (('previousBinding','previousDigest'),('currentBinding','currentDigest'))),
                'Continuation binding digest differs')
        require(value['previousDigest'] != value['currentDigest'], 'Continuation must name a new authority')
        continuation_document_inputs(value)
        require(type(value['expectedRevisions']) is dict and set(value['expectedRevisions']) ==
                {'populationRevision', 'allocationRevision', 'bindingRevision'}
                and all(type(v) is int and v >= 0 for v in value['expectedRevisions'].values()),
                'Continuation exact revisions required')
        return value


    def inspect(self, *, previous_binding, current_binding, execution_digest, commands,
                claims, scope, roster_digest, revisions, now, history=None):
        value = self.document()
        require(value['previousBinding'] == previous_binding and value['currentBinding'] == current_binding
                and previous_binding['digest'] == value['previousDigest']
                and current_binding['digest'] == value['currentDigest']
                and value['executionDigest'] == execution_digest, 'Continuation binding or execution anchor differs')
        require(value['rosterDigest'] == roster_digest and value['expectedRevisions'] == revisions,
                'Continuation roster or revision differs')
        for field in ('cityId', 'identityMappingVersion', 'residents'):
            require(previous_binding[field] == current_binding[field], 'Continuation changes resident identity or entitlement')
        if 'operationalRevision' not in value:
            require(previous_binding['registrationProfileDigest'] == current_binding['registrationProfileDigest'],
                    'Continuation changes registration authority without explicit operational revision')
        require(type(scope) is dict and set(scope) == {'context', 'namespace', 'nodeUid', 'clusterUid', 'namespaceUid'}
                and all(type(v) is str and bool(v) for v in scope.values()) and scope == value['scope'],
                'Continuation native scope differs')
        require(type(commands) is dict and commands == value['expectedCommands']
                and all(k.startswith(('core:', 'ran:')) for k in commands), 'Continuation parent command cut differs')
        require(type(claims) in (list, tuple) and bool(claims)
                and type(value['preservedClaims']) is list and len(claims) == len(value['preservedClaims']),
                'Continuation complete settled claim cut required')
        pins = value['preservedClaims']
        require(all(type(p) is dict and set(p) == {'id', 'claimDigest'} for p in pins), 'Continuation claim pins invalid')
        expected = {p['id']: p['claimDigest'] for p in pins}
        require(len(expected) == len(pins) and len({c['id'] for c in claims}) == len(claims)
                and {c['id']: _document_digest(c) for c in claims} == expected, 'Continuation preserved claim cut changed')
        targets, by_parent = set(), {}
        for claim in claims:
            request = claim['payload']['request']; manifest = request['manifest']
            kind, name = manifest['kind'], manifest['metadata']['name']
            operation = claim['operation_id']
            parent = operation.removeprefix(execution_digest + ':')
            if parent.startswith('ue:') and resident_profile_transition(previous_binding, current_binding):
                resident = parent[3:]
                labels = manifest['metadata'].get('labels', {})
                identifier = 'bootstrap-ue-' + hashlib.sha256(operation.encode()).hexdigest()[:40]
                target = '/'.join((scope['context'], scope['namespace'], kind, name))
                require(claim['status'] == 'committed' and kind == 'Pod'
                        and operation == execution_digest + ':' + parent
                        and claim['owner_kind'] == 'bootstrap' and claim['owner_ref'] == execution_digest
                        and resident in {r['citizen_id'] for r in current_binding['residents']}
                        and claim['id'] == labels.get('cityverse.io/deployment-claim') == identifier
                        and labels.get('cityverse.io/deployment-owner') == 'bootstrap'
                        and manifest['metadata']['namespace'] == scope['namespace']
                        and claim['target_key'] == target and target not in targets
                        and request['node_uid'] == scope['nodeUid']
                        and request['request_digest'] == 'sha256:' + _document_digest(manifest)
                        and (claim['cpu_millicores'], claim['memory_bytes']) ==
                            (request['cpu_millicores'], request['memory_bytes']),
                        'Continuation resident ownership or accounting differs')
                targets.add(target)
                continue
            identifier = 'bootstrap-' + hashlib.sha256((operation + ':' + kind + ':' + name).encode()).hexdigest()[:40]
            target = '/'.join((scope['context'], scope['namespace'], kind, name))
            require(claim['status'] == 'committed' and claim['owner_kind'] == 'bootstrap'
                    and claim['owner_ref'] == execution_digest and operation == execution_digest + ':' + parent
                    and parent.startswith(('core:', 'ran:')) and parent in commands
                    and claim['id'] == identifier and claim['target_key'] == target and target not in targets
                    and manifest['metadata']['namespace'] == scope['namespace']
                    and request['node_uid'] == scope['nodeUid']
                    and request['request_digest'] == 'sha256:' + _document_digest(manifest)
                    and (claim['cpu_millicores'], claim['memory_bytes']) ==
                        (request['cpu_millicores'], request['memory_bytes']),
                    'Continuation claim ownership, identity or accounting differs')
            targets.add(target); by_parent.setdefault(parent, set()).add(claim['id'])
        plans = value['parentPlans']
        require(type(plans) is dict and set(commands) <= set(plans), 'Continuation parent bridge incomplete')
        for parent, bridge in plans.items():
            require(type(parent) is str and parent.startswith(('core:', 'ran:'))
                    and type(bridge) is dict and set(bridge) ==
                        {'previous', 'current', 'previousCommandDigest', 'preservedClaimIds', 'unsentChildren'},
                    'Continuation parent bridge fields invalid')
            for plan in (bridge['current'], bridge['previous']):
                require(plan is None or type(plan) is dict and set(plan) ==
                    {'deploymentPlanSha256', 'renderedManifestSha256'} and all(type(v) is str and
                    re.fullmatch('[0-9a-f]{64}', v) for v in plan.values()), 'Continuation parent plan pins invalid')
            require(bridge['current'] is not None and type(bridge['preservedClaimIds']) is list
                    and len(set(bridge['preservedClaimIds'])) == len(bridge['preservedClaimIds'])
                    and set(bridge['preservedClaimIds']) == by_parent.get(parent, set()),
                    'Continuation parent claim closure differs')
            command = commands.get(parent)
            require((command is None and bridge['previous'] is None and bridge['previousCommandDigest'] is None)
                    or (command is not None and bridge['previous'] is not None
                        and bridge['previousCommandDigest'] == _document_digest(command)
                        and command['operationId'] == execution_digest + ':' + parent
                        and all(command.get(k) == v for k, v in bridge['previous'].items())),
                    'Continuation historical parent receipt differs')
            require(type(bridge['unsentChildren']) is list, 'Continuation explicit unsent children required')
            for child in bridge['unsentChildren']:
                require(type(child) is dict and set(child) == {'kind', 'name', 'targetKey', 'requestDigest'}
                        and child['targetKey'] == '/'.join((scope['context'], scope['namespace'], child['kind'], child['name']))
                        and child['targetKey'] not in targets
                        and type(child['requestDigest']) is str and re.fullmatch('sha256:[0-9a-f]{64}', child['requestDigest']),
                        'Continuation unsent child identity conflicts')
                targets.add(child['targetKey'])
        return value


@dataclass(frozen=True)
class BootstrapMaintenanceCut:
    """Exact pre-CAS read cut; not runtime authority and never a boolean bypass."""
    approval_digest: str
    previous_binding_json: bytes
    current_binding_json: bytes
    commands_json: bytes
    claim_ids: tuple[str, ...]
    approved_delta_digest: str
    input_pins_json: bytes
    journal_revisions: tuple[tuple[str, str], ...]

    @classmethod
    def capture(cls, approval, journals):
        value = approval.document()
        return cls(approval.approval_digest, msgspec.json.encode(value['previousBinding']),
            msgspec.json.encode(value['currentBinding']), msgspec.json.encode(value['expectedCommands']),
            tuple(sorted(pin['id'] for pin in value['preservedClaims'])),
            _document_digest(value.get('operationalRevision', {'previousBinding':value['previousBinding'],
                                                   'currentBinding':value['currentBinding']})),
            msgspec.json.encode(continuation_document_inputs(value)), tuple(sorted((k,v['revision']) for k,v in journals.items())))

    def validate(self, commission, journals):
        from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
        execution = commission.execution
        require(execution is not None and set(journals) == CAPACITY_JOURNAL_SOURCES,
                'Maintenance complete execution and six sources required')
        expected = type(self).capture(execution.approval, journals)
        require(self == expected, 'Maintenance approval or complete read cut differs')
        value = execution.approval.document()
        seeds = journals['resident-population']['tables']['city_population_seed']
        require(len(seeds) == 1 and seeds[0]['bootstrap_binding'] == value['previousBinding']
                and seeds[0]['bootstrap_commands'] == value['expectedCommands']
                and (seeds[0]['bootstrap_phase'] == 'infrastructure'
                     or (seeds[0]['bootstrap_phase'] in {'bound', 'full'}
                         and resident_profile_transition(value['previousBinding'], value['currentBinding']))),
                'Maintenance requires exact original binding and command cut')
        claims = journals['city-allocations']['deployment_claims']
        require(tuple(sorted(c['id'] for c in claims)) == self.claim_ids
                and all(c['status'] == 'committed' for c in claims),
                'Maintenance original settled claim set differs')


def continuation_document_inputs(document):
    """Historical sourcePins may contain code metadata; only inputs are operative."""
    pins = document['sourcePins']
    require(type(pins) is dict and all(type(pins.get(k)) is str and re.fullmatch('[0-9a-f]{64}',pins[k])
            for k in ('deploymentRoot','commissionFile')), 'Continuation input pins required')
    return {k:pins[k] for k in ('deploymentRoot','commissionFile')}
