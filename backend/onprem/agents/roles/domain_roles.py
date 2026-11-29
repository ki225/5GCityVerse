"""Define and execute bounded read-only tools for the domain agents."""
from copy import deepcopy
from dataclasses import dataclass

from backend.onprem.core.errors import ContractError


TOOL_CONTRACT_VERSION = 'cityverse.domain-read-tools/v1'


def _section(value, key):
    """A missing/null section has no readable fields; never synthesize facts."""
    result = value.get(key) if type(value) is dict else None
    return result if type(result) is dict else {}


def _selected(rows, refs, key):
    return [deepcopy(row) for row in rows if type(row) is dict
            and (not refs or row.get(key) in refs)] if type(rows) is list else None


def _demands(context, refs):
    return _selected(_section(context, 'observedCityState').get('serviceRealizations'), refs, 'demandId')


def capacity(context, refs):
    source = _section(_section(context, 'derivedViews'), 'resourceCarrying')
    return dict(sites=_selected(source.get('sites'), refs, 'siteId'),
        hosts=deepcopy(source.get('hosts')),
        nfs=_selected(source.get('nfs'), refs, 'siteRef'),
        accountingRule=source.get('accountingRule'),
        conflictingAccountRefs=deepcopy(source.get('conflictingAccountRefs')),
        capacityEvidence=deepcopy(_section(context, 'derivedViews').get('capacityEvidence')))


def deployment(context, refs):
    return dict(facilities=_selected(_section(context, 'cityDefinition').get('facilities'), refs, 'id'),
        capabilities=deepcopy(context.get('actionCapabilities')),
        hardConstraints=deepcopy(_section(context, 'cityIntent').get('hardConstraints')))


def quality(context, refs):
    return dict(evaluations=_selected(_section(context, 'observedCityState').get('serviceEvaluations'), refs, 'demandId'),
        demands=_selected(_section(context, 'cityIntent').get('serviceDemands'), refs, 'demandId'),
        qualityObjectives=_selected(_section(context, 'cityIntent').get('qualityObjectives'), refs, 'demandId'))


def relationships(context, refs):
    regions = _section(_section(context, 'derivedViews'), 'regionServiceDemand').get('rows')
    if type(regions) is list and refs:
        regions = [row for row in regions if set(row.get('demandIds', [])) & set(refs)]
    return dict(realizations=_demands(context, refs), regions=deepcopy(regions),
        regionDefinition=_section(_section(context, 'derivedViews'), 'regionServiceDemand').get('definition'))


def paths(context, refs):
    # Keep the full session census: it includes protected services outside the
    # selected demands. Never infer a path from UE coordinates or nearest site.
    observed = _section(context, 'observedCityState')
    return dict(realizations=_demands(context, refs), sessions=deepcopy(observed.get('sessions')),
        factValidity=deepcopy(observed.get('factValidity')),
        nfInstances=deepcopy(observed.get('nfInstances')))


def continuity(context, refs):
    observed = _section(context, 'observedCityState')
    return dict(evaluations=_selected(observed.get('serviceEvaluations'), refs, 'demandId'),
        capabilities=deepcopy(context.get('actionCapabilities')),
        protectedResources=deepcopy(_section(context, 'derivedViews').get('resourceCarrying')),
        hardConstraints=deepcopy(_section(context, 'cityIntent').get('hardConstraints')))


@dataclass(frozen=True)
class DomainReadTool:
    name: str
    description: str
    selector: str
    handler: object
    sources: tuple

    def definition(self):
        return dict(type='function', name=self.name, description=self.description, strict=True,
            parameters=dict(type='object', properties={self.selector: dict(type='array',
                items=dict(type='string', minLength=1, maxLength=256), maxItems=32)},
                required=[self.selector], additionalProperties=False))

    def invoke(self, arguments, *, context, binding, input_digest):
        if (type(arguments) is not dict or set(arguments) != {self.selector}
                or type(arguments[self.selector]) is not list or len(arguments[self.selector]) > 32
                or any(type(ref) is not str or not 1 <= len(ref) <= 256 for ref in arguments[self.selector])
                or len(set(arguments[self.selector])) != len(arguments[self.selector])):
            raise ContractError('discussion_invalid_tool_arguments')
        data = self.handler(deepcopy(context), arguments[self.selector])
        missing = [key for key, value in data.items() if value is None]
        identity_known = _section(context, 'dataQuality').get('identitiesConsistent') is True
        return dict(schemaVersion=TOOL_CONTRACT_VERSION, tool=self.name,
            inputDigest=input_digest, observationId=binding['observationId'],
            contextDigest=binding['contextDigest'], executionAllowed=False,
            status='unknown' if missing or not identity_known else 'available',
            reasonCodes=(['observation_missing'] if missing else []) +
                ([] if identity_known else ['observation_identity_unverified']),
            missingFields=missing, sourcePaths=list(self.sources), data=data,
            dataQuality=deepcopy(context.get('dataQuality')))


CAPACITY = DomainReadTool('inspect_capacity', 'Inspect shared host/site/NF capacity and evidence; null remains unknown.',
    'site_ids', capacity, ('$.derivedViews.resourceCarrying', '$.derivedViews.capacityEvidence'))
DEPLOYMENT = DomainReadTool('inspect_deployment_options', 'Inspect allowed sites and native capabilities; never grant authority.',
    'site_ids', deployment, ('$.cityDefinition.facilities', '$.actionCapabilities', '$.cityIntent.hardConstraints'))
QUALITY = DomainReadTool('inspect_service_quality', 'Inspect per-demand targets, measured quality and missing evidence.',
    'demand_ids', quality, ('$.observedCityState.serviceEvaluations', '$.cityIntent.qualityObjectives'))
RELATIONSHIPS = DomainReadTool('inspect_traffic_relationships', 'Inspect demand/UE/flow/path relations; coordinates are not serving-site proof.',
    'demand_ids', relationships, ('$.observedCityState.serviceRealizations', '$.derivedViews.regionServiceDemand'))
PATHS = DomainReadTool('inspect_session_paths', 'Inspect session/UPF paths and NF incarnations, preserving protected services.',
    'demand_ids', paths, ('$.observedCityState.sessions', '$.observedCityState.nfInstances', '$.observedCityState.factValidity'))
CONTINUITY = DomainReadTool('inspect_continuity', 'Inspect continuity requirements, measured continuity and capability limits.',
    'demand_ids', continuity, ('$.observedCityState.serviceEvaluations', '$.actionCapabilities', '$.derivedViews.resourceCarrying'))

ROLE_CONTRACT_VERSION = 'cityverse.domain-agents/v2'


@dataclass(frozen=True)
class DomainAgent:
    name: str
    key: str
    role: str
    goal: str
    backstory: str
    tools: tuple
    allow_delegation: bool = False

    def to_dict(self):
        return dict(name=self.name, key=self.key, role=self.role, goal=self.goal,
            backstory=self.backstory, tools=[tool.definition() for tool in self.tools],
            allow_delegation=self.allow_delegation, contractVersion=ROLE_CONTRACT_VERSION)

    def instruction(self):
        return (f'Agent: {self.name}. Role: {self.role}. Goal: {self.goal}. '
                f'Backstory: {self.backstory}. '
                'Delegation is disabled: no delegation tool, peer spawning or authority transfer. '
                'Cross-domain consultation happens only through the coordinator phase barriers. ')

class DomainRoleRuntime:
    def __init__(self, *, context, binding, input_digest):
        self.context = deepcopy(context)
        self.binding = deepcopy(binding)
        self.input_digest = input_digest

    def run_role(self, definition, state):
        if state.get('role') != definition.key or definition.allow_delegation is not False:
            raise ContractError('discussion_invalid_role_runtime')
        registry = {tool.name: tool for tool in definition.tools}
        calls = state.get('calls')
        if type(calls) is not list or not 1 <= len(calls) <= 2:
            raise ContractError('discussion_invalid_tool_batch')
        ids = set()
        # Validate the entire requested batch before reading. A role can never
        # select another domain's tools, delegation, or any execution function.
        for call in calls:
            if (type(call) is not dict or set(call) != {'id', 'name', 'arguments'}
                    or type(call['id']) is not str or not call['id'] or call['id'] in ids
                    or call['name'] not in registry):
                raise ContractError('discussion_tool_not_allowed')
            ids.add(call['id'])
        return [dict(callId=call['id'], tool=call['name'], result=registry[call['name']].invoke(
            call['arguments'], context=self.context, binding=self.binding, input_digest=self.input_digest))
            for call in calls]
