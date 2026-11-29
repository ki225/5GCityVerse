"""Compiler boundary spelling resolution against this validated demand only.

No session is classified here. Native current-generation geographic evidence
and exact selector matching remain mandatory at admission and live membership.
"""
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, is_fresh
from backend.onprem.domain.intents.contracts import compact_json_digest
from dataclasses import replace
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent, Objective


class CityObjectivesError(ContractError):
    DETAILS = {
        'CITY_OBJECTIVES_REQUIRED': 'Formal city control requires an explicit measurable SLA target',
        'CITY_OBJECTIVES_CONFLICT': 'All active city services must explicitly use the same SLA targets and evaluation',
        'CITY_OBJECTIVES_SCOPE_UNSUPPORTED': 'Formal city objectives require per-UE targets and building-bound demand',
        'CITY_OBJECTIVES_EVALUATION_UNSUPPORTED': 'Formal city objectives require complete five-second windows and full UE compliance',
        'CITY_OBJECTIVE_METRIC_UNAUTHORIZED': 'An explicit city SLA metric is not authorized for formal control',
    }

    def __init__(self, code):
        self.code, self.detail = code, self.DETAILS[code]
        super().__init__(code)


def city_objectives(body, allowed_metrics):
    """Project only explicit, representable typed targets; never offered load.

    A ServiceIntent has one selector shared by every Objective. Distinct
    per-profile guarantees and interval-compliance fractions are not expressible.
    The commissioned round provider measures complete five-second mean windows.
    """
    from decimal import Decimal
    from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
    resolved = ServiceRequirementCompiler.compile(body.get('serviceRequirements'), body,
                                                   traffic_mode=body.get('trafficMode'))
    if resolved['sliceObjectives'] or any(not group['sourceLocation'].get('buildingId')
                                          for group in body.get('demandGroups', ())):
        raise CityObjectivesError('CITY_OBJECTIVES_SCOPE_UNSUPPORTED')
    rows = list(resolved['services'].values())
    if not any(row['sla'] for row in rows):
        raise CityObjectivesError('CITY_OBJECTIVES_REQUIRED')
    if any(not row['sla'] for row in rows):
        raise CityObjectivesError('CITY_OBJECTIVES_CONFLICT')
    evaluation = dict(windowSeconds=5, sampleIntervalSeconds=5,
                      minTimeCompliance=1, minUeCompliance=1)
    if any(row['sla']['scope'] != 'per-ue' for row in rows):
        raise CityObjectivesError('CITY_OBJECTIVES_SCOPE_UNSUPPORTED')
    if any(row['evaluation'] != evaluation for row in rows):
        raise CityObjectivesError('CITY_OBJECTIVES_EVALUATION_UNSUPPORTED')
    if any(row['sla'] != rows[0]['sla'] for row in rows[1:]):
        raise CityObjectivesError('CITY_OBJECTIVES_CONFLICT')
    mappings = (
        ('minUplinkMbps', 'ul_throughput', 'bps', 'at_least', 1_000_000),
        ('minDownlinkMbps', 'dl_throughput', 'bps', 'at_least', 1_000_000),
        ('maxMeanRttMs', 'rtt', 'ms', 'at_most', 1),
        ('maxLossPercent', 'loss', 'percent', 'at_most', 1),
    )
    result = []
    for field, metric, unit, direction, factor in mappings:
        value = rows[0]['sla'].get(field)
        if value is None:
            continue
        if metric not in allowed_metrics:
            raise CityObjectivesError('CITY_OBJECTIVE_METRIC_UNAUTHORIZED')
        result.append(Objective(metric, float(Decimal(str(value)) * factor), unit,
            'mean', 'per_session', 5, 'user-request:structured-city-sla', direction))
    if not result:
        raise CityObjectivesError('CITY_OBJECTIVES_REQUIRED')
    return tuple(result)


def canonicalize_city_objectives(intent, body, allowed_metrics):
    if body is None:
        return intent
    if type(intent) is not ServiceIntent:
        raise ContractError('compiled_city_intent_type_invalid')
    if intent.selector.supis or intent.selector.applications or intent.selector.slice_ids:
        raise CityObjectivesError('CITY_OBJECTIVES_SCOPE_UNSUPPORTED')
    objectives = city_objectives(body, allowed_metrics)
    profiles = tuple(sorted({group['profileId'] for group in body['demandGroups']}))
    regions = tuple(sorted({'building:' + group['sourceLocation']['buildingId']
                            for group in body['demandGroups']}))
    return replace(intent, objectives=objectives,
                   selector=replace(intent.selector, service_types=profiles, regions=regions))


"""Bind AI observations to the current durable scenario population lease."""




"""Join owned scenario demand to commissioned placement workloads.

The scenario snapshot is the source of geography and native radio evidence;
the operator catalog only authorizes the UPF/application pair. Neither a model
nor a static catalog may invent current UE identities or a serving cell.
"""
from copy import deepcopy

from backend.onprem.domain.intents.contracts import IntentConflict


def placement_demands(snapshot, traffic, config, topology):
    spatial = snapshot.get('spatialDemand')
    if not isinstance(spatial, dict):
        raise ContractError('Current city traffic has no spatial demand evidence')
    receipt = traffic.get('receipt', {})
    if (traffic.get('native_restoration_complete') is True
            or snapshot.get('stage') in {'cleaning', 'completed'}
            or any(snapshot.get(k) != receipt.get(k) for k in ('requestId', 'roundId'))
            or (receipt.get('generation') is not None and snapshot.get('generation') != receipt['generation'])
            or type(snapshot.get('generation')) is not int):
        raise IntentConflict('Spatial demand does not belong to current intent traffic')
    if spatial.get('topologyRevision') != topology.get('radio_revision', topology['revision']):
        raise IntentConflict('Spatial demand topology changed; resolve a new scenario round')
    groups = snapshot.get('allocation', {}).get('demandGroups')
    if not isinstance(groups, list) or not groups:
        raise ContractError('Spatial demand groups are unavailable')
    bindings = spatial.get('actualBindings')
    if not isinstance(bindings, list) or not bindings:
        raise ContractError('Native spatial connectivity has not been verified')
    native = snapshot.get('connectivityEvidence', {}).get('spatialRan', {})
    if (native.get('source') not in {'native-free-ran-ue-context+reciprocal-ngap-sctp','native-ueransim-single-commissioned-gnb/v1','native-free-ran-ue-single-session/v2'}
            or native.get('generation') != snapshot['generation']
            or native.get('bindings') != bindings):
        raise ContractError('Native spatial attachment proof does not match the current generation')
    if native['source'] in {'native-ueransim-single-commissioned-gnb/v1','native-free-ran-ue-single-session/v2'}:
        from backend.onprem.domain.evidence.sessions import V2, session_rows
        from backend.onprem.core.time_codec import seconds
        import time
        rows=session_rows(snapshot)
        if (snapshot.get('schemaVersion')!=V2 or native.get('roundId')!=snapshot['roundId']
                or snapshot.get('spatialRan')!=native or {r['supi'] for r in rows}!={b.get('supi') for b in bindings}
                or any(b.get('source')!=native['source'] or b.get('pdr_far_gnb_verified') is not True
                    or not b.get('gnbN3Address') or not is_fresh(seconds(b.get('observedAt')), time.time(), EVIDENCE_WINDOW)
                    or not any(r['supi']==b.get('supi') and r.get('demandGroupId')==b.get('demandGroupId')
                        and r.get('servingCellId')==b.get('servingCellId') and r.get('proof',{}).get('spatialRan')==b for r in rows)
                    for b in bindings)):
            raise ContractError('Native device geographic forwarding proof does not match current sessions')
        if native['source']=='native-free-ran-ue-single-session/v2' and any(b.get('vendor')!='free-ran-ue'
                or not b.get('gnbIncarnation') or not b.get('amfIncarnation') or b.get('peer',{}).get('ngSetupState')!='CONNECTED' for b in bindings):
            raise ContractError('Native FreeRAN reciprocal attachment proof missing')
    assignments = config.get('service_bindings', {})
    if not isinstance(assignments, dict):
        raise ContractError('Invalid commissioned placement service bindings')
    cells = {r['cell_id'] for r in topology['cells'] if r['serving_enabled']}
    seen, demands = set(), []
    services = snapshot.get('resolvedRequirements', {}).get('services', {})
    from backend.onprem.domain.scenarios.workload import _PROFILES
    for group in groups:
        group_id, event = group['groupId'], group['profileId']
        rows = [r for r in bindings if r.get('demandGroupId') == group_id]
        if len(rows) != group['ueCount']:
            raise ContractError('Spatial native UE count differs from demand group')
        pair = (assignments.get(group['serviceId']) if 'serviceId' in group
                else assignments.get(group_id, assignments.get(event)))
        if not isinstance(pair, dict) or set(pair) != {'upf_workload_id', 'application_workload_id'}:
            raise ContractError('Missing commissioned workload pair for spatial demand ' + group_id)
        buckets = {}
        for row in rows:
            supi = row.get('supi')
            cell = row.get('servingCellId')
            if not supi or supi in seen or cell not in cells or not row.get('gnbId') or not row.get('gnbPodUid'):
                raise ContractError('Duplicate UE or uncommissioned native serving cell')
            seen.add(supi)
            buckets.setdefault(cell, []).append(row)
        service = services.get(event, {})
        ul = service.get('offeredUplinkKbpsPerUe', _PROFILES[event][1])
        dl = service.get('offeredDownlinkKbpsPerUe', _PROFILES[event][1])
        for cell, members in sorted(buckets.items()):
            count = len(members)
            demands.append(dict(group_id=group_id + ':' + cell, parent_group_id=group_id,
                serving_cell_id=cell, weight=count * (ul + dl) / 1000,
                requested_ue_count=count, requested_ul_mbps=count * ul / 1000,
                requested_dl_mbps=count * dl / 1000, weight_basis='requested_ul_plus_dl_mbps', **pair))
    if len(seen) != len(bindings):
        raise ContractError('Native spatial bindings include an unknown demand group')
    evidence = dict(round_id=snapshot['roundId'], generation=snapshot['generation'],
        request_id=snapshot['requestId'], topology_revision=topology['revision'],
        spatial_revision=compact_json_digest(spatial),
        native_binding_source=native['source'],
        native_bindings=deepcopy(bindings))
    if 'radio_revision' in topology:
        evidence['radio_topology_revision'] = topology['radio_revision']
    return demands, evidence


"""Geographic scope is separate from native NF/session service region."""
import re


def matches_regions(selected,native_region,spatial_regions=()):
    return not selected or bool(set(selected).intersection((native_region,*spatial_regions)))


def declared_regions(member):
    """Forecast only: member must come from an exact held/body bind_scenarios."""
    building=(member.get('sourceLocation') or {}).get('buildingId')
    if building is None:return ()
    if not isinstance(building,str) or re.fullmatch(r'[A-Za-z0-9_.:-]{1,100}',building) is None:
        raise ContractError('invalid_city_building_scope')
    return ('building:'+building,)


def classification_cohort(raw,generation,actual_rows,owners):
    """Select a round's exact resident lease after full fleet verification.

    A native fleet can contain idle residents. Only server-owned fixed demand
    authorizes a subset; ordinary rounds still require the whole native cohort.
    """
    keys={row['sessionKey'] for row in owners}
    if len(keys)!=len(owners) or not keys<=set(actual_rows):
        raise ContractError('classification_native_cohort_changed')
    if 'fixedPopulation' not in raw:
        if keys!=set(actual_rows):raise ContractError('classification_native_cohort_changed')
    else:
        from backend.onprem.domain.scenarios.demand import bind_scenarios
        allocated={row['device']['device_id']:row for row in generation['allocation']}
        devices={}
        for row in owners:
            stored=allocated.get(row['deviceId'])
            if stored is None or stored['supi']!=row['supi']:
                raise ContractError('classification_resident_identity_changed')
            devices[row['supi']]={'supi':row['supi'],'slice':stored['device']['access_slice']}
        bind_scenarios(raw.get('allocation') or {},list(devices.values()),fixed_population=raw['fixedPopulation'])
    return {key:actual_rows[key] for key in keys}


def verified_spatial_regions(raw,generation,actual,*,now,maximum_age):
    """Only after verified_device_state; repeat the exact geographic joins.

    No map label, request region or LLM field alone grants current membership.
    """
    body=raw.get('allocation') or {}
    if not body.get('demandGroups'):return {}
    from backend.onprem.domain.scenarios.demand import bind_scenarios
    from backend.onprem.domain.evidence.sessions import session_rows
    from backend.onprem.core.time_codec import seconds
    # Import the actual native observer constant, never guess a vendor marker.
    from backend.onprem.domain.evidence.identity import FREE_RAN_SOURCE as SOURCE
    source=SOURCE
    origin=raw.get('connectivityEvidence') or {}
    if (not raw.get('roundId') or origin.get('roundId')!=raw['roundId'] or origin.get('generation')!=raw.get('generation')
            or origin.get('source')!='native-ue-controller' or generation.get('generation')!=raw.get('generation')
            or actual.get('generation')!=raw['generation'] or actual.get('source')!=source):
        raise ContractError('spatial_session_owned_round_not_verified')
    allocated={r['supi']:r for r in generation['allocation']}
    rows=session_rows(raw)
    native=classification_cohort(raw,generation,{r['sessionKey']:r for r in session_rows(actual)},rows)
    selected={r['supi'] for r in rows}
    owners={r['supi']:r for r in bind_scenarios(body,[dict(supi=r['supi'],slice=r['device']['access_slice']) for r in generation['allocation'] if r['supi'] in selected],**({'fixed_population':raw['fixedPopulation']} if 'fixedPopulation' in raw else {}))}
    if len(allocated)!=len(generation['allocation']):
        raise ContractError('spatial_session_exact_cohort_required')
    result={}
    for row in rows:
        actual_row=native[row['sessionKey']];stored=allocated[row['supi']];owner=owners[row['supi']]
        access=stored.get('spatialAccess') or {};proof=actual_row.get('proof') or {};attachment=proof.get('spatialRan') or {}
        location=owner.get('sourceLocation');group=owner.get('demandGroupId')
        if (not location or not group or not access.get('gnbPodUid') or not access.get('gnbId') or not access.get('cellId')
                or stored.get('sourceLocation')!=location or access.get('groupId')!=group
                or any(r.get('sourceLocation')!=location or r.get('demandGroupId')!=group or r.get('servingCellId')!=access['cellId'] for r in (row,actual_row))
                or any(row.get(k)!=actual_row.get(k) for k in ('sessionKey','supi','deviceId','generation','podUid','containerId','processEpoch'))
                or proof.get('source')!=source or attachment.get('source')!=source
                or attachment.get('supi')!=row['supi'] or attachment.get('demandGroupId')!=group
                or attachment.get('gnbId')!=access['gnbId'] or attachment.get('servingCellId')!=access['cellId']
                or attachment.get('gnbPodUid')!=access['gnbPodUid'] or proof.get('gnbPodUid')!=access['gnbPodUid']
                or attachment.get('pdr_far_gnb_verified') is not True or not attachment.get('gnbIncarnation')
                or not attachment.get('amfIncarnation') or attachment.get('peer',{}).get('ngSetupState')!='CONNECTED'
                or not 0<=now-seconds(proof.get('observedAt'))<=maximum_age):
            raise ContractError('spatial_session_native_attachment_changed')
        result[row['sessionKey']]=declared_regions(owner)
    return result


"""All-member policy resolution; no experimental holdout allocation."""
from dataclasses import dataclass
from backend.onprem.domain.intents.contracts import SessionBinding, finite
from backend.onprem.domain.intents.contracts import matches_service_types


@dataclass(frozen=True, order=True)
class Member:
    session_token: str
    flow_id: str = ""


@dataclass(frozen=True)
class ServiceMembership:
    intent_id: str
    intent_revision: int
    members: tuple[Member, ...]
    rejected: tuple[tuple[str, str], ...] = ()


class MembershipResolver:
    def resolve(self, intent: ServiceIntent, sessions: tuple[SessionBinding, ...]) -> ServiceMembership:
        selector = intent.selector
        members, rejected, seen = [], [], set()
        for session in sessions:
            token = session.key.token
            if token in seen:
                raise ContractError("duplicate session identity")
            seen.add(token)
            if not matches_service_types(selector.service_types, session.service_type, session.service_profile_id):
                continue
            if not matches_regions(selector.regions,session.region,session.spatial_regions):
                continue
            if any(values and value not in values for values, value in ((selector.supis, session.key.supi), (selector.slice_ids, session.slice_instance_id))):
                continue
            if not selector.applications:
                members.append(Member(token))
                continue
            matching = [f for f in session.flows if f.application_id in selector.applications]
            if not matching:
                rejected.append((token, "application_classification_missing"))
            elif len(session.flows) > len(matching) and not all(f.separable for f in matching):
                rejected.append((token, "unsupported_granularity"))
            else:
                members.extend(Member(token, f.flow_id) for f in matching)
        return ServiceMembership(intent.intent_id, intent.revision, tuple(sorted(members)), tuple(sorted(rejected)))


@dataclass(frozen=True)
class ServicePolicy:
    intent_id: str
    policy_revision: int
    members: tuple[Member, ...]
    minimum_bps: float
    maximum_bps: float
    allocation_rule: str = "demand"

    def __post_init__(self):
        finite(self.minimum_bps, "minimum_bps")
        finite(self.maximum_bps, "maximum_bps")
        if self.minimum_bps > self.maximum_bps:
            raise ContractError("minimum exceeds maximum")
        if self.allocation_rule not in {"equal", "demand", "weighted"}:
            raise ContractError("unsupported allocation rule")
        if type(self.policy_revision) is not int or self.policy_revision < 1:
            raise ContractError("policy revision must be positive")
        object.__setattr__(self, "members", tuple(self.members))


@dataclass(frozen=True)
class EffectivePolicy:
    member: Member
    owners: tuple[tuple[str, int], ...]
    minimum_bps: float
    maximum_bps: float


class PolicyMerger:
    def merge(self, policies: tuple[ServicePolicy, ...]) -> tuple[EffectivePolicy, ...]:
        grouped = {}
        identities = set()
        for policy in policies:
            if policy.intent_id in identities:
                raise ContractError("multiple revisions of same intent")
            identities.add(policy.intent_id)
            for member in set(policy.members):
                grouped.setdefault(member, []).append(policy)
        # A session-wide rule overlaps every flow rule: reject until narrowed explicitly.
        for member in grouped:
            if member.flow_id and Member(member.session_token) in grouped:
                raise ContractError("session and flow policy overlap")
        result = []
        for member, matches in sorted(grouped.items()):
            minimum = max(p.minimum_bps for p in matches)
            maximum = min(p.maximum_bps for p in matches)
            if minimum > maximum:
                raise ContractError("incompatible guarantees")
            if len({p.allocation_rule for p in matches}) > 1:
                raise ContractError("incompatible allocation policies")
            result.append(EffectivePolicy(member, tuple(sorted((p.intent_id, p.policy_revision) for p in matches)), minimum, maximum))
        return tuple(result)
