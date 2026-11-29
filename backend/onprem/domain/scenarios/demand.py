"""Canonical city demand, profiles, request validation and round envelope."""
from __future__ import annotations

from backend.onprem.core.config_files import service_profile_catalog
from copy import deepcopy
from types import MappingProxyType
from backend.onprem.core.errors import RoundConflict

_catalog = service_profile_catalog()
PROFILE_IDS = tuple(row['id'] for row in _catalog['profiles'])
if len(PROFILE_IDS) != 5 or len(set(PROFILE_IDS)) != 5:
    raise ValueError('Exactly five unique city service profiles required')
PROFILE_SLICES = MappingProxyType({row['id']: row['slice'] for row in _catalog['profiles']})
DEFAULT_TRAFFIC = MappingProxyType({row['id']: {
    'slice': row['slice'], 'protocol': 'udp',
    'offeredUplinkMbpsPerUe': row['offeredUplinkMbpsPerUe'],
    'offeredDownlinkMbpsPerUe': row['offeredDownlinkMbpsPerUe'],
} for row in _catalog['profiles']})

def public_catalog():
    return deepcopy(_catalog)

SCENARIO_SLICES = dict(PROFILE_SLICES)
EVENT_SLICES = {key:value for key,value in SCENARIO_SLICES.items() if key != 'web_browsing'}

MAX_ROUND_UES = 100
_NO_FIXED_POPULATION = object()

STAGES = ("preflight", "allocating", "registering", "establishing_pdu",
          "verifying_connectivity", "measuring_baseline", "applying_policy",
          "verifying_policy", "measuring_result", "results_ready", "cleaning", "completed")

class ScenarioRequestError(ValueError):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code = code

class RequestIdConflict(RoundConflict):
    pass

class RoundUnavailable(RoundConflict):
    """Valid input cannot currently run against the native environment."""


class BaselineObservationPending(RoundUnavailable):
    """A configured read did not answer; this grants no native retry authority."""
    code = 'BASELINE_OBSERVATION_PENDING'

    def __init__(self):
        super().__init__('Native baseline observation is pending')

def validate_round(body):
    """Validate the durable envelope, including historical commissioning rounds.

    Public admission must use validate_scenario_request before this validator.
    Historical 0/500-UE journals remain readable and recoverable.
    """
    required = {"requestId", "baselineUes", "events", "strategy"}
    if not isinstance(body, dict) or not required <= set(body) or set(body) - required - {"trafficMode", "serviceRequirements", "topologyRevision", "demandGroups", "populationRevision", "allocationRevision", "spatialContext"}:
        raise ValueError("Provide requestId, baselineUes, events and strategy")
    for revision in ('populationRevision', 'allocationRevision'):
        if revision in body and (type(body[revision]) is not int or body[revision] < 0):
            raise ValueError('Population revisions must be nonnegative integers')
    if "trafficMode" in body and body["trafficMode"] not in ("functional", "qos"):
        raise ValueError("trafficMode must be functional or qos")
    request_id = body["requestId"]
    if not isinstance(request_id, str) or not request_id.strip() or len(request_id) > 128:
        raise ValueError("requestId must be a nonempty string of at most 128 characters")
    events = body["events"]
    if not isinstance(events, dict) or set(events) != set(EVENT_SLICES):
        raise ValueError("Provide exactly the four non-web profile counts")
    values = [body["baselineUes"], *events.values()]
    if any(type(value) is not int or not 0 <= value <= 500 for value in values):
        raise ValueError("UE counts must be integers from 0 to 500")
    if sum(values) > 500:
        raise ValueError("Baseline plus all event UE counts must not exceed 500")
    if body.get("trafficMode") == "qos" and not 1 <= sum(values) <= MAX_ROUND_UES:
        raise ValueError("QoS experiments require 1 to 100 traffic UEs")
    if body["strategy"] not in ("none", "static", "ai"):
        raise ValueError("strategy must be none, static or ai")
    from backend.onprem.domain.scenarios.spatial import validate_spatial_request
    validate_spatial_request(body, historical=True)
    if "serviceRequirements" in body:
        from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
        ServiceRequirementCompiler.compile(body["serviceRequirements"], body, traffic_mode=body.get("trafficMode"))
    return deepcopy(body)

def require_traffic_strategy(body):
    """New traffic executions use the sole supported strategy; AI belongs to IntentService."""
    if body['strategy'] != 'none':
        raise ScenarioRequestError('STRATEGY_DISABLED',
            'Scenario traffic requires strategy=none. Submit AI control through an explicit service intent.')
    return body


def validate_scenario_request(body):
    """Public traffic admission: exact counts, traffic only, 1..100 participants."""
    # Validate types/shape before adding; bool and numeric strings are invalid.
    try:
        valid = validate_round(body)
        from backend.onprem.domain.scenarios.spatial import validate_spatial_request
        validate_spatial_request(valid)
    except ScenarioRequestError:
        raise
    except ValueError as exc:
        # Counts above the historical envelope still have the public limit code.
        if (isinstance(body, dict) and set(body) - {"trafficMode", "serviceRequirements", "topologyRevision", "demandGroups"} == {"requestId", "baselineUes", "events", "strategy"}
                and isinstance(body.get("events"), dict) and set(body["events"]) == set(EVENT_SLICES)):
            values = [body["baselineUes"], *body["events"].values()]
            if all(type(n) is int and n >= 0 for n in values) and sum(values) > MAX_ROUND_UES:
                raise ScenarioRequestError("UE_LIMIT_EXCEEDED", f"Requested total {sum(values)} exceeds limit {MAX_ROUND_UES}") from None
        raise ScenarioRequestError("INVALID_SCENARIO_ALLOCATION", str(exc)) from None
    total = valid["baselineUes"] + sum(valid["events"].values())
    if total > MAX_ROUND_UES:
        raise ScenarioRequestError("UE_LIMIT_EXCEEDED", f"Requested total {total} exceeds limit {MAX_ROUND_UES}")
    if total == 0:
        raise ScenarioRequestError("EMPTY_TRAFFIC_REQUEST", "Request 1 to 100 traffic UEs; cancel an existing round to stop it")
    return require_traffic_strategy(valid)

def slice_counts(allocation):
    counts = dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)
    counts["embb"] = allocation["baselineUes"]
    for event, count in allocation["events"].items():
        counts[EVENT_SLICES[event]] += count
    return counts

def bind_scenarios(allocation, identities, *, fixed_population=_NO_FIXED_POPULATION):
    """Join allocated SUPIs to disjoint groups, never synthesize observed UEs."""
    queues = {name: [] for name in ("embb", "urllc", "mmtc", "v2x")}
    seen = set()
    for row in identities:
        if row["supi"] in seen or row["slice"] not in queues:
            raise ValueError("Duplicate SUPI or unknown slice")
        seen.add(row["supi"])
        queues[row["slice"]].append(deepcopy(row))
    if {key: len(value) for key, value in queues.items()} != slice_counts(allocation):
        raise ValueError("Observed allocation differs from reserved slice counts")
    if fixed_population is not _NO_FIXED_POPULATION:
        return _bind_fixed_population(allocation, queues, fixed_population)
    if allocation.get("demandGroups"):
        for queue in queues.values():
            queue.sort(key=lambda row: row["supi"])
    groups = [("web_browsing", "embb", allocation["baselineUes"])]
    groups += [(event, slice_name, allocation["events"][event]) for event, slice_name in EVENT_SLICES.items()]
    result = []
    for scenario, slice_name, count in groups:
        rows, queues[slice_name] = queues[slice_name][:count], queues[slice_name][count:]
        result.extend({**row, "scenario": scenario} for row in rows)
    from backend.onprem.domain.scenarios.spatial import bind_spatial_groups
    return bind_spatial_groups(allocation, result)


def _bind_fixed_population(allocation, queues, fixed_population):
    """Join private server-owned resident allocations by exact native identity.

    Presence is authoritative: incomplete fixed allocations never fall back to
    sorting SUPIs and redistributing profiles. Callers authenticate the round.
    """
    groups=allocation.get('demandGroups')
    fixed=fixed_population.get('allocations') if isinstance(fixed_population,dict) else None
    if (not isinstance(groups,list) or not groups or not isinstance(fixed,list)
            or not 1<=len(fixed)<=MAX_ROUND_UES):
        raise ValueError('Complete fixed resident allocation required')
    by_group={};counts={profile:0 for profile in SCENARIO_SLICES}
    for group in groups:
        if (not isinstance(group,dict) or not isinstance(group.get('groupId'),str) or not group['groupId']
                or group['groupId'] in by_group or group.get('profileId') not in SCENARIO_SLICES
                or type(group.get('ueCount')) is not int or group['ueCount']<1
                or not isinstance(group.get('sourceLocation'),dict) or not group['sourceLocation']):
            raise ValueError('Exact fixed resident demand groups required')
        by_group[group['groupId']]=group
        counts[group['profileId']]+=group['ueCount']
    if counts!={'web_browsing':allocation['baselineUes'],**allocation['events']}:
        raise ValueError('Fixed resident demand group counts differ')
    devices={row['supi']:row for queue in queues.values() for row in queue}
    result={};group_counts=dict.fromkeys(by_group,0)
    for member in fixed:
        if not isinstance(member,dict):raise ValueError('Exact fixed resident identity required')
        supi=member.get('supi');group_id=member.get('groupId')
        if (not isinstance(supi,str) or not supi or supi in result or supi not in devices
                or member.get('deviceId')!='device-'+supi or not isinstance(group_id,str) or group_id not in by_group):
            raise ValueError('Exact fixed resident identity required')
        row=devices[supi];group=by_group[group_id]
        if (row['slice']!=SCENARIO_SLICES[group['profileId']]
                or member.get('sourceLocation')!=group['sourceLocation']
                or any(key in row and row[key]!=value for key,value in (
                    ('scenario',group['profileId']),('demandGroupId',group_id),('sourceLocation',group['sourceLocation'])))):
            raise ValueError('Fixed resident demand or location differs')
        result[supi]={**deepcopy(row),'scenario':group['profileId'],'demandGroupId':group_id,
                      'sourceLocation':deepcopy(group['sourceLocation'])}
        if 'serviceId' in group:result[supi]['serviceId']=group['serviceId']
        group_counts[group_id]+=1
    if set(result)!=set(devices) or any(group_counts[k]!=g['ueCount'] for k,g in by_group.items()):
        raise ValueError('Fixed resident native coverage differs')
    return [result[supi] for supi in sorted(result)]

def idle_snapshot():
    return {"roundId": None, "generation": None, "policyRevision": 0, "sequence": 0,
            "observedAt": None, "stage": "idle", "executionOutcome": None,
            "cleanupStatus": "not_started", "allocation": {"baselineUes": 0,
            "events": dict.fromkeys(EVENT_SLICES, 0), "total": 0},
            "counts": dict.fromkeys(("allocated", "registered", "pduEstablished", "trafficVerified")),
            "perUe": [], "fleetLease": None, "actions": [], "measurements": [], "errors": [],
            "capabilities": {"start": False, "staticPolicy": False, "aiPolicy": False,
                             "reason": "Native scenario capability verification is incomplete"}}


from dataclasses import dataclass

@dataclass(frozen=True)
class RoundDisplayRead:
    """One request's display data and maintenance result, never admission proof."""

    snapshot: dict
    maintenance_pending: bool
    scope: tuple

    def checked_snapshot(self):
        from backend.onprem.core.json_codec import same_persisted
        if (not isinstance(self.snapshot, dict) or type(self.maintenance_pending) is not bool
                or not isinstance(self.scope, tuple) or len(self.scope) != 3
                or not same_persisted(list(self.scope),
                    [self.snapshot.get(k) for k in ('roundId', 'generation', 'sequence')])):
            raise RoundConflict('Round display scope changed')
        return self.snapshot

    def with_snapshot(self, snapshot):
        self.checked_snapshot()
        result = RoundDisplayRead(snapshot, self.maintenance_pending, self.scope)
        result.checked_snapshot()
        return result




PROFILE_REQUEST_SCHEMA = 'cityverse.city-traffic/v2'

def parse_profile_request(value):
    required = {'schemaVersion', 'requestId', 'strategy', 'trafficMode', 'topologyRevision',
                'demandGroups', 'serviceRequirements', 'spatialContext'}
    if not isinstance(value, dict) or not required <= set(value) or set(value) - required - {'populationRevision', 'allocationRevision'} or value.get('schemaVersion') != PROFILE_REQUEST_SCHEMA:
        raise ScenarioRequestError('INVALID_PROFILE_REQUEST', 'Provide cityverse.city-traffic/v2 and profile demand groups')
    groups = value['demandGroups']
    if not isinstance(groups, list) or not 1 <= len(groups) <= 100:
        raise ScenarioRequestError('INVALID_PROFILE_REQUEST', 'Provide 1..100 profile groups')
    counts = dict.fromkeys(PROFILE_IDS, 0)
    normalized = []
    for group in groups:
        fields = {'groupId', 'profileId', 'ueCount', 'sourceLocation'}
        if not isinstance(group, dict) or not fields <= set(group) or set(group) - fields - {'serviceId', 'deviceIds'}:
            raise ScenarioRequestError('INVALID_PROFILE_REQUEST', 'Demand groups require profileId; retired eventType is unsupported')
        profile, count = group['profileId'], group['ueCount']
        if not isinstance(profile, str) or profile not in counts or type(count) is not int or not 1 <= count <= 100:
            raise ScenarioRequestError('INVALID_SERVICE_PROFILE', 'Unknown profile or invalid UE count')
        counts[profile] += count
        normalized.append(deepcopy(group))
    body = {key: deepcopy(value[key]) for key in
            ('requestId', 'strategy', 'trafficMode', 'topologyRevision', 'serviceRequirements', 'spatialContext')}
    from backend.onprem.domain.city.definitions import parse_topology_revision
    try:
        body['topologyRevision'] = parse_topology_revision(body['topologyRevision'])
    except ValueError as exc:
        raise ScenarioRequestError('INVALID_PROFILE_REQUEST', str(exc)) from exc
    body.update(baselineUes=counts.pop('web_browsing'), events=counts, demandGroups=normalized)
    for key in ('populationRevision', 'allocationRevision'):
        if key in value:
            body[key] = value[key]
    return validate_scenario_request(body)
