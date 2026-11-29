"""Compile offered workloads and freeze their detached execution settings."""
from __future__ import annotations
from backend.onprem.core.json_codec import same_persisted
from collections.abc import Mapping
from dataclasses import asdict, dataclass
import hashlib
import json
import re


PROFILE_ID = "scenario-offered-load-v1"
QOS_PROFILE_ID = "scenario-qos-offered-load-v1"
SERVICE_PROFILE_ID = "scenario-service-offered-load-v1"
QOS_MAX_KBPS = 400_000  # Public limit: 100 participants, at most 4,000 each.
PROBE_PROFILE_ID = "controlled_qer_probe_v1"
from backend.onprem.domain.scenarios.demand import DEFAULT_TRAFFIC
_PROFILES = {name:(row['slice'],round(max(row['offeredUplinkMbpsPerUe'],row['offeredDownlinkMbpsPerUe'])*1000)) for name,row in DEFAULT_TRAFFIC.items()}


def valid_rate(value):
    return (type(value) is int and value >= 1 or isinstance(value, dict)
            and set(value) == {"ul", "dl"} and all(type(v) is int and v >= 1 for v in value.values()))


def direction_rate(value, direction):
    if direction not in {"ul", "dl"} or not valid_rate(value):
        raise ValueError("Invalid directional offered load")
    return value if type(value) is int else value[direction]


def rate_budget(rates):
    """One scalar envelope bounds each direction, including asymmetric cohorts."""
    return max((sum(direction_rate(v, d) for v in rates.values()) for d in ("ul", "dl")), default=0)


@dataclass(frozen=True)
class UEWorkload:
    supi: str
    scenario: str
    slice: str
    requested_kbps: int
    applied_kbps: int


@dataclass(frozen=True)
class WorkloadPlan:
    profile_id: str
    budget_kbps_per_direction: int
    per_ue: tuple[UEWorkload, ...]
    requested_ul_kbps: int
    requested_dl_kbps: int
    requested_combined_kbps: int
    applied_ul_kbps: int
    applied_dl_kbps: int
    applied_combined_kbps: int
    cap_reason: str | None
    comparison_fingerprint: str
    qos_effect_claimed: bool = False


def _apportion(requested, budget):
    """Integer proportional shares with deterministic ties and a positive floor."""
    active = list(range(len(requested)))
    rates = [0] * len(requested)
    remaining = budget
    while active:
        weight = sum(requested[i] for i in active)
        small = [i for i in active if requested[i] * remaining < weight]
        if not small:
            fractions = {}
            for i in active:
                rates[i], fractions[i] = divmod(requested[i] * remaining, weight)
            leftover = remaining - sum(rates[i] for i in active)
            # Input is already canonical SUPI/scenario order.
            for i in sorted(active, key=lambda i: (-fractions[i], i))[:leftover]:
                rates[i] += 1
            break
        for i in small:
            rates[i] = 1
            remaining -= 1
        active = [i for i in active if i not in small]
    return rates


def plan_workload(bindings, *, budget_kbps=10_000, traffic_mode="functional"):
    """Return an immutable plan for 0..500 exact SUPI/scenario/slice assignments.

    Budget must be integer 1..10000 kbps and sufficient for one kbps per UE.
    Extra native-binding fields are not trusted or copied; this is allocation
    planning, not validation of a live UE. No caller data is mutated.
    """
    if traffic_mode not in ("functional", "qos"):
        raise ValueError("Unknown traffic mode")
    limit = QOS_MAX_KBPS if traffic_mode == "qos" else 10_000
    if type(budget_kbps) is not int or not 1 <= budget_kbps <= limit:
        raise ValueError("Budget must be integer 1..10000 kbps per direction")
    if not isinstance(bindings, (list, tuple)) or len(bindings) > 500:
        raise ValueError("Bindings must contain 0..500 exact UE assignments")
    if traffic_mode == "qos" and not 1 <= len(bindings) <= 100:
        raise ValueError("QoS experiments require 1..100 exact UE assignments")
    rows, seen = [], set()
    for binding in bindings:
        if not isinstance(binding, Mapping):
            raise ValueError("Each binding must be an assignment object")
        supi, scenario, slice_name = (binding.get(k) for k in ("supi", "scenario", "slice"))
        if not isinstance(supi, str) or re.fullmatch(r"imsi-[0-9]{15}", supi) is None or supi in seen:
            raise ValueError("Each assignment requires one unique exact SUPI")
        if not isinstance(scenario, str) or scenario not in _PROFILES:
            raise ValueError("Unknown scenario")
        expected_slice, requested = _PROFILES[scenario]
        if slice_name != expected_slice:
            raise ValueError("Scenario slice assignment differs from the fixed profile")
        seen.add(supi)
        rows.append((supi, scenario, slice_name, requested))
    rows.sort(key=lambda row: (row[0], row[1]))
    if budget_kbps < len(rows):
        raise ValueError("Budget cannot provide positive traffic to every UE")
    requested = [row[3] for row in rows]
    total = sum(requested)
    if traffic_mode == "qos" and total > budget_kbps:
        raise ValueError("QoS workload exceeds generator limit; load cannot be reduced")
    capped = total > budget_kbps
    applied = _apportion(requested, budget_kbps) if capped else requested
    per_ue = tuple(UEWorkload(*row, rate) for row, rate in zip(rows, applied))
    applied_total = sum(applied)
    profile_id = QOS_PROFILE_ID if traffic_mode == "qos" else PROFILE_ID
    canonical = {"profileId": profile_id, "budgetKbpsPerDirection": budget_kbps,
                 "perUe": [asdict(row) for row in per_ue]}
    fingerprint = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return WorkloadPlan(profile_id, budget_kbps, per_ue, total, total, 2 * total,
                        applied_total, applied_total, 2 * applied_total,
                        "requested_per_direction_load_exceeds_budget" if capped else None,
                        fingerprint)


def plan_probe_workload(bindings, *, probe_kbps=100, budget_kbps=10_000):
    """Explicit uniform diagnostic load; never inferred from an application plan."""
    original = plan_workload(bindings, budget_kbps=budget_kbps)
    if (type(probe_kbps) is not int or not 1 <= probe_kbps <= 100
            or not 1 <= len(original.per_ue) <= 100 or len(original.per_ue) * probe_kbps > budget_kbps):
        raise ValueError("Diagnostic probe must fit the unchanged per-direction budget")
    rows = tuple(UEWorkload(row.supi, row.scenario, row.slice, probe_kbps, probe_kbps) for row in original.per_ue)
    total = len(rows) * probe_kbps
    canonical = {"profileId": PROBE_PROFILE_ID, "budgetKbpsPerDirection": budget_kbps,
                 "probeKbpsPerDirection": probe_kbps, "perUe": [asdict(row) for row in rows]}
    fingerprint = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return WorkloadPlan(PROBE_PROFILE_ID, budget_kbps, rows, total, total, 2 * total,
                        total, total, 2 * total, None, fingerprint)

import math

def shard_supis(rows, *, minimum_shards=1):
    if not rows or len(rows) > 500:
        raise ValueError("Shard population must contain 1..500 unique owned UEs")
    pods, seen = {}, set()
    for row in rows:
        uid, supi = row.get("podUid"), row.get("supi")
        if (not isinstance(uid, str) or not uid or not isinstance(supi, str)
                or not supi or supi in seen):
            raise ValueError("Shard population requires unique SUPIs and exact Pod ownership")
        seen.add(supi)
        pods.setdefault(uid, []).append(supi)
    # Retain the existing efficient 2x50 partition; all other layouts are valid.
    paired = len(rows) == 100 and len(pods) == 2 and all(len(p) == 50 for p in pods.values())
    if type(minimum_shards) is not int or not 1 <= minimum_shards <= min(10,len(rows)):
        raise ValueError('Invalid minimum shard count')
    count = max(minimum_shards, 5 if paired else min(10, math.ceil(len(rows) / 10)))
    buckets = [[] for _ in range(count)]
    cursor = 0
    for uid in sorted(pods):
        for offset, supi in enumerate(sorted(pods[uid])):
            buckets[(cursor + offset) % count].append(supi)
        cursor = (cursor + len(pods[uid])) % count
    return tuple(frozenset(bucket) for bucket in buckets)

from copy import deepcopy


SESSION_WORKLOAD_SCHEMA = 'cityverse.session-workload/v2'


class SessionWorkloadError(ValueError):
    pass


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                    allow_nan=False).encode()).hexdigest()


class SessionWorkloadCompiler:
    """Select an unambiguous commissioned scenario for each exact session.

    ``service_mapping`` has the same scenario -> service_type/region shape as
    native classification. Identity may be an admission nonce token before
    launch or a canonical SessionKey after native establishment. No synthetic
    SUPI is created, and multiple sessions belonging to one UE stay independent.
    """
    def __init__(self, service_mapping, *, functional_combined_budget_kbps=None):
        if (functional_combined_budget_kbps is not None
                and (type(functional_combined_budget_kbps) is not int
                     or not 2 <= functional_combined_budget_kbps <= 20_000
                     or functional_combined_budget_kbps % 2)):
            raise SessionWorkloadError('Invalid commissioned combined functional budget')
        self._functional_direction_budget = (functional_combined_budget_kbps // 2
                                            if functional_combined_budget_kbps is not None else 10_000)
        if (not isinstance(service_mapping, Mapping) or not service_mapping
                or len(service_mapping) > 100):
            raise SessionWorkloadError('Pinned service workload catalog is required')
        self._services = deepcopy(dict(service_mapping))
        for scenario, record in self._services.items():
            if (scenario not in _PROFILES or not isinstance(record, Mapping)
                    or not all(isinstance(record.get(k), str) and record[k]
                               for k in ('service_type', 'region'))):
                raise SessionWorkloadError('Invalid commissioned service workload catalog')

    def compile(self, rows, *, traffic_mode='functional', service_requirements=None):
        if (traffic_mode not in ('functional', 'qos') or not isinstance(rows, (list, tuple))
                or len(rows) > (100 if traffic_mode == 'qos' else 500)
                or traffic_mode == 'qos' and not rows):
            raise SessionWorkloadError('Invalid session workload population or mode')
        assignments, seen = [], set()
        for row in rows:
            if not isinstance(row, Mapping):
                raise SessionWorkloadError('Session workload assignment must be an object')
            identity = row.get('identity')
            if (not isinstance(identity, str) or not identity or len(identity) > 4096
                    or identity in seen):
                raise SessionWorkloadError('Each session requires a distinct exact identity')
            seen.add(identity)
            from backend.onprem.domain.intents.contracts import matches_service_types
            from backend.onprem.core.errors import ContractError
            profile=row.get('service_profile_id','')
            try:
                matches_service_types((),row.get('service_type'),profile)
            except ContractError:
                raise SessionWorkloadError('Invalid commissioned canonical service classification') from None
            matches = [name for name, record in self._services.items()
                       if (not profile or name==profile)
                       and record['service_type']==row.get('service_type')
                       and record['region'] == row.get('region')
                       and _PROFILES[name][0] == row.get('slice')]
            if len(matches) != 1:
                raise SessionWorkloadError('Missing or ambiguous commissioned session workload')
            scenario = matches[0]
            assignments.append((identity, scenario, row['slice'], _PROFILES[scenario][1]))
        assignments.sort()
        if service_requirements is not None:
            return self._single_pdu_requirements(rows, assignments, service_requirements, traffic_mode)
        requested = [a[3] for a in assignments]
        budget = 400_000 if traffic_mode == 'qos' else self._functional_direction_budget
        if traffic_mode == 'qos' and sum(requested) > budget:
            raise SessionWorkloadError('QoS demand exceeds generator capacity')
        capped = sum(requested) > budget
        applied = _apportion(requested, budget) if capped else requested
        per_session = [dict(identity=identity, scenario=scenario, slice=slice_id,
                            requestedUplinkKbps=rate, requestedDownlinkKbps=rate,
                            appliedUplinkKbps=actual, appliedDownlinkKbps=actual)
                       for (identity, scenario, slice_id, rate), actual in zip(assignments, applied)]
        metadata = dict(schemaVersion=SESSION_WORKLOAD_SCHEMA, profileId='session-' + traffic_mode + '-offered-load-v2',
                        trafficMode=traffic_mode, perSession=per_session,
                        budgetKbpsPerDirection=budget,
                        requestedUplinkKbps=sum(requested), requestedDownlinkKbps=sum(requested),
                        requestedCombinedKbps=2 * sum(requested),
                        appliedUplinkKbps=sum(applied), appliedDownlinkKbps=sum(applied),
                        appliedCombinedKbps=2 * sum(applied),
                        capReason='requested_per_direction_load_exceeds_budget' if capped else None,
                        qosEffectClaimed=False)
        metadata['comparisonFingerprint'] = _digest(metadata)
        return metadata

    def _single_pdu_requirements(self, rows, assignments, requirements, traffic_mode):
        """Map per-UE demand only when an exact one-UE/one-PDU bijection exists.

        Multi-PDU demand still needs a distinct per-session API contract. The
        original SLA/evaluation scopes remain unchanged in resolvedRequirements.
        This is demand arithmetic, not proof of capacity or SLA attainment.
        """
        from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
        from backend.onprem.domain.scenarios.demand import SCENARIO_SLICES, ScenarioRequestError
        identifiers = [row.get('ue_id') for row in rows]
        if (any(not isinstance(value, str) or not value for value in identifiers)
                or len(set(identifiers)) != len(rows)):
            raise SessionWorkloadError('Explicit per-session service requirements required for multi-PDU or unbound UE')
        counts = {scenario: 0 for scenario in SCENARIO_SLICES}
        for _, scenario, _, _ in assignments:
            counts[scenario] += 1
        allocation = {'baselineUes': counts.pop('web_browsing'), 'events': counts}
        try:
            resolved = ServiceRequirementCompiler.compile(requirements, allocation, traffic_mode=traffic_mode)
        except ScenarioRequestError as error:
            raise SessionWorkloadError(str(error)) from None
        per_session = []
        for identity, scenario, slice_id, _ in assignments:
            service = resolved['services'][scenario]
            ul, dl = service['offeredUplinkKbpsPerUe'], service['offeredDownlinkKbpsPerUe']
            per_session.append(dict(identity=identity, scenario=scenario, slice=slice_id,
                requestedUplinkKbps=ul, requestedDownlinkKbps=dl,
                appliedUplinkKbps=ul, appliedDownlinkKbps=dl))
        total_ul = sum(row['appliedUplinkKbps'] for row in per_session)
        total_dl = sum(row['appliedDownlinkKbps'] for row in per_session)
        if max(total_ul, total_dl) > 400_000:
            raise SessionWorkloadError('QoS demand exceeds generator capacity')
        metadata = dict(schemaVersion=SESSION_WORKLOAD_SCHEMA, profileId='session-service-offered-load-v2',
            trafficMode=traffic_mode, perSession=per_session, budgetKbpsPerDirection=400_000,
            requestedUplinkKbps=total_ul, requestedDownlinkKbps=total_dl,
            requestedCombinedKbps=total_ul + total_dl, appliedUplinkKbps=total_ul,
            appliedDownlinkKbps=total_dl, appliedCombinedKbps=total_ul + total_dl,
            capReason=None, qosEffectClaimed=False,
            mapping='one-native-PDU-per-UE', resolvedRequirements=resolved)
        metadata['comparisonFingerprint'] = _digest(metadata)
        return metadata


def session_rates(metadata):
    """Return directional kbps keyed by session identity after receipt checking."""
    if not isinstance(metadata, dict):
        raise SessionWorkloadError('Invalid session workload receipt')
    content = {k: v for k, v in metadata.items() if k != 'comparisonFingerprint'}
    if (metadata.get('schemaVersion') != SESSION_WORKLOAD_SCHEMA
            or metadata.get('comparisonFingerprint') != _digest(content)):
        raise SessionWorkloadError('Session workload receipt changed')
    rows = metadata.get('perSession')
    if (not isinstance(rows, list) or len(rows) > 500
            or any(not isinstance(r, dict) or not isinstance(r.get('identity'), str)
                   or not r['identity'] or any(type(r.get(k)) is not int or r[k] < 1
                   for k in ('appliedUplinkKbps', 'appliedDownlinkKbps')) for r in rows)
            or len({r['identity'] for r in rows}) != len(rows)):
        raise SessionWorkloadError('Invalid directional session rates')
    return {r['identity']: {'ul': r['appliedUplinkKbps'], 'dl': r['appliedDownlinkKbps']} for r in rows}


ROUND_WORKLOAD_SCHEMA = "cityverse.round-workload/v1"
BUDGET_KBPS = 10_000


class WorkloadContractError(ValueError):
    pass


def _equal(left, right):
    # Persisted-form equality still rejects True in place of an integer rate.
    return same_persisted(left, right)


def workload_metadata(owners, *, traffic_mode="functional"):
    """Return only safe, fixed-profile allocation metadata (including zero UE)."""
    plan = plan_workload(owners, budget_kbps=QOS_MAX_KBPS if traffic_mode == "qos" else BUDGET_KBPS,
                         traffic_mode=traffic_mode)
    metadata = _metadata(plan)
    if traffic_mode == "qos":
        metadata["trafficMode"] = "qos"
    return metadata


def _metadata(plan):
    return {
        "schemaVersion": ROUND_WORKLOAD_SCHEMA,
        "profileId": plan.profile_id,
        "budgetKbpsPerDirection": plan.budget_kbps_per_direction,
        "perUe": [{"supi": row.supi, "scenario": row.scenario, "slice": row.slice,
                   "requestedKbps": row.requested_kbps, "appliedKbps": row.applied_kbps}
                  for row in plan.per_ue],
        "requestedUplinkKbps": plan.requested_ul_kbps,
        "requestedDownlinkKbps": plan.requested_dl_kbps,
        "requestedCombinedKbps": plan.requested_combined_kbps,
        "appliedUplinkKbps": plan.applied_ul_kbps,
        "appliedDownlinkKbps": plan.applied_dl_kbps,
        "appliedCombinedKbps": plan.applied_combined_kbps,
        "capReason": plan.cap_reason,
        "comparisonFingerprint": plan.comparison_fingerprint,
        "qosEffectClaimed": False,
    }


def probe_workload_metadata(owners, probe_kbps=100):
    """Pure, explicit diagnostic profile; this function grants no execution authority."""
    plan = plan_probe_workload(owners, probe_kbps=probe_kbps, budget_kbps=BUDGET_KBPS)
    return {**_metadata(plan), "workloadKind": "diagnostic_probe", "probeKbpsPerDirection": probe_kbps}


def workload_metadata_for_snapshot(snapshot):
    """Select the current service or round workload contract."""
    traffic_mode = snapshot.get("trafficMode", "functional")
    if traffic_mode not in ("functional", "qos"):
        raise WorkloadContractError("Unknown round traffic mode")
    actions = [a for a in snapshot.get("actions", []) if a.get("kind") == "scenario_validation_track"]
    if actions:
        raise WorkloadContractError("Archived diagnostic fixture requires operator reconciliation")
    if "serviceRequirements" in snapshot:
        return service_workload_metadata(snapshot)
    return workload_metadata(snapshot["perUe"], traffic_mode=traffic_mode)


def applied_rates(metadata):
    if metadata.get("profileId") == SERVICE_PROFILE_ID:
        return {row["supi"]: {"ul": row["appliedUplinkKbps"], "dl": row["appliedDownlinkKbps"]}
                for row in metadata["perUe"]}
    return {row["supi"]: row["appliedKbps"] for row in metadata["perUe"]}


def protocol_options(metadata):
    """Only an explicit QoS workload opts into the higher compiler bound."""
    if metadata.get("profileId") in {QOS_PROFILE_ID, SERVICE_PROFILE_ID} and metadata.get("trafficMode") == "qos":
        return {"traffic_mode": "qos"}
    return {}


def service_workload_metadata(snapshot):
    from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
    import hashlib
    contract = ServiceRequirementCompiler.from_snapshot(snapshot)
    original = workload_metadata(snapshot["perUe"], traffic_mode="qos")
    counts = {name: sum(row['scenario'] == name for row in original['perUe']) for name in contract['services']}
    if (any(row['scenario'] not in contract['services'] for row in original['perUe'])
            or any(counts[name] != service['ueCount'] for name, service in contract['services'].items())):
        raise WorkloadContractError('Service workload differs from the frozen UE allocation')
    rows = []
    for owner in original["perUe"]:
        service = contract["services"][owner["scenario"]]
        ul, dl = service["offeredUplinkKbpsPerUe"], service["offeredDownlinkKbpsPerUe"]
        rows.append({**{k: owner[k] for k in ("supi", "scenario", "slice")},
                     "requestedUplinkKbps": ul, "requestedDownlinkKbps": dl,
                     "appliedUplinkKbps": ul, "appliedDownlinkKbps": dl})
    ul, dl = (sum(row[key] for row in rows) for key in ("appliedUplinkKbps", "appliedDownlinkKbps"))
    metadata = {**original, "profileId": SERVICE_PROFILE_ID, "perUe": rows,
                "serviceContractRevision": contract["revision"],
                "requestedUplinkKbps": ul, "requestedDownlinkKbps": dl, "requestedCombinedKbps": ul + dl,
                "appliedUplinkKbps": ul, "appliedDownlinkKbps": dl, "appliedCombinedKbps": ul + dl,
                "capReason": None}
    canonical = {k: metadata[k] for k in ("profileId", "perUe", "serviceContractRevision", "budgetKbpsPerDirection")}
    metadata["comparisonFingerprint"] = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return metadata


def _windows(snapshot):
    return [a for a in snapshot.get("actions", [])
            if a.get("kind") == "traffic_window" and a.get("mode") == "batch"]


def _candidate_100_shards(snapshot):
    """Return the exact partition for any 100-UE Pod topology."""
    rows = snapshot.get("perUe", [])
    if len(rows) != 100:
        return None
    try:
        return shard_supis(rows)
    except (ValueError, AttributeError) as exc:
        raise WorkloadContractError(str(exc)) from None


def validate_record_workload(record, snapshot, *, allow_legacy):
    """Validate before replay or recovery; legacy means cleanup only, not upgrade.

    Returning None permits callers to drain an old exact-token/job reservation;
    it does not permit launching it or manufacture a missing historical plan.
    """
    if "workload" not in record:
        if allow_legacy:
            return None
        raise WorkloadContractError("Durable workload metadata is missing")
    if (snapshot.get("controlOnly") is True and isinstance(record["workload"], dict)
            and record["workload"].get("profileId") == PROBE_PROFILE_ID):
        metadata = _control_probe_metadata(record, snapshot)
    else:
        metadata = workload_metadata_for_snapshot(snapshot)
    if not _equal(record["workload"], metadata):
        raise WorkloadContractError("Durable workload profile, assignment or rates changed")
    expected = applied_rates(metadata)
    if record.get('shardIndex') is not None:
        rows = record.get('bindings', [])
        selected = {row.get('supi'): row.get('slice') for row in rows if isinstance(row, dict)}
        population = {row['supi']: row['slice'] for row in metadata['perUe']}
        count, index = record.get('shardCount'), record.get('shardIndex')
        if (type(count) is not int or type(index) is not int or not 2 <= count <= 10
                or not 0 <= index < count or not 1 <= len(rows) <= 50
                or len(selected) != len(rows) or any(population.get(supi) != slice_name
                                                     for supi, slice_name in selected.items())
                or not _equal(record.get('offeredBySupi'), {supi: expected[supi] for supi in selected})
                or type(record.get('aggregateKbps')) is not int
                or record['aggregateKbps'] != rate_budget({supi: expected[supi] for supi in selected})):
            raise WorkloadContractError('Durable shard workload differs from round plan')
        candidate = _candidate_100_shards(snapshot)
        if candidate is not None and (count != len(candidate)
                                      or frozenset(selected) != candidate[index]):
            raise WorkloadContractError('Durable 100-UE shard pairing differs from candidate plan')
        for prior in _windows(snapshot):
            if 'workload' in prior and not _equal(prior['workload'], metadata):
                raise WorkloadContractError('Round contains conflicting workload plans')
        return metadata
    if (not _equal(record.get("offeredBySupi"), expected)
            or type(record.get("aggregateKbps")) is not int
            or record["aggregateKbps"] != rate_budget(expected)):
        raise WorkloadContractError("Durable worker rates differ from the workload plan")
    rows = record.get("bindings", [])
    if (len(rows) != len(expected) or len({r.get("supi") for r in rows}) != len(rows)
            or {r.get("supi"): r.get("slice") for r in rows}
            != {r["supi"]: r["slice"] for r in metadata["perUe"]}):
        raise WorkloadContractError("Durable native assignments differ from workload ownership")
    for prior in _windows(snapshot):
        if "workload" in prior and not _equal(prior["workload"], metadata):
            raise WorkloadContractError("Round contains conflicting workload plans")
    return metadata


def _control_probe_metadata(record, snapshot):
    """Replay frozen control metadata, without creating a plan or fixture authority.

    RoundLedger.batch_control already checks durable raw-reference bindings.
    The detached caller still validates the exact reservation/token/jobs before
    any child command. No native evidence is supplied by this projection.
    """
    windows = _windows(snapshot)
    identifier, token = record.get("id"), record.get("token")
    if (not isinstance(identifier, str) or not identifier or not isinstance(token, str)
            or len(token) != 32 or any(c not in "0123456789abcdef" for c in token)
            or not 1 <= len(snapshot.get("perUe", [])) <= 100
            or type(record["workload"].get("probeKbpsPerDirection")) is not int
            or record["workload"]["probeKbpsPerDirection"] != 100):
        raise WorkloadContractError("Frozen diagnostic control identity is invalid")
    matching = [a for a in windows if a.get("id") == identifier and a.get("token") == token]
    controls = ("jobs", "bindings", "offeredBySupi", "aggregateKbps", "workload", "stage",
                "shardIndex", "shardCount", "executionMode", "detachedReservation")
    if len(matching) != 1 or any(not _equal(matching[0].get(k), record.get(k)) for k in controls):
        raise WorkloadContractError("Diagnostic control differs from its durable owned reservation")
    metadata = probe_workload_metadata(snapshot["perUe"], 100)
    if not windows or any(not _equal(a.get("workload"), metadata) for a in windows):
        raise WorkloadContractError("Diagnostic control contains conflicting frozen plans")
    return metadata

from backend.onprem.domain.intents.policy_errors import PolicyBlocked

TUNED_SCHEMA = "cityverse.detached-shard/v2"


def validate_tuning(value):
    if (not isinstance(value, dict) or set(value) != {"udpGsro", "socketBufferBytes"}
            or type(value["udpGsro"]) is not bool
            or type(value["socketBufferBytes"]) is not int
            or value["socketBufferBytes"] != 0 and not 65536 <= value["socketBufferBytes"] <= 1048576):
        raise PolicyBlocked("Invalid detached traffic tuning")
    return dict(value)


def tuning_manifest(manifest, tuning):
    return manifest + "trafficTuning\t" + json.dumps(validate_tuning(tuning), sort_keys=True, separators=(",", ":")) + "\n"


SCHEMA = "cityverse.detached-shard/v1"
