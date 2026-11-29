"""Define the requirements and policy for infrastructure commissioning."""
from __future__ import annotations
from dataclasses import dataclass, fields, is_dataclass
from datetime import datetime
from hashlib import sha256
from types import MappingProxyType
from typing import Mapping, TypedDict
import json
from backend.onprem.domain.intents.allocations import AllocationScope, require_id, require_digest, require_revision
from backend.onprem.domain.intents.allocation_ports import BackingCapacityReceipt
from backend.onprem.core.time_codec import current_observation
from backend.onprem.core.time_codec import utc


INFRASTRUCTURE_PURPOSE = "city_infrastructure"


CHECKS = frozenset({"identity", "configuration", "kubernetes_ready", "ngap", "smf_registry",
                    "pfcp", "n6_receiver", "capacity", "network"})


KINDS = frozenset({"node", "site", "gnb", "upf", "core", "receiver"})


DEMAND_ACTIONS = frozenset({"admit_sessions", "start_traffic", "observe_sessions", "release_demand"})


def wire(value):
    if isinstance(value, datetime):
        return utc(value).isoformat().replace("+00:00", "Z")
    if is_dataclass(value):
        return {field.name: wire(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Mapping):
        return {key: wire(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [wire(item) for item in value]
    return value


def digest(value):
    return "sha256:" + sha256(json.dumps(wire(value), sort_keys=True, separators=(",", ":"),
                                         allow_nan=False).encode()).hexdigest()


def commissioned_host_budget_digest(city):
    """Pin the physical host envelope and all logical site ceilings in policy units."""
    from backend.onprem.core.config_files import memory_bytes
    ceilings = {}
    for site_id, site in city['sites'].items():
        budget = site['admissionBudget']
        ceilings[site_id] = dict(cpu_millicores=budget['cpuMillicores'],
                                 memory_mib=memory_bytes(budget) // 1048576)
    return digest(dict(host=city['hostEnvelope'], sites=ceilings))


def policy_manifest_digest(value):
    """Hash the exact policy body, excluding only its self-referential digest."""
    body = {key: wire(item) for key, item in value.items()
            if key not in {"schema_version", "manifest_digest", "source_ref"}}
    body["source"] = {key: value["source_ref"][key] for key in ("id", "revision")}
    return digest(body)


def ref(value):
    if not isinstance(value, Mapping) or set(value) != {"id", "revision", "digest"}:
        raise ValueError("immutable policy ref required")
    require_id(value["id"])
    require_revision(value["revision"])
    require_digest(value["digest"])
    return MappingProxyType(dict(value))


def ids(value, *, nonempty=False):
    if not isinstance(value, (tuple, list)) or (nonempty and not value):
        raise ValueError("explicit ID sequence required")
    if len(value) != len(set(value)):
        raise ValueError("duplicate identity")
    for item in value:
        require_id(item)
    return tuple(value)


def sequence(value):
    if type(value) is not int or value < 0:
        raise ValueError("nonnegative round sequence required")


@dataclass(frozen=True)
class InfrastructureDependencyRequirement:
    resource_id: str
    kind: str
    management_mode: str
    manifest_entry_id: str
    checks: tuple[str, ...]

    def __post_init__(self):
        require_id(self.resource_id)
        require_id(self.manifest_entry_id)
        if self.kind not in KINDS or self.management_mode not in {"bootstrap", "external"}:
            raise ValueError("only commissioned baseline adoption is supported")
        object.__setattr__(self, "checks", ids(self.checks, nonempty=True))
        if not set(self.checks) <= CHECKS or not {"identity", "configuration"} <= set(self.checks):
            raise ValueError("explicit commissioned identity and configuration checks required")


@dataclass(frozen=True)
class InfrastructureIntentDefinition:
    intent_id: str
    revision: int
    principal_id: str
    allocation_id: str
    source_event_id: str
    commissioning_ref: Mapping
    catalog_ref: Mapping
    budget_ref: Mapping
    network_scope: str
    namespace_uid: str
    required_dependencies: tuple[InfrastructureDependencyRequirement, ...]
    provenance: str
    allowed_actions: tuple[str, ...] = ()
    purpose: str = INFRASTRUCTURE_PURPOSE

    def __post_init__(self):
        for name in ("intent_id", "principal_id", "allocation_id", "source_event_id", "network_scope",
                     "namespace_uid", "provenance"):
            require_id(getattr(self, name))
        require_revision(self.revision)
        if self.purpose != INFRASTRUCTURE_PURPOSE or self.allowed_actions:
            raise ValueError("baseline infrastructure does not authorize native mutations")
        for name in ("commissioning_ref", "catalog_ref", "budget_ref"):
            object.__setattr__(self, name, ref(getattr(self, name)))
        dependencies = tuple(self.required_dependencies)
        if (not dependencies or any(type(item) is not InfrastructureDependencyRequirement for item in dependencies)
                or len({item.resource_id for item in dependencies}) != len(dependencies)):
            raise ValueError("nonempty exact baseline dependencies required")
        object.__setattr__(self, "required_dependencies", dependencies)
        if self.provenance != 'commissioned-baseline/v2':
            raise ValueError('Explicit v2 commissioned definition required')

    def to_dict(self):
        return wire(self)

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict) or set(value) != {field.name for field in fields(cls)}:
            raise ValueError("invalid infrastructure definition fields")
        data = dict(value)
        data["required_dependencies"] = tuple(InfrastructureDependencyRequirement(**item)
                                                for item in data["required_dependencies"])
        data["allowed_actions"] = tuple(data["allowed_actions"])
        return cls(**data)


@dataclass(frozen=True)
class CityResourceObservation:
    resource_id: str
    kind: str
    management_mode: str
    native_scope: str
    native_uid: str
    native_epoch: str
    configuration_digest: str
    ready: bool
    checks: Mapping[str, bool | None]
    observed_at: datetime
    evidence_ref: str
    site_id: str | None = None
    node_id: str | None = None

    def __post_init__(self):
        for name in ("resource_id", "native_scope", "native_uid", "native_epoch", "evidence_ref"):
            require_id(getattr(self, name))
        require_digest(self.configuration_digest)
        if self.kind not in KINDS or self.management_mode not in {"bootstrap", "external"}:
            raise ValueError("baseline resource mode is not commissioned")
        if (type(self.ready) is not bool or not isinstance(self.checks, Mapping) or not self.checks
                or not set(self.checks) <= CHECKS
                or any(value is not None and type(value) is not bool for value in self.checks.values())):
            raise ValueError("invalid native checks")
        object.__setattr__(self, "checks", MappingProxyType(dict(self.checks)))
        utc(self.observed_at)
        for value in (self.site_id, self.node_id):
            if value is not None:
                require_id(value)


@dataclass(frozen=True)
class CityBaselineObservation:
    operation_id: str
    principal_id: str
    allocation_id: str
    catalog_ref: Mapping
    budget_ref: Mapping
    manifest_digest: str
    namespace_uid: str
    network_scope: str
    observed_at: datetime
    evidence_ref: str
    complete: bool
    resources: tuple[CityResourceObservation, ...]
    backing: tuple[BackingCapacityReceipt, ...]

    def __post_init__(self):
        for name in ("operation_id", "principal_id", "allocation_id", "namespace_uid", "network_scope", "evidence_ref"):
            require_id(getattr(self, name))
        for name in ("catalog_ref", "budget_ref"):
            object.__setattr__(self, name, ref(getattr(self, name)))
        require_digest(self.manifest_digest)
        utc(self.observed_at)
        if type(self.complete) is not bool:
            raise ValueError("explicit census completeness required")
        object.__setattr__(self, "resources", tuple(self.resources))
        object.__setattr__(self, "backing", tuple(self.backing))
        if (any(type(item) is not CityResourceObservation for item in self.resources)
                or len({item.resource_id for item in self.resources}) != len(self.resources)
                or any(type(item) is not BackingCapacityReceipt for item in self.backing)
                or len({item.backing_id for item in self.backing}) != len(self.backing)):
            raise ValueError("typed unique baseline census required")
        if self.complete and (not self.resources or not self.backing):
            raise ValueError("empty census cannot attest baseline readiness")

    def validate_for(self, definition, operation_id, *, now, deadline_at):
        if type(definition) is not InfrastructureIntentDefinition:
            raise ValueError("typed infrastructure definition required")
        if ((self.operation_id, self.principal_id, self.allocation_id, self.namespace_uid, self.network_scope)
                != (operation_id, definition.principal_id, definition.allocation_id,
                    definition.namespace_uid, definition.network_scope)
                or self.catalog_ref != definition.catalog_ref or self.budget_ref != definition.budget_ref
                or self.manifest_digest != definition.commissioning_ref["digest"] or not self.complete):
            raise ValueError("baseline evidence authority mismatch")
        current_observation(self.observed_at, now, deadline_at)
        actual = {item.resource_id: item for item in self.resources}
        if set(actual) != {item.resource_id for item in definition.required_dependencies}:
            raise ValueError("baseline dependency census mismatch")
        for requirement in definition.required_dependencies:
            item = actual[requirement.resource_id]
            current_observation(item.observed_at, now, deadline_at)
            if (item.kind != requirement.kind or item.management_mode != requirement.management_mode
                    or not item.ready or any(item.checks.get(check) is not True for check in requirement.checks)):
                raise ValueError("required native dependency is not verified")
        for receipt in self.backing:
            current_observation(receipt.observed_at, now, deadline_at)


@dataclass(frozen=True)
class DemandPathRequirement:
    group_id: str
    ue_count: int
    gnb_id: str
    upf_id: str
    endpoint_id: str
    slice_id: str

    def __post_init__(self):
        for name in ("group_id", "gnb_id", "upf_id", "endpoint_id", "slice_id"):
            require_id(getattr(self, name))
        if type(self.ue_count) is not int or self.ue_count <= 0:
            raise ValueError("positive expected UE count required")


@dataclass(frozen=True)
class NativeDemandPreparationReceipt:
    """Sequence zero means pending round; this receipt never authorizes UE launch."""
    operation_id: str
    principal_id: str
    allocation_id: str
    demand_id: str
    round_id: str
    request_id: str
    allocation_revision: int
    demand_revision: int
    expected_round_sequence: int
    catalog_ref: Mapping
    budget_ref: Mapping
    resources: tuple[CityResourceObservation, ...]
    expected_paths: tuple[DemandPathRequirement, ...]
    observed_at: datetime
    evidence_ref: str
    deadline_at: datetime
    lease_valid_until: datetime
    expected_roster: tuple[str, ...] = ()
    roster_pending: bool = True
    allowed_actions: tuple[str, ...] = ("admit_sessions", "start_traffic", "observe_sessions", "release_demand")

    def __post_init__(self):
        for name in ("operation_id", "principal_id", "allocation_id", "demand_id", "round_id", "request_id", "evidence_ref"):
            require_id(getattr(self, name))
        require_revision(self.allocation_revision)
        require_revision(self.demand_revision)
        sequence(self.expected_round_sequence)
        if self.expected_round_sequence != 0:
            raise ValueError("preparation is only valid before round reservation")
        for name in ("catalog_ref", "budget_ref"):
            object.__setattr__(self, name, ref(getattr(self, name)))
        for name in ("observed_at", "deadline_at", "lease_valid_until"):
            utc(getattr(self, name))
        if self.observed_at > self.deadline_at or self.lease_valid_until < self.deadline_at:
            raise ValueError("preparation deadline exceeds lease authority")
        object.__setattr__(self, "resources", tuple(self.resources))
        object.__setattr__(self, "expected_paths", tuple(self.expected_paths))
        if (not self.resources or any(type(item) is not CityResourceObservation for item in self.resources)
                or len({item.resource_id for item in self.resources}) != len(self.resources)
                or not self.expected_paths or any(type(item) is not DemandPathRequirement for item in self.expected_paths)
                or len({item.group_id for item in self.expected_paths}) != len(self.expected_paths)):
            raise ValueError("exact typed resource/path preparation required")
        object.__setattr__(self, "expected_roster", ids(self.expected_roster))
        if (type(self.roster_pending) is not bool or self.roster_pending != (not self.expected_roster)
                or (self.expected_roster and len(self.expected_roster) != self.expected_ue_count)):
            raise ValueError("roster must be explicit or pending; never silently empty")
        object.__setattr__(self, "allowed_actions", ids(self.allowed_actions, nonempty=True))
        if not set(self.allowed_actions) <= DEMAND_ACTIONS:
            raise ValueError("uncommissioned demand action")

    @property
    def expected_ue_count(self):
        return sum(item.ue_count for item in self.expected_paths)


@dataclass(frozen=True)
class PreparedCityDemand:
    principal_id: str
    allocation_id: str
    infrastructure_intent_id: str
    demand_id: str
    round_id: str
    request_id: str
    preparation_ref: str
    scope: AllocationScope
    observed_at: datetime
    expected_round_sequence: int = 0
    status: str = "admitting_sessions"

    def __post_init__(self):
        for name in ("principal_id", "allocation_id", "infrastructure_intent_id", "demand_id", "round_id",
                     "request_id", "preparation_ref"):
            require_id(getattr(self, name))
        if (type(self.scope) is not AllocationScope or self.status != "admitting_sessions"
                or self.expected_round_sequence != 0
                or (self.scope.principal_id, self.scope.allocation_id, self.scope.infrastructure_intent_id,
                    self.scope.demand_id) != (self.principal_id, self.allocation_id, self.infrastructure_intent_id, self.demand_id)
                or not self.scope.allowed_actions or not self.scope.target_ids or not self.scope.lease_versions
                or self.preparation_ref not in self.scope.evidence_refs):
            raise ValueError("committed preparation scope required")
        utc(self.observed_at)


@dataclass(frozen=True)
class NativeSessionObservation:
    binding_id: str
    device_id: str
    logical_session_id: str
    native_session_key: str
    group_id: str
    supi: str
    pdu_session_id: int
    pod_uid: str
    container_epoch: str
    smf_context_id: str
    smf_boot_id: str
    pfcp_seid: str
    upf_epoch: str
    dnn: str
    snssai: str
    gnb_id: str
    upf_id: str
    endpoint_id: str
    verdicts: Mapping[str, str]
    observed_at: datetime
    evidence_ref: str

    def __post_init__(self):
        for item in fields(self):
            if item.name not in {"pdu_session_id", "verdicts", "observed_at", "native_session_key"}:
                require_id(getattr(self, item.name))
        if not isinstance(self.native_session_key, str) or not 0 < len(self.native_session_key) <= 2048:
            raise ValueError("exact native session key required")
        if type(self.pdu_session_id) is not int or not 1 <= self.pdu_session_id <= 255:
            raise ValueError("invalid PDU session identity")
        if (not isinstance(self.verdicts, Mapping) or set(self.verdicts) != {"registration", "pdu", "routing", "receiver"}
                or any(value not in {"unknown", "passed", "failed"} for value in self.verdicts.values())):
            raise ValueError("separate native verdicts required")
        object.__setattr__(self, "verdicts", MappingProxyType(dict(self.verdicts)))
        utc(self.observed_at)


@dataclass(frozen=True)
class NativeDemandObservation:
    principal_id: str
    allocation_id: str
    demand_id: str
    round_id: str
    request_id: str
    allocation_revision: int
    demand_revision: int
    expected_round_sequence: int
    expected_generation: int
    complete: bool
    bindings: tuple[NativeSessionObservation, ...]
    observed_at: datetime
    evidence_ref: str

    def __post_init__(self):
        for name in ("principal_id", "allocation_id", "demand_id", "round_id", "request_id", "evidence_ref"):
            require_id(getattr(self, name))
        for value in (self.allocation_revision, self.demand_revision, self.expected_round_sequence, self.expected_generation):
            require_revision(value)
        if type(self.complete) is not bool:
            raise ValueError("explicit session census completeness required")
        object.__setattr__(self, "bindings", tuple(self.bindings))
        if (any(type(item) is not NativeSessionObservation for item in self.bindings)
                or (self.complete and not self.bindings)):
            raise ValueError("complete observation needs native session bindings")
        for name in ("binding_id", "logical_session_id", "native_session_key"):
            values = [getattr(item, name) for item in self.bindings]
            if len(values) != len(set(values)):
                raise ValueError("duplicate observed session identity")
        utc(self.observed_at)

    @property
    def generation(self):
        return self.expected_generation


class CityCensusSnapshot(TypedDict):
    censusScope: str
    allocationId: str
    complete: bool
    items: dict
    observedAt: str
    evidenceRef: str

@dataclass(frozen=True)
class InfrastructurePolicy:
    """Pinned server policy. JSON values are copied; no caller-controlled origins."""
    source_ref: Mapping
    catalog_ref: Mapping
    budget_ref: Mapping
    network_scope: str
    namespace: str
    namespace_uid: str
    cluster_uid: str
    manifest_digest: str
    targets: tuple[Mapping, ...]
    backing: tuple[Mapping, ...]

    @classmethod
    def from_dict(cls, value):
        expected = {"schema_version", "source_ref", "catalog_ref", "budget_ref",
                    "network_scope", "namespace", "namespace_uid", "cluster_uid", "manifest_digest", "targets", "backing"}
        if not isinstance(value, dict) or set(value) != expected or value["schema_version"] != "cityverse.infrastructure-policy/v2":
            raise ValueError("invalid infrastructure commissioning policy")
        data = dict(value)
        del data["schema_version"]
        for name in ("source_ref", "catalog_ref", "budget_ref"):
            data[name] = ref(data[name])
        for name in ("network_scope", "namespace", "namespace_uid", "cluster_uid"):
            require_id(data[name])
        require_digest(data["manifest_digest"])
        if data["source_ref"]["digest"] != data["manifest_digest"]:
            raise ValueError("commissioning ref does not pin manifest")
        target_fields = {"resource_id", "kind", "management_mode", "manifest_entry_id", "checks",
                         "namespace", "name", "native_uid", "image_digest", "configuration_digest", "site_id", "node_id", "slice_id"}
        targets = []
        for target in data["targets"]:
            if not isinstance(target, dict) or set(target) not in (target_fields, target_fields | {'binding_mode'}):
                raise ValueError("invalid commissioned target fields")
            dynamic = 'binding_mode' in target
            if dynamic and (target['binding_mode'] != 'commissioned-deployment-owners/v1'
                    or target['management_mode'] != 'bootstrap' or target['kind'] not in {'core', 'upf', 'gnb'}):
                raise ValueError('invalid commissioned deployment owner binding mode')
            InfrastructureDependencyRequirement(**{key: target[key] for key in
                ("resource_id", "kind", "management_mode", "manifest_entry_id", "checks")})
            protocol_checks = {'gnb': {'ngap'}, 'upf': {'kubernetes_ready','smf_registry'}, 'receiver': {'n6_receiver'},
                               'core': {'kubernetes_ready'}, 'node': {'network','capacity'}, 'site': {'capacity'}}
            if not protocol_checks[target['kind']] <= set(target['checks']):
                raise ValueError('Commissioned target lacks required native protocol checks')
            for name in ("namespace", "name", "native_uid"):
                if name == 'namespace' or target[name] is not None or not dynamic:
                    require_id(target[name])
            for name in ("image_digest", "configuration_digest"):
                if target[name] is not None or not dynamic:
                    require_digest(target[name])
            if target["slice_id"] is not None:
                require_id(target["slice_id"])
            for name in ('site_id','node_id'):
                if target[name] is not None:
                    require_id(target[name])
            targets.append(MappingProxyType({**target, "checks": tuple(target["checks"])}))
        if not targets or len({item["resource_id"] for item in targets}) != len(targets):
            raise ValueError("nonempty unique commissioned targets required")
        core = [item for item in targets if item['kind'] == 'core']
        if core and not any('smf_registry' in item['checks'] for item in core):
            raise ValueError('Core manifest must include explicit SMF native registry dependency')
        backing_fields = {"backing_id", "backing_uid", "cpu_millicores", "memory_mib", "site_ceilings"}
        backing = []
        for item in data["backing"]:
            if not isinstance(item, dict) or set(item) != backing_fields:
                raise ValueError("invalid backing commissioning fields")
            require_id(item["backing_id"])
            require_id(item["backing_uid"])
            if any(type(item[key]) is not int or item[key] <= 0 for key in ("cpu_millicores", "memory_mib")):
                raise ValueError("positive backing ceiling required")
            if not isinstance(item["site_ceilings"], dict) or not item["site_ceilings"]:
                raise ValueError("explicit site ceilings required")
            ceilings = {}
            for site, capacity in item["site_ceilings"].items():
                require_id(site)
                if (not isinstance(capacity, dict) or set(capacity) != {"cpu_millicores", "memory_mib"}
                        or any(type(v) is not int or v <= 0 for v in capacity.values())):
                    raise ValueError("invalid site ceiling")
                ceilings[site] = MappingProxyType(dict(capacity))
            backing.append(MappingProxyType({**item, "site_ceilings": MappingProxyType(ceilings)}))
        if not backing or len({item["backing_id"] for item in backing}) != len(backing):
            raise ValueError("unique native backing required")
        if len({item['backing_uid'] for item in backing}) != len(backing):
            raise ValueError('Physical backing identity cannot be counted under multiple logical IDs')
        data["targets"], data["backing"] = tuple(targets), tuple(backing)
        # The content hash excludes its own ref/digest, but binds source identity and revision.
        content = {key: wire(item) for key, item in data.items() if key not in {"manifest_digest", "source_ref"}}
        content["source"] = {key: data["source_ref"][key] for key in ("id", "revision")}
        if digest(content) != data["manifest_digest"]:
            raise ValueError("commissioning manifest digest mismatch")
        return cls(**data)

    def definition(self, principal_id, allocation_id, *, revision=1):
        return InfrastructureIntentDefinition(
            intent_id="infra-" + sha256(allocation_id.encode()).hexdigest()[:40], revision=revision,
            principal_id=principal_id, allocation_id=allocation_id, source_event_id=self.source_ref["id"],
            commissioning_ref=self.source_ref, catalog_ref=self.catalog_ref, budget_ref=self.budget_ref,
            network_scope=self.network_scope, namespace_uid=self.namespace_uid,
            required_dependencies=tuple(InfrastructureDependencyRequirement(**{key: item[key] for key in
                ("resource_id", "kind", "management_mode", "manifest_entry_id", "checks")}) for item in self.targets),
            provenance="commissioned-baseline/v2")
