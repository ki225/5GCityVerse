"""Validate the pinned profiles and capabilities used to declare city workloads."""
from typing import Literal

from .definitions import Value


class ApplicationPort(Value):
    name: str
    protocol: Literal["TCP", "UDP"]
    port: int
    purpose: Literal["control", "probe", "workload"]
    direction: Literal["uplink", "downlink", "bidirectional"]


class BoundedOperationPolicy(Value):
    max_attempts: int
    timeout_ms: int


class DrainPolicy(Value):
    timeout_ms: int
    on_timeout: Literal["retain-and-wait-for-user"]


class RetentionPolicy(Value):
    mode: Literal["manual-removal", "ttl"]
    ttl_seconds: int | None
    results_store_ref: str
    require_content_digest: bool


class ApplicationExecutionPolicy(Value):
    probe: BoundedOperationPolicy
    startup_retry: BoundedOperationPolicy
    drain: DrainPolicy
    retention: RetentionPolicy
    require_ue_user_plane_probe: bool
    require_return_path: bool
    stop_scope: Literal["scenario-owned-traffic"]
    require_stop_proof: bool
    require_saved_results_before_cleanup: bool
    require_empty_consumer_census: bool


class TrafficProfile(Value):
    adapter: Literal["iperf3-traffic-manager"]
    purpose: Literal["workload", "probe"]
    protocol: Literal["TCP", "UDP"]
    direction: Literal["uplink", "downlink", "bidirectional"]
    offered_bps: int
    parallel_flows: int
    measurement_window_ms: int
    repeat_workload: bool

from backend.onprem.core.struct_digest import digest

import msgspec

from backend.onprem.domain.city.definitions import Position, Resources


class CapacityProfile(Value):
    cap: Resources


class NfLimit(Value):
    nf_type: str
    max_instances: int


class NfProfile(Value):
    limits: tuple[NfLimit, ...]


class Service(Value):
    id: str
    sst: int
    sd: str | None
    dnn: str


class ServiceCatalog(Value):
    services: tuple[Service, ...]


class UeIdentity(Value, omit_defaults=True):
    ue_id: str
    credential_ref: str
    service_ids: tuple[str, ...]
    # Only used by bootstrap.accessMode nearest-deployed-gnb; omitted otherwise
    # so existing identity profile digests are unchanged.
    bootstrap_position: Position | None = None


class ResidentContainerBudget(Value):
    requests: Resources
    memory_limit_bytes: int


class ResidentPodProfile(Value):
    traffic_manager_image: str
    ue: ResidentContainerBudget
    traffic: ResidentContainerBudget
    config: ResidentContainerBudget

    def validate(self, total, memory_limit_bytes=None):
        import re
        if not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', self.traffic_manager_image):
            raise ValueError('Resident traffic manager image must be digest pinned')
        for budget in (self.ue, self.traffic, self.config):
            if (budget.requests.cpu_millicores <= 0 or budget.requests.memory_bytes <= 0
                    or budget.memory_limit_bytes < budget.requests.memory_bytes):
                raise ValueError('Explicit positive resident container budgets required')
        regular = self.ue.requests.plus(self.traffic.requests)
        effective = Resources(max(regular.cpu_millicores, self.config.requests.cpu_millicores),
                              max(regular.memory_bytes, self.config.requests.memory_bytes))
        if effective != total:
            raise ValueError('Resident whole-Pod requests differ from perUeResources')
        limit = max(self.ue.memory_limit_bytes + self.traffic.memory_limit_bytes, self.config.memory_limit_bytes)
        if memory_limit_bytes is not None and limit != memory_limit_bytes:
            raise ValueError('Resident whole-Pod memory limit differs from bootstrap policy')

    def validate_manifest(self, spec):
        regular, init = spec.get('containers', []), spec.get('initContainers', [])
        if (len(regular) != 2 or {c.get('name') for c in regular} != {'ue', 'traffic'}
                or len(init) != 1 or init[0].get('name') != 'config'):
            raise ValueError('Resident manifest container census differs from budget')
        for container in regular + init:
            budget = getattr(self, container['name'])
            expected = dict(requests=dict(cpu=f'{budget.requests.cpu_millicores}m', memory=str(budget.requests.memory_bytes)),
                            limits=dict(memory=str(budget.memory_limit_bytes)))
            if container.get('resources') != expected:
                raise ValueError('Rendered resident container budget mismatch')
        traffic = next(c for c in regular if c['name'] == 'traffic')
        if (traffic.get('image') != self.traffic_manager_image
                or traffic.get('command') != ['/usr/local/bin/cityverse-traffic-manager'] or traffic.get('args')):
            raise ValueError('Resident idle manager image or command differs from commission')


class IdentityProfile(Value, omit_defaults=True):
    identities: tuple[UeIdentity, ...]
    per_ue_resources: Resources
    resident_pod: ResidentPodProfile | None = None


class CoreReadinessProbe(Value):
    protocol: Literal["mongodb-ping", "nrf-http"]
    container_name: str
    port: int


class CoreComponent(Value):
    name: str
    kind: Literal["nf", "platform"]
    nf_type: str | None
    count: int
    resources: Resources
    depends_on: tuple[str, ...] = ()
    readiness_probe: CoreReadinessProbe | None = None


class CoreProfile(Value):
    approved: bool
    components: tuple[CoreComponent, ...]
    supported_service_ids: tuple[str, ...]
    ran_resources: Resources
    max_registered_ues: int

    def validate_dependencies(self):
        components = {row.name: row for row in self.components}
        if len(components) != len(self.components):
            raise ValueError('Duplicate bootstrap component identity')
        visiting, visited = set(), set()
        def visit(name):
            if name in visiting:
                raise ValueError('Bootstrap dependency cycle')
            if name in visited:
                return
            visiting.add(name)
            row = components[name]
            if len(set(row.depends_on)) != len(row.depends_on):
                raise ValueError('Duplicate bootstrap dependency')
            for dependency in row.depends_on:
                if dependency not in components:
                    raise ValueError('Unknown bootstrap dependency')
                visit(dependency)
            probe = row.readiness_probe
            if probe is not None and (not probe.container_name.strip() or not 1 <= probe.port <= 65535
                    or (probe.protocol == 'mongodb-ping' and (row.kind != 'platform' or row.name != 'mongodb'))
                    or (probe.protocol == 'nrf-http' and row.nf_type != 'NRF')):
                raise ValueError('Invalid bootstrap functional readiness probe')
            visiting.remove(name)
            visited.add(name)
        for name in components:
            visit(name)


class ConnectivityLink(Value):
    from_id: str
    to_id: str
    interface: str
    reachable: bool
    declared_delay_ms: float


class ConnectivityProfile(Value):
    links: tuple[ConnectivityLink, ...]


class ApplicationCatalog(Value):
    """References only. Adapter-specific application schemas belong to runtime."""
    profile_ids: tuple[str, ...]


class NfAdmissionRule(Value):
    nf_type: str
    required_interfaces: tuple[str, ...]
    require_pfcp: bool
    allow_near_limit: bool


class AdmissionProfile(Value):
    """Explicit implemented accounting mode, never inferred from usage or limits."""
    resource_basis: str
    overcommit: str
    nf_rules: tuple[NfAdmissionRule, ...]


class ApplicationProfile(Value):
    adapter: Literal["iperf3-traffic-manager"]
    server_image_ref: str
    client_image_ref: str
    tool_version: str
    service_ids: tuple[str, ...]
    max_concurrent_flows_per_instance: int
    resources: Resources
    # An older declaration remains readable, but missing execution fields are not
    # treated as executable defaults by the application runtime query.
    ports: tuple[ApplicationPort, ...] | None = None
    placement: Literal["central-only"] | None = None
    execution_policy_ref: str | None = None


class StartupPolicy(Value):
    admission_profile_ref: str
    max_attempts_per_demand: int
    attempt_timeout_ms: int
    smf_instance_id: str


# Startup time budget: the single source of the rule. `attemptTimeoutMs` bounds ONE city
# inventory and ONE demand's revalidation+send; every demand gets its own window instead of
# sharing one. A scenario takes one opening inventory, one shared verification inventory per
# dispatch round and at most MAX_STARTUP_REPLANS extra rounds for stale candidates.
MAX_STARTUP_REPLANS = 1


def startup_window_ms(policy: StartupPolicy) -> int:
    return policy.attempt_timeout_ms


def startup_budget_ms(policy: StartupPolicy, demand_count: int) -> int:
    """Upper bound of the inventory and send windows of one startup; grows by one window per demand."""
    inventories = 2 + MAX_STARTUP_REPLANS  # opening + verification + replan rounds
    return (inventories + max(0, demand_count) * (1 + MAX_STARTUP_REPLANS)) * startup_window_ms(policy)


class ProfileRecord(Value):
    ref: str
    version: str
    kind: Literal["capacity", "nf", "services", "identity", "core", "connectivity", "applications", "admission", "application", "startup", "application-execution", "traffic"]
    payload: bytes
    digest: str


TYPES = {"capacity": CapacityProfile, "nf": NfProfile, "services": ServiceCatalog,
         "identity": IdentityProfile, "core": CoreProfile,
         "connectivity": ConnectivityProfile, "applications": ApplicationCatalog,
         "admission": AdmissionProfile, "application": ApplicationProfile, "startup": StartupPolicy,
         "application-execution": ApplicationExecutionPolicy, "traffic": TrafficProfile}


def profile_record(ref: str, version: str, kind: str, data: object) -> ProfileRecord:
    """Copy and type-check supplied data; secrets must remain external references."""
    if not ref.strip() or not version.strip() or kind not in TYPES:
        raise ValueError("profile ref, version and recognized kind are required")
    typed = msgspec.convert(msgspec.to_builtins(data), type=TYPES[kind], strict=True)
    if isinstance(typed, CoreProfile):
        typed.validate_dependencies()
    return ProfileRecord(ref, version, kind, msgspec.json.encode(typed), digest(typed))


class ProfileCatalog:
    """Read-only resolver owns an immutable copy; caller dictionaries cannot alter pins."""

    def __init__(self, records: tuple[ProfileRecord, ...]):
        # Struct constructors do not perform runtime type checking. Normalize each
        # record before retaining it: in particular a bytearray supplied to payload
        # must never remain aliased to caller-owned mutable storage.
        normalized = tuple(msgspec.convert(msgspec.to_builtins(p), type=ProfileRecord, strict=True)
                           for p in records)
        if len({p.ref for p in normalized}) != len(normalized):
            raise ValueError("duplicate profile reference")
        verified = []
        for p in normalized:
            typed = msgspec.json.decode(p.payload, type=TYPES[p.kind])
            if isinstance(typed, CoreProfile):
                typed.validate_dependencies()
            if digest(typed) != p.digest or not p.ref.strip() or not p.version.strip():
                raise ValueError("invalid profile pin")
            verified.append(p)
        self._records = tuple(verified)

    def resolve(self, ref: str, kind: str) -> tuple[ProfileRecord, object]:
        for record in self._records:
            if record.ref == ref:
                if record.kind != kind:
                    raise ValueError(f"expected {kind} profile, found {record.kind}")
                return record, msgspec.json.decode(record.payload, type=TYPES[kind])
        raise LookupError("profile reference is not present in the supplied catalog")

import re


NATIVE_IMAGE_DIGEST = re.compile(r"(?:^|@)(sha256:[0-9a-f]{64})$")

DIRECTIONAL_RECEIVER_INTERVAL_SECONDS = 5


def validate_workload_profile(traffic, offered_bps):
    if (traffic.purpose != "workload" or traffic.parallel_flows != 1 or traffic.protocol != "UDP"
            or traffic.direction not in {"uplink", "downlink"} or not traffic.repeat_workload
            or traffic.offered_bps != offered_bps or traffic.offered_bps % 1000
            or not 1000 <= traffic.offered_bps <= 20_000_000 or traffic.measurement_window_ms % 1000
            or not 1000 <= traffic.measurement_window_ms <= 29000):
        raise ValueError("Explicit supported single-direction continuous workload profile required")
