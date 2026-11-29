"""Ports shared by city commands, scenario scheduling, and native adapters."""
from backend.onprem.core.errors import EvidenceConflict

from backend.onprem.core.time_codec import iso_datetime
from dataclasses import dataclass, field
from datetime import datetime, timezone
from types import MappingProxyType
from typing import Protocol
import re
import json
import math

from backend.onprem.domain.intents.allocations import AllocationScope, DemandReleaseProof, RESOURCE_PHASES, require_digest, require_id, require_revision



@dataclass(frozen=True)
class ManualResizeAccounting:
    """Immutable exact local experiment identity, not an AI execution grant.

    Store canonical JSON rather than a shallowly frozen nested mapping. Neither
    the caller's dictionaries nor a returned wire copy can mutate this value.
    Phase is deliberately absent: only the canonical operation/ledgers own it.
    """
    document: str

    def __post_init__(self):
        from backend.onprem.domain.intents.action_contracts import ActionRequest
        from backend.onprem.domain.intents.contracts import spaced_json_digest
        from backend.onprem.domain.intents.attachment_contracts import validate_binding
        value = json.loads(self.document)
        fields = {'schemaVersion', 'operationId', 'principalId', 'intentId', 'intentRevision',
            'request', 'requestDigest', 'binding', 'roundSequence', 'cityScope', 'authority',
            'universe', 'leaseScopes', 'commissionDigest', 'configRevision'}
        if type(value) is not dict or set(value) != fields or value['schemaVersion'] != 'cityverse.manual-resize-accounting/v1':
            raise ValueError('manual_resize_accounting_schema_invalid')
        for key in ('operationId', 'principalId', 'intentId', 'configRevision'):
            require_id(value[key])
        require_revision(value['intentRevision'])
        require_revision(value['roundSequence'])
        if type(value['commissionDigest']) is not str or not re.fullmatch('[0-9a-f]{64}', value['commissionDigest']):
            raise ValueError('manual_resize_commission_digest_invalid')
        validate_binding(value['binding'])
        request = value['request']
        request_fields = {'measurement_id', 'intent_id', 'intent_revision', 'scenario_binding',
            'target_id', 'allocation_id', 'expected_allocation_revision', 'cpu_request', 'deadline'}
        if (type(request) is not dict or set(request) != request_fields
                or value['requestDigest'] != spaced_json_digest(request)
                or request['intent_id'] != value['intentId'] or request['intent_revision'] != value['intentRevision']
                or request['scenario_binding'] != value['binding']
                or type(request['deadline']) not in (int, float) or not math.isfinite(request['deadline'])):
            raise ValueError('manual_resize_request_binding_invalid')
        scope = AllocationScope.from_record(value['cityScope'])
        if scope.principal_id != value['principalId'] or scope.allocation_id != request['allocation_id']:
            raise ValueError('manual_resize_city_scope_invalid')
        authority = value['authority']
        authority_fields = {'target','namespace','podUid','resourceVersion','container','nodeName','nodeUid','siteId',
            'beforeResources','afterResources','beforeAmount','afterAmount','beforeLeaves','afterLeaves',
            'configurationDigest','afterConfigurationDigest','nativeEpoch','actionRequest','policyDigest'}
        if type(authority) is not dict or set(authority) != authority_fields:
            raise ValueError('manual_resize_native_authority_invalid')
        action = ActionRequest.from_dict(authority['actionRequest'])
        if (action.action != 'resize_nf' or action.owner_id != value['intentId']
                or action.operation_id != value['operationId'] or action.target_id != authority['target']
                or action.expected_version != authority['resourceVersion']
                or action.parameters.get('container') != authority['container']
                or action.parameters.get('resources') != authority['afterResources']
                or action.session_keys):
            raise ValueError('manual_resize_action_binding_invalid')
        before, after = authority['beforeResources'], authority['afterResources']
        expected = json.loads(json.dumps(before))
        expected['requests']['cpu'] = request['cpu_request']
        if after != expected or before == after:
            raise ValueError('manual_resize_cpu_only_required')
        universe = value['universe']
        if type(universe) is not dict or set(universe) != {'proof','seal','session_keys','service_ids','valid_until'}:
            raise ValueError('manual_resize_universe_invalid')
        proof = universe['proof']
        seal = {k: v for k, v in proof.items() if k != 'observed_at'}
        sessions = proof['sessions']
        keys = sorted(row['session_key'] for row in sessions)
        services = sorted({item for row in sessions for item in row['service_ids']})
        if (proof['source'] != 'native-smf-active-sessions' or proof['complete'] is not True
                or proof['pod_uid'] != authority['podUid'] or universe['seal'] != seal
                or len(set(keys)) != len(keys) or universe['session_keys'] != keys
                or universe['service_ids'] != services or action.parameters.get('impacted_service_ids') != services
                or type(universe['valid_until']) not in (int, float) or not math.isfinite(universe['valid_until'])
                or universe['valid_until'] <= proof['observed_at']):
            raise ValueError('manual_resize_universe_binding_invalid')
        scopes = value['leaseScopes']
        expected_scopes = ['intent:'+value['intentId'], 'resource:'+authority['target'],
            'resource:'+request['target_id'], 'capacity:node:'+authority['nodeName'], *('session:'+k for k in keys)]
        if type(scopes) is not list or len(scopes) != len(set(scopes)) or sorted(scopes) != sorted(expected_scopes):
            raise ValueError('manual_resize_lease_scope_invalid')
        object.__setattr__(self, 'document', json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False))

    @classmethod
    def from_wire(cls, value):
        if type(value) is not dict:
            raise ValueError('manual_resize_accounting_required')
        return cls(json.dumps(value, allow_nan=False))

    def to_wire(self):
        return json.loads(self.document)




def _utc(value: datetime) -> None:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() != timezone.utc.utcoffset(None):
        raise ValueError("UTC datetime required")


def _wire_time(value: str) -> datetime:
    if type(value) is not str:
        raise ValueError("UTC timestamp string required")
    try:
        parsed = iso_datetime(value)
    except ValueError:
        raise ValueError("invalid UTC timestamp") from None
    _utc(parsed)
    return parsed


def _exact_wire(value, version, fields):
    if (type(value) is not dict or set(value) != {"schemaVersion", *fields}
            or value.get("schemaVersion") != version):
        raise ValueError("invalid CRI probe wire fields")
    return value


def _wire_timestamp(value: datetime) -> str:
    _utc(value)
    return value.isoformat().replace("+00:00", "Z")


def _worker_wire(value: object, fields: set[str]) -> dict:
    if type(value) is not dict or set(value) != fields:
        raise ValueError("worker wire fields are incomplete or unknown")
    return value


def _worker_id(value: str) -> str:
    require_id(value)
    if value != value.strip():
        raise ValueError("worker identity cannot have surrounding whitespace")
    return value


@dataclass(frozen=True)
class WorkerCapacity:
    cpu_millicores: int
    memory_mib: int

    def __post_init__(self) -> None:
        if any(type(v) is not int or v <= 0 for v in (self.cpu_millicores, self.memory_mib)):
            raise ValueError("positive worker capacity required")

    @classmethod
    def from_wire(cls, value: object) -> "WorkerCapacity":
        row = _worker_wire(value, {"cpuMillicores", "memoryMiB"})
        return cls(row["cpuMillicores"], row["memoryMiB"])


@dataclass(frozen=True)
class WorkerSupplyChecks:
    network_verified: bool | None
    runtime_verified: bool | None
    allocatable_verified: bool | None

    def __post_init__(self) -> None:
        if any(value is not None and type(value) is not bool for value in
               (self.network_verified, self.runtime_verified, self.allocatable_verified)):
            raise ValueError("invalid worker check")

    @classmethod
    def from_wire(cls, value: object) -> "WorkerSupplyChecks":
        row = _worker_wire(value, {"networkVerified", "runtimeVerified", "allocatableVerified"})
        return cls(row["networkVerified"], row["runtimeVerified"], row["allocatableVerified"])


@dataclass(frozen=True)
class WorkerSupplyRequest:
    operation_id: str
    allocation_id: str
    pool_id: str
    site_id: str
    template_digest: str
    expected_provider_version: str
    capacity: WorkerCapacity
    deadline_at: datetime
    schema_version: str = "cityverse.worker-supply-request/v1"

    def __post_init__(self) -> None:
        if self.schema_version != "cityverse.worker-supply-request/v1":
            raise ValueError("unsupported worker request schema")
        for value in (self.operation_id, self.allocation_id, self.pool_id, self.site_id, self.expected_provider_version):
            _worker_id(value)
        require_digest(self.template_digest)
        if type(self.capacity) is not WorkerCapacity:
            raise ValueError("typed worker capacity required")
        _utc(self.deadline_at)

    @classmethod
    def from_wire(cls, value: object) -> "WorkerSupplyRequest":
        row = _worker_wire(value, {"schemaVersion", "operationId", "allocationId", "poolId",
                                   "siteId", "templateDigest", "expectedProviderVersion", "capacity", "deadlineAt"})
        return cls(row["operationId"], row["allocationId"], row["poolId"], row["siteId"],
                   row["templateDigest"], row["expectedProviderVersion"],
                   WorkerCapacity.from_wire(row["capacity"]), _wire_time(row["deadlineAt"]), row["schemaVersion"])


@dataclass(frozen=True)
class WorkerSupplyReceipt:
    operation_id: str
    allocation_id: str
    provider_resource_id: str
    provider_version: str
    backing_id: str
    node_id: str | None
    node_uid: str | None
    boot_id: str | None
    phase: str
    checks: WorkerSupplyChecks
    capacity_delta: WorkerCapacity | None
    observed_at: datetime
    evidence_ref: str
    schema_version: str = "cityverse.worker-supply-receipt/v1"

    def __post_init__(self) -> None:
        if self.schema_version != "cityverse.worker-supply-receipt/v1":
            raise ValueError("unsupported worker receipt schema")
        for value in (self.operation_id, self.allocation_id, self.provider_resource_id, self.provider_version, self.backing_id,
                      self.evidence_ref):
            _worker_id(value)
        if self.phase not in RESOURCE_PHASES["node"]:
            raise ValueError("invalid worker phase")
        for value in (self.node_id, self.node_uid, self.boot_id):
            if value is not None:
                _worker_id(value)
        if type(self.checks) is not WorkerSupplyChecks:
            raise ValueError("typed worker checks required")
        if self.capacity_delta is not None and type(self.capacity_delta) is not WorkerCapacity:
            raise ValueError("invalid capacity delta")
        _utc(self.observed_at)
        before_registration = {"requested", "capacity_reserved", "provider_created", "joining"}
        identity = (self.node_id, self.node_uid, self.boot_id)
        if (self.phase in before_registration and any(value is not None for value in identity)) or (
                self.phase not in before_registration and any(value is None for value in identity)):
            raise ValueError("worker node identity does not match join phase")
        before_allocatable = {"requested", "capacity_reserved", "provider_created", "joining",
                              "node_registered", "network_verified", "runtime_verified"}
        if self.phase in before_allocatable and self.capacity_delta is not None:
            raise ValueError("capacity delta precedes allocatable verification phase")
        if self.checks.allocatable_verified is not True and self.capacity_delta is not None:
            raise ValueError("capacity delta requires allocatable verification")
        if self.phase == "ready" and (self.capacity_delta is None
                                      or self.checks != WorkerSupplyChecks(True, True, True)):
            raise ValueError("ready worker lacks native proof")

    @classmethod
    def from_wire(cls, value: object) -> "WorkerSupplyReceipt":
        row = _worker_wire(value, {"schemaVersion", "operationId", "allocationId", "providerResourceId",
                                   "providerVersion", "backingId", "nodeId", "nodeUid", "bootId", "phase",
                                   "checks", "capacityDelta", "observedAt", "evidenceRef"})
        delta = row["capacityDelta"]
        return cls(row["operationId"], row["allocationId"], row["providerResourceId"],
                   row["providerVersion"], row["backingId"], row["nodeId"], row["nodeUid"],
                   row["bootId"], row["phase"], WorkerSupplyChecks.from_wire(row["checks"]),
                   None if delta is None else WorkerCapacity.from_wire(delta),
                   _wire_time(row["observedAt"]), row["evidenceRef"], row["schemaVersion"])


@dataclass(frozen=True)
class CriProbeRequest:
    capture_id: str
    node_uid: str
    namespace_uid: str
    pod_uid: str
    container_id: str
    image_digest: str
    configuration_digest: str
    policy_ref: dict
    probe_kind: str
    nonce: str
    deadline_at: datetime
    schema_version: str = "cityverse.cri-probe-request/v1"

    def __post_init__(self) -> None:
        if self.schema_version != "cityverse.cri-probe-request/v1":
            raise ValueError("unsupported probe request schema")
        for value in (self.capture_id, self.node_uid, self.namespace_uid, self.pod_uid, self.container_id, self.nonce):
            require_id(value)
        if re.fullmatch(r"containerd://[0-9a-f]{64}", self.container_id) is None:
            raise ValueError("exact CRI container identity required")
        for value in (self.image_digest, self.configuration_digest):
            require_digest(value)
        if not isinstance(self.policy_ref, dict) or set(self.policy_ref) != {"id", "revision", "digest"}:
            raise ValueError("invalid probe policy ref")
        require_id(self.policy_ref["id"])
        require_digest(self.policy_ref["digest"])
        require_revision(self.policy_ref["revision"])
        if type(self.probe_kind) is not str or self.probe_kind not in {"interface_addresses", "upf_path", "native_status"}:
            raise ValueError("invalid probe kind")
        _utc(self.deadline_at)
        object.__setattr__(self, "policy_ref", MappingProxyType(dict(self.policy_ref)))

    @classmethod
    def from_wire(cls, value: dict) -> "CriProbeRequest":
        _exact_wire(value, "cityverse.cri-probe-request/v1", {
            "captureId", "nodeUid", "namespaceUid", "podUid", "containerId", "imageDigest",
            "configurationDigest", "policyRef", "probeKind", "nonce", "deadlineAt"})
        return cls(value["captureId"], value["nodeUid"], value["namespaceUid"],
                   value["podUid"], value["containerId"], value["imageDigest"],
                   value["configurationDigest"], value["policyRef"], value["probeKind"],
                   value["nonce"], _wire_time(value["deadlineAt"]))

    def to_wire(self) -> dict:
        return {"schemaVersion": self.schema_version, "captureId": self.capture_id,
                "nodeUid": self.node_uid, "namespaceUid": self.namespace_uid,
                "podUid": self.pod_uid, "containerId": self.container_id,
                "imageDigest": self.image_digest, "configurationDigest": self.configuration_digest,
                "policyRef": dict(self.policy_ref), "probeKind": self.probe_kind,
                "nonce": self.nonce, "deadlineAt": _wire_timestamp(self.deadline_at)}


@dataclass(frozen=True)
class CriProbeReceipt:
    capture_id: str
    node_uid: str
    boot_id: str
    pod_uid: str
    container_id: str
    configuration_digest: str
    nonce: str
    probe_kind: str
    started_at: datetime
    finished_at: datetime
    observed_at: datetime
    verdict: str
    reason_code: str | None
    evidence_ref: str
    schema_version: str = "cityverse.cri-probe-receipt/v1"

    def __post_init__(self) -> None:
        if self.schema_version != "cityverse.cri-probe-receipt/v1":
            raise ValueError("unsupported probe receipt schema")
        for value in (self.capture_id, self.node_uid, self.boot_id, self.pod_uid, self.container_id,
                      self.nonce, self.evidence_ref):
            require_id(value)
        if re.fullmatch(r"containerd://[0-9a-f]{64}", self.container_id) is None:
            raise ValueError("exact CRI container identity required")
        require_digest(self.configuration_digest)
        if self.reason_code is not None:
            require_id(self.reason_code)
        if (type(self.probe_kind) is not str or self.probe_kind not in {"interface_addresses", "upf_path", "native_status"}
                or type(self.verdict) is not str or self.verdict not in {"passed", "failed", "unknown"}):
            raise ValueError("invalid probe receipt")
        for value in (self.started_at, self.finished_at, self.observed_at):
            _utc(value)
        if not self.started_at <= self.observed_at <= self.finished_at:
            raise ValueError("invalid probe time order")

    @classmethod
    def from_wire(cls, value: dict) -> "CriProbeReceipt":
        _exact_wire(value, "cityverse.cri-probe-receipt/v1", {
            "captureId", "nodeUid", "bootId", "podUid", "containerId",
            "configurationDigest", "nonce", "probeKind", "startedAt", "finishedAt",
            "observedAt", "verdict", "reasonCode", "evidenceRef"})
        return cls(value["captureId"], value["nodeUid"], value["bootId"], value["podUid"],
                   value["containerId"], value["configurationDigest"], value["nonce"],
                   value["probeKind"], _wire_time(value["startedAt"]),
                   _wire_time(value["finishedAt"]), _wire_time(value["observedAt"]),
                   value["verdict"], value["reasonCode"], value["evidenceRef"])

    def to_wire(self) -> dict:
        return {"schemaVersion": self.schema_version, "captureId": self.capture_id,
                "nodeUid": self.node_uid, "bootId": self.boot_id, "podUid": self.pod_uid,
                "containerId": self.container_id, "configurationDigest": self.configuration_digest,
                "nonce": self.nonce, "probeKind": self.probe_kind,
                "startedAt": _wire_timestamp(self.started_at),
                "finishedAt": _wire_timestamp(self.finished_at),
                "observedAt": _wire_timestamp(self.observed_at),
                "verdict": self.verdict, "reasonCode": self.reason_code,
                "evidenceRef": self.evidence_ref}


class AllocationRepositoryPort(Protocol):
    def get_allocation(self, allocation_id: str, principal_id: str | None = None) -> dict | None: ...
    def get_demand(self, demand_id: str) -> dict | None: ...
    def claim(self, allocation_id: str, demand_id: str, expected_revision: int) -> dict: ...


@dataclass(frozen=True)
class BackingCapacityReceipt:
    """Total physical VM envelope shared by its Kubernetes nodes and sites."""

    backing_id: str
    backing_uid: str
    cpu_millicores: int
    memory_mib: int
    evidence_ref: str
    observed_at: datetime

    def __post_init__(self) -> None:
        for value in (self.backing_id, self.backing_uid, self.evidence_ref):
            require_id(value)
        if any(type(v) is not int or v <= 0 for v in (self.cpu_millicores, self.memory_mib)):
            raise ValueError("positive backing envelope required")
        _utc(self.observed_at)


@dataclass(frozen=True)
class DeploymentCapacityReceipt:
    """Trusted full-host census excluding this ledger's unmaterialized claims.

    occupied includes all native Pods once and other writers' pending requests.
    native_pods contains (UID, site, CPU millicores, memory bytes) for exact
    deployment readbacks only. Unknown ownership/pending state is not complete.
    The source must bracket all six writer journals around its native capture.
    """
    backing_id: str
    backing_uid: str
    node_name: str
    node_uid: str
    cpu_millicores: int
    memory_bytes: int
    occupied_cpu_millicores: int
    occupied_memory_bytes: int
    site_usage: tuple
    native_pods: tuple
    writer_revisions: tuple
    observed_at: datetime
    expires_at: datetime
    evidence_ref: str
    accounted_reservations: tuple = ()
    materialized_claims: tuple = ()
    accounted_resizes: tuple = ()

    def __post_init__(self):
        if (type(self.accounted_resizes) is not tuple
                or len({r[0] for r in self.accounted_resizes}) != len(self.accounted_resizes)):
            raise ValueError('invalid resize reservation fence')
        for identifier, revision in self.accounted_resizes:
            require_id(identifier)
            require_revision(revision)
        for value in (self.backing_id, self.backing_uid, self.node_name, self.node_uid, self.evidence_ref):
            require_id(value)
        for value in (self.cpu_millicores, self.memory_bytes, self.occupied_cpu_millicores,
                      self.occupied_memory_bytes):
            if type(value) is not int or value < 0:
                raise ValueError('invalid deployment capacity amount')
        _utc(self.observed_at)
        _utc(self.expires_at)
        if self.expires_at <= self.observed_at:
            raise ValueError('invalid deployment capacity lifetime')
        expected = {'city-allocations', 'application-journal', 'upf-journal',
                    'intent-journal', 'resident-population', 'runtime-generations'}
        if (type(self.writer_revisions) is not tuple
                or {r[0] for r in self.writer_revisions} != expected
                or len(self.writer_revisions) != len(expected)):
            raise ValueError('complete deployment writer universe required')
        for _, revision in self.writer_revisions:
            require_id(revision)
        if (type(self.accounted_reservations) is not tuple
                or len({r[0] for r in self.accounted_reservations}) != len(self.accounted_reservations)):
            raise ValueError('invalid deployment reservation fence')
        for identifier, revision in self.accounted_reservations:
            require_id(identifier)
            require_revision(revision)
        if (type(self.materialized_claims) is not tuple
                or len({r[1] for r in self.materialized_claims}) != len(self.materialized_claims)):
            raise ValueError('invalid materialized deployment claims')
        for identifier, uid, cpu, memory in self.materialized_claims:
            require_id(identifier)
            require_id(uid)
            if any(type(v) is not int or v < 0 for v in (cpu, memory)):
                raise ValueError('invalid materialized deployment amount')
        for rows, width in ((self.site_usage, 3), (self.native_pods, 4)):
            if type(rows) is not tuple or len({r[0] for r in rows}) != len(rows):
                raise ValueError('duplicate deployment accounting row')
            for row in rows:
                if type(row) is not tuple or len(row) != width:
                    raise ValueError('invalid deployment accounting row')
                require_id(row[0])
                if width == 4 and row[1] is not None:
                    require_id(row[1])
                if any(type(v) is not int or v < 0 for v in row[-2:]):
                    raise ValueError('invalid deployment accounting quantity')


@dataclass(frozen=True)
class CurrentRegistrationBatchAdmission:
    """One batch's revalidated capacity under its live host writer scope."""

    capacity: DeploymentCapacityReceipt
    commission_digest: str
    ue_ids: tuple[str, ...]
    _current_guard: object = field(repr=False, compare=False)

    def assert_current(self, *, capacity, commission_digest, ue_ids):
        if (type(capacity) is not DeploymentCapacityReceipt or capacity is not self.capacity
                or commission_digest != self.commission_digest or ue_ids != self.ue_ids
                or not callable(self._current_guard) or self._current_guard() is not None):
            raise EvidenceConflict('Current registration batch capacity scope differs')


@dataclass(frozen=True)
class BootstrapDeploymentCapacityReceipt:
    """Same-operation capacity facts, not a durable or time-based grant.

    Generic allocation/manual receipts retain their existing lifetime contract.
    The operation deadline bounds this call only and is never persisted.
    """
    facts: tuple
    basis: object
    commission: object
    run_identity: object
    deadline_at: datetime
    closing_guard: object
    facts_digest: str

    @classmethod
    def from_observation(cls, observed, *, basis, commission, run_identity, deadline_at, closing_guard):
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        if (type(observed) is not DeploymentCapacityReceipt or type(basis) is not BootstrapCurrentBasis
                or not callable(closing_guard)):
            raise ValueError('typed bootstrap current capacity provenance required')
        _utc(deadline_at)
        fields = tuple((name, getattr(observed, name)) for name in observed.__dataclass_fields__
                       if name != 'expires_at')
        from backend.onprem.core.struct_digest import digest
        signature = digest({name:value.isoformat() if isinstance(value, datetime) else value
                            for name,value in fields})
        return cls(fields, basis, commission, run_identity, deadline_at, closing_guard, signature)

    def __getattr__(self, name):
        facts = object.__getattribute__(self, 'facts')
        values = dict(facts)
        if name not in values:
            raise AttributeError(name)
        return values[name]

    def assert_write_current(self, *, operation_id, owner_kind, owner_ref):
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        from backend.onprem.core.struct_digest import digest
        fields = set(DeploymentCapacityReceipt.__dataclass_fields__) - {'expires_at'}
        values = dict(self.facts)
        ue_prefix = self.commission.digest + ':ue:'
        expected_owner = (self.commission.digest if self.basis.operation_id.startswith(ue_prefix)
            and any(binding.ue_id == self.basis.operation_id[len(ue_prefix):]
                    for binding in self.commission.bindings) else self.commission.execution_digest)
        signature = digest({name:value.isoformat() if isinstance(value, datetime) else value
                            for name,value in self.facts})
        if (type(self.basis) is not BootstrapCurrentBasis or owner_kind != 'bootstrap'
                or owner_ref != expected_owner
                or datetime.now(timezone.utc) >= self.deadline_at or set(values) != fields
                or len(values) != len(self.facts) or signature != self.facts_digest):
            raise ValueError('bootstrap capacity operation or call deadline differs')
        self.basis.assert_write_current(operation_id=operation_id, commission=self.commission,
            run_identity=self.run_identity)

    def close_cut(self, *, operation_id, owner_kind, owner_ref, claim=None, native_readback=None):
        self.assert_write_current(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)
        if (self.basis.reconciliation_claim is not None
                and (claim is None or claim['id'] != self.basis.reconciliation_claim)):
            raise ValueError('Bootstrap readback-only claim differs')
        self.closing_guard(claim=claim, native_readback=native_readback)
        self.assert_write_current(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)

    def assert_create_current(self, *, operation_id, owner_kind, owner_ref):
        self.assert_write_current(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)
        if self.basis.reconciliation_claim is not None:
            raise ValueError('Bootstrap readback-only basis cannot CREATE')


@dataclass(frozen=True)
class DeploymentReadback:
    """Exact independent Pod readback; not a create response or readiness flag."""
    claim_id: str
    request_digest: str
    pod_uid: str
    pod_resource_version: str
    node_uid: str
    observed_at: datetime
    evidence_ref: str
    native_pods: tuple = ()

    def __post_init__(self):
        for value in (self.claim_id, self.pod_uid, self.pod_resource_version,
                      self.node_uid, self.evidence_ref):
            require_id(value)
        require_digest(self.request_digest)
        _utc(self.observed_at)
        if type(self.native_pods) is not tuple or len({r[0] for r in self.native_pods}) != len(self.native_pods):
            raise ValueError('invalid deployment native Pod set')
        for row in self.native_pods:
            if type(row) is not tuple or len(row) != 3:
                raise ValueError('invalid deployment native Pod')
            require_id(row[0])
            if any(type(v) is not int or v < 0 for v in row[1:]):
                raise ValueError('invalid deployment native Pod amount')


@dataclass(frozen=True)
class DeploymentAbsenceReadback:
    """After explicit removal: old object UID and all owned children absent."""
    claim_id: str
    request_digest: str
    removed_uid: str
    node_uid: str
    observed_at: datetime
    evidence_ref: str

    def __post_init__(self):
        for value in (self.claim_id, self.removed_uid, self.node_uid, self.evidence_ref):
            require_id(value)
        require_digest(self.request_digest)
        _utc(self.observed_at)


@dataclass(frozen=True)
class NativeCapacityReductionReceipt:
    """Future city-scoped shrink/retirement readback; no producer is commissioned yet."""

    operation_id: str
    allocation_id: str
    reservation_id: str
    resource_id: str
    backing_id: str
    backing_uid: str
    pod_uid: str
    container_id: str
    node_uid: str
    before_resource_version: str
    after_resource_version: str
    before_cpu_millicores: int
    after_cpu_millicores: int
    before_memory_mib: int
    after_memory_mib: int
    observed_at: datetime
    evidence_ref: str

    def __post_init__(self) -> None:
        for value in (self.operation_id, self.allocation_id, self.reservation_id,
                      self.resource_id, self.backing_id, self.backing_uid, self.pod_uid,
                      self.container_id, self.node_uid, self.before_resource_version,
                      self.after_resource_version, self.evidence_ref):
            require_id(value)
        for value in (self.before_cpu_millicores, self.after_cpu_millicores,
                      self.before_memory_mib, self.after_memory_mib):
            if type(value) is not int or value < 0:
                raise ValueError("invalid native capacity quantity")
        if (self.after_cpu_millicores > self.before_cpu_millicores
                or self.after_memory_mib > self.before_memory_mib
                or (self.after_cpu_millicores == self.before_cpu_millicores
                    and self.after_memory_mib == self.before_memory_mib)):
            raise ValueError("native readback does not prove capacity reduction")
        _utc(self.observed_at)


class NativeCapacityReductionPort(Protocol):
    async def readback(self, *, operation_id: str, allocation_id: str,
                       reservation_id: str, resource_id: str,
                       deadline_at: datetime) -> NativeCapacityReductionReceipt | None: ...


@dataclass(frozen=True)
class ActiveInfrastructureReceipt:
    operation_id: str
    principal_id: str
    allocation_id: str
    infrastructure_intent_id: str
    catalog_digest: str
    budget_digest: str
    observed_at: datetime
    evidence_ref: str

    def __post_init__(self) -> None:
        for value in (self.operation_id, self.principal_id, self.allocation_id,
                      self.infrastructure_intent_id, self.evidence_ref):
            require_id(value)
        require_digest(self.catalog_digest)
        require_digest(self.budget_digest)
        _utc(self.observed_at)


class CityInfrastructureProvisioner(Protocol):
    async def ensure_active(self, *, operation_id: str, principal_id: str,
                            allocation_id: str, catalog_ref: dict, budget_ref: dict,
                            deadline_at: datetime) -> ActiveInfrastructureReceipt | None: ...


class ResourceInventoryPort(Protocol):
    async def read_context(self, allocation_id: str, *, deadline_at: datetime) -> dict: ...

    async def backing_capacity(self, backing_id: str, *, deadline_at: datetime) -> BackingCapacityReceipt: ...


class ScenarioLifecyclePort(Protocol):
    async def submit_round(self, *, allocation_id: str, demand_id: str, request_id: str) -> str: ...


class AllocationDemandPort(Protocol):
    async def release_demand(self, *, round_id: str, request_id: str,
                             idempotency_key: str, switching: bool) -> DemandReleaseProof | None: ...


@dataclass(frozen=True)
class NativeDemandReleaseReceipt:
    command_id: str
    operation_id: str
    allocation_id: str
    demand_id: str
    round_id: str
    evidence_ref: str
    traffic_stop_ref: str
    policy_release_ref: str
    admission_release_ref: str
    observed_at: datetime

    def __post_init__(self) -> None:
        for value in (self.command_id, self.operation_id, self.allocation_id, self.demand_id,
                      self.round_id, self.evidence_ref, self.traffic_stop_ref,
                      self.policy_release_ref, self.admission_release_ref):
            require_id(value)
        _utc(self.observed_at)


class NativeDemandReleasePort(Protocol):
    async def release(self, *, command_id: str, operation_id: str, allocation_id: str,
                      demand_id: str, round_id: str, deadline_at: datetime) -> NativeDemandReleaseReceipt | None: ...

    async def readback(self, *, command_id: str, operation_id: str, allocation_id: str,
                       demand_id: str, round_id: str, deadline_at: datetime) -> NativeDemandReleaseReceipt | None: ...


class SessionAccessPort(Protocol):
    async def apply(self, command: object) -> object: ...


class PathProbe(Protocol):
    async def probe(self, request: CriProbeRequest) -> CriProbeReceipt: ...


class WorkerSupplyPort(Protocol):
    async def supply(self, request: WorkerSupplyRequest) -> WorkerSupplyReceipt: ...
