"""Authority and lifecycle contracts for continuous city allocations."""

from backend.onprem.core.time_codec import iso_datetime
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
import re


MAX_REVISION = 2**53 - 1
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")


class AllocationConflict(ValueError):
    """A revision, ownership, lease, or idempotency check failed."""


def require_id(value: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 128:
        raise ValueError("invalid ID")
    return value


def require_revision(value: int) -> int:
    if type(value) is not int or not 1 <= value <= MAX_REVISION:
        raise ValueError("invalid revision")
    return value


def require_digest(value: str) -> str:
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise ValueError("invalid digest")
    return value


class AllocationStatus(StrEnum):
    ACTIVE = "active"
    RELEASING = "releasing"
    RELEASED = "released"


class DemandStatus(StrEnum):
    ACCEPTED = "accepted"
    PLANNING_INFRASTRUCTURE = "planning_infrastructure"
    PREPARING_INFRASTRUCTURE = "preparing_infrastructure"
    ADMITTING_SESSIONS = "admitting_sessions"
    MEASURING = "measuring"
    OPERATING = "operating"
    BLOCKED = "blocked"
    RECOVERY_REQUIRED = "recovery_required"
    DRAINING_DEMAND = "draining_demand"
    RELEASED = "released"


class ResourceStatus(StrEnum):
    INACTIVE = "inactive"
    PROVISIONING = "provisioning"
    READY = "ready"
    DRAINING = "draining"
    REMOVING = "removing"
    UNKNOWN = "unknown"
    FAILED = "failed"


# B6 resource phases. Application has no commissioned phase contract yet.
RESOURCE_PHASES = {
    "node": frozenset({"requested", "capacity_reserved", "provider_created", "joining",
        "node_registered", "network_verified", "runtime_verified", "allocatable_verified",
        "ready", "draining", "unregistering", "provider_releasing", "released"}),
    "site": frozenset({"declared", "capacity_reserved", "network_verifying", "ready",
        "draining", "inactive"}),
    "gnb": frozenset({"declared", "activation_reserved", "creating", "ngap_verifying",
        "ready", "quiescing", "contexts_draining", "removing", "inactive"}),
    "upf": frozenset({"reserve", "create", "interfaces_verified", "smf_registered",
        "pfcp_and_path_verified", "selection_ready", "admissions_installed", "serving",
        "quiesce", "sessions_drained", "unregister", "native_absence_verified",
        "reservations_released"}),
    "application": frozenset(),
}
INITIAL_RESOURCE_PHASES = {"node": "requested", "site": "declared", "gnb": "declared",
                           "upf": "reserve"}


class LeaseStatus(StrEnum):
    RESERVED = "reserved"
    ACTIVE = "active"
    RELEASING = "releasing"
    RELEASED = "released"
    QUARANTINED = "quarantined"


class ReservationStatus(StrEnum):
    HELD = "held"
    COMMITTED = "committed"
    RELEASING = "releasing"
    RELEASED = "released"
    QUARANTINED = "quarantined"


class BindingStatus(StrEnum):
    PENDING = "pending"
    ADMITTING = "admitting"
    SERVING = "serving"
    RETIRING = "retiring"
    RETIRED = "retired"
    RECOVERY_REQUIRED = "recovery_required"


TRANSITIONS = {
    AllocationStatus: {
        "active": {"releasing"}, "releasing": {"released"}, "released": set(),
    },
    DemandStatus: {
        "accepted": {"planning_infrastructure", "draining_demand"},
        "planning_infrastructure": {"preparing_infrastructure", "admitting_sessions", "measuring", "blocked", "recovery_required", "draining_demand"},
        "preparing_infrastructure": {"admitting_sessions", "measuring", "blocked", "recovery_required", "draining_demand"},
        "admitting_sessions": {"measuring", "blocked", "recovery_required", "draining_demand"},
        "measuring": {"operating", "blocked", "recovery_required", "draining_demand"},
        "operating": {"planning_infrastructure", "blocked", "recovery_required", "draining_demand"},
        "blocked": {"draining_demand"}, "recovery_required": {"draining_demand"},
        "draining_demand": {"released", "blocked", "recovery_required"}, "released": set(),
    },
    ResourceStatus: {
        "inactive": {"provisioning", "unknown"}, "provisioning": {"ready", "unknown", "failed"},
        "ready": {"draining", "unknown", "failed"}, "draining": {"removing", "unknown", "failed"},
        "removing": {"inactive", "unknown", "failed"}, "unknown": {"inactive", "provisioning", "ready", "draining", "removing", "failed"},
        "failed": {"inactive", "provisioning", "ready", "draining", "removing", "unknown"},
    },
    LeaseStatus: {
        "reserved": {"active", "released", "quarantined"}, "active": {"releasing", "quarantined"},
        "releasing": {"released", "quarantined"}, "quarantined": {"reserved", "active", "releasing"}, "released": set(),
    },
    ReservationStatus: {
        "held": {"committed", "released", "quarantined"}, "committed": {"releasing", "quarantined"},
        "releasing": {"released", "quarantined"}, "quarantined": {"held", "committed", "releasing"}, "released": set(),
    },
    BindingStatus: {
        "pending": {"admitting", "recovery_required"}, "admitting": {"serving", "recovery_required"},
        "serving": {"retiring", "recovery_required"}, "retiring": {"retired", "recovery_required"},
        "recovery_required": {"pending", "admitting", "serving", "retiring"}, "retired": set(),
    },
}


def validate_transition(enum_type: type[StrEnum], before: str, after: str, *, resume_status: str | None = None, proof_ref: str | None = None) -> None:
    enum_type(before)
    enum_type(after)
    if resume_status is not None:
        enum_type(resume_status)
        if resume_status in {"blocked", "recovery_required", "quarantined", "released", "retired"}:
            raise ValueError("invalid resume_status")
    allowed = TRANSITIONS[enum_type][before]
    if before in {"blocked", "recovery_required", "quarantined"} and after == resume_status:
        pass
    elif after not in allowed:
        raise ValueError(f"invalid {enum_type.__name__} transition: {before} -> {after}")
    if after in {"blocked", "recovery_required", "quarantined"} and resume_status is None:
        raise ValueError("resume_status required")
    if after == "released" and enum_type in {DemandStatus, LeaseStatus, ReservationStatus} and proof_ref is None:
        raise ValueError("release proof required")


@dataclass(frozen=True)
class AllocationScope:
    principal_id: str
    allocation_id: str
    infrastructure_intent_id: str
    allocation_revision: int
    demand_revision: int
    demand_id: str | None
    lease_versions: dict[str, int]
    reservation_ids: tuple[str, ...]
    evidence_refs: tuple[str, ...]
    allowed_actions: tuple[str, ...]
    target_ids: tuple[str, ...]
    valid_until: datetime | None
    schema_version: str = "cityverse.allocation-scope/v1"

    def __post_init__(self) -> None:
        if self.schema_version != "cityverse.allocation-scope/v1":
            raise ValueError("unsupported scope schema")
        for value in (self.principal_id, self.allocation_id, self.infrastructure_intent_id):
            require_id(value)
        if self.demand_id is not None:
            require_id(self.demand_id)
        require_revision(self.allocation_revision)
        require_revision(self.demand_revision)
        if not isinstance(self.lease_versions, dict):
            raise ValueError("invalid lease versions")
        for resource_id, version in self.lease_versions.items():
            require_id(resource_id)
            require_revision(version)
        for items in (self.reservation_ids, self.evidence_refs, self.allowed_actions, self.target_ids):
            if len(set(items)) != len(items):
                raise ValueError("duplicate scope member")
            for item in items:
                require_id(item)
        if self.valid_until is None and not any((self.lease_versions, self.allowed_actions, self.target_ids,
                                                self.reservation_ids, self.evidence_refs)):
            return
        if not isinstance(self.valid_until, datetime) or self.valid_until.tzinfo is None or self.valid_until.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError("valid_until must be UTC")

    def to_record(self) -> dict:
        return {
            "schema_version": self.schema_version, "principal_id": self.principal_id,
            "allocation_id": self.allocation_id, "infrastructure_intent_id": self.infrastructure_intent_id,
            "allocation_revision": self.allocation_revision, "demand_revision": self.demand_revision,
            "demand_id": self.demand_id, "lease_versions": dict(self.lease_versions),
            "reservation_ids": list(self.reservation_ids), "evidence_refs": list(self.evidence_refs),
            "allowed_actions": list(self.allowed_actions), "target_ids": list(self.target_ids),
            "valid_until": self.valid_until.isoformat().replace("+00:00", "Z") if self.valid_until else None,
        }

    @classmethod
    def from_record(cls, value: dict) -> "AllocationScope":
        fields = {"schema_version", "principal_id", "allocation_id", "infrastructure_intent_id",
                  "allocation_revision", "demand_revision", "demand_id", "lease_versions",
                  "reservation_ids", "evidence_refs", "allowed_actions", "target_ids", "valid_until"}
        if not isinstance(value, dict) or set(value) != fields:
            raise ValueError("invalid scope fields")
        if value["valid_until"] is not None and not isinstance(value["valid_until"], str):
            raise ValueError("invalid scope deadline")
        try:
            deadline = iso_datetime(value["valid_until"]) if value["valid_until"] is not None else None
        except ValueError as exc:
            raise ValueError("invalid scope deadline") from exc
        if not isinstance(value["lease_versions"], dict):
            raise ValueError("invalid lease versions")
        for name in ("reservation_ids", "evidence_refs", "allowed_actions", "target_ids"):
            if not isinstance(value[name], list):
                raise ValueError(f"invalid {name}")
        return cls(
            principal_id=value["principal_id"], allocation_id=value["allocation_id"],
            infrastructure_intent_id=value["infrastructure_intent_id"],
            allocation_revision=value["allocation_revision"], demand_revision=value["demand_revision"],
            demand_id=value["demand_id"], lease_versions=value["lease_versions"],
            reservation_ids=tuple(value["reservation_ids"]), evidence_refs=tuple(value["evidence_refs"]),
            allowed_actions=tuple(value["allowed_actions"]), target_ids=tuple(value["target_ids"]),
            valid_until=deadline, schema_version=value["schema_version"],
        )


@dataclass(frozen=True)
class DemandReleaseProof:
    demand_id: str
    round_id: str
    allocation_id: str
    evidence_ref: str
    observed_at: datetime
    traffic_stop_ref: str
    policy_release_ref: str
    admission_release_ref: str
    lease_release_ref: str

    def __post_init__(self) -> None:
        for value in (self.demand_id, self.round_id, self.allocation_id, self.evidence_ref,
                      self.traffic_stop_ref, self.policy_release_ref,
                      self.admission_release_ref, self.lease_release_ref):
            require_id(value)
        if self.observed_at.tzinfo is None or self.observed_at.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError("observed_at must be UTC")


@dataclass(frozen=True)
class CityDemandClaim:
    principal_id: str
    allocation_id: str
    infrastructure_intent_id: str
    demand_id: str
    round_id: str
    allocation_revision: int
    demand_revision: int
    demand_status: str
    scope: AllocationScope
    mode: str = "continuous"

    def __post_init__(self) -> None:
        for value in (self.principal_id, self.allocation_id, self.infrastructure_intent_id,
                      self.demand_id, self.round_id):
            require_id(value)
        require_revision(self.allocation_revision)
        require_revision(self.demand_revision)
        DemandStatus(self.demand_status)
        if self.mode != "continuous":
            raise ValueError("city demand claim must be continuous")
        if (not isinstance(self.scope, AllocationScope)
                or self.scope.principal_id != self.principal_id
                or self.scope.allocation_id != self.allocation_id
                or self.scope.infrastructure_intent_id != self.infrastructure_intent_id
                or self.scope.demand_id != self.demand_id
                or self.scope.allocation_revision != self.allocation_revision
                or self.scope.demand_revision != self.demand_revision):
            raise ValueError("city demand scope does not match its durable claim")
