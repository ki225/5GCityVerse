"""Define bootstrap proposals and the pinned inputs for their commission."""
from datetime import datetime
from typing import Literal

from .definitions import Issue, Resources, Value
from .observations import CitySnapshot, snapshot_issues
from .profiles import CoreProfile, IdentityProfile
from .validation import ValidatedCity


class PlannedWorkload(Value):
    name: str
    kind: Literal["nf", "platform", "ran", "ue-registration"]
    site_id: str | None
    facility_id: str | None
    host_ref: str
    nf_type: str | None
    count: int
    resources_per_instance: Resources


class BootstrapStage(Value):
    name: str
    requires: tuple[str, ...]
    status: Literal["planned", "not-applicable"]
    evidence_requirements: tuple[str, ...]


class BootstrapPlan(Value):
    schema_version: str
    city_id: str
    config_revision: str
    config_digest: str
    snapshot_revision: str | None
    scope: str
    status: Literal["planned", "blocked"]
    allowlist: tuple[PlannedWorkload, ...]
    stages: tuple[BootstrapStage, ...]
    required_resources: Resources
    preconditions: tuple[str, ...]
    blockers: tuple[Issue, ...]
    ue_mode: Literal["all-register", "infrastructure-only"]
    expected_undeployed_facilities: tuple[str, ...]
    traffic_eligible: bool = False
    ai_adjustment_eligible: bool = False
    gate_reason: str = "bootstrap-not-executed"


def build_bootstrap_plan(city: ValidatedCity, snapshot: CitySnapshot | None,
                         now: datetime) -> BootstrapPlan:
    definition = city.definition
    core: CoreProfile = city.profile(definition.bootstrap.core_profile_ref, "core")
    identity: IdentityProfile = city.profile(definition.ues.identity_profile_ref, "identity")
    central = definition.bootstrap.central_site_id
    gnb = definition.bootstrap.gnb_id
    host = definition.deployment.host_ref
    allowlist = tuple(PlannedWorkload(c.name, c.kind, central, central, host, c.nf_type,
                                     c.count, c.resources) for c in core.components)
    allowlist += (PlannedWorkload("bootstrap-ran", "ran", None, gnb, host, None, 1, core.ran_resources),)
    if definition.ues.count:
        allowlist += (PlannedWorkload("bootstrap-ue-registration", "ue-registration", None, gnb, host,
                                     None, definition.ues.count, identity.per_ue_resources),)
    required = Resources(0, 0)
    for workload in allowlist:
        required = required.plus(workload.resources_per_instance.times(workload.count))
    blockers = []
    if snapshot is None:
        blockers.append(Issue("evidence-unavailable", "$.snapshotRevision", "pinned host capacity evidence required"))
    elif snapshot.city_id != definition.city_id or snapshot.config_revision != city.config_revision:
        blockers.append(Issue("revision-conflict", "$.snapshotRevision", "snapshot city/config revision mismatch"))
    else:
        blockers.extend(snapshot_issues(snapshot, now))
        evidence = snapshot.evidence
        if (evidence.freshness(now) != "fresh" or evidence.completeness != "complete"
                or evidence.revision != snapshot.snapshot_revision or evidence.scope != snapshot.scope
                or snapshot.scope != "city"):
            blockers.append(Issue("evidence-unavailable", "$.snapshotRevision", "fresh complete city snapshot required"))
        capacity = snapshot.host
        if capacity is None:
            blockers.append(Issue("evidence-unavailable", "$.host", "host capacity unknown"))
        elif (capacity.host_id != host or not capacity.failure_domain or capacity.evidence.freshness(now) != "fresh"
              or capacity.evidence.completeness != "complete" or not capacity.accounting_policy_ref
              or capacity.evidence.scope != "host:" + host or capacity.evidence.revision != snapshot.snapshot_revision
              or any(v is None for v in (capacity.allocatable, capacity.allocated, capacity.pending, capacity.system_reserve))):
            blockers.append(Issue("evidence-unavailable", "$.host", "fresh complete scoped host accounting/profile required"))
        else:
            amounts = (capacity.allocatable, capacity.allocated, capacity.pending, capacity.system_reserve)
            if any(v.cpu_millicores < 0 or v.memory_bytes < 0 for v in amounts):
                blockers.append(Issue("evidence-conflict", "$.host", "negative host accounting"))
            total = capacity.allocated.plus(capacity.pending).plus(capacity.system_reserve).plus(required)
            if not total.fits(capacity.allocatable):
                blockers.append(Issue("capacity-exceeded", "$.host", "host headroom cannot admit complete simultaneous bootstrap"))
        # Initial creation plan cannot be used to duplicate a partial/already running bootstrap.
        for field in ("nf_instances", "gnb_instances", "ues", "sessions", "flows"):
            census = getattr(snapshot, field)
            if census is None:
                blockers.append(Issue("evidence-unavailable", "$." + field, "initial-bootstrap census required"))
            elif census:
                blockers.append(Issue("reconciliation-required", "$." + field,
                                      "existing state requires recovery reconciliation; never blindly replay initial plan"))
    stages = (
        BootstrapStage("core", (), "planned", ("native NF and dependency readiness", "single shared UPF capability")),
        BootstrapStage("ran", ("core",), "planned", ("selected gNB native association",)),
        BootstrapStage("ue-registration", ("ran",), "planned" if definition.ues.count else "not-applicable",
                       ("all unique UE registration and selected serving gNB",) if definition.ues.count else ()),
        BootstrapStage("verify", ("core", "ran", "ue-registration"), "planned",
                       ("fresh complete zero PDU/application/server census", "non-allowlisted facilities remain empty")),
    )
    return BootstrapPlan("city-model/v1", definition.city_id, city.config_revision, city.config_digest,
                         snapshot.snapshot_revision if snapshot else None, "city", "blocked" if blockers else "planned",
                         allowlist, stages, required,
                         ("executor must reconcile ownership and reserve atomically before mutation",
                          "no PDU/session/application server creation", "no automatic partial rollback"),
                         tuple(blockers), "all-register" if definition.ues.count else "infrastructure-only",
                         tuple(f.id for f in definition.facilities if f.id not in (central, gnb)),
                         gate_reason="bootstrap-not-executed" if definition.ues.count else "no-ues")

from dataclasses import dataclass
import hashlib
import json
import math
import msgspec
from backend.onprem.domain.city.profiles import ProfileCatalog, ProfileRecord
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.city.population import CityResident
from backend.onprem.domain.evidence.registration import RegistrationOnlyProfile
from backend.onprem.domain.intents.config_revision import resident_successor
from backend.onprem.domain.intents.bootstrap_continuation import (
    BootstrapContinuation,
    require,
    validate_continuation_history,
)


@dataclass(frozen=True)
class BootstrapExecution:
    """Closed execution membership, obtained only from validated durable history.

    This object does not grant source authority or authorize a transition. The
    formal composition revalidates its persisted approval on every use.
    """
    approval: BootstrapContinuation
    preserved_json: bytes

    @classmethod
    def from_history(cls, approval, history, binding, claims, *, now):
        document = approval.document()
        require(type(history) is list and bool(history)
                and history[-1]['approvalDigest'] == approval.approval_digest
                and history[-1]['document'] == document and binding == document['currentBinding'],
                'Execution requires exact persisted continuation')
        validate_continuation_history(history)
        for index, item in enumerate(history):
            previous = BootstrapContinuation.from_document(item['document'], expected_digest=item['approvalDigest']).document()
            require(item['bindingRevision'] == index + 1
                    and previous['executionDigest'] == document['executionDigest']
                    and (not index or previous['previousBinding'] == history[index-1]['document']['currentBinding']),
                    'Execution history chain differs')
        require(history[0]['document']['previousDigest'] == document['executionDigest'],
                'Execution lineage does not originate in durable previous binding')
        require(len({row['id'] for row in claims}) == len(claims), 'Execution duplicate claim identity')
        pins = {p['id']:p['claimDigest'] for p in document['preservedClaims']}
        preserved = [row for row in claims if row['id'] in pins]
        require(len(preserved) == len(pins) and all(
            digest(row) == pins[row['id']] or cls._resident_successor(row, pins[row['id']])
            for row in preserved),
                'Execution preserved claim cut differs')
        result = cls(approval, msgspec.json.encode(preserved))
        targets = set()
        for row in claims:
            require(row['target_key'] not in targets, 'Execution duplicate target claim')
            targets.add(row['target_key'])
            result.inspect_claim(row)
        return result

    _resident_successor = staticmethod(resident_successor)

    @property
    def digest(self):
        return self.approval.document()['executionDigest']

    def parent_pin(self, parent, current):
        bridge = self.approval.document()['parentPlans'].get(parent)
        require(bridge is not None and bridge['current'] == current,
                'Continuation current parent plan differs')
        return bridge['previous'] if bridge['previous'] is not None else current

    def inspect_claim(self, claim):
        """Validate exact membership, including public census representations."""
        from backend.onprem.domain.intents.infrastructure import digest as request_digest
        preserved = json.loads(self.preserved_json)
        old = next((row for row in preserved if row['id'] == claim['id']), None)
        if old is not None:
            fields = ('id', 'revision', 'status', 'owner_kind', 'owner_ref', 'operation_id',
                      'target_key', 'site_id', 'backing_id', 'cpu_millicores', 'memory_bytes')
            require(all(claim.get(k) == old.get(k) for k in fields),
                    'Continuation preserved claim identity or charge changed')
            expected = old['payload']['request']['request_digest']
            if 'request' in claim['payload']:
                require(claim == old, 'Continuation original private claim changed')
            else:
                require(claim['payload'].get('request_digest') == expected,
                        'Continuation public request changed')
            return
        document = self.approval.document()
        parent = claim['operation_id'].removeprefix(self.digest + ':')
        bridge = document['parentPlans'].get(parent)
        children = [] if bridge is None else bridge['unsentChildren']
        matches = [child for child in children if child['targetKey'] == claim['target_key']]
        require(len(matches) == 1 and claim['owner_kind'] == 'bootstrap'
                and claim['owner_ref'] == self.digest and claim['operation_id'] == self.digest + ':' + parent,
                'Continuation child is outside closed execution membership')
        child = matches[0]
        identifier = 'bootstrap-' + hashlib.sha256((claim['operation_id'] + ':' + child['kind'] + ':' + child['name']).encode()).hexdigest()[:40]
        payload = claim['payload']
        actual = payload['request']['request_digest'] if 'request' in payload else payload.get('request_digest')
        require(claim['id'] == identifier and actual == child['requestDigest'],
                'Continuation unsent request changed')
        if 'request' in payload:
            require(request_digest(payload['request']['manifest']) == actual,
                    'Continuation request bytes changed')


@dataclass(frozen=True)
class ResidentBinding:
    ue_id: str
    device_id: str
    supi: str
    credential_ref: str
    network_scope: str
    credential_group: int
    access_service_id: str
    native_access_slice: str
    service_ids: tuple[str, ...]

    def resident(self):
        return CityResident(self.ue_id, self.device_id, self.supi, self.credential_group,
                            self.network_scope, subscription_ref=self.credential_ref,
                            service_ids=self.service_ids)


@dataclass(frozen=True)
class BootstrapPolicy:
    max_attempts_per_target: int
    observation_timeout_ms: int
    batch_interval_seconds: float
    tempo_ms: int
    launch_burst: int
    max_pending: int
    ue_memory_limit_bytes: int

    def __post_init__(self):
        for value in (self.max_attempts_per_target, self.observation_timeout_ms, self.tempo_ms,
                      self.launch_burst, self.max_pending, self.ue_memory_limit_bytes):
            require(type(value) is int and value > 0, 'Explicit positive bootstrap budgets required')
        require(type(self.batch_interval_seconds) in (int, float)
                and math.isfinite(self.batch_interval_seconds) and self.batch_interval_seconds >= 2,
                'Explicit native launch interval required')
        require(self.launch_burst <= 10 and self.launch_burst <= self.max_pending <= 20
                and self.tempo_ms <= 60000, 'Native launch policy unsupported')


@dataclass(frozen=True)
class BootstrapCommission:
    city: object
    compiled_json: bytes
    registration: RegistrationOnlyProfile | None
    bindings: tuple[ResidentBinding, ...]
    mapping_version: str
    policy: BootstrapPolicy
    context: str
    namespace: str
    init_image: str
    digest: str
    source_profiles: tuple[ProfileRecord, ...] = ()
    # Internal real-composition port, never deserialized from a commission file.
    execution_reader: object = None
    # In-memory composition only; never encoded in files, bindings or digests.
    resident_claim_reader: object = None
    effective_manifest_reader: object = None
    revision_predecessor_reader: object = None
    # Composition-only operation duration, not commissioning identity or age.
    _observation_operation_timeout_ms: int | None = None
    resident_projection_scope: object = None

    @property
    def observation_operation_timeout_ms(self):
        value = (self.policy.observation_timeout_ms if self._observation_operation_timeout_ms is None
                 else self._observation_operation_timeout_ms)
        require(type(value) is int and value > 0, 'Positive observation operation timeout required')
        return value

    @property
    def execution(self):
        if self.execution_reader is None:
            return None
        value = self.execution_reader()
        require(type(value) is BootstrapExecution, 'Validated persisted execution required')
        require(value.approval.document()['currentDigest'] == self.digest,
                'Execution current authority differs')
        return value

    @property
    def execution_digest(self):
        execution = self.execution
        return self.digest if execution is None else execution.digest

    def inspect_execution_claim(self, claim):
        prefix = self.digest + ':ue:'
        if type(claim.get('operation_id')) is str and claim['operation_id'].startswith(prefix):
            require(claim.get('owner_kind') == 'bootstrap' and claim.get('owner_ref') == self.digest
                and any(binding.ue_id == claim['operation_id'][len(prefix):] for binding in self.bindings)
                and callable(self.resident_claim_reader), 'Exact current resident claim authority required')
            require(self.resident_claim_reader(claim) is None, 'Resident claim reader must reject by exception')
            return
        execution = self.execution
        if execution is not None:
            execution.inspect_claim(claim)
        else:
            require(claim['owner_ref'] == self.digest, 'Foreign bootstrap claim')

    def source_profile(self, pin, kind):
        require(type(pin) is dict and set(pin) == {'ref', 'version', 'digest'},
                'Exact commissioned source profile reference required')
        record, typed = ProfileCatalog(self.source_profiles).resolve(pin['ref'], kind)
        if kind == 'application':
            applications = ProfileCatalog(self.source_profiles).resolve(
                self.city.definition.application_services.profile_catalog_ref, 'applications')[1]
            require(record.ref in applications.profile_ids,
                    'Application profile is not referenced by the commissioned application catalog')
        require((record.version, record.digest) == (pin['version'], pin['digest']),
                'Source profile pin differs from commissioned catalog')
        return record, typed

    @property
    def compiled(self):
        return json.loads(self.compiled_json)

    @property
    def count(self):
        return self.city.definition.ues.count

    @property
    def binding(self):
        # Private durable identity source, not part of the public status response.
        return dict(schemaVersion='cityverse.bootstrap-binding/v1', digest=self.digest,
                    cityId=self.city.definition.city_id, configDigest=self.city.config_digest,
                    configRevision=self.city.config_revision,
                    profilePins=msgspec.to_builtins(self.city.profile_pins),
                    runtimeProfile=self.compiled['compiledCity']['runtimeProfile'],
                    identityMappingVersion=self.mapping_version,
                    registrationProfileDigest=self.registration.digest if self.registration else None,
                    residents=[r.resident().to_dict() for r in self.bindings])
