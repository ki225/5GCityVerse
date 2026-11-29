"""Read the pinned city model and its lifecycle authority."""
from copy import deepcopy
import re
from backend.onprem.storage.core.connection import DatabaseError

from backend.onprem.core.errors import RoundConflict

from backend.onprem.domain.city.definitions import Issue
from backend.onprem.domain.city.evidence import evidence_problem
from backend.onprem.domain.city.observations import ScenarioLifecycleRead, authority_revision
from backend.onprem.storage.scenario.lifecycle_reader import ScenarioLifecycleReader
from backend.onprem.core.struct_digest import digest as lifecycle_digest


class LifecycleReadError(ValueError):
    def __init__(self, code, reason):
        self.code, self.reason = code, reason
        super().__init__(reason)


def read_lifecycle(city, snapshot, scenario_run_id, reader, now):
    if (snapshot.city_id != city.definition.city_id or snapshot.config_revision != city.config_revision):
        raise LifecycleReadError("revision-conflict", "snapshot city/config differs from validated city")
    scope = "scenario:" + scenario_run_id
    if snapshot.scope not in {"city", scope}:
        raise LifecycleReadError("revision-conflict", "snapshot does not cover the requested scenario")
    pins = snapshot.lifecycle_authority_pins
    if pins is None:
        raise LifecycleReadError("evidence-unavailable", "snapshot-to-authority mapping not commissioned")
    matches = [p for p in pins if p.scenario_run_id == scenario_run_id]
    if not matches:
        raise LifecycleReadError("evidence-unavailable", "no exact scenario authority mapping; absence unproven")
    if len(matches) != 1:
        raise LifecycleReadError("revision-conflict", "ambiguous scenario authority mapping")
    pin = matches[0]
    if (pin.city_id, pin.config_revision, pin.config_digest, pin.snapshot_revision) != (
            snapshot.city_id, city.config_revision, city.config_digest, snapshot.snapshot_revision):
        raise LifecycleReadError("revision-conflict", "authority mapping city/config/digest/snapshot mismatch")
    if (not pin.receipt_ref.strip() or len(pin.receipt_ref) > 128
            or re.fullmatch(r"[0-9a-f]{64}", pin.receipt_digest) is None
            or pin.receipt_ref not in pin.evidence.evidence_refs
            or pin.evidence.revision != snapshot.snapshot_revision or pin.evidence.scope != scope
            or snapshot.evidence.revision != snapshot.snapshot_revision
            or snapshot.evidence.scope != snapshot.scope):
        raise LifecycleReadError("revision-conflict", "authority receipt/evidence identity is not exactly pinned")
    try:
        revision = authority_revision(pin.authority_revision)
    except ValueError as exc:
        raise LifecycleReadError("revision-conflict", str(exc)) from None
    if type(reader) is not ScenarioLifecycleReader:
        raise LifecycleReadError("evidence-unavailable", "scenario authority read adapter not commissioned")
    try:
        receipt = reader.read(scenario_run_id, revision=revision, receipt_ref=pin.receipt_ref)
    except (RoundConflict, OSError, DatabaseError):
        raise LifecycleReadError("evidence-unavailable", "exact authority receipt unavailable; no latest fallback") from None
    if (type(receipt) is not dict or receipt.get("schemaVersion") != "cityverse.scenario-control/v1"
            or receipt.get("scenarioRunId") != scenario_run_id
            or type(receipt.get("authorityRevision")) is not int or receipt["authorityRevision"] != revision
            or type(receipt.get("userActionEligible")) is not bool or lifecycle_digest(receipt) != pin.receipt_digest):
        raise LifecycleReadError("revision-conflict", "archived authority receipt identity or digest mismatch")
    issues = []
    for name, proof, proof_scope in (("snapshot", snapshot.evidence, snapshot.scope), ("mapping", pin.evidence, scope)):
        try:
            problem = evidence_problem(proof, snapshot.snapshot_revision, proof_scope, now)
        except ValueError:
            raise LifecycleReadError("evidence-unavailable", "lifecycle evidence requires UTC-offset timestamps") from None
        if problem:
            issues.append(Issue("evidence-stale" if problem.startswith("stale/") else "evidence-unavailable",
                "$." + name + ".evidence", problem, proof.evidence_refs))
    current = not issues
    # A detached copy may be modified by a consumer; neither snapshot pins nor
    # authoritative storage nor later query results can be changed that way.
    public_receipt = deepcopy(receipt)
    # receiptDigest authenticates the persisted authority document (integer
    # revision); the public DTO uses the spec's lossless wire string convention.
    public_receipt["authorityRevision"] = pin.authority_revision
    return ScenarioLifecycleRead("known" if current else "unknown", scenario_run_id,
        pin.authority_revision, pin.receipt_ref, pin.receipt_digest, public_receipt, pin.evidence,
        current, receipt["userActionEligible"] if current else None, False, "not-observed", tuple(issues))

from datetime import datetime, timezone
from typing import Callable

import msgspec

from backend.onprem.domain.city.bootstrap import BootstrapPlan, build_bootstrap_plan
from backend.onprem.domain.city.observations import (CitySnapshot, Response, ServiceBindings, snapshot_issues)
from backend.onprem.domain.city.profiles import ProfileCatalog
from backend.onprem.domain.city.validation import ValidatedCity, ValidationResult, validate_definition
from backend.onprem.domain.city.validation import ProfilePin
from backend.onprem.domain.city.capacity import read_capacity
from backend.onprem.domain.city.candidates import CandidateQuery, query_nf_candidates
from backend.onprem.domain.city.scenario import ScenarioDefinition, ScenarioValidationResult, validate_scenario_references
from backend.onprem.domain.city.startup import plan_scenario_startup
from backend.onprem.domain.city.startup_summary import read_scenario_startup
from backend.onprem.domain.city.applications import read_application_runtime
from backend.onprem.domain.city.definitions import CityModelError, DefinitionDiff


class CityModelService:
    """Immutable inputs and pinned reads; now is injected for reproducible evidence checks."""

    def __init__(self, profile_catalog: ProfileCatalog, snapshots: tuple[CitySnapshot, ...] = (),
                 clock: Callable[[], datetime] | None = None, scenarios: tuple[ScenarioDefinition, ...] = (),
                 lifecycle_reader: ScenarioLifecycleReader | None = None,
                 snapshot_reader: Callable[[str, str], CitySnapshot | None] | None = None,
                 scenario_reader: Callable | None = None):
        self._catalog = profile_catalog
        self._lifecycle_reader = lifecycle_reader
        if scenario_reader is not None and not callable(scenario_reader):
            raise TypeError("scenario_reader must be callable")
        self._scenario_reader = scenario_reader
        if snapshot_reader is not None and not callable(snapshot_reader):
            raise TypeError("snapshot_reader must be callable")
        self._snapshot_reader = snapshot_reader
        # Strict conversion prevents callers slipping lists/dicts into direct Struct constructors.
        self._snapshots = tuple(msgspec.convert(msgspec.to_builtins(s), type=CitySnapshot, strict=True)
                                for s in snapshots)
        keys = [(s.city_id, s.snapshot_revision) for s in self._snapshots]
        if len(keys) != len(set(keys)):
            raise ValueError("duplicate pinned snapshot revision")
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._scenarios = tuple(msgspec.convert(msgspec.to_builtins(s), type=ScenarioDefinition, strict=True)
                                for s in scenarios)
        scenario_keys = [(s.scenario_run_id, s.config_revision) for s in self._scenarios]
        if len(set(scenario_keys)) != len(scenario_keys):
            raise ValueError("duplicate pinned scenario run/config revision")

    def _snapshot(self, city_id: str, snapshot_revision: str,
                  config_revision: str | None = None) -> CitySnapshot | CityModelError:
        """One exact read per query; a configured reader never falls back to tuple/latest."""
        if any(type(value) is not str or not value.strip() for value in (city_id, snapshot_revision)):
            return CityModelError("invalid-definition", "exact nonempty city and snapshot revision required")
        try:
            snapshot = (self._snapshot_reader(city_id, snapshot_revision) if self._snapshot_reader is not None
                        else next((s for s in self._snapshots if s.city_id == city_id
                                   and s.snapshot_revision == snapshot_revision), None))
            if snapshot is None:
                return CityModelError("revision-conflict", "requested city/snapshot revision unavailable; no latest fallback")
            if type(snapshot) is not CitySnapshot:
                return CityModelError("evidence-unavailable", "snapshot reader returned an invalid snapshot")
            # Re-decode even Struct instances: their constructors do not validate field types.
            snapshot = msgspec.convert(msgspec.to_builtins(snapshot), type=CitySnapshot, strict=True)
            if snapshot.city_id != city_id or snapshot.snapshot_revision != snapshot_revision:
                return CityModelError("revision-conflict", "snapshot reader returned another city/revision")
            if config_revision is not None and snapshot.config_revision != config_revision:
                return CityModelError("revision-conflict", "snapshot configuration differs from validated city")
            if not snapshot.config_revision.strip() or not snapshot.scope.strip():
                return CityModelError("evidence-unavailable", "snapshot configuration/scope is missing")
            # Preserve partial/conflicting facts for display; malformed evidence
            # (e.g. naive timestamps) must not escape as a successful reader result.
            snapshot_issues(snapshot, self._clock())
            return snapshot
        except Exception:
            # Never leak private storage/source errors or retry through a different authority.
            return CityModelError("evidence-unavailable", "pinned snapshot could not be read or decoded")

    def validate_definition(self, raw: object) -> ValidationResult:
        return validate_definition(raw, self._catalog)

    def build_bootstrap_plan(self, city: ValidatedCity, snapshot_revision: str | None) -> BootstrapPlan:
        # Public callers cannot manufacture a ValidatedCity to bypass schema/profile validation.
        checked = validate_definition(city.definition, self._catalog)
        if not checked.valid or checked.normalized != city:
            raise ValueError("invalid or mismatched validated city/profile revision")
        snapshot = self._snapshot(city.definition.city_id, snapshot_revision, city.config_revision) if snapshot_revision is not None else None
        error = snapshot if isinstance(snapshot, CityModelError) else None
        plan = build_bootstrap_plan(city, None if error else snapshot, self._clock())
        if error:
            return msgspec.structs.replace(plan, snapshot_revision=snapshot_revision, status="blocked",
                                           blockers=(Issue(error.code, "$.snapshotRevision", error.reason),))
        return plan

    def read_snapshot(self, city_id: str, snapshot_revision: str) -> Response | CityModelError:
        snapshot = self._snapshot(city_id, snapshot_revision)
        if isinstance(snapshot, CityModelError):
            return snapshot
        return Response("city-model/v1", city_id, snapshot.config_revision, snapshot_revision,
                        snapshot.scope, snapshot, snapshot_issues(snapshot, self._clock()))

    def read_service_bindings(self, city_id: str, snapshot_revision: str, ue_id: str) -> Response | CityModelError:
        response = self.read_snapshot(city_id, snapshot_revision)
        if isinstance(response, CityModelError):
            return response
        snapshot = response.data
        complete = not response.issues and snapshot.scope == "city"
        ue = next((u for u in snapshot.ues or () if u.ue_id == ue_id), None)
        sessions = tuple(s for s in snapshot.sessions if s.key.ue_id == ue_id) if snapshot.sessions is not None else None
        flows = tuple(f for f in snapshot.flows if f.session_key.ue_id == ue_id) if snapshot.flows is not None else None
        data = ServiceBindings(ue_id, ue, sessions, flows, complete and not sessions)
        return msgspec.structs.replace(response, scope="ue:" + ue_id, data=data)

    def _query_inputs(self, city: ValidatedCity, snapshot_revision: str, policy_ref: str):
        checked = validate_definition(city.definition, self._catalog)
        if not checked.valid or checked.normalized != city:
            return CityModelError("revision-conflict", "invalid validated city/profile pin")
        snapshot = self._snapshot(city.definition.city_id, snapshot_revision, city.config_revision)
        if isinstance(snapshot, CityModelError):
            return snapshot
        try:
            record, policy = self._catalog.resolve(policy_ref, "admission")
            pin = ProfilePin(record.ref, record.version, record.digest, record.kind)
        except (LookupError, ValueError):
            policy, pin = None, None
        return snapshot, policy, pin

    def read_capacity(self, city: ValidatedCity, snapshot_revision: str,
                      policy_ref: str) -> Response | CityModelError:
        inputs = self._query_inputs(city, snapshot_revision, policy_ref)
        if isinstance(inputs, CityModelError):
            return inputs
        snapshot, policy, pin = inputs
        report = read_capacity(city, snapshot, self._clock(), policy, pin)
        return Response("city-model/v1", city.definition.city_id, city.config_revision,
                        snapshot_revision, "city", report, report.issues)

    def query_nf_candidates(self, city: ValidatedCity, snapshot_revision: str,
                            query: CandidateQuery | object) -> Response | CityModelError:
        query = msgspec.convert(msgspec.to_builtins(query), type=CandidateQuery, strict=True)
        inputs = self._query_inputs(city, snapshot_revision, query.policy_ref)
        if isinstance(inputs, CityModelError):
            return inputs
        snapshot, policy, pin = inputs
        now = self._clock()
        capacity = read_capacity(city, snapshot, now, policy, pin)
        result = query_nf_candidates(city, snapshot, query, capacity, policy, pin, now)
        return Response("city-model/v1", city.definition.city_id, city.config_revision,
                        snapshot_revision, "city", result, result.issues)

    def validate_scenario_references(self, city: ValidatedCity, raw: object) -> ScenarioValidationResult:
        checked = validate_definition(city.definition, self._catalog)
        if not checked.valid or checked.normalized != city:
            return ScenarioValidationResult(False, None, (Issue("revision-conflict", "$.configRevision",
                "invalid validated city/profile pin"),))
        return validate_scenario_references(city, raw, self._catalog)

    def _startup_inputs(self, city, snapshot_revision, raw):
        checked = self.validate_scenario_references(city, raw)
        if not checked.valid:
            return Response("city-model/v1", city.definition.city_id, city.config_revision,
                            snapshot_revision, "scenario", checked, checked.errors)
        snapshot = self._snapshot(city.definition.city_id, snapshot_revision, city.config_revision)
        if isinstance(snapshot, CityModelError):
            return snapshot
        return checked.normalized, snapshot

    def plan_scenario_startup(self, city: ValidatedCity, snapshot_revision: str, scenario: object):
        inputs = self._startup_inputs(city, snapshot_revision, scenario)
        if isinstance(inputs, (CityModelError, Response)):
            return inputs
        validated, snapshot = inputs
        result = plan_scenario_startup(city, validated, snapshot, self._catalog, self._clock())
        return Response("city-model/v1", city.definition.city_id, city.config_revision, snapshot_revision,
                        "scenario:" + validated.scenario.scenario_run_id, result, result.issues)

    def read_scenario_startup(self, city: ValidatedCity, snapshot_revision: str, scenario_run_id: str):
        snapshot = self._snapshot(city.definition.city_id, snapshot_revision, city.config_revision)
        if isinstance(snapshot, CityModelError):
            return snapshot
        scenarios = self._scenario_definitions(city, snapshot, scenario_run_id)
        if isinstance(scenarios, CityModelError):
            return scenarios
        matches = [s for s in scenarios if s.scenario_run_id == scenario_run_id
                   and s.config_revision == city.config_revision]
        if len(matches) != 1:
            return CityModelError("revision-conflict", "requested scenario definition unavailable; population cannot be inferred")
        checked = self.validate_scenario_references(city, matches[0])
        if not checked.valid:
            return Response("city-model/v1", city.definition.city_id, city.config_revision,
                            snapshot_revision, "scenario", checked, checked.errors)
        validated = checked.normalized
        now = self._clock()
        application = read_application_runtime(city, snapshot, self._catalog, scenarios, now,
                                               scenario_run_id=scenario_run_id)
        result = read_scenario_startup(city, validated, snapshot, now, application)
        return Response("city-model/v1", city.definition.city_id, city.config_revision, snapshot_revision,
                        "scenario:" + scenario_run_id, result, result.issues)

    def _scenario_definitions(self, city, snapshot, scenario_run_id=None):
        """Resolve only immutable definitions named by this historical capture."""
        from backend.onprem.core.struct_digest import digest
        if self._scenario_reader is None:
            return self._scenarios
        pins = snapshot.scenario_definition_pins
        if pins is None:
            return CityModelError("evidence-unavailable", "scenario definition capture unavailable")
        selected = [p for p in pins if scenario_run_id is None or p.scenario_run_id == scenario_run_id]
        if scenario_run_id is not None and len(selected) != 1:
            return CityModelError("revision-conflict", "exact scenario definition pin unavailable or ambiguous")
        if len({p.scenario_run_id for p in selected}) != len(selected):
            return CityModelError("revision-conflict", "ambiguous scenario definition revision")
        result = []
        for pin in selected:
            if ((pin.city_id, pin.config_revision, pin.snapshot_revision) !=
                    (city.definition.city_id, city.config_revision, snapshot.snapshot_revision)
                    or not pin.scenario_run_id.strip() or not pin.scenario_revision.strip()):
                return CityModelError("revision-conflict", "foreign scenario definition pin")
            try:
                raw = self._scenario_reader(pin.scenario_run_id, config_revision=pin.config_revision,
                                            scenario_revision=pin.scenario_revision)
                if raw is None:
                    return CityModelError("revision-conflict", "exact scenario definition unavailable; no latest fallback")
                scenario = msgspec.convert(msgspec.to_builtins(raw), type=ScenarioDefinition, strict=True)
                if ((scenario.scenario_run_id, scenario.config_revision, scenario.scenario_revision) !=
                        (pin.scenario_run_id, pin.config_revision, pin.scenario_revision)
                        or digest(scenario) != pin.scenario_digest):
                    return CityModelError("revision-conflict", "scenario definition identity/digest differs")
                result.append(scenario)
            except Exception:
                return CityModelError("evidence-unavailable", "immutable scenario source unavailable")
        return tuple(result)

    def read_application_runtime(self, city: ValidatedCity, snapshot_revision: str, *,
                                 scenario_run_id: str | None = None, endpoint_id: str | None = None):
        if (scenario_run_id is None) == (endpoint_id is None) or any(
                value is not None and (not isinstance(value, str) or not value.strip())
                for value in (scenario_run_id, endpoint_id)):
            return CityModelError("invalid-definition", "exactly one nonempty scenarioRunId or endpointId scope required")
        checked = validate_definition(city.definition, self._catalog)
        if not checked.valid or checked.normalized != city:
            return CityModelError("revision-conflict", "invalid validated city/profile pin")
        snapshot = self._snapshot(city.definition.city_id, snapshot_revision, city.config_revision)
        if isinstance(snapshot, CityModelError):
            return snapshot
        scenarios = self._scenario_definitions(city, snapshot, scenario_run_id)
        if isinstance(scenarios, CityModelError):
            return scenarios
        result = read_application_runtime(city, snapshot, self._catalog, scenarios, self._clock(),
                                           scenario_run_id=scenario_run_id, endpoint_id=endpoint_id)
        return Response("city-model/v1", city.definition.city_id, city.config_revision, snapshot_revision,
                        result.scope, result, result.issues)

    def read_scenario_lifecycle(self, city: ValidatedCity, snapshot_revision: str, scenario_run_id: str):
        if any(type(v) is not str or not v.strip() for v in (snapshot_revision, scenario_run_id)):
            return CityModelError("invalid-definition", "exact snapshot revision and scenarioRunId required")
        checked = validate_definition(city.definition, self._catalog)
        if not checked.valid or checked.normalized != city:
            return CityModelError("revision-conflict", "invalid validated city/profile pin")
        snapshot = self._snapshot(city.definition.city_id, snapshot_revision, city.config_revision)
        if isinstance(snapshot, CityModelError):
            return snapshot
        if self._scenario_reader is not None:
            scenarios = self._scenario_definitions(city, snapshot, scenario_run_id)
            if isinstance(scenarios, CityModelError):
                return scenarios
        try:
            result = read_lifecycle(city, snapshot, scenario_run_id, self._lifecycle_reader, self._clock())
        except LifecycleReadError as exc:
            return CityModelError(exc.code, exc.reason)
        return Response("city-model/v1", city.definition.city_id, city.config_revision, snapshot_revision,
                        "scenario:" + scenario_run_id, result, result.issues)

    @staticmethod
    def diff_definitions(before: ValidatedCity, after: ValidatedCity) -> DefinitionDiff:
        def walk(left, right, path):
            if isinstance(left, dict) and isinstance(right, dict):
                return [p for key in sorted(left.keys() | right.keys())
                        for p in walk(left.get(key), right.get(key), path + "." + key)]
            return [path] if left != right else []
        paths = walk(msgspec.to_builtins(before.definition), msgspec.to_builtins(after.definition), "$")
        if before.profile_pins != after.profile_pins:
            paths.append("$.profilePins")
        return DefinitionDiff(before.config_revision, after.config_revision, tuple(paths), bool(paths))

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.domain.capacity.pod_requests import pod_requests
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.evidence.native_census import bootstrap_resident_replacement
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.domain.intents.pod_spec import matches_pod_spec_leaves
from backend.onprem.runtime.resources.bootstrap_window import BootstrapNativeWindow
from backend.onprem.runtime.resources.native_city_census import (
    _committed_receiver,
    _static_stateful_pod_leaves,
    _validate_resident_pod,
)


def city_facts(inventory, commission, receipt, snapshot_revision, *, manifest_binding,
               accounting_policy=None, ledger_receipt=None, admission_profile=None,
               additional_classifications=None, dynamic_authority=None, dynamic_journal_receipt=None,
               journal_receipts=None, bootstrap_parent_bindings=None, bootstrap_deployment_claims=None):
    """Project exact rendered owners and observed Pods; never infer NF health."""
    from backend.onprem.domain.city.observations import NfInstance, GnbInstance, InstanceState
    from backend.onprem.domain.city.evidence import Evidence
    from backend.onprem.runtime.resources.city_deployment_capacity import native_city_capacity
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    from datetime import timedelta
    result = dict(nf_instances=None, gnb_instances=None, host=None, resource_census=None,
                  classification={}, unclassified_pod_uids=None, targets=[], issues=[])
    try:
        mapping = manifest_binding
        contract = commission.compiled["compiledCity"]
        if (not isinstance(mapping, dict) or mapping.get("schemaVersion") != "cityverse.rendered-observation-mapping/v1"
                or mapping.get("mappingDigest") != digest({k: v for k, v in mapping.items() if k != "mappingDigest"})
                or any(mapping.get(k) != contract[k] for k in ("configRevision", "configDigest"))
                or mapping["runtimeProfileDigest"] != contract["runtimeProfile"]["digest"]
                or mapping["namespace"] != inventory.namespace or commission.namespace != inventory.namespace
                or commission.context != inventory.driver.context):
            raise ValueError("rendered_mapping_or_commission_mismatch")
        if (receipt.get("complete") is not True or receipt.get("ownersComplete") is not True
                or receipt["scope"]["policyManifestDigest"] != inventory.policy.manifest_digest
                or receipt["scope"]["namespaceUid"] != inventory.policy.namespace_uid
                or receipt["scope"]["clusterUid"] != inventory.policy.cluster_uid):
            raise ValueError("complete_owner_census_unavailable")
        if len(inventory.policy.backing) != 1:
            raise ValueError("single_host_backing_mapping_required")
        backing = inventory.policy.backing[0]
        if accounting_policy is not None and (
                accounting_policy.get("backingId") != backing["backing_id"]
                or accounting_policy.get("backingUid") != backing["backing_uid"]):
            raise ValueError("accounting_backing_mapping_mismatch")
        opened = iso_datetime(receipt["openedAt"], normalize_z=False)
        current_until = BootstrapNativeWindow.current_projection_deadline(commission,inventory,receipt,
            now=datetime.now(timezone.utc))
        BootstrapNativeWindow.check_projection_journals(
            journal_receipts, ledger=ledger_receipt, upf=dynamic_journal_receipt)
        valid_until = (current_until if current_until is not None else
                       opened + timedelta(milliseconds=commission.policy.observation_timeout_ms))
        if not opened <= datetime.now(timezone.utc) < valid_until:
            raise ValueError("native_census_stale")
        def evidence(scope):
            return Evidence("commissioned-rendered-native-census/v1", opened, valid_until,
                snapshot_revision, scope, "complete", (receipt["evidenceRef"], mapping["mappingDigest"]))
        all_controllers = [c for rows in receipt["controllers"].values() for c in rows]
        if any(type(c.get("replicas")) is not int or c["replicas"] < 0 for c in all_controllers):
            raise ValueError("invalid_controller_replicas")
        by_uid = {c["uid"]: c for c in all_controllers}
        if len(by_uid) != len(all_controllers):
            raise ValueError("ambiguous_controller_uid")
        def owned(child, kind, name=None):
            owners = [o for o in child["owner_references"] if o.get("controller") is True]
            if len(owners) != 1 or owners[0]["kind"] != kind:
                raise ValueError("native_owner_chain_mismatch")
            parent = by_uid.get(owners[0]["uid"])
            if (parent is None or parent["kind"] != kind or parent["name"] != owners[0]["name"]
                    or parent["namespace"] != inventory.namespace or (name is not None and parent["name"] != name)):
                raise ValueError("native_owner_identity_mismatch")
            return parent
        targets = {t["manifest_entry_id"]: t for t in inventory.policy.targets}
        if len(targets) != len(inventory.policy.targets):
            raise ValueError("ambiguous_commissioned_manifest_entry")
        bindings = {b["resource_id"]: b for b in receipt["targetBindings"]}
        bootstrap_claim_ids, bootstrap_pending_pods = {}, set()
        if bootstrap_parent_bindings is not None or bootstrap_deployment_claims is not None:
            targets, bindings, bootstrap_claim_ids, bootstrap_pending_pods = inventory._bootstrap_capture_bindings(
                commission, receipt, mapping, bootstrap_deployment_claims, journal_receipts, bootstrap_parent_bindings)
            result['commissioned_owners'] = dict(revision=snapshot_revision,
                targets=targets,bindings=bindings,claims=bootstrap_claim_ids,
                claim_revisions={identifier:bootstrap_deployment_claims[identifier]['revision']
                    for identifier in bootstrap_claim_ids.values()},
                pending=tuple(sorted(bootstrap_pending_pods)))
        elif any(t.get('binding_mode') == 'commissioned-deployment-owners/v1' for t in inventory.policy.targets):
            raise ValueError('bootstrap_owner_claim_projection_required')
        pods = {p["uid"]: p for p in receipt["pods"]}
        nfs, gnbs = [], []
        expected_components = {c["name"]: c for c in contract["coreComponents"]}
        deployed = {cell['id'] for cell in deployed_gnb_cells(commission.compiled)}
        if ({e["componentId"] for e in mapping["workloads"]} != set(expected_components) | deployed
                or len(mapping["workloads"]) != len(expected_components) + len(deployed)):
            raise ValueError("rendered_component_scope_mismatch")
        for entry in mapping["workloads"]:
            component = expected_components.get(entry["componentId"])
            labels = entry["roleLabels"]
            role = labels.get("nf") or labels.get("cityverse.io/component")
            if role is None and (labels.get("cityverse.io/role") == "core"
                    or labels.get("app.kubernetes.io/name") == "mongodb"):
                role = labels.get("app.kubernetes.io/name")
            if component is not None:
                if (any(entry[k] != component[v] for k, v in (("kind", "kind"), ("nfType", "nfType"), ("count", "count")))
                        or role != (component["nfType"].lower() if component["nfType"] else component["name"])):
                    raise ValueError("rendered_component_role_mismatch")
            elif (entry["kind"] != "ran" or entry["gnbId"] != entry["componentId"]
                    or labels.get("cityverse.io/cell-id") != entry["gnbId"] or labels.get("cityverse.io/role") != "ran"):
                raise ValueError("rendered_gnb_role_mismatch")
            expected_site = commission.city.definition.bootstrap.central_site_id if component is not None else None
            if entry["siteId"] != expected_site:
                raise ValueError("rendered_site_mapping_mismatch")
            target = targets.get(entry["workloadName"])
            if target is None:
                raise ValueError("workload_not_commissioned")
            match = bindings[target["resource_id"]]
            pod = pods.get(target["native_uid"])
            if pod is None and match["existence"] == "absent":
                controllers = [c for c in all_controllers if c["kind"] == entry["workloadKind"]
                               and c["name"] == entry["workloadName"] and c["namespace"] == inventory.namespace]
                if len(controllers) > 1:
                    raise ValueError("ambiguous_controller_uid")
                controller = controllers[0] if controllers else None
                owner_uids = {c["uid"] for c in controllers}
                owner_uids.update(c["uid"] for c in all_controllers if c["kind"] == "ReplicaSet"
                    and any(o.get("controller") is True and o.get("uid") in owner_uids
                            for o in c["owner_references"]))
                if any(any(o.get("controller") is True and o.get("uid") in owner_uids
                           for o in p["owner_references"]) for p in pods.values()):
                    raise ValueError("replacement_pod_uncommissioned")
                result["targets"].append(dict(target_id=entry["componentId"], kind=entry["kind"],
                    native_identity=entry["workloadName"], pod_uid=None,
                    owner_uid=controller["uid"] if controller else None,
                    state="pending" if controller else "absent", kubernetes_ready=False,
                    protocol_health="unknown", phase=None, evidence_ref=receipt["evidenceRef"]))
                continue
            from backend.onprem.domain.capacity.pod_requests import resize_configuration_matches
            resize_rows = (ledger_receipt or {}).get('closing',{}).get('resize_claims',())
            if (pod is None or match["existence"] != "present" or (match["configuration_matches"] is not True
                    and not resize_configuration_matches(pod,target['configuration_digest'],resize_rows))
                    or match["image_matches"] is not True and pod['uid'] not in bootstrap_pending_pods
                    or target["site_id"] != entry["siteId"]
                    or target["node_id"] != pod["node_name"] or match["node_uid"] != backing["backing_uid"]
                    or match["backing_id"] != backing["backing_id"]):
                raise ValueError("commissioned_pod_configuration_or_placement_mismatch")
            intermediate = owned(pod, "ReplicaSet") if entry["workloadKind"] == "Deployment" else pod
            controller = owned(intermediate, entry["workloadKind"], entry["workloadName"])
            if controller["replicas"] != entry["count"] or entry["count"] != 1:
                raise ValueError("native_replica_count_changed")
            chain = [controller, pod] + ([intermediate] if intermediate is not pod else [])
            for labels in (c["role_labels"] for c in chain):
                if any(labels.get(k) != v for k, v in entry["roleLabels"].items()):
                    raise ValueError("native_role_or_site_changed")
            for native in chain:
                from backend.onprem.domain.capacity.pod_requests import resize_expected_leaves
                resize_rows = (ledger_receipt or {}).get('closing',{}).get('resize_claims',())
                comparison_leaves = (match['bootstrap_template_leaves']
                    if target['resource_id'] in bootstrap_claim_ids
                    else entry['templateLeaves'])
                if entry['workloadKind'] == 'StatefulSet' and 'spec_leaves' in native:
                    if target.get('binding_mode') == 'commissioned-deployment-owners/v1':
                        # Dynamic deployment stays bound to its exact claim.
                        claim_id = bootstrap_claim_ids.get(target['resource_id'])
                        claim = (bootstrap_deployment_claims or {}).get(claim_id)
                        if claim is None:
                            raise ValueError('stateful_materialization_manifest_not_commissioned')
                        from backend.onprem.domain.intents.pod_spec import stateful_pod_expected_spec
                        from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
                        materialized = stateful_pod_expected_spec(claim['payload']['request']['manifest'],
                            native['name'], native['spec_leaves'])
                        if materialized is None:
                            raise ValueError('stateful_materialization_binding_changed')
                        comparison_leaves = spec_leaf_digests(materialized)
                    else:
                        comparison_leaves = _static_stateful_pod_leaves(entry, native, inventory.namespace,
                                                                      controller=controller)
                expected_leaves = (resize_expected_leaves(comparison_leaves,native,resize_rows)
                                   if 'spec_leaves' in native else comparison_leaves)
                if not matches_pod_spec_leaves(expected_leaves,
                        native.get("template_leaves", native.get("spec_leaves")),
                        admitted="spec_leaves" in native, admission_actual=native.get('admission_spec_leaves')):
                    raise ValueError("native_template_differs_from_render")
            uid, identifier = pod["uid"], target["resource_id"]
            if uid in result["classification"] or not pod["native_epoch"] and uid not in bootstrap_pending_pods:
                raise ValueError("ambiguous_or_missing_pod_incarnation")
            incarnation = digest({"podUid": uid, "containerEpoch": pod["native_epoch"]})
            state = InstanceState("terminating" if pod["deletion_timestamp"] else
                "running" if pod["phase"] == "Running" else "failed" if pod["phase"] == "Failed" else "deploying",
                "ready" if pod["kubernetes_ready"] else "not-ready", "unknown", "unknown", "unknown")
            host = commission.city.definition.deployment.host_ref
            category = entry["kind"]
            result["classification"][uid] = dict(category=category, component_id=entry["componentId"],
                instance_id=identifier, workload_name=entry["workloadName"], owner_uid=controller["uid"],
                site_id=entry["siteId"], nf_type=entry["nfType"], resources=pod_requests(pod),
                kubernetes_ready=pod["kubernetes_ready"], phase=pod["phase"])
            if identifier in bootstrap_claim_ids:
                claim_id = bootstrap_claim_ids[identifier]
                result['classification'][uid].update(deployment_claim_id=claim_id,
                    owner_id='deployment:' + claim_id,
                    operation_id=bootstrap_deployment_claims[claim_id]['operation_id'])
            result["targets"].append(dict(target_id=entry["componentId"], kind=category,
                native_identity=entry["workloadName"], pod_uid=uid, owner_uid=controller["uid"],
                state="pending" if uid in bootstrap_pending_pods else "observed",
                kubernetes_ready=pod["kubernetes_ready"], protocol_health="unknown", phase=pod["phase"],
                evidence_ref=receipt["evidenceRef"]))
            if uid in bootstrap_pending_pods:
                continue  # Exact physical/resource identity, no fabricated process incarnation.
            if category == "nf":
                nfs.append(NfInstance(identifier, entry["nfType"], entry["componentId"], entry["siteId"],
                    host, entry["workloadName"], (uid,), incarnation, pod_requests(pod), state, evidence("nf:" + identifier)))
            elif category == "ran":
                gnbs.append(GnbInstance(identifier, entry["gnbId"], host, entry["workloadName"],
                    incarnation, state, evidence("gnb:" + identifier), pod_uids=(uid,)))
        topology_reader = getattr(inventory.driver, 'gnb_topology_reader', None)
        topology = topology_reader() if topology_reader else None
        if topology is not None and any(p['role_labels'].get('cityverse.io/cell-id') in topology.candidates
                                        for p in pods.values()):
            from backend.onprem.runtime.sources.policy_candidates import _native_epoch
            for site, (cell, live) in topology.observed(inventory.driver.read_pods()).items():
                uid = live['metadata']['uid']
                pod = pods.get(uid)
                if (uid in result['classification'] or pod is None or not pod['kubernetes_ready']
                        or pod['native_epoch'] != _native_epoch(live) or not any(n['name'] == pod['node_name'] and
                            n['uid'] == backing['backing_uid'] for n in receipt['nodes'])
                        or pod['resource_version'] != live['metadata']['resourceVersion']):
                    raise ValueError('dynamic_gnb_census_changed')
                ctrl = owned(owned(pod, 'ReplicaSet'), 'Deployment', cell['workload'])
                identifier = cell['workload']
                host = commission.city.definition.deployment.host_ref
                incarnation = digest(dict(podUid=uid, containerEpoch=pod['native_epoch']))
                state = InstanceState('running', 'ready', 'unknown', 'unknown', 'unknown')
                gnbs.append(GnbInstance(identifier, site, host, identifier, incarnation, state,
                            evidence('gnb:' + identifier), pod_uids=(uid,)))
                result['classification'][uid] = dict(category='ran', component_id=site,
                    instance_id=identifier, workload_name=identifier, owner_uid=ctrl['uid'], site_id=None,
                    nf_type=None, resources=pod_requests(pod), kubernetes_ready=True, phase='Running')
                result['targets'].append(dict(target_id=site, kind='ran', native_identity=identifier,
                    pod_uid=uid, owner_uid=ctrl['uid'], state='observed', kubernetes_ready=True,
                    protocol_health='unknown', phase='Running', evidence_ref=receipt['evidenceRef']))
        if dynamic_authority is not None or dynamic_journal_receipt is not None:
            dynamic = inventory._dynamic_nf_facts(commission, receipt, snapshot_revision,
                authority=dynamic_authority, journal_receipt=dynamic_journal_receipt,
                existing=result["classification"], existing_targets=result["targets"], evidence=evidence)
            nfs.extend(dynamic["nf_instances"])
            result["classification"].update(dynamic["classification"])
            result["targets"].extend(dynamic["targets"])
            result["issues"].extend(dynamic["issues"])
        additional_classifications = dict(additional_classifications or {})
        resident_claim_ids = {}
        application_claim_ids = {}
        journal = (journal_receipts or {}).get('application-journal', {}).get('closing', {})
        applications = {row['id']: row['value'] for row in journal.get('tables', {}).get('scenario_applications', ())}
        for claim in (bootstrap_deployment_claims or {}).values():
            if claim['owner_kind'] != 'allocation' or claim['status'] != 'committed':
                continue
            manifest = claim['payload']['request']['manifest']
            target = manifest.get('metadata', {}).get('labels', {}).get('cityverse.io/application-target')
            if not target or manifest['kind'] != 'Pod':
                continue
            pod = pods.get(claim['payload'].get('pod_uid'))
            if target not in applications or pod is None:
                raise ValueError('committed_scenario_receiver_missing')
            effective = getattr(commission, 'effective_manifest_reader', None)
            extra = _committed_receiver(commission,pod,claim,applications[target],backing,
                                        effective(claim['id']) if callable(effective) else manifest)
            uid = pod['uid']
            declared = additional_classifications.get(uid)
            if declared is not None and any(declared.get(key) != value for key,value in extra.items()):
                raise ValueError('committed_scenario_receiver_owner_conflict')
            if declared is None:
                additional_classifications[uid] = dict(extra, host_ref=commission.city.definition.deployment.host_ref,
                    pod_uid=uid,configuration_digest=pod['configuration_digest'],native_epoch=pod['native_epoch'],
                    evidence=evidence('application:'+target))
            application_claim_ids[uid] = claim['id']
        # Failed/pending resident processes still have a physical owner and
        # a charged envelope. Registration evidence is not the authority
        # for classifying those Pods; the exact durable CREATE claim is.
        for claim in (bootstrap_deployment_claims or {}).values():
            prefix = claim['owner_ref'] + ':ue:'
            if claim['owner_kind'] != 'bootstrap' or not claim['operation_id'].startswith(prefix):
                continue
            commission.inspect_execution_claim(claim)
            identifier = claim['operation_id'][len(prefix):]
            binding = next((b for b in commission.bindings if b.ue_id == identifier),None)
            expected = claim['payload']['request']['manifest']
            effective_reader = getattr(commission,'effective_manifest_reader',None)
            if callable(effective_reader):
                expected = effective_reader(claim['id'])
            if binding is None or expected.get('kind') != 'Pod':
                raise ValueError('bootstrap_resident_claim_target_changed')
            candidates = [p for p in pods.values() if p['name'] == expected['metadata']['name']]
            if len(candidates) > 1:
                raise ValueError('bootstrap_resident_pod_identity_ambiguous')
            replacement = bootstrap_resident_replacement(commission,claim)
            if not candidates:
                if claim['status'] == 'committed':
                    raise ValueError('bootstrap_committed_resident_missing')
                continue
            pod = candidates[0]
            expected_uid = claim['payload'].get('pod_uid')
            if replacement is not None and replacement['phase'] == 'create-unknown':
                if pod['uid'] == replacement['old_uid']:
                    raise ValueError('bootstrap_replacement_old_resident_reappeared')
                expected_uid = pod['uid']  # unknown CREATE: read-side identity, never commit permission
            request = claim['payload']['request']
            if (claim['status'] not in {'dispatch_unknown','committed'}
                    or expected_uid is not None and pod['uid'] != expected_uid
                    or pod['namespace'] != inventory.namespace or pod['owner_references'] or pod['deletion_timestamp']
                    or pod['node_name'] != request['node_name'] or request['node_uid'] != backing['backing_uid']
                    or pod['role_labels'].get('cityverse.io/deployment-claim') != claim['id']
                    or pod['role_labels'].get('cityverse.io/deployment-owner') != 'bootstrap'
                    or not matches_pod_spec_leaves(spec_leaf_digests(expected['spec']),pod['spec_leaves'],
                        admitted=True,admission_actual=pod.get('admission_spec_leaves'))):
                raise ValueError('bootstrap_resident_physical_claim_changed')
            committed_pod = claim['status'] == 'committed' and pod['uid'] == claim['payload'].get('pod_uid')
            _validate_resident_pod(commission, pod, committed_manifest=expected if committed_pod else None)
            resident_claim_ids[pod['uid']] = claim['id']
            if pod['uid'] not in additional_classifications:
                additional_classifications[pod['uid']] = dict(category='ue',instance_id=None,site_id=None,
                    owner_id='resident:'+identifier,operation_id=claim['operation_id'],
                    host_ref=commission.city.definition.deployment.host_ref,pod_uid=pod['uid'],
                    configuration_digest=pod['configuration_digest'],native_epoch=pod['native_epoch'],
                    evidence=evidence('ue:'+identifier))
        for uid, extra in additional_classifications.items():
            pod = pods.get(uid)
            fields = {"category", "instance_id", "site_id", "owner_id", "operation_id", "host_ref", "pod_uid",
                      "configuration_digest", "native_epoch", "evidence"}
            proof = extra.get("evidence") if isinstance(extra, dict) else None
            if (not isinstance(extra, dict) or set(extra) != fields or uid in result["classification"] or pod is None
                    or extra["category"] not in {"ue", "application"} or extra["pod_uid"] != uid
                    or extra["host_ref"] != commission.city.definition.deployment.host_ref
                    or extra["configuration_digest"] != pod["configuration_digest"]
                    or not extra["native_epoch"] or extra["native_epoch"] != pod["native_epoch"]
                    or not extra["owner_id"] or not extra["operation_id"]
                    or (extra["category"] == "application" and not extra["instance_id"])
                    or type(proof) is not Evidence or proof.revision != snapshot_revision
                    or proof.completeness != "complete" or proof.freshness(datetime.now(timezone.utc)) != "fresh"):
                raise ValueError("additional_pod_classification_unverified")
            if extra["site_id"] is not None and extra["site_id"] not in {
                    f.id for f in commission.city.definition.facilities if f.kind != "gnb"}:
                raise ValueError("additional_pod_site_unknown")
            if extra['category'] == 'ue' and uid not in resident_claim_ids:
                _validate_resident_pod(commission, pod)
            result["classification"][uid] = dict(category=extra["category"], component_id=None,
                instance_id=extra["instance_id"], workload_name=None, owner_uid=None,
                site_id=extra["site_id"], nf_type=None, resources=pod_requests(pod),
                kubernetes_ready=pod["kubernetes_ready"], phase=pod["phase"],
                owner_id=extra["owner_id"], operation_id=extra["operation_id"], source_evidence=proof)
            if uid in resident_claim_ids:
                result['classification'][uid]['deployment_claim_id'] = resident_claim_ids[uid]
            if uid in application_claim_ids:
                result['classification'][uid]['deployment_claim_id'] = application_claim_ids[uid]
        result.update(nf_instances=tuple(nfs), gnb_instances=tuple(gnbs),
            unclassified_pod_uids=tuple(sorted(set(pods)-set(result["classification"]))))
        if result["issues"]:
            return result
        if dynamic_authority is not None:
            from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
            if not isinstance(journal_receipts, dict) or set(journal_receipts) != CAPACITY_JOURNAL_SOURCES:
                result["issues"].append("dynamic_capacity_journal_universe_incomplete")
                return result
        if bootstrap_deployment_claims is None and any(t["state"] == "pending" for t in result["targets"]):
            result["issues"].append("controller_pending_resources_unaccounted")
            return result
        capacity = native_city_capacity(commission, receipt, snapshot_revision,
            classifications=result["classification"], policy=accounting_policy, ledger=ledger_receipt,
            evidence=evidence, admission_profile=admission_profile, journal_receipts=journal_receipts,
            bootstrap_parent_bindings=bootstrap_parent_bindings,
            bootstrap_private_claims=bootstrap_deployment_claims
                if callable(getattr(commission,'inspect_execution_claim',None)) else None)
        result.update(host=capacity["host"], resource_census=capacity["resource_census"])
        result["issues"].extend(capacity["issues"])
    except (ValueError, TypeError, KeyError, AttributeError) as error:
        # Only our closed error codes, never native config/transport text.
        code = str(error)
        result["issues"].append(code if re.fullmatch(r"[a-z_]{1,80}", code) else "native_projection_unavailable")
        result.update(nf_instances=None, gnb_instances=None, classification={}, targets=[])
    return result
