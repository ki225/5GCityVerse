"""City demand discussion data contracts. Model content never owns the round envelope.

No Kubernetes, model SDK, executable plan parser or persistence dependencies.
Fingerprints identify content; they are not credentials or execution permission.
"""
from copy import deepcopy
from dataclasses import asdict, dataclass, field
import math

from backend.onprem.core.errors import ContractError
from backend.onprem.domain.evidence.observations import digest, instant


ROLES = ("capacity_deployment", "qos_policy", "session_continuity")
PHASES = ("initial", "challenge", "response")
ASSESSMENTS = ("feasible", "infeasible", "unknown")
SOURCE_KINDS = ("normative/spec", "research", "operator-capability", "historical-observation")


def current_managed_binding(intent, reader):
    """Read current server authority; a serialized binding is not a reader."""
    from backend.onprem.domain.intents.contracts import ServiceIntent, scenario_native_intent_binding
    if type(intent) is not ServiceIntent or intent.validity_mode != 'scenario-managed' or not callable(reader):
        raise ContractError('scenario_managed_current_source_not_configured')
    binding = reader(intent)
    scenario_native_intent_binding(binding)
    if binding['state'] != 'bound' or binding['nativeIntentDigest'] != digest(intent.to_dict()):
        raise ContractError('scenario_managed_current_binding_required')
    return binding


def current_managed_proposal_source(intent, reader, *, canonical, context):
    """Bind both city documents to the actual frozen source, not each other."""
    binding = current_managed_binding(intent, reader)
    run = intent.managed_run
    city = canonical.get('cityDefinitionRef', {})
    scenario = canonical.get('scenarioDemandRef', {})
    identity = context.get('identityAndVersion', {})
    if ((city.get('cityId'), city.get('revision'), scenario.get('scenarioRunId'), scenario.get('revision'),
         canonical.get('canonicalDigest')) != (run.city_id,run.config_revision,run.scenario_run_id,
         run.scenario_revision,run.canonical_digest)
        or any(identity.get(name)!=value for name,value in dict(cityId=run.city_id,
            configRevision=run.config_revision,scenarioRunId=run.scenario_run_id,
            scenarioRevision=run.scenario_revision).items())
        or identity.get('intentId')!=canonical.get('intentId')
        or identity.get('intentRevision')!=canonical.get('revision',scenario.get('revision'))):
        raise ContractError('scenario_managed_proposal_source_changed')
    # The configured port compares the full resolver output to its frozen DB
    # source. Keeping only a copied canonicalDigest string is insufficient.
    closing=reader(intent,proposal_canonical=canonical)
    if closing!=binding:
        raise ContractError('scenario_managed_current_binding_required')
    return binding


def _text(value, name, *, empty=False, maximum=4096):
    if not isinstance(value, str) or (not empty and not value.strip()) or len(value) > maximum:
        raise ContractError("discussion_invalid_" + name)
    return value


def _strings(value, name, maximum=256):
    if type(value) is not list or len(value) > maximum:
        raise ContractError("discussion_invalid_" + name)
    for item in value:
        _text(item, name)
    if len(set(value)) != len(value):
        raise ContractError("discussion_duplicate_" + name)
    return value


def _shape(value, keys, name):
    if type(value) is not dict or set(value) != set(keys):
        raise ContractError("discussion_invalid_" + name + "_fields")


# The discussion runs its model phases one after another (initial, challenge,
# response) with one repair slot, each limited to model_timeout_seconds. The
# wall budget must cover all of them plus a margin for checking and persistence.
DISCUSSION_SEQUENTIAL_STAGES = 4
DISCUSSION_MARGIN_SECONDS = 30


def required_wall_seconds(model_timeout_seconds, stages=DISCUSSION_SEQUENTIAL_STAGES,
                          margin_seconds=DISCUSSION_MARGIN_SECONDS):
    """Smallest wall budget in which every sequential model stage can use its full timeout."""
    return stages * model_timeout_seconds + margin_seconds


def check_decision_budget(budget, decision_timeout_seconds):
    """The discussion wall budget must fit the intent's decision timeout and cover all stages."""
    if not required_wall_seconds(budget.model_timeout_seconds) <= budget.wall_seconds <= decision_timeout_seconds:
        raise ContractError("discussion_decision_budget_inconsistent")


@dataclass(frozen=True)
class DiscussionBudget:
    profile_version: str = "city-discussion-budget/v3"
    wall_seconds: float = 150
    model_timeout_seconds: float = 30
    max_rounds: int = 3
    max_calls: int = 18
    max_candidates: int = 8
    max_messages: int = 36
    max_reply_bytes: int = 65_536
    max_context_bytes: int = 2_097_152
    max_total_tokens: int = 262_144
    # Counts reasoning plus the reply. 2,048 truncated a capacity role (and left
    # a QoS role at 1,945) on the real city; 4,096 keeps 3 x 3 phases far below max_total_tokens.
    max_output_tokens: int = 4_096
    max_tool_reads: int = 18
    max_actions: int = 8

    def __post_init__(self):
        _text(self.profile_version, "budget_profile_version", maximum=128)
        for name in ("wall_seconds", "model_timeout_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not 0 < value <= 3600:
                raise ContractError("discussion_invalid_" + name)
        for name in self.__dataclass_fields__:
            if name in {"profile_version", "wall_seconds", "model_timeout_seconds"}:
                continue
            value = getattr(self, name)
            minimum = 0 if name == "max_tool_reads" else 1
            if type(value) is not int or not minimum <= value <= 16_777_216:
                raise ContractError("discussion_invalid_" + name)
        if self.max_rounds > 3 or self.max_calls > 256 or self.max_candidates > 64 or self.max_actions > 64:
            raise ContractError("discussion_budget_outside_engine_bounds")
        if self.model_timeout_seconds > self.wall_seconds or self.max_output_tokens > self.max_total_tokens:
            raise ContractError("discussion_inconsistent_budget")
        if self.max_tool_reads > 18:
            raise ContractError("discussion_tool_reads_outside_engine_bounds")

    def to_dict(self):
        return {_camel(key): value for key, value in asdict(self).items()}

    @classmethod
    def from_dict(cls, raw):
        if type(raw) is not dict:
            raise ContractError("discussion_invalid_budget")
        aliases = {_camel(key): key for key in cls.__dataclass_fields__}
        if not set(raw) <= set(aliases):
            raise ContractError("discussion_unknown_budget_fields")
        return cls(**{aliases[key]: value for key, value in raw.items()})


def _camel(name):
    first, *rest = name.split("_")
    return first + "".join(word.title() for word in rest)


@dataclass(frozen=True)
class RoundBinding:
    round_id: str
    intent_id: str
    intent_revision: object
    observation_id: str
    context_digest: str
    profile_version: str
    created_at: str
    valid_until: str | None
    managed_binding_digest: str = ''

    def __post_init__(self):
        for name in ("round_id", "intent_id", "observation_id", "context_digest", "profile_version"):
            _text(getattr(self, name), name)
        if not ((type(self.intent_revision) is int and self.intent_revision >= 1)
                or (type(self.intent_revision) is str and 0 < len(self.intent_revision.strip()) <= 4096)):
            raise ContractError("discussion_intent_revision_required")
        if self.managed_binding_digest:
            _text(self.managed_binding_digest, 'managed_binding_digest')
            if self.valid_until is not None:
                raise ContractError('discussion_managed_data_ttl_forbidden')
            instant(self.created_at)
        elif instant(self.valid_until) <= instant(self.created_at):
            raise ContractError("discussion_expired_binding")

    def to_dict(self):
        value = {_camel(key): deepcopy(item) for key, item in asdict(self).items()}
        if not self.managed_binding_digest:
            value.pop('managedBindingDigest')
        return value

    @classmethod
    def from_context(cls, canonical, context, *, round_id, profile_version, now,
                     managed_intent=None, managed_intent_guard=None):
        identity = context.get("identityAndVersion", {})
        intent_id = canonical.get("intentId") or identity.get("intentId")
        revision = canonical.get("revision", canonical.get("scenarioDemandRef", {}).get("revision", identity.get("intentRevision")))
        if (identity.get("decisionRoundId") != round_id or identity.get("intentId") != intent_id
                or identity.get("intentRevision") != revision):
            raise ContractError("discussion_context_binding_mismatch")
        managed = (current_managed_proposal_source(managed_intent, managed_intent_guard, canonical=canonical,context=context)
                   if managed_intent is not None else None)
        if managed and (canonical.get('nativeIntentRef') != dict(id=managed_intent.intent_id, revision=managed_intent.revision)
                        or instant(identity.get('observedAt')) > instant(now)):
            raise ContractError('discussion_context_binding_mismatch')
        return cls(round_id, intent_id, revision, identity.get("snapshotRevision"), digest(context),
                   profile_version, instant(now).isoformat(),
                   None if managed else instant(identity.get("validUntil")).isoformat(),
                   managed['bindingDigest'] if managed else '')


CONTENT_FIELDS = ("findings", "objections", "responses", "candidates", "assessment", "reasonCodes",
                  "requestedEvidenceRefs", "stopReason", "explanation")


def parse_agent_content(raw, *, max_candidates=8, max_actions=8):
    """Validate untrusted model content; executable candidates need injected parser.

    The server binds role, round and provenance outside this model-owned body.
    Findings are claims, not authority; unsupported source references stay unknown.
    """
    _shape(raw, CONTENT_FIELDS, "agent_content")
    if raw["assessment"] not in ASSESSMENTS:
        raise ContractError("discussion_invalid_assessment")
    for key in ("reasonCodes", "requestedEvidenceRefs"):
        _strings(raw[key], key)
    _text(raw["explanation"], "explanation", empty=True, maximum=16384)
    _text(raw["stopReason"], "stop_reason", empty=True, maximum=1024)
    fields = {
        "findings": ("findingId", "domain", "kind", "reasonCode", "evidenceRefs", "proposalRef", "explanation"),
        "objections": ("objectionId", "findingId", "proposalRef", "reasonCode", "evidenceRefs", "explanation"),
        "responses": ("objectionId", "resolution", "evidenceRefs", "explanation"),
    }
    for group, keys in fields.items():
        values = raw[group]
        if type(values) is not list or len(values) > 128:
            raise ContractError("discussion_invalid_" + group)
        seen = set()
        for row in values:
            _shape(row, keys, group)
            for key in keys:
                if key == "evidenceRefs":
                    _strings(row[key], "evidence_refs")
                else:
                    _text(row[key], key, empty=key in {"proposalRef", "explanation"})
            key = row.get("findingId") if group == "findings" else row["objectionId"]
            if key in seen:
                raise ContractError("discussion_duplicate_" + group)
            seen.add(key)
            if group == "findings" and (row["domain"] not in ROLES or row["kind"] not in {"observation", "constraint", "uncertainty", "prediction"}):
                raise ContractError("discussion_invalid_finding_kind_or_domain")
            if group == "responses" and row["resolution"] not in {"resolved", "revised", "disputed", "unknown", "accepted"}:
                raise ContractError("discussion_invalid_resolution")
    candidates = raw["candidates"]
    if type(candidates) is not list or len(candidates) > max_candidates:
        raise ContractError("discussion_invalid_candidates")
    for candidate in candidates:
        if type(candidate) is not dict or type(candidate.get("actions")) is not list or len(candidate["actions"]) > max_actions:
            raise ContractError("discussion_invalid_candidate_actions")
    digest(raw)
    return deepcopy(raw)


def validate_knowledge_source(raw, *, now):
    """Versioned provenance validates a citation, not an actuator capability."""
    _shape(raw, ("sourceRef", "kind", "version", "release", "author", "date", "platform",
                 "limitations", "revoked", "validUntil"), "knowledge_source")
    for key in ("sourceRef", "version", "author", "date", "platform"):
        _text(raw[key], key)
    _text(raw["release"], "release", empty=True)
    _strings(raw["limitations"], "limitations")
    if raw["kind"] not in SOURCE_KINDS or type(raw["revoked"]) is not bool:
        raise ContractError("discussion_invalid_knowledge_source")
    return {**deepcopy(raw), "usable": not raw["revoked"] and instant(now) < instant(raw["validUntil"]),
            "grantsAuthority": False}


@dataclass
class DiscussionResult:
    binding: dict
    mode: str = "multi_domain"
    budget: dict = field(default_factory=dict)
    guard_profile: str = "city-readonly-feasibility/v1"
    candidates: list = field(default_factory=list)
    messages: list = field(default_factory=list)
    unresolved_findings: list = field(default_factory=list)
    guards: list = field(default_factory=list)
    decision: str = "unknown"
    reason_codes: list = field(default_factory=list)
    usage: dict = field(default_factory=dict)
    model_provenance: list = field(default_factory=list)
    baseline_comparison: dict = field(default_factory=dict)
    role_definitions: dict = field(default_factory=dict)
    tool_trace: list = field(default_factory=list)
    placement_selection: dict | None = None

    def to_dict(self):
        value = {_camel(key): deepcopy(item) for key, item in asdict(self).items()}
        # Layer summaries must come from one candidate, not cherry-picked
        # structural success from A plus prediction success from rejected B.
        chosen = min(self.guards, key=lambda row: (
            0 if row.get("feasibility") == "feasible" else 1 if row.get("structuralResourceFeasibility") == "feasible" else 2,
            str(row.get("proposalId", "")))) if self.guards else {}
        value.update(schemaVersion="cityverse.discussion-result/v1", executionAllowed=False,
                     authorization="deny-mutation", attentionRequired=self.decision != "feasible",
                     structuralResourceFeasibility=chosen.get("structuralResourceFeasibility", "unknown"),
                     predictedServiceFeasibility=chosen.get("predictedServiceFeasibility", "unknown"),
                     assessedProposalId=chosen.get("proposalId"), judgementScope="candidate-only",
                     cityFeasibility="not_established", observedFulfilment="not_measured", feasibility=self.decision)
        value['evaluationEvidence']=[deepcopy(row['evaluationEvidence']) for row in self.guards
            if row.get('evaluationEvidence') is not None]
        digest(value)
        return value
