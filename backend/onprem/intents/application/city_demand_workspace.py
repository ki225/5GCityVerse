"""Admit operator-authored city demands through the workspace."""
from copy import deepcopy
from datetime import datetime, timezone
import asyncio
import hashlib
import json
import re

from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX
from backend.onprem.core.errors import ApplicationError, ContractError
from backend.onprem.domain.intents.city_resolution import parse_city_demand_request, parse_service_demands
from backend.onprem.domain.intents.city_resolution import resolve_city_intent, supported_continuity_requirements


SCHEMA = "cityverse.scenario-demands/v1"


def _body(value, fields):
    if type(value) is not dict or set(value) != fields or value.get("schemaVersion") != SCHEMA:
        raise ContractError("Exact versioned scenario demand fields are required")


def _revision(value):
    if type(value) is not str or not value or len(value) > 256 or value != value.strip():
        raise ContractError("Exact nonempty revision string required")
    return value


def _request(source, request_id="workspace-validation"):
    return {"schemaVersion": "cityverse.city-demand/v1", "requestId": request_id,
            "cityDefinitionRef": source["cityDefinitionRef"], "scenarioDemandRef": source["scenarioDemandRef"]}


class CityDemandWorkspace:
    def __init__(self, repository, authority, *, clock=None, scenario_commands=None, deployment_successor=None,
                 ai_managed_enabled=None, slot_reader=None):
        self.ai_managed_enabled = ai_managed_enabled or (lambda: False)
        self.slot_reader = slot_reader
        self.repository, self.authority = repository, authority
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.scenario_commands = scenario_commands
        self.deployment_successor = deployment_successor

    def _now(self):
        now = self.clock()
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ContractError("Timezone-aware system clock required")
        return now.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    def _current_city(self, city_id, owner, expected):
        actual = self.authority.city(city_id, owner)["cityDefinitionRef"]
        if actual != expected:
            raise ApplicationError(409, "draft.city_version_conflict", "Exact city definition is no longer current")

    def limits(self):
        """Submission limits the UI may read.

        maxDemands: total commissioned application slots (one receiver slot per demand).
        aiManagedMaxDemands: the most demands an AI managed scenario accepts; the AI path
        has no limit of its own, so it equals maxDemands (None when AI managed is off or
        the slots are unreadable).
        """
        from backend.onprem.domain.scenarios.spatial import application_slot_counts
        slots = None
        if self.slot_reader is not None:
            try:
                slots = application_slot_counts(self.slot_reader())
            except Exception:
                slots = None
        total = sum(slots.values()) if slots is not None else None
        return {"applicationSlotsByProfile": slots, "maxDemands": total,
                "aiManagedMaxDemands": total if self.ai_managed_enabled() else None}

    def catalog(self, city_id, owner):
        source = self.authority.read(city_id, owner)
        return {"schemaVersion": "cityverse.demand-catalog/v1", "positionedDemands": True,
                "cityDefinitionRef": deepcopy(source["cityDefinitionRef"]),
                "catalogRef": {"version": source["catalog"]["version"], "digest": source["catalog"]["digest"]},
                "cityDefinition": deepcopy(source["cityDefinition"]), "catalog": deepcopy(source["catalog"]),
                "qualityLevels": ["基本", "高品質"], "defaultQualityLevel": "基本",
                "continuityRequirements": supported_continuity_requirements(source.get('continuityProfile')),
                "limits": self.limits(),
                "actionAvailability": {"create": True, "execute": False},
                "reasonCodes": ["execution_pipeline_not_commissioned"]}

    def create(self, city_id, payload, owner):
        _body(payload, {"schemaVersion", "requestId", "cityDefinitionRef", "serviceDemands"})
        request = parse_city_demand_request({"schemaVersion": "cityverse.city-demand/v1",
            "requestId": payload["requestId"], "cityDefinitionRef": payload["cityDefinitionRef"],
            "scenarioDemandRef": {"scenarioRunId": "draft-validation", "revision": "1"}})
        if request["cityDefinitionRef"]["cityId"] != city_id:
            raise ApplicationError(409, "draft.city_version_conflict", "City path and reference differ")
        demands = parse_service_demands(payload["serviceDemands"])
        normalized = {**deepcopy(payload), "serviceDemands": demands}
        replay = self.repository.replay(owner, normalized)
        if replay is not None:
            return replay
        source = self.authority.read(city_id, owner)
        if source["cityDefinitionRef"] != request["cityDefinitionRef"]:
            raise ApplicationError(409, "draft.city_version_conflict", "Exact city definition is no longer current")
        source["scenarioDemandRef"] = request["scenarioDemandRef"]
        source["serviceDemands"] = demands
        resolve_city_intent(request, principal=owner, source=source)
        return self.repository.create(owner, normalized, source, self._now())

    def get(self, city_id, run_id, owner, revision=None):
        if revision is not None:
            _revision(revision)
        return self.repository.get(city_id, run_id, owner, revision)

    def update(self, city_id, run_id, payload, owner):
        _body(payload, {"schemaVersion", "expectedRevision", "serviceDemands"})
        revision = _revision(payload["expectedRevision"])
        demands = parse_service_demands(payload["serviceDemands"])
        source = self.repository.source(city_id, run_id, owner, revision)
        self._current_city(city_id, owner, source["cityDefinitionRef"])
        def validate(changed):
            resolve_city_intent(_request(changed), principal=owner, source=changed)
        return self.repository.update(city_id, run_id, owner, revision, demands, self._now(), validate)

    def freeze(self, city_id, run_id, payload, owner):
        _body(payload, {"schemaVersion", "expectedRevision"})
        revision = _revision(payload["expectedRevision"])
        source = self.repository.source(city_id, run_id, owner, revision)
        self._current_city(city_id, owner, source["cityDefinitionRef"])
        current = self.repository.get(city_id, run_id, owner, revision)
        if current["status"] == "frozen":
            self.repository.startup(city_id, run_id, owner, revision)
            return current
        # Resolve all static inputs before the single CAS transaction freezes
        # both demand revision and exact startup inputs. No native I/O occurs.
        bundle = self._startup_inputs(source, owner)
        return self.repository.freeze(city_id, run_id, owner, revision, self._now(), bundle)

    def _startup_inputs(self, source, owner):
        resolved = resolve_city_intent(_request(source), principal=owner, source=source)
        if resolved["resolutionStatus"] != "ready":
            raise ApplicationError(422, "draft.definition_incomplete", "Required system quality, continuity or operation definitions are incomplete")
        if self.ai_managed_enabled():
            from backend.onprem.domain.scenarios.spatial import check_ai_demand_count
            check_ai_demand_count(len(resolved["serviceDemands"]))
        bundle = self.authority.prepare_startup(deepcopy(source), owner)
        identity = [owner, source["cityDefinitionRef"], source["scenarioDemandRef"]]
        key = json.dumps(identity, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        bundle["payload"]["requestId"] = CITY_START_REQUEST_PREFIX + hashlib.sha256(key.encode("utf-8")).hexdigest()
        return bundle

    def read_source(self, payload, owner):
        request = parse_city_demand_request(payload)
        city_id = request["cityDefinitionRef"]["cityId"]
        ref = request["scenarioDemandRef"]
        source = self.repository.source(city_id, ref["scenarioRunId"], owner, ref["revision"], require_frozen=True)
        if source["cityDefinitionRef"] != request["cityDefinitionRef"]:
            raise ApplicationError(409, "draft.city_version_conflict", "Demand belongs to another city revision")
        self._current_city(city_id, owner, request["cityDefinitionRef"])
        return source

    async def start(self, city_id, run_id, payload, owner):
        fields = {"schemaVersion", "expectedRevision"}
        retry = isinstance(payload, dict) and "retryCancelledQueueId" in payload
        probe_requested = isinstance(payload, dict) and "retryProbe" in payload
        if retry:
            fields.add("retryCancelledQueueId")
        elif probe_requested:
            fields.add("retryProbe")
        _body(payload, fields)
        retry_probe = payload.get("retryProbe")
        if probe_requested and (not isinstance(retry_probe, str) or not re.fullmatch(r"probe-[0-9a-f]{64}", retry_probe)):
            raise ApplicationError(422, "draft.invalid_probe_reference", "Expected the original probe command ID")
        previous_queue = _revision(payload["retryCancelledQueueId"]) if retry else None
        revision = _revision(payload["expectedRevision"])
        draft = await asyncio.to_thread(self.get, city_id, run_id, owner, revision)
        source = await asyncio.to_thread(self.read_source, {"schemaVersion": "cityverse.city-demand/v1", "requestId": "prepare-start",
                                  "cityDefinitionRef": draft["cityDefinitionRef"],
                                  "scenarioDemandRef": {"scenarioRunId": run_id, "revision": revision}}, owner)
        bundle = await asyncio.to_thread(self.repository.startup, city_id, run_id, owner, revision)
        # A prior submission is the durable operation, including partial/unknown
        # outcomes. Read it back; explicit city recovery owns subsequent actions.
        submission = draft["nativeExecution"]["submission"]
        if probe_requested:
            if not submission or submission['status'] != 'active' or submission['roundId'] != run_id or self.scenario_commands is None:
                raise ApplicationError(409, "draft.probe_retry_unavailable", "Probe retry requires the current active round")
            await self.scenario_commands.resume_workspace_recovery(submission, owner, retry_probe=retry_probe)
            return draft
        if retry and (submission is None or submission["queueId"] != previous_queue):
            if submission and await asyncio.to_thread(self.repository.has_cancelled_attempt,
                                                      previous_queue, submission["requestId"]):
                return draft
            raise ApplicationError(409, "draft.retry_submission_conflict", "Cancelled submission differs")
        if retry and submission["status"] != "cancelled":
            raise ApplicationError(409, "draft.retry_submission_conflict", "Submission is not cancelled")
        if submission is not None and not retry:
            if submission['status'] == 'active' and self.scenario_commands is not None:
                await self.scenario_commands.resume_workspace_recovery(submission, owner)
            return draft
        current = await asyncio.to_thread(self._startup_inputs, source, owner)
        if current != bundle:
            previous_sources = dict(bundle["sourceManifest"])
            current_sources = dict(current["sourceManifest"])
            previous_deployment = previous_sources.pop("commissionDigest", None)
            current_deployment = current_sources.pop("commissionDigest", None)
            if (not retry or not previous_deployment or not current_deployment
                    or previous_sources != current_sources or bundle["payload"] != current["payload"]
                    or not callable(self.deployment_successor)
                    or not await asyncio.to_thread(self.deployment_successor, previous_deployment, current_deployment)):
                raise ApplicationError(409, "draft.startup_source_conflict", "Approved startup sources changed after freeze")
        if self.scenario_commands is None:
            raise ApplicationError(503, "scenario.runtime_unavailable", "Scenario runtime is unavailable")
        await self.scenario_commands.start(deepcopy(bundle["payload"]), principal_id=owner, defer_workspace_start=True,
            **({"retry_cancelled_queue_id": previous_queue} if retry else {}))
        # Admission committed the queue and its worker item together. The
        # response projects the same frozen revision without awaiting the worker.
        return await asyncio.to_thread(self.get, city_id, run_id, owner, revision)

from typing import Protocol

from backend.onprem.intents.application.execution import invoke
from backend.onprem.domain.intents.city_resolution import CityDemandValidationError


class CityDemandSource(Protocol):
    """Resolve exact definitions owned by this operation; never fall back to latest.

    read must preserve city/scenario ownership and return a validated source
    document. It cannot accept runtime evidence from the request.
    Implementations may be async. Missing references must not become empty data.
    """
    def read(self, request: dict, principal: str) -> dict: ...


class CityIntentApplicationService:
    def __init__(self, repository, *, source: CityDemandSource | None = None, clock=None):
        self.repository, self.source = repository, source
        self.clock = clock or (lambda: datetime.now(timezone.utc))

    async def submit(self, payload, owner, key):
        request = parse_city_demand_request(payload)
        if type(owner) is not str or not owner.strip() or len(owner) > 256:
            raise ContractError('Stable operation owner is required')
        if type(key) is not str or not key.strip() or len(key) > 256:
            raise ContractError('Bounded Idempotency-Key is required')
        replay = await invoke(self.repository.replay, request, owner, key)
        if replay is not None:
            # Return the original immutable decision, even after catalogs change.
            return await self.public_readmodel(replay, owner)
        if self.source is None:
            raise ApplicationError(503, 'intent.structured_source_not_configured',
                                   'Authorized city, scenario demand and system catalogs are not configured')
        try:
            source = await invoke(self.source.read, request, owner)
        except ApplicationError:
            raise
        except Exception:
            raise ApplicationError(503, 'intent.definition_source_unavailable',
                                   'Exact authorized definitions could not be read') from None
        from backend.onprem.domain.intents.city_resolution import resolve_city_intent
        try:
            canonical = resolve_city_intent(request, principal=owner, source=source)
        except CityDemandValidationError as error:
            if error.code == 'source_not_authorized':
                raise ApplicationError(403, 'intent.scope_unauthorized',
                                       'City or scenario scope is not authorized') from None
            if error.code == 'source_revision_mismatch':
                raise ApplicationError(409, 'intent.version_changed',
                                       'Exact requested definition revisions are unavailable') from None
            raise
        now = self.clock()
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ContractError('Timezone-aware system clock required')
        result = await invoke(self.repository.admit, request, owner, key, canonical,
                              now.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z'))
        return await self.public_readmodel(result, owner)

    async def get(self, intent_id, owner):
        result = await invoke(self.repository.get, intent_id, owner)
        return await self.public_readmodel(result, owner)

    async def operation(self, operation_id, owner):
        result = await invoke(self.repository.operation, operation_id, owner)
        return await self.public_readmodel(result, owner)

    async def list(self, owner, offset=0, limit=50):
        results = await invoke(self.repository.list, owner, offset, limit)
        return [await self.public_readmodel(result, owner) for result in results]

    async def public_readmodel(self, result, owner):
        from backend.onprem.domain.intents.discussion_readmodel import attach_admission, project_discussion
        canonical = result['canonicalIntent']
        reader = getattr(self.source, 'discussion', None)
        view = await invoke(reader, canonical, owner) if callable(reader) else project_discussion()
        return attach_admission(result, view)
