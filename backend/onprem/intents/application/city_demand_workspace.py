"""Admit operator-authored city demands through the workspace."""
from copy import deepcopy
from datetime import datetime, timezone
import asyncio
import hashlib
import json
import os
import re

from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX
from backend.onprem.core.errors import ApplicationError, ContractError
from backend.onprem.domain.intents.city_resolution import parse_city_demand_request, parse_service_demands
from backend.onprem.domain.city.startup import deployed_gnb_cells, selected_gnb
from backend.onprem.domain.intents.city_resolution import resolve_city_intent, supported_continuity_requirements
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.domain.scenarios.management_report import project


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
    def __init__(self, repository, authority, *, clock=None, scenario_commands=None,
                 ai_managed_enabled=None, slot_reader=None, capacity_bps=None, path_reader=None):
        self.path_reader = path_reader
        self.capacity_bps = capacity_bps
        self.ai_managed_enabled = ai_managed_enabled or (lambda: False)
        self.slot_reader = slot_reader
        self.repository, self.authority = repository, authority
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.scenario_commands = scenario_commands

    def _now(self):
        now = self.clock()
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ContractError("Timezone-aware system clock required")
        return now.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    def _current_city(self, city_id, expected):
        actual = self.authority.city(city_id)["cityDefinitionRef"]
        if actual != expected:
            raise ApplicationError(409, "draft.city_version_conflict", "Exact city definition is no longer current")

    def limits(self):
        """Submission limits the UI may read.

        maxDemands: total application slots (one receiver slot per demand), or None when unknowable.
        slotSource: "commissioned" (deployment file) or "city-definition" (UE count of the current city).
        slotReasonCode: why the commissioned slots were not used, or why maxDemands is None.
        aiManagedMaxDemands: equals maxDemands when AI managed is on, else None.
        dynamicPcc: whether commissioning set a PCF origin for N5 (TS 29.514 §4.2); the address is never exposed.
        Gating the UI on it is local policy and does not claim the PCF is reachable or would authorise.
        """
        slots, source, reason = self._slots()
        total = sum(slots.values()) if slots is not None else None
        return {"applicationSlotsByProfile": slots, "maxDemands": total,
                "aiManagedMaxDemands": total if self.ai_managed_enabled() else None,
                "slotSource": source, "slotReasonCode": reason,
                "dynamicPcc": bool(os.environ.get("CITYVERSE_PCF_ORIGIN"))}

    def _city_slots(self):
        """One slot per city UE on the commissioned application profile (the commission_sources rule)."""
        commission = getattr(self.authority, "commission", None)
        count = getattr(commission, "count", None)
        if not count:
            return None
        profiles = [r.ref for r in getattr(commission, "source_profiles", ()) if r.kind == "application"]
        return {profiles[0]: count} if len(profiles) == 1 else None

    def _slots(self):
        from backend.onprem.domain.scenarios.spatial import application_slot_counts
        from backend.onprem.runtime.sources.bootstrap_configuration import SlotSourcesError
        derived = self._city_slots()
        if derived is None:
            return None, None, "no_city"
        try:
            if self.slot_reader is None:
                raise SlotSourcesError("observation_sources_unconfigured")
            commissioned = application_slot_counts(self.slot_reader())
        except SlotSourcesError as error:
            if error.code == "observation_sources_invalid":
                return None, None, error.code
            return derived, "city-definition", error.code
        if commissioned != derived:
            return None, None, "slots_mismatch_city_definition"
        return commissioned, "commissioned", None

    def _access(self):
        """Bootstrap access mode and, for the fixed mode, the gNB every UE registers on.

        Reuses domain.city.startup.selected_gnb so the answer is the one startup applies.
        """
        commission = getattr(self.authority, "commission", None)
        if commission is None:
            return {}
        bootstrap = commission.city.definition.bootstrap
        access = {"accessMode": bootstrap.access_mode}
        if bootstrap.access_mode == "fixed-logical-association":
            try:
                access["fixedGnbId"] = selected_gnb(bootstrap, deployed_gnb_cells(commission.compiled), None)["id"]
            except (ValueError, KeyError, StopIteration):
                pass
        return access

    def understand(self, city_id, payload):
        from backend.onprem.domain.intents.understanding import understand
        if set(payload) != {"cityDefinitionRef", "text"} or type(payload["text"]) is not str:
            raise ContractError("Expected a city reference and text")
        source = self.authority.read(city_id)
        if source["cityDefinitionRef"] != payload["cityDefinitionRef"]:
            raise ApplicationError(409, "draft.city_version_conflict", "City definition changed")
        result = understand(payload["text"], self._catalog(source))
        result["targets"] = {}
        if result["status"] == "ready":
            source["serviceDemands"] = result["serviceDemands"]
            resolved = resolve_city_intent(_request(source), source=source)
            result["targets"] = {d["demandId"]: (d["resolvedQualityProfile"] or {}).get("targets", [])
                                 for d in resolved["serviceDemands"]}
            if resolved["resolutionStatus"] != "ready":
                question = "服務、品質或連線定義不完整，請確認目前城市的服務目錄。"
                if ("continuity_measurement_definition_missing" in resolved["reasonCodes"]
                        and (source.get("continuityProfile") or {}).get("mode") == "observe-only"):
                    question = "目前城市無法保證嚴格連線保持。如果接受只觀測連線，請明確指定「僅觀測連線狀態」。"
                result.update(status="clarify", questions=[question],
                              serviceDemands=[], targets={}, constraints=[])
        return result

    def catalog(self, city_id):
        return self._catalog(self.authority.read(city_id))

    def _catalog(self, source):
        return {"schemaVersion": "cityverse.demand-catalog/v1", "positionedDemands": True,
                "cityDefinitionRef": deepcopy(source["cityDefinitionRef"]),
                "catalogRef": {"version": source["catalog"]["version"], "digest": source["catalog"]["digest"]},
                "cityDefinition": deepcopy(source["cityDefinition"]), "catalog": deepcopy(source["catalog"]),
                "qualityLevels": ["基本", "高品質"], "defaultQualityLevel": "基本",
                "continuityRequirements": supported_continuity_requirements(source.get('continuityProfile')),
                "limits": self.limits(), **self._access(),
                "actionAvailability": {"create": True, "execute": self.authority.commission is not None and bool(self.authority.resources)},
                "reasonCodes": [] if self.authority.resources else ["execution_pipeline_not_commissioned"]}

    def create(self, city_id, payload):
        optional = {"managementGoals"} if type(payload) is dict and "managementGoals" in payload else set()
        _body(payload, {"schemaVersion", "requestId", "cityDefinitionRef", "serviceDemands"} | optional)
        request = parse_city_demand_request({"schemaVersion": "cityverse.city-demand/v1",
            "requestId": payload["requestId"], "cityDefinitionRef": payload["cityDefinitionRef"],
            "scenarioDemandRef": {"scenarioRunId": "draft-validation", "revision": "1"}})
        if request["cityDefinitionRef"]["cityId"] != city_id:
            raise ApplicationError(409, "draft.city_version_conflict", "City path and reference differ")
        demands = parse_service_demands(payload["serviceDemands"])
        source = self.authority.read(city_id)
        if source["cityDefinitionRef"] != request["cityDefinitionRef"]:
            raise ApplicationError(409, "draft.city_version_conflict", "Exact city definition is no longer current")
        source["scenarioDemandRef"] = request["scenarioDemandRef"]
        source["serviceDemands"] = demands
        if optional:
            source["managementGoals"] = deepcopy(payload["managementGoals"])
        resolve_city_intent(request, source=source)
        return self.repository.create(payload, source, self._now())

    def get(self, city_id, run_id, revision=None):
        if revision is not None:
            _revision(revision)
        return self.repository.get(city_id, run_id, revision)

    def update(self, city_id, run_id, payload):
        optional = {"managementGoals"} if type(payload) is dict and "managementGoals" in payload else set()
        _body(payload, {"schemaVersion", "expectedRevision", "serviceDemands"} | optional)
        revision = _revision(payload["expectedRevision"])
        demands = parse_service_demands(payload["serviceDemands"])
        source = self.repository.source(city_id, run_id, revision)
        self._current_city(city_id, source["cityDefinitionRef"])
        def validate(changed):
            if optional:
                changed["managementGoals"] = deepcopy(payload["managementGoals"])
            elif "managementGoals" in changed:
                ids = {d["demandId"] for d in changed["serviceDemands"]}
                goals = changed["managementGoals"]
                goals["targets"] = [t for t in goals["targets"] if t["demandId"] in ids]
                goals.update(allowScaling=False, allowReconnect=False)
                # Local policy: a write authorisation covers only the demands it was given for.
                goals.pop('sessionAmbrKbps', None)
                goals.pop('qosPolicy', None)
                goals.pop('initialUpfSelection', None)
                goals.pop('allowStartupUpf', None)
            resolve_city_intent(_request(changed), source=changed)
        return self.repository.update(city_id, run_id, revision, demands, self._now(), validate)

    def _assessment(self, source, ids, budget, propose=True):
        from backend.onprem.domain.intents.feasibility import assess
        from backend.onprem.domain.intents import goal_negotiation
        demands = source["serviceDemands"]
        goals = source.get("managementGoals")
        targeted = goal_negotiation.goal_demands(goals)
        editable = set(ids) - targeted
        resolved = resolve_city_intent(_request(source), source=source)
        # capacity_bps is the only commissioned shared-link bound; no UPF or per-user capacity is inferred.
        result = assess(demands, resolved, self._catalog(source), editable,
                        capacity_bps=self.capacity_bps, budget_bps=budget,
                        capacity_required=self.path_reader is None)
        paths = {}
        if self.path_reader and resolved["resolutionStatus"] == "ready" and demands:
            paths = self.path_reader(source, resolved)
            result["paths"] = paths
            reasons = result["reasons"]
            blocked = set()
            for key, path in paths.items():
                if path["status"] == "negotiate":
                    blocked.add(key)
                elif path["status"] == "unknown":
                    if result["status"] != "infeasible":
                        result["status"] = "unknown"
                else:
                    continue
                reasons.extend(r for r in path["reasons"] if r not in reasons)
            if blocked:
                if result["status"] == "feasible" and blocked.issubset(editable):
                    changed = [dict(d, qualityLevel="基本") if d["demandId"] in blocked else d for d in demands]
                    if changed != demands:
                        proposal = self._assessment(dict(source, serviceDemands=changed), [], budget, propose=False)
                        if proposal["status"] == "feasible":
                            result["alternatives"].append(dict(serviceDemands=changed, reason="basic_quality",
                                                               totalBps=result["requestedBps"], costBps=0, utility=1))
                else:
                    result["alternatives"] = []
                result["status"] = "infeasible"
        found = goal_negotiation.conflicts(resolved, goals, paths)
        result["conflicts"] = found
        if any(c["reason"] == goal_negotiation.OFFERED_REASON for c in found):
            result["status"] = "infeasible"
            result["reasons"].append(goal_negotiation.OFFERED_REASON)
            result["alternatives"] = []
        # Limitations go last: _check_limits reports the first reason as the error code.
        if (self.capacity_bps is None and len({d["ueId"] for d in demands}) > 1
                and "capacity_unknown" not in result["reasons"]):
            result["reasons"].append("capacity_unknown")
        if propose:
            # A rate reduction must not break any remaining target, including an ordinary service minimum.
            result["alternatives"] = [a for a in result["alternatives"] if self._assessment(
                dict(source, serviceDemands=a["serviceDemands"]), [], budget, propose=False)["status"] != "infeasible"]
            relaxed = goal_negotiation.relax(goals, found)
            if relaxed:
                new_goals, impact, utility = relaxed
                proposal = self._assessment(dict(source, managementGoals=new_goals), [], budget, propose=False)
                if proposal["status"] != "infeasible":
                    result["alternatives"].append(dict(
                        serviceDemands=demands, managementGoals=new_goals, reason="relaxed_targets", impact=impact,
                        totalBps=result["requestedBps"], costBps=0, utility=utility))
        for alternative in result["alternatives"]:
            changed = dict(source, serviceDemands=alternative["serviceDemands"])
            if "managementGoals" in alternative:
                changed["managementGoals"] = alternative["managementGoals"]
            proposed = resolve_city_intent(_request(changed), source=changed)
            alternative["targets"] = {d["demandId"]: (d["resolvedQualityProfile"] or {}).get("targets", [])
                                      for d in proposed["serviceDemands"]}
        return dict(result, negotiableIds=ids)

    def evaluate(self, city_id, run_id, payload):
        if set(payload) != {"expectedRevision", "negotiableIds", "budgetBps"}:
            raise ContractError("Expected revision, negotiable demand IDs and optional budget")
        revision = _revision(payload["expectedRevision"])
        ids, budget = payload["negotiableIds"], payload["budgetBps"]
        if budget is not None and (type(budget) is not int or not 0 < budget <= 2**53 - 1 or budget % 1000):
            raise ContractError("Invalid rate budget")
        source = self.repository.source(city_id, run_id, revision)
        self._current_city(city_id, source["cityDefinitionRef"])
        if (type(ids) is not list or not all(type(key) is str for key in ids)
                or len(set(ids)) != len(ids) or not set(ids) <= {d["demandId"] for d in source["serviceDemands"]}):
            raise ContractError("Unknown or repeated negotiable demand")
        result = self._assessment(source, ids, budget)
        # Passing the nominal screen is not a P95 promise. Only reported here: starting stays allowed.
        unmet = any(c["metric"] == "rtt" for c in result["conflicts"])
        unverified = any("measuredP95RttMs" in p and p["measuredP95RttMs"] is None
                         for p in result.get("paths", {}).values())
        if result["status"] == "feasible" and (unmet or unverified):
            result["status"] = "unknown"
            result["reasons"].append("rtt_p95_unverified" if unverified else "rtt_p95_measured_exceeded")
        if result["status"] == "feasible" and "capacity_unknown" in result["reasons"]:
            result["status"] = "unknown"
        return result

    def negotiate(self, city_id, run_id, payload):
        terms = self.evaluate(city_id, run_id, payload)
        if not terms["alternatives"]:
            raise ApplicationError(409, "negotiation.no_alternative", "No acceptable rate alternative")
        return self.repository.offer(city_id, run_id, payload["expectedRevision"], terms, self._now())

    def negotiations(self, city_id, run_id):
        return {"items": self.repository.history(city_id, run_id, self._now())}

    def settle(self, city_id, run_id, payload):
        if set(payload) != {"expectedRevision", "offerId", "choice"}:
            raise ContractError("Expected revision, offer ID and choice")
        revision = _revision(payload["expectedRevision"])
        offer_id = _revision(payload["offerId"])

        def validate(source):
            self._current_city(city_id, source["cityDefinitionRef"])
            self._check_limits(source)

        return self.repository.settle(city_id, run_id, revision, offer_id, payload["choice"], self._now(), validate)

    def _check_limits(self, source):
        result = self._assessment(source, [], None, propose=False)
        if result["status"] == "infeasible":
            code = next((c["reason"] for c in result["conflicts"] if c["reason"] != "rtt_p95_measured_exceeded"),
                        result["reasons"][0])
            raise ApplicationError(409, code, "Demand exceeds commissioned constraints")

    def freeze(self, city_id, run_id, payload):
        _body(payload, {"schemaVersion", "expectedRevision"})
        revision = _revision(payload["expectedRevision"])
        source = self.repository.source(city_id, run_id, revision)
        self._current_city(city_id, source["cityDefinitionRef"])
        current = self.repository.get(city_id, run_id, revision)
        if current["status"] == "frozen":
            self.repository.startup(city_id, run_id, revision)
            return current
        # Resolve all static inputs before the single CAS transaction freezes
        # both demand revision and exact startup inputs. No native I/O occurs.
        self._check_limits(source)
        bundle = self._startup_inputs(source)
        return self.repository.freeze(city_id, run_id, revision, self._now(), bundle)

    def _startup_inputs(self, source):
        resolved = resolve_city_intent(_request(source), source=source)
        if resolved["resolutionStatus"] != "ready":
            raise ApplicationError(422, "draft.definition_incomplete", "Required system quality, continuity or operation definitions are incomplete")
        if self.ai_managed_enabled():
            from backend.onprem.domain.scenarios.spatial import check_ai_demand_count
            check_ai_demand_count(len(resolved["serviceDemands"]))
        bundle = self.authority.prepare_startup(deepcopy(source))
        if "managementGoals" in source:
            bundle["payload"]["managementGoals"] = deepcopy(source["managementGoals"])
        identity = [source["cityDefinitionRef"], source["scenarioDemandRef"]]
        key = json.dumps(identity, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        bundle["payload"]["requestId"] = CITY_START_REQUEST_PREFIX + hashlib.sha256(key.encode("utf-8")).hexdigest()
        return bundle

    def read_source(self, payload):
        request = parse_city_demand_request(payload)
        city_id = request["cityDefinitionRef"]["cityId"]
        ref = request["scenarioDemandRef"]
        source = self.repository.source(city_id, ref["scenarioRunId"], ref["revision"], require_frozen=True)
        if source["cityDefinitionRef"] != request["cityDefinitionRef"]:
            raise ApplicationError(409, "draft.city_version_conflict", "Demand belongs to another city revision")
        self._current_city(city_id, request["cityDefinitionRef"])
        return source

    async def start(self, city_id, run_id, payload, intent_id=None):
        """intent_id is the caller-verified admission of a managed experiment, never read from payload."""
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
        draft = await asyncio.to_thread(self.get, city_id, run_id, revision)
        bundle = await asyncio.to_thread(self.repository.startup, city_id, run_id, revision)
        if self.capacity_bps is not None or (self.path_reader and not probe_requested and not draft["nativeExecution"]["submission"]):
            source = await asyncio.to_thread(self.repository.source, city_id, run_id, revision, require_frozen=True)
            await asyncio.to_thread(self._check_limits, source)
        submission = draft["nativeExecution"]["submission"]
        if probe_requested:
            if not submission or submission['status'] != 'active' or submission['roundId'] != run_id or self.scenario_commands is None:
                raise ApplicationError(409, "draft.probe_retry_unavailable", "Probe retry requires the current active round")
            await self.scenario_commands.reconcile_startup(run_id)
            return await asyncio.to_thread(self.get, city_id, run_id, revision)
        if retry and (submission is None or submission["queueId"] != previous_queue):
            raise ApplicationError(409, "draft.retry_submission_conflict", "Cancelled submission differs")
        if retry and submission["status"] != "cancelled":
            raise ApplicationError(409, "draft.retry_submission_conflict", "Submission is not cancelled")
        if submission is not None and not retry:
            return draft
        if self.scenario_commands is None:
            raise ApplicationError(503, "scenario.runtime_unavailable", "Scenario runtime is unavailable")
        startup = deepcopy(bundle["payload"])
        if intent_id:
            startup["intentId"] = intent_id
        await self.scenario_commands.start(startup, defer_workspace_start=True)
        return await asyncio.to_thread(self.get, city_id, run_id, revision)

from typing import Protocol

from backend.onprem.intents.application.execution import invoke


def _managed_state(result, submission, snapshot):
    """Overlay what this exact managed intent actually ran; None when nothing is linked to it."""
    identity = (result['intent_id'], result['canonicalIntent']['scenarioDemandRef']['revision'])
    reasons, report, receipts = list(result['reasonCodes']), None, []
    status, decision, fulfilment = 'accepted', result['decision'], result['fulfilment']
    if snapshot:
        linked = (snapshot.get('managementReport') or {}).get('intentId')
        if (linked, snapshot['startupReceipt']['scenarioRevision']) != identity:
            return None
        released = round_released(snapshot)
        report = project(snapshot)['managementReport']
        decisions = snapshot.get('aiDecisions') or []
        stage = snapshot['stage']
        if (any((d.get('rollback') or {}).get('status') == 'failed' for d in decisions)
                or stage == 'failed' and not released):
            execution = 'recovery_required'
        elif stage == 'failed':
            execution = 'failed'
        elif any(d.get('state') == 'failed' for d in snapshot['startupReceipt']['demands']):
            execution = 'partial'
        else:
            execution = 'succeeded' if stage == 'completed' else 'running'
        status = 'expired' if released else 'active'
        if decisions:
            last = decisions[-1]
            decision = ('infeasible' if last.get('needsRenegotiation') else
                        {'deciding': 'planning', 'discussed': 'reviewing', 'failed': 'unknown',
                         'cancelled': 'unknown'}.get(last.get('phase'), 'feasible'))
        fulfilment = {'met': 'fulfilled', 'violated': 'not_fulfilled',
                      'pending': 'not_evaluated'}.get(report['status'], 'unknown')
        receipts = [{key: value for key, value in d.items() if key != 'taskPlan'}
                    for d in report['decisions'] if d.get('action') not in (None, 'hold')]
        if report.get('stopReason'):
            reasons.append(report['stopReason'])
        attention = (execution in ('partial', 'failed', 'recovery_required')
                     or fulfilment == 'not_fulfilled' or report['needsRenegotiation'])
    else:
        if not submission or (submission['intentId'], submission['revision']) != identity:
            return None
        if submission['state'] == 'cancelled':
            execution = 'not_started'
            reasons.append('scenario.startup_cancelled')
        elif submission['state'] in ('queued', 'dispatching', 'active'):
            execution = 'authorized'
        else:
            execution = 'failed'
            reasons.append('scenario.startup_blocked')
        attention = execution == 'failed'
    value = dict(result, status=status, decision=decision, fulfilment=fulfilment,
                 execution=dict(status=execution, actionReceipts=receipts),
                 attentionRequired=attention, reasonCodes=reasons)
    if report:
        value['managementReport'] = report
    if result['status'] == 'released':
        value.update(status='released', attentionRequired=False)
    return value


class CityDemandSource(Protocol):
    """Resolve a stored city demand by run and revision."""
    def read(self, request: dict) -> dict: ...


class CityIntentApplicationService:
    def __init__(self, repository, *, source: CityDemandSource | None = None, clock=None):
        self.repository, self.source = repository, source
        self.clock = clock or (lambda: datetime.now(timezone.utc))

    async def submit(self, payload):
        request = parse_city_demand_request(payload)
        if self.source is None:
            raise ApplicationError(422, 'intent.definition_source_unavailable', 'City demand source is unavailable')
        source = await invoke(self.source.read, request)
        canonical = resolve_city_intent(request, source=source)
        now = self.clock().astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')
        result = await invoke(self.repository.submit, request, canonical, now)
        return await self.public_readmodel(result)

    async def get(self, intent_id):
        result = await invoke(self.repository.get, intent_id)
        return await self.public_readmodel(result)

    async def operation(self, operation_id):
        result = await invoke(self.repository.operation, operation_id)
        return await self.public_readmodel(result)

    async def list(self, offset=0, limit=50):
        results = await invoke(self.repository.list, offset, limit)
        return [await self.public_readmodel(result) for result in results]

    async def public_readmodel(self, result):
        from backend.onprem.domain.intents.discussion_readmodel import empty_discussion
        canonical = result['canonicalIntent']
        reader = getattr(self.source, 'discussion', None)
        view = await invoke(reader, canonical) if callable(reader) else empty_discussion()
        execution = getattr(self.source, 'execution', None)
        if 'managementGoals' in canonical and callable(execution):
            linked = _managed_state(result, *await invoke(execution, canonical))
            if linked:
                result = linked
            else:
                view = empty_discussion(canonical['scenarioDemandRef']['scenarioRunId'])
        return dict(result, orchestration=view)

    async def release(self, intent_id):
        """Release an admission; a managed experiment that is queued or running must be stopped first."""
        canonical = (await invoke(self.repository.get, intent_id))['canonicalIntent']
        execution = getattr(self.source, 'execution', None)
        if 'managementGoals' in canonical and callable(execution):
            submission, snapshot = await invoke(execution, canonical)
            live = (not round_released(snapshot) if snapshot else
                    bool(submission) and submission['state'] in ('queued', 'dispatching', 'active'))
            if live and (submission or {}).get('intentId') in (None, intent_id):
                raise ApplicationError(409, 'intent.stop_required',
                                       '此意圖的實驗仍在排隊或執行中，請先取消排隊或結束回合，再解除意圖')
        return await invoke(self.repository.release, intent_id)
