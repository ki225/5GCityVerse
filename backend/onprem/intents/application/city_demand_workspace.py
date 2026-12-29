"""Admit operator-authored city demands through the workspace."""
from copy import deepcopy
from datetime import datetime, timezone
import asyncio
import hashlib
import json
import os
import re

from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX
from backend.onprem.domain.intents import intent_draft
from backend.onprem.core.errors import ApplicationError, ContractError
from backend.onprem.domain.intents.city_resolution import CityDemandValidationError, parse_city_demand_request, parse_service_demands
from backend.onprem.domain.intents.quality_targets import is_rate_target
from backend.onprem.domain.city.startup import deployed_gnb_cells, selected_gnb
from backend.onprem.domain.intents.city_resolution import resolve_city_intent, supported_continuity_requirements
from backend.onprem.domain.scenarios.decision_policy import DEFAULT_DECISION_POLICY, executable_policy
from backend.onprem.domain.scenarios.lifecycle import round_released
from backend.onprem.domain.scenarios.management_report import project as management_report


SCHEMA = "cityverse.scenario-demands/v1"
# Modelled or measured path quality: shown by evaluation, never enough by itself to block a start.
PREDICTED_REASONS = {"rtt_exceeded", "loss_exceeded", "rate_exceeded", "rtt_p95_measured_exceeded"}


def automatic_operations():
    """Deployment administrator's standing grant (local policy); unset or unknown values are off."""
    value = os.environ.get("CITYVERSE_AUTOMATIC_OPERATIONS")
    return value if value in ("scaling", "scaling-with-reconnect") else "off"


def automatic_pcc_cap():
    value = os.environ.get("CITYVERSE_AUTOMATIC_PCC_KBPS", "")
    if os.environ.get("CITYVERSE_PCF_ORIGIN") and re.fullmatch(r"[1-9][0-9]{0,5}", value) and int(value) <= 100000:
        return int(value)
    return None


def _check_automatic_operations(source):
    """Check the exact admin profile again at launch. Never upgrade a monitoring request."""
    mode = source.get("automaticOperations")
    if mode is None:
        return
    goals = source.get("managementGoals") or {}
    other = any(key in goals for key in ("initialUpfSelection", "allowStartupUpf", "sessionAmbrKbps"))
    if goals.get("targets") and not other:
        if mode == "pcc":
            cap = automatic_pcc_cap()
            policy = goals.get("qosPolicy") or {}
            protected = policy.get("protectedDemandId")
            # Local deployment profile for one non-GBR PCC rule (TS 23.503 §6.3.1).
            if (cap and not goals["allowScaling"] and not goals["allowReconnect"]
                    and any(t["demandId"] == protected for t in goals["targets"])
                    and policy == dict(profile="data", trigger="onContention", controller="agent",
                        protectedDemandId=protected, targetDemandId=policy.get("targetDemandId"),
                        allowGbr=False, maxKbps=dict(ul=cap, dl=cap))):
                return
        elif (mode == automatic_operations() and mode != "off" and "qosPolicy" not in goals
              and goals["allowScaling"] and goals["allowReconnect"] == (mode == "scaling-with-reconnect")):
            return
    raise ApplicationError(409, "draft.management_policy_changed", "Refresh the deployment policy and save again")


def _body(value, fields):
    if type(value) is not dict or set(value) != fields or value.get("schemaVersion") != SCHEMA:
        raise ContractError("Exact versioned scenario demand fields are required")


def _optional(payload, name):
    """{name} when the request carries that optional field (so the exact-field check accepts it), else empty."""
    return {name} if isinstance(payload, dict) and name in payload else set()


def _decision_policy(payload):
    return executable_policy(payload.get("decisionPolicy", DEFAULT_DECISION_POLICY))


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
        self.system_state = None  # set by the composition root; guards submit and draft copies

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
        automaticOperations: "off", "scaling" or "scaling-with-reconnect" (local policy, set by the administrator).
        """
        slots, source, reason = self._slots()
        total = sum(slots.values()) if slots is not None else None
        return {"applicationSlotsByProfile": slots, "maxDemands": total,
                "aiManagedMaxDemands": total if self.ai_managed_enabled() else None,
                "slotSource": source, "slotReasonCode": reason,
                "dynamicPcc": bool(os.environ.get("CITYVERSE_PCF_ORIGIN")),
                "automaticOperations": automatic_operations(), "automaticPccKbps": automatic_pcc_cap()}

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

    def _serving_catalog(self):
        """Deployed gNBs an operator may choose for a UE, with the services each one serves."""
        cells = self._serving_cells()
        return {} if cells is None else {"servingGnbs": [
            {"id": c["id"], "serviceIds": sorted(c.get("serviceIds", ()))} for c in cells.values()]}

    def _serving_cells(self):
        commission = getattr(self.authority, "commission", None)
        if commission is None:
            return None
        try:
            return {c["id"]: c for c in deployed_gnb_cells(commission.compiled)}
        except (ValueError, KeyError):
            return {}

    def _check_serving_gnbs(self, demands):
        """An operator-chosen gNB must be deployed and serve every service the same UE asks for."""
        wanted = {}
        for d in demands:
            if "servingGnbId" in d:
                wanted.setdefault(d["ueId"], (d["servingGnbId"], set()))
        if not wanted:
            return
        cells = self._serving_cells()
        if cells is None:
            raise ApplicationError(422, "draft.serving_gnb_unavailable", "City deployment is unavailable for gNB selection")
        for d in demands:
            if d["ueId"] in wanted:
                wanted[d["ueId"]][1].add(d["serviceId"])
        for ue_id, (gnb, services) in wanted.items():
            cell = cells.get(gnb)
            if cell is None:
                raise ApplicationError(422, "draft.serving_gnb_not_deployed", f"gNB {gnb} is not deployed")
            if not services <= set(cell.get("serviceIds", ())):
                raise ApplicationError(422, "draft.serving_gnb_service_unsupported",
                                       f"gNB {gnb} does not serve every service requested by {ue_id}")

    def catalog(self, city_id):
        return self._catalog(self.authority.read(city_id))

    def _catalog(self, source):
        return {"schemaVersion": "cityverse.demand-catalog/v1", "positionedDemands": True,
                "ihfCapabilities": intent_draft.capabilities(source),
                "cityDefinitionRef": deepcopy(source["cityDefinitionRef"]),
                "catalogRef": {"version": source["catalog"]["version"], "digest": source["catalog"]["digest"]},
                "cityDefinition": deepcopy(source["cityDefinition"]), "catalog": deepcopy(source["catalog"]),
                "qualityLevels": ["基本", "高品質"], "defaultQualityLevel": "基本",
                "continuityRequirements": supported_continuity_requirements(source.get('continuityProfile')),
                "limits": self.limits(), **self._access(), **self._serving_catalog(),
                "actionAvailability": {"create": True, "execute": self.authority.commission is not None and bool(self.authority.resources)},
                "reasonCodes": [] if self.authority.resources else ["execution_pipeline_not_commissioned"]}

    def _draft_inputs(self, city_id, payload):
        natural = isinstance(payload, dict) and "intent" in payload
        _body(payload, {"schemaVersion", "requestId", "cityDefinitionRef", "intent" if natural else "serviceDemands"}
              | _optional(payload, "managementGoals") | _optional(payload, "automaticOperations")
              | _optional(payload, "context") | _optional(payload, "preferences") | _optional(payload, "acceptRecommendation"))
        request = parse_city_demand_request({"schemaVersion": "cityverse.city-demand/v1",
            "requestId": payload["requestId"], "cityDefinitionRef": payload["cityDefinitionRef"],
            "scenarioDemandRef": {"scenarioRunId": "draft-validation", "revision": "1"}})
        if request["cityDefinitionRef"]["cityId"] != city_id:
            raise ApplicationError(409, "draft.city_version_conflict", "City path and reference differ")
        rows, origin = intent_draft.interpret(payload["intent"]) if natural else (payload["serviceDemands"], None)
        source = self.authority.read(city_id)
        if source["cityDefinitionRef"] != request["cityDefinitionRef"]:
            raise ApplicationError(409, "draft.city_version_conflict", "Exact city definition is no longer current")
        policy = intent_draft.policy(payload.get("preferences", []))
        alternative = intent_draft.rate_alternative(rows, source["catalog"]) if policy["preferences"] else None
        demands = parse_service_demands(alternative if alternative else rows)
        self._check_serving_gnbs(demands)
        source["scenarioDemandRef"] = request["scenarioDemandRef"]
        source["serviceDemands"] = demands
        if "managementGoals" in payload:
            source["managementGoals"] = deepcopy(payload["managementGoals"])
        if "automaticOperations" in payload:
            source["automaticOperations"] = payload["automaticOperations"]
        if "context" in payload:
            origin = dict(origin or {}, context=intent_draft.context(payload["context"], source))
        if origin or "preferences" in payload:
            origin = dict(origin or {}, policy=policy)
        resolved = resolve_city_intent(request, source=source)
        _check_automatic_operations(source)
        if alternative:
            offer = intent_draft.recommendation_id(payload, source)
            feasibility, _ = self._assess(source, resolved, origin, required=True)
            if "acceptRecommendation" not in payload:
                recommendation = dict(id=offer, serviceDemands=demands, reason="rate_outside_supported_range_or_step",
                                      feasibility=feasibility, intentExpectations=resolved["intentExpectations"])
                raise ApplicationError(422, "intent.recommendation_pending", "The alternative needs explicit acceptance",
                                       body=dict(recommendation=recommendation))
            origin["acceptedRecommendation"] = offer
        if "acceptRecommendation" in payload and (not alternative or payload["acceptRecommendation"] != offer):
            raise ApplicationError(409, "intent.stale_recommendation", "Preview the current recommendation before accepting")
        return source, resolved, origin

    def intent_draft(self, city_id, payload):
        try:
            source, resolved, origin = self._draft_inputs(city_id, payload)
        except (ApplicationError, CityDemandValidationError) as error:
            if isinstance(error, ApplicationError) and error.status != 422:
                raise
            incomplete = error.code == "intent.incomplete"
            return dict(schemaVersion="cityverse.intent-draft/v1", cityDefinitionRef=payload.get("cityDefinitionRef"),
                        resolutionStatus="needs_clarification" if incomplete else "rejected",
                        executable=False, serviceDemands=[], intentExpectations=[],
                        feasibility=dict(status="unknown" if incomplete else "infeasible", checkedAt=self._now(),
                                         reasons=[error.code]),
                        **(error.body if incomplete else dict(clarifications=[], recommendation=(getattr(error, "body", None) or {}).get("recommendation"))))
        feasibility, _ = self._assess(source, resolved, origin)
        return dict(schemaVersion="cityverse.intent-draft/v1", cityDefinitionRef=source["cityDefinitionRef"],
                    serviceDemands=source["serviceDemands"], intentOrigin=origin, clarifications=[],
                    feasibility=feasibility,
                    context=(origin or {}).get("context") or intent_draft.context({}, source),
                    intentPolicy=(origin or {}).get("policy"),
                    intentExpectations=resolved["intentExpectations"],
                    resolutionStatus=resolved["resolutionStatus"], executable=False)

    def create(self, city_id, payload):
        source, _, origin = self._draft_inputs(city_id, payload)
        return self.repository.create(payload, source, self._now(), **({"origin": origin} if origin else {}))

    def get(self, city_id, run_id, revision=None):
        if revision is not None:
            _revision(revision)
        return self.repository.get(city_id, run_id, revision)

    def update(self, city_id, run_id, payload):
        mode = payload.pop("automaticOperations", None) if type(payload) is dict else None
        optional = {"managementGoals"} if type(payload) is dict and "managementGoals" in payload else set()
        _body(payload, {"schemaVersion", "expectedRevision", "serviceDemands"} | optional)
        revision = _revision(payload["expectedRevision"])
        demands = parse_service_demands(payload["serviceDemands"])
        source, origin = self.repository.source(city_id, run_id, revision, with_origin=True)
        self._current_city(city_id, source["cityDefinitionRef"])
        self._check_serving_gnbs(demands)
        if origin:
            intent_draft.check_revision(source["serviceDemands"], demands)
            if origin.get("context"):
                intent_draft.context(origin["context"], dict(source, serviceDemands=demands))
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
            changed.pop("automaticOperations", None)
            if mode is not None:
                changed["automaticOperations"] = mode
            resolve_city_intent(_request(changed), source=changed)
            _check_automatic_operations(changed)
        return self.repository.update(city_id, run_id, revision, demands, self._now(), validate)

    def _assessment(self, source, ids, budget, propose=True, gate=False):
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
                if path["status"] == "negotiate" and not (gate and set(path["reasons"]) <= PREDICTED_REASONS):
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
        _check_automatic_operations(source)
        # A stress test may miss modelled or measured path quality; only structural and impossible cases block.
        result = self._assessment(source, [], None, propose=False, gate=True)
        if result["status"] == "infeasible":
            code = next((c["reason"] for c in result["conflicts"] if c["reason"] not in PREDICTED_REASONS),
                        result["reasons"][0])
            raise ApplicationError(409, code, "Demand exceeds commissioned constraints")

    def freeze(self, city_id, run_id, payload):
        _body(payload, {"schemaVersion", "expectedRevision"})
        revision = _revision(payload["expectedRevision"])
        source = self.repository.source(city_id, run_id, revision)
        self._current_city(city_id, source["cityDefinitionRef"])
        current = self.repository.get(city_id, run_id, revision)
        scope = current.get("intentOrigin", {}).get("context")
        if scope:
            intent_draft.context(scope, source)
            intent_draft.check_admission(scope, self.clock())
        if current["status"] == "frozen":
            bundle = self.repository.startup(city_id, run_id, revision)
            self.check_current(bundle["payload"])
            return current
        # Resolve all static inputs before the single CAS transaction freezes
        # both demand revision and exact startup inputs. No native I/O occurs.
        self._check_limits(source)
        resolved = resolve_city_intent(_request(source), source=source)
        feasibility, bundle = self._assess(source, resolved, current.get("intentOrigin"), required=True)
        bundle["payload"]["intentFeasibility"] = feasibility
        bundle["payload"]["intentContract"] = intent_draft.scenario_contract(resolved, scope or intent_draft.context({}, source))
        if scope:
            bundle["payload"]["intentContext"] = scope
        return self.repository.freeze(city_id, run_id, revision, self._now(), bundle)

    @staticmethod
    def _capability_refs(source):
        return dict(cityId=source["cityDefinitionRef"]["cityId"], cityRevision=source["cityDefinitionRef"]["revision"],
                    catalogDigest=source["catalog"]["digest"],
                    continuityDigest=(source.get("continuityProfile") or {}).get("digest"),
                    operationDigest=(source.get("operationProfile") or {}).get("digest"))

    def _check_capacity(self, count):
        if self.authority.commission is None or not self.authority.resources:
            raise ApplicationError(422, "execution_pipeline_not_commissioned", "Startup is not commissioned")
        limits = self.limits()
        if limits["slotReasonCode"] in {"slots_mismatch_city_definition", "observation_sources_invalid"}:
            raise ApplicationError(422, "draft.slot_inventory_unavailable", "The configured slot inventory is inconsistent")
        if limits["maxDemands"] is not None and count > limits["maxDemands"]:
            raise ApplicationError(422, "scenario.demand_exceeds_application_slots", "Insufficient application slots")

    def check_current(self, payload):
        intent_draft.check_admission(payload.get("intentContext", {}), self.clock())
        evidence = payload.get("intentFeasibility")
        if not evidence:
            return  # existing bundles predate the capability references
        self._check_capacity(evidence["demandCount"])
        live = self._capability_refs(self.authority.read(evidence["cityId"]))
        if any(evidence.get(k) != value for k, value in live.items()):
            raise ApplicationError(409, "intent.capabilities_changed", "The approved intent capabilities have changed")

    def _assess(self, source, resolved, origin, *, required=False):
        demands = resolved["serviceDemands"]
        evidence = dict(scope="startup", checkedAt=self._now(), reasons=[], demandCount=len(demands),
                        **self._capability_refs(source))
        try:
            intent_draft.check_admission((origin or {}).get("context", {}), self.clock())
            self._check_serving_gnbs(demands)
            if resolved["resolutionStatus"] != "ready":
                evidence["reasons"] = [r for r in resolved["reasonCodes"] if r != "execution_pipeline_not_commissioned"]
                raise ApplicationError(422, "draft.definition_incomplete", "Missing quality, continuity or operation definitions")
            if self.ai_managed_enabled():
                from backend.onprem.domain.scenarios.spatial import check_ai_demand_count
                check_ai_demand_count(len(demands))
            for demand in demands:
                offered = demand["resolvedTraffic"]["targetSendRateBps"]
                if any(is_rate_target(t) and t["threshold"] > offered for t in demand["resolvedQualityProfile"]["targets"]):
                    evidence["demandId"] = demand["demandId"]
                    raise ApplicationError(422, "intent.receiver_exceeds_sender", "Receiver target exceeds the offered rate")
            self._check_capacity(len(demands))
            if required and self._capability_refs(self.authority.read(evidence["cityId"])) != self._capability_refs(source):
                raise ApplicationError(409, "intent.capabilities_changed", "The approved intent capabilities have changed")
            bundle = self.authority.prepare_startup(deepcopy(source))
        except ApplicationError as error:
            unknown = error.code in {"draft.definition_incomplete", "execution_pipeline_not_commissioned"} or error.status >= 500
            evidence["status"] = "unknown" if unknown else "infeasible"
            evidence["reasons"].append(error.code)
            if required:
                error.body = dict(error.body or {}, feasibility=evidence)
                raise
            return evidence, None
        if "managementGoals" in source:
            bundle["payload"]["managementGoals"] = deepcopy(source["managementGoals"])
        evidence["status"] = "feasible"
        identity = [source["cityDefinitionRef"], source["scenarioDemandRef"]]
        key = json.dumps(identity, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        bundle["payload"]["requestId"] = CITY_START_REQUEST_PREFIX + hashlib.sha256(key.encode("utf-8")).hexdigest()
        return evidence, bundle

    def read_source(self, payload):
        request = parse_city_demand_request(payload)
        city_id = request["cityDefinitionRef"]["cityId"]
        ref = request["scenarioDemandRef"]
        source = self.repository.source(city_id, ref["scenarioRunId"], ref["revision"], require_frozen=True)
        if source["cityDefinitionRef"] != request["cityDefinitionRef"]:
            raise ApplicationError(409, "draft.city_version_conflict", "Demand belongs to another city revision")
        self._current_city(city_id, request["cityDefinitionRef"])
        return source

    async def submit(self, city_id, run_id, payload):
        """Submit the whole scenario: check the system state, freeze, then start (round replacement)."""
        _body(payload, {"schemaVersion", "expectedRevision", "expectedStateRevision", "mode"} | _optional(payload, "decisionPolicy"))
        policy = _decision_policy(payload)
        expected_state = payload["expectedStateRevision"]
        if type(expected_state) is not int or isinstance(expected_state, bool):
            raise ContractError("Exact integer expectedStateRevision required")
        if payload["mode"] != "replace":
            raise ApplicationError(422, "system.mode_unsupported", "Only whole-round replacement is supported")
        revision = _revision(payload["expectedRevision"])
        guard = self.system_state
        async with guard.submit_lock:
            state = await guard.ensure_editing(expected_revision=expected_state)
            draft = await asyncio.to_thread(self.get, city_id, run_id, revision)
            if "managementGoals" in draft:
                raise ApplicationError(409, "intent.admission_required", "受管實驗必須先受理意圖，再以該意圖啟動")
            # Freezing resolves and validates everything with no effect: a refusal leaves EDITING intact.
            await asyncio.to_thread(self.freeze, city_id, run_id, {"schemaVersion": SCHEMA, "expectedRevision": revision})
            round_id = state["scenario"]["roundId"] if state["scenario"]["roundSeq"] >= 1 else None
            if round_id:
                await guard.close_window(round_id)
            try:
                return await self.start(city_id, run_id, {"schemaVersion": SCHEMA, "expectedRevision": revision,
                                                          "decisionPolicy": policy})
            except BaseException:
                if round_id:
                    await guard.reopen_window(round_id)
                raise

    async def draft_from_round(self, city_id, round_id, payload):
        """Copy a frozen draft into a new editable draft (a frozen draft never reopens).

        `round_id` names any frozen draft of the city: the round that ran, or a submission whose
        start failed after the freeze, so the operator's settings survive a failed start.
        """
        if payload:
            raise ContractError("draft-from-round takes only cityId and roundId")
        await self.system_state.ensure_editing()
        return await asyncio.to_thread(self._copy, city_id, round_id)

    def _copy(self, city_id, round_id):
        source, origin = self.repository.source(city_id, round_id, require_frozen=True, with_origin=True)
        request = {
            "schemaVersion": SCHEMA, "requestId": "copy-" + hashlib.sha256(
                (round_id + ":" + str(source["scenarioDemandRef"]["revision"]) + ":" + self._now()).encode()).hexdigest()[:32],
            "cityDefinitionRef": source["cityDefinitionRef"], "serviceDemands": source["serviceDemands"]}
        if not origin:
            return self.create(city_id, request)
        copied, _, _ = self._draft_inputs(city_id, request)
        if copied["catalog"]["digest"] != source["catalog"]["digest"]:
            raise ApplicationError(409, "intent.catalog_changed", "Review the new catalog before submitting another intent")
        return self.repository.create(request, copied, self._now(), origin=origin)

    def _target_gnb(self):
        """Function(demand) -> the gNB the draft would use, from servingGnbId or the access mode; None if unknowable."""
        access = self._access()
        cells = self._serving_cells() or {}

        def target(demand):
            if demand.get("servingGnbId"):
                return demand["servingGnbId"]
            if access.get("accessMode") == "fixed-logical-association":
                return access.get("fixedGnbId")
            if access.get("accessMode") == "nearest-deployed-gnb" and demand.get("position") and cells:
                from backend.onprem.domain.city.definitions import Position
                bootstrap = self.authority.commission.city.definition.bootstrap
                where = Position(demand["position"]["x"], demand["position"]["y"])
                return selected_gnb(bootstrap, list(cells.values()), where)["id"]
            return None
        return target

    def draft_diff(self, city_id, run_id, base_round_id):
        """Compare an editable draft with a round: what changed and which UEs must be re-attached."""
        from backend.onprem.domain.scenarios.draft_diff import draft_diff
        draft = self.repository.source(city_id, run_id)
        base = self.repository.source(city_id, base_round_id)
        coordinator = getattr(self.scenario_commands.context, "round_coordinator", None)
        snapshot = coordinator.direct.store.current(base_round_id) if coordinator else None
        rows = (snapshot or {}).get("startupReceipt", {}).get("demands", [])
        result = draft_diff(draft["serviceDemands"], base["serviceDemands"], rows, self._target_gnb())
        return dict(result, runId=run_id, baseRoundId=base_round_id, baseKnown=snapshot is not None)

    async def start(self, city_id, run_id, payload, intent_id=None):
        """intent_id is the caller-verified admission of a managed experiment, never read from payload."""
        fields = {"schemaVersion", "expectedRevision"} | _optional(payload, "decisionPolicy")
        retry = isinstance(payload, dict) and "retryCancelledQueueId" in payload
        probe_requested = isinstance(payload, dict) and "retryProbe" in payload
        if retry:
            fields.add("retryCancelledQueueId")
        elif probe_requested:
            fields.add("retryProbe")
        _body(payload, fields)
        policy = _decision_policy(payload)
        retry_probe = payload.get("retryProbe")
        if probe_requested and (not isinstance(retry_probe, str) or not re.fullmatch(r"probe-[0-9a-f]{64}", retry_probe)):
            raise ApplicationError(422, "draft.invalid_probe_reference", "Expected the original probe command ID")
        previous_queue = _revision(payload["retryCancelledQueueId"]) if retry else None
        revision = _revision(payload["expectedRevision"])
        draft = await asyncio.to_thread(self.get, city_id, run_id, revision)
        bundle = await asyncio.to_thread(self.repository.startup, city_id, run_id, revision)
        if "managementGoals" in draft or "managementGoals" in bundle["payload"]:
            if type(intent_id) is not str or not intent_id.strip():
                raise ApplicationError(409, "intent.admission_required", "受管實驗必須先受理意圖，再以該意圖啟動")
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
        _check_automatic_operations(draft)
        startup = deepcopy(bundle["payload"])
        if "managementGoals" not in startup:
            startup["decisionPolicy"] = policy
        await asyncio.to_thread(self.check_current, startup)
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
        report = management_report(snapshot)['managementReport']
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
        from backend.onprem.domain.intents.intent_report import project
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
        view = dict(view)
        status = project(result.get("status"))
        live = {key: view.pop(key) for key in status if key in view}
        if result.get("status") not in ("released", "needs_definition"):
            status.update(live)
        if (not live or result.get("status") == "released") and canonical.get("resolutionStatus") == "ready":
            targets = {d["demandId"]: d["resolvedQualityProfile"]["targets"] for d in canonical["serviceDemands"]}
            status = project(result.get("status"), contract=intent_draft.contract(canonical, {}), quality_targets=targets)
        status["intentReport"]["intentId"] = canonical["intentId"]
        return dict(result, orchestration=view, **status)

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
