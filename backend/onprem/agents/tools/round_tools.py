"""Read tools of the negotiation agents over one immutable round snapshot (RoundView).

Every tool only reads the snapshot built once at the start of the decision: no kubectl, Prometheus or database access, so a
call takes milliseconds, the same snapshot and the same calls give the same results, and every agent sees one point in time.
The tools cannot change anything; proposals, reviews and the brief are the agents' structured final answers.
Which tools a role may call is Role.tools and, inside a delegated call, Role.tools_for its phase (agents/roles); this module
has no permission table. A refused or malformed call returns {"error": ...} to the model instead of raising.
"""
import hashlib
import json
import re
import time
from dataclasses import dataclass, field, fields
from functools import cached_property

from backend.onprem.core import agent_gateway
from backend.onprem.domain.city.priority import PRIORITY_RANK, rank
from backend.onprem.domain.intents.contracts import closed
from backend.onprem.domain.intents.proposal_schema import SchemaMismatch, validate

MAX_RESULT_BYTES = 8 * 1024
MAX_VIEW_BYTES = 64 * 1024
# URLs, IPv4 addresses (with a port), IPv6 addresses (full, or with "::", so a time of day stays) and SUPIs inside a text.
_HEX = r'[0-9A-Fa-f]{1,4}'
IDENTIFIERS = re.compile(r'[a-z]+://[^\s"\\]+|\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b|\b(?:imsi|suci|nai)-[\w.-]+'
                         rf'|(?<!\w)(?:(?:{_HEX}:){{7}}{_HEX}|(?:{_HEX}(?::{_HEX})*)?::(?:{_HEX}(?::{_HEX})*)?)(?:\.\d{{1,3}}){{0,3}}(?!\w)')
# What the RAN agent sees of a gNB option: no UE distance (accessM, backhaulM), which would locate the user.
RAN_OPTION_KEYS = ("gnbId", "eligible", "current", "ineligibleReason", "capacityMbps", "utilization", "utilizationIfMoved",
                   "upfId", "tier", "modelRttMs", "bottleneck", "tcMeasured")
NOTE_KEYS = dict(qos="qosNote", access="accessNote", core="coreNote", candidates="candidateNote", standards="standards")


@dataclass(frozen=True)
class RoundView:
    round_id: str
    demands: dict = field(default_factory=dict)
    gnb_load: dict = field(default_factory=dict)
    core: dict = field(default_factory=dict)
    workloads: list = field(default_factory=list)
    history: list = field(default_factory=list)
    candidates: list = field(default_factory=list)
    excluded: list = field(default_factory=list)
    notes: dict = field(default_factory=dict)
    upf_slots: dict = field(default_factory=dict)  # {slotId: slot registry view}
    upf_sites: dict = field(default_factory=dict)  # {site: dict(budgetMillicores, usedMillicores = measured, requestedMillicores, budgetMemoryBytes, requestedMemoryBytes, unknown)} of the sites with slots
    upf_load: dict = field(default_factory=dict)  # {upfId: access_options.upf_loads row} of the shared UPF and every slot
    captured_at: float = field(default_factory=time.time, compare=False)  # when the readings were frozen into this view

    @cached_property
    def version(self):
        """Short digest of the frozen readings: every answer from this view, cached or not, is attributed to it."""
        body = [getattr(self, f.name) for f in fields(self) if f.name != "captured_at"]
        return hashlib.sha256(json.dumps(body, default=str, skipkeys=True).encode()).hexdigest()[:16]

    def ue_ids(self):
        return sorted({d.get("ueId") for d in self.demands.values() if d.get("ueId")})

    def compact(self):
        """The part of the snapshot worth keeping in the round record (replay, blog figures); a summary when over 64 KB."""
        value = dict(
            roundId=self.round_id,
            demands={k: dict(ueId=d.get("ueId"), **priority_of(d), windowQos=d.get("windowQos"), roundVerdict=d.get("roundVerdict"),
                             request=demand_request(d), upfUsage=d.get("upfUsage"), actualGnbId=d.get("actualGnbId"), upfId=d.get("upfId"))
                     for k, d in self.demands.items()},
            gnbLoad=self.gnb_load, core=self.core, candidates=_candidate_view(self.candidates), excluded=self.excluded,
            upfSlots={k: {key: s.get(key) for key in ("site", "state", "lastError")} for k, s in self.upf_slots.items()})
        size = len(json.dumps(value, ensure_ascii=False, default=str).encode())
        if size <= MAX_VIEW_BYTES:
            return value
        return dict(roundId=self.round_id, truncated=True, bytes=size, demandIds=sorted(self.demands),
                    candidateIds=[c["id"] for c in self.candidates], excludedCount=len(self.excluded))


def demand_request(demand):
    return {key: demand[key] for key in ("useCase", "serviceId", "qualityLevel", "continuityRequirement", "position",
                                         "direction", "offeredBps", "expectedGnbId", "actualGnbId", "upfId", "applicationSite")
            if demand.get(key) is not None}


def priority_of(demand):
    """{"priority": ...} of a demand (normal when invalid), empty when the snapshot has no priority for it (a round built before
    priorities existed), so such a snapshot reads exactly as it did."""
    if "priority" not in demand:
        return {}
    value = demand["priority"]
    return dict(priority=value if value in PRIORITY_RANK else "normal")


def _candidate_view(candidates):
    return [{k: c[k] for k in ("id", "kind", "params", "ueId", "expected", "cost", "controlPlaneRisk") if k in c}
            for c in candidates]


def recent_decisions(view, role, limit):
    """The last decisions; the RAN agent does not see the site an application was placed on."""
    rows = view.history[-limit:]
    if role.name != "ran":
        return rows
    return [dict(d, choice={k: v for k, v in d["choice"].items() if k != "site"}) if isinstance(d.get("choice"), dict) else d
            for d in rows]


def _error(message):
    return dict(error=message)


def _demands_of(view, ue_id):
    if ue_id == "all":
        return dict(view.demands)
    rows = {k: d for k, d in view.demands.items() if d.get("ueId") == ue_id}
    return rows or None


def _unknown_ue(view, ue_id):
    return _error(f"unknown ueId {ue_id!r}; known: {', '.join(view.ue_ids())}")


# tools -------------------------------------------------------------------------------------------------------------
def get_round_overview(view, args, ctx):
    ues = {}
    for demand_id, d in sorted(view.demands.items()):
        row = ues.setdefault(d.get("ueId"), dict(demandCount=0, states=[], failedMetrics=[], gnbId=d.get("actualGnbId"),
                                                 upfId=d.get("upfId")))
        if "priority" in d and rank(d["priority"]) >= rank(row.get("priority", "low")):
            row.update(priority_of(d))
        verdict = d.get("roundVerdict") or {}
        row["demandCount"] += 1
        row["states"].append(verdict.get("state"))
        row["failedMetrics"] += [m for m in verdict.get("failedMetrics") or [] if m not in row["failedMetrics"]]
    overloaded = sorted(g for g, load in view.gnb_load.items() if (load.get("utilization") or 0) > 1.0)
    return dict(roundId=view.round_id, ues=ues, overloadedCells=overloaded, coreAvailable=bool(view.core.get("available")),
                **({"rateBounds": view.notes["rateBounds"]} if "rateBounds" in view.notes else {}))


def get_ue_qos(view, args, ctx):
    demands = _demands_of(view, args.get("ueId"))
    if not demands or args.get("ueId") == "all":
        return _unknown_ue(view, args.get("ueId"))
    keys = ("key", "value", "target", "met", "noise", "sampleCount")
    # Where a user is belongs to the owner of the requirements; a proposer works from path loads and model RTTs.
    hidden = {"position"} if ctx["role"].can_propose else set()
    if ctx["role"].name == "ran":
        hidden.add("applicationSite")
    return dict(ueId=args["ueId"], demands={
        k: dict(request={f: v for f, v in demand_request(d).items() if f not in hidden}, **priority_of(d), windowQos=dict(stale=(d.get("windowQos") or {}).get("stale"),
                               metrics=[{key: m.get(key) for key in keys} for m in (d.get("windowQos") or {}).get("metrics") or []]),
                roundVerdict=d.get("roundVerdict"), qualityTargets=d.get("qualityTargets"))
        for k, d in sorted(demands.items())})


def get_cell_load(view, args, ctx):
    gnb = args.get("gnbId")
    if gnb == "all":
        return dict(cells=view.gnb_load)
    if gnb not in view.gnb_load:
        return _error(f"unknown gnbId {gnb!r}; known: {', '.join(sorted(view.gnb_load))}")
    return dict(cells={gnb: view.gnb_load[gnb]})


def get_access_options(view, args, ctx):
    demands = _demands_of(view, args.get("ueId"))
    if not demands or args.get("ueId") == "all":
        return _unknown_ue(view, args.get("ueId"))
    result = {}
    for k, d in sorted(demands.items()):
        access = d.get("accessOptions") or {}
        if ctx["role"].name == "core":
            result[k] = dict(siteOptions=access.get("siteOptions"),
                             **({"upfOptions": access["upfOptions"]} if "upfOptions" in access else {}))
        elif ctx["role"].name == "ran":
            result[k] = dict(currentGnbId=access.get("currentGnbId"), currentModelRttMs=access.get("currentModelRttMs"),
                             options=[{f: o[f] for f in RAN_OPTION_KEYS if f in o} for o in access.get("options") or []])
        else:
            result[k] = access
    return dict(ueId=args["ueId"], demands=result)


def _capacity_fields(load):
    """Capacity, predicted utilization and tc verdict of one UPF (access_options.upf_loads row); empty without a capacity."""
    if not load or not load.get("capacityMbps"):
        return {}
    tc = load.get("tcMeasured") or {}
    return dict(capacityMbps=load["capacityMbps"], utilization=load.get("utilization"), overloaded=load.get("overloaded"),
                bottleneck=load.get("bottleneck"), measuredRateMbps=tc.get("rateMbps"), measuredDropPct=tc.get("dropPct"),
                ueLoadMbps={ue: round(max(b.values()) / 1e6, 3) for ue, b in sorted((load.get("ueBps") or {}).items())})


def get_upf_slots(view, args, ctx):
    """The declared UPF slots with their state, the CPU use of their site, their sessions and the UEs a slot would help."""
    served = {}
    for d in view.demands.values():
        if d.get("upfId"):
            served.setdefault(d["upfId"], set()).add(d.get("ueId"))
    slots = []
    for slot_id, slot in sorted(view.upf_slots.items()):
        site = view.upf_sites.get(slot["site"]) or {}
        helped = []
        if slot.get("state") == "absent":
            for demand_id, d in sorted(view.demands.items()):
                options = (d.get("accessOptions") or {}).get("upfOptions") or []
                via = next((o for o in options if o.get("upfId") == slot_id), None)
                now = next((o for o in options if o.get("current")), None)
                # the application moves to the slot's site with the session: modelRttMsWithApp, not modelRttMs
                missed = any(m.get("key") == "rtt_p95" and m.get("met") is False
                             for m in (d.get("windowQos") or {}).get("metrics") or [])
                if (missed and via and now and via.get("modelRttMsWithApp") is not None and now.get("modelRttMs") is not None
                        and via["modelRttMsWithApp"] <= now["modelRttMs"] * 0.9):
                    helped.append(dict(ueId=d.get("ueId"), demandId=demand_id, modelRttMsNow=now["modelRttMs"],
                                       modelRttMsWithApp=via["modelRttMsWithApp"], applicationsMoveTo=via.get("appSite"),
                                       appSiteFree=via.get("appSiteFree"), appsToMove=via.get("appsToMove")))
        slots.append(dict(**_capacity_fields(view.upf_load.get(slot_id)), id=slot_id, site=slot["site"], tier=slot.get("tier"), state=slot.get("state"),
                          accepting=bool(slot.get("accepting")), sessions=len(served.get(slot_id, ())),
                          requestsCpuMillicores=slot.get("requestsCpuMillicores"), lastError=slot.get("lastError"),
                          siteCpuMillicores=dict(used=site.get("usedMillicores"), requested=site.get("requestedMillicores"),
                                                 budget=site.get("budgetMillicores")),
                          siteMemoryBytes=dict(requested=site.get("requestedMemoryBytes"), budget=site.get("budgetMemoryBytes")),
                          siteRequestsUnknown=site.get("unknown"),
                          beneficiaries=helped))
    shared = {u: l for u, l in view.upf_load.items() if u not in view.upf_slots and l.get("capacityMbps")}
    return dict(available=bool(slots), slots=slots,
                **({"sharedUpfs": [dict(upfId=u, sessions=len(l.get("ueBps") or {}), **_capacity_fields(l))
                                   for u, l in sorted(shared.items())]} if shared else {}))


def _named_upf(view, row):
    """A UPF reading under the UPF's logical id instead of its N4 address (upfNode), which only the core needs."""
    if not isinstance(row, dict) or "upfNode" not in row:
        return row
    result = {k: v for k, v in row.items() if k != "upfNode"}
    known = view.core.get("upfs") or []
    index = next((i for i, u in enumerate(known) if u.get("upfNode") == row["upfNode"]), None)
    if index is not None and not result.get("upfId"):
        ids = known[index].get("upfIds") or []
        result["upfId"] = known[index].get("upfId") or (ids[0] if len(ids) == 1 else f"other-upf-{index + 1}")
    return result


def get_upf_usage(view, args, ctx):
    demands = _demands_of(view, args.get("ueId"))
    if not demands:
        return _unknown_ue(view, args.get("ueId"))
    return dict(demands={k: _named_upf(view, d.get("upfUsage")) for k, d in sorted(demands.items())})


CONTROL_PLANE_KEYS = ("nf", "pods", "cpuUtil", "throttleRatio", "sbiErrorRatio", "sbiSlowRatio", "verdict", "reason",
                      "registrationsPerSec", "registeredUes")


def _control_plane_view(control_plane):
    """The compact controlPlane of the core readings: per NF the CPU use against its limit, the throttle and SBI ratios and the
    verdict (null = not read). None without it."""
    if not isinstance(control_plane, dict):
        return None
    if not control_plane.get("available"):
        return dict(available=False, error="control_plane_unavailable")
    return dict(available=True, worst=control_plane.get("worst"), cpuWindow=control_plane.get("cpuWindow"),
                nfs=[{k: row.get(k) for k in CONTROL_PLANE_KEYS if k in row} for row in control_plane.get("nfs") or ()])


def get_core_load(view, args, ctx):
    result = {k: view.core[k] for k in ("available", "upfs", "sites", "siteBudgets") if k in view.core}
    # Error texts of the monitoring stack stay in the round record; an agent only needs which readings are missing.
    if view.core.get("error"):
        result["error"] = "core_readings_unavailable"
    if view.core.get("partialErrors"):
        result["unavailableReadings"] = sorted(view.core["partialErrors"])
    if result.get("upfs"):
        result["upfs"] = [_named_upf(view, row) for row in result["upfs"]]
    if "controlPlane" in view.core:
        result["controlPlane"] = _control_plane_view(view.core["controlPlane"])
    return result


def get_host_pressure(view, args, ctx):
    return dict(available=bool(view.core.get("available")), host=view.core.get("host"))


def get_recent_decisions(view, args, ctx):
    limit = args.get("limit")
    if type(limit) is not int or not 1 <= limit <= 5:
        return _error("limit must be an integer from 1 to 5")
    return dict(decisions=recent_decisions(view, ctx["role"], limit))


def get_my_candidates(view, args, ctx):
    kinds = ctx["role"].proposal_kinds
    return dict(candidates=_candidate_view([c for c in view.candidates if c["kind"] in kinds
                                             and ("facts" not in ctx or c["id"] in ctx["facts"])]),
                excluded=[e for e in view.excluded if e.get("kind") in kinds])


def explain_candidate(view, args, ctx):
    candidate = next((c for c in view.candidates if c["id"] == args.get("candidateId")), None)
    if candidate is None:
        return _error(f"unknown candidateId {args.get('candidateId')!r}")
    kinds = ctx["role"].proposal_kinds
    if kinds and candidate["kind"] not in kinds:
        return _error(f"candidate {candidate['id']} is not in the {ctx['role'].name} domain")
    if "facts" in ctx and candidate["id"] not in ctx["facts"]:
        return _error("candidate excluded by snapshot checks")
    scopes = {"all", candidate.get("ueId"), (candidate.get("params") or {}).get("demandId")}
    return dict(candidate=_candidate_view([candidate])[0],
                **(dict(evidence=ctx["facts"].get(candidate["id"])) if "facts" in ctx else {}),
                excluded=[e for e in view.excluded if e.get("kind") == candidate["kind"] and e.get("scope") in scopes])


def list_proposed(view, args, ctx):
    by_id = {c["id"]: c for c in view.candidates}
    rows = []
    for agent, proposals in (ctx.get("proposals") or {}).items():
        for p in proposals:
            rows.append(dict(agent=agent, candidateId=p["candidateId"],
                             **{k: p[k] for k in ("rationale", "expectedEffect", "targetIds", "beneficiaryUeIds",
                                                  "affectedUeIds", "evidenceIds", "operationGoal") if k in p},
                             candidate=_candidate_view([by_id[p["candidateId"]]])[0] if p["candidateId"] in by_id else None))
    return dict(proposals=rows)


def get_notes(view, args, ctx):
    key = NOTE_KEYS.get(args.get("topic"))
    if key is None:
        return _error("topic must be one of " + ", ".join(NOTE_KEYS))
    if key == "standards":
        from backend.onprem.domain.intents.knowledge import references
        return dict(topic=key, references=references(), note="TS specification, TR study. Neither establishes current service quality.")
    return dict(topic=args["topic"], note=view.notes.get(key, ""))


def _params(**properties):
    return closed(properties)


UE = {"type": "string"}
UE_OR_ALL = {"type": "string"}

# name -> (description, parameters, function)
TOOLS = {
    "get_round_overview": ("Per-UE summary of the round: demand count, roundVerdict state, failed metrics, gNB and UPF, overloaded "
                           "cells and whether core readings exist; use it first.",
                           _params(), get_round_overview),
    "get_ue_qos": ("Request (useCase, offeredBps, priority, continuity and path; service also sees position), windowed QoS, verdict and targets of each "
                   "demand of one UE; use it to judge how far a UE is from its targets.",
                   _params(ueId=UE), get_ue_qos),
    "get_cell_load": ("Capacity, offered/measured load and utilization of one gNB cell or of all cells; use it to see which "
                      "cell is saturated.",
                      _params(gnbId={"type": "string"}), get_cell_load),
    "get_access_options": ("Per-gNB utilization, utilizationIfMoved and model RTT, site options and the best combination for "
                           "one UE (ran sees the gNB options only, without distances, sites or the best combination, core the site options and UPF options only: upfOptions has modelRttMs with the application where it is "
                           "and modelRttMsWithApp with it beside that UPF); use it to compare re-attach, placement and UPF targets.",
                           _params(ueId=UE), get_access_options),
    "get_upf_slots": ("The declared UPF slots: state (absent, deploying, registered, accepting, draining), sessions on each, "
                      "the site's CPU and memory against its admission budget (siteCpuMillicores: requested = the Pod requests that decide "
                      "the budget check, used = measured CPU for reading only; siteMemoryBytes; siteRequestsUnknown set means the "
                      "requests could not be summed and the site refuses new load), the last error and the UEs a not yet deployed slot would "
                      "help: RTT target missed and modelRttMsWithApp (the UE's application moved to the slot's site, which "
                      "steer_session does together with the session) at least 10% below the current modelRttMs; with a UPF "
                      "capacity every slot (and sharedUpfs, the shared UPF) also shows capacityMbps, utilization, overloaded "
                      "(the tc verdict decides when there is one), bottleneck and each UE's load; use it "
                      "before proposing deploy_upf, steer_session or drain_upf.",
                      _params(), get_upf_slots),
    "get_upf_usage": ("The UPF's own offered/delivered rates, policed percent and report age of the demands of one UE or "
                      'of "all"; use it to tell whether the session QER drops traffic.',
                      _params(ueId=UE_OR_ALL), get_upf_usage),
    "get_core_load": ("Per-UPF session counts and rates, siteBudgets (app slots, CPU and memory requests vs limits), the control plane (controlPlane: per core NF "
                      "the CPU use against its limit, throttleRatio, SBI error and slow ratios and a verdict ok, busy, saturated "
                      "or unknown; a risk signal for actions that make a UE register again, not a goal) and whether the core "
                      "readings are available (unavailableReadings names the ones that failed); use it for core and site load.",
                      _params(), get_core_load),
    "get_host_pressure": ("Host CPU busy and pressure percent and available memory of the shared host; use it to tell whether a "
                          "latency spike can come from the host.",
                          _params(), get_host_pressure),
    "get_recent_decisions": ("The last decisions with their choice, applied, improved and before/after comparisons; use it to "
                             "avoid repeating a change that did not help.",
                             _params(limit={"type": "integer", "minimum": 1, "maximum": 5}), get_recent_decisions),
    "list_my_candidates": ("Your own domain's candidates (id, kind, params, expected effect, cost) and what was excluded in "
                           "your domain and why; use it before proposing.",
                           _params(), get_my_candidates),
    "explain_candidate": ("One candidate in full plus the exclusion reasons for the same kind and scope; use it to check "
                          "a candidate before proposing or reviewing it.",
                          _params(candidateId={"type": "string"}), explain_candidate),
    "list_proposed": ("Every proposal made in this negotiation with its agent, evidence references and candidate content; use it "
                      "when reviewing.",
                      _params(), list_proposed),
    "get_notes": ("Read a data note or look up pinned 3GPP document versions and clauses with topic standards.",
                  _params(topic={"type": "string", "enum": list(NOTE_KEYS)}), get_notes),
}


def tool_specs(role, names=None):
    """Responses API function tool definitions the role may use (optionally restricted to `names`)."""
    return [dict(type="function", name=name, description=TOOLS[name][0], parameters=TOOLS[name][1], strict=True)
            for name in role.tools if names is None or name in names]


def bounded_result(result):
    text = json.dumps(result, ensure_ascii=False, default=str)
    if len(text.encode()) <= MAX_RESULT_BYTES:
        return result
    # Keep complete records and stable ids so the next read can target a single entity.
    summary = dict(truncated=True)
    for key, rows in result.items():
        if not isinstance(rows, (dict, list)):
            continue
        summary[key + "Count"] = len(rows)
        if key == "candidates":
            summary["lookup"] = "Use explain_candidate(candidateId) for details"
            rows = [{k: c[k] for k in ("id", "kind", "ueId") if k in c} for c in rows]
        items = list(rows.items()) if isinstance(rows, dict) else rows
        while items:
            summary[key] = dict(items) if isinstance(rows, dict) else items
            if len(json.dumps(summary, default=str).encode()) <= MAX_RESULT_BYTES - 256:
                break
            items = items[:len(items) // 2]
        if not items:
            summary.pop(key, None)
    return summary


def opaque(result):
    """The result without network addresses and subscriber identities, which error texts can carry. Agents name objects by
    logical id only; the executor looks up the SUPI, session and address of what they chose."""
    if isinstance(result, dict):
        return {opaque(k): opaque(v) for k, v in result.items()}
    if isinstance(result, (list, tuple)):
        return [opaque(v) for v in result]
    if result is None or isinstance(result, (bool, int, float)):
        return result
    return IDENTIFIERS.sub("[hidden]", str(result))


def call_tool(view, role, name, args, ctx=None):
    """The result of one tool call as a dict; never raises. ctx may carry {"proposals": {agent: [proposal]}}."""
    with agent_gateway.join("tool", name) as gate:
        entry = TOOLS.get(name) if isinstance(name, str) else None
        if entry is None:
            gate.settle("denied", "unknown_tool")
            return _error(f"unknown tool {name!r}")
        task = gate.attributes  # set by the orchestrator when it delegated, never by the model
        if name not in (role.tools_for(task["phase"]) if "phase" in task else role.tools):
            gate.settle("denied", "not_authorized")
            return _error(f"tool not available to {role.name}")
        if task.get("agent", role.name) != role.name or task.get("roundId", view.round_id) != view.round_id:
            gate.settle("denied", "wrong_task")
            return _error("tool call does not belong to this task")
        if not isinstance(args, dict):
            gate.settle("denied", "invalid_arguments")
            return _error("arguments must be a JSON object")
        try:
            validate(args, entry[1])
            result = opaque(bounded_result(entry[2](view, args, dict(ctx or {}, role=role))))
            if result.get("error"):
                gate.settle("failed", "tool_error")
            return result
        except SchemaMismatch as error:
            gate.settle("denied", "invalid_arguments")
            return _error(f"invalid tool arguments: {error.reason}")
        except Exception as error:  # a tool bug must not end the agent's turn
            gate.settle("failed", type(error).__name__)
            return _error(f"tool failed: {type(error).__name__}")
