"""Choose whether to request the user's consented background cap: apply or hold, nothing else.

Nothing here reaches N5 or the user plane. The caller provisions the cap through the PCF
(TS 29.514 §4.2.2), and the PCF makes the PCC rule decision (TS 23.503 §6.3.1).
When to apply is local policy, not 3GPP.
"""
import asyncio
import json
import logging
import time

import httpx

from backend.onprem.agents.model.model_client import OpenAIClient, OpenAIError, StructuredOutputError
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.contracts import closed
from backend.onprem.domain.intents.proposal_schema import SchemaMismatch, validate
from backend.onprem.orchestration.managed_rounds.decision_payload import request_structured

LOG = logging.getLogger("uvicorn.error.scenario_ai")
TIMEOUT_SECONDS = 20  # Local policy.
REASONS = dict(
    apply=("contention_relief_expected",),
    hold=("benefit_unproven", "harm_outweighs_benefit", "rtt_only_unexplained", "evidence_insufficient"),
)
INSTRUCTIONS = (
    "Decide whether to cap one user-selected background demand at authorizedCapKbps to protect another "
    "demand with a sustained measured breach. The only actions are apply (exactly that cap) or hold. "
    "Never propose another rate, demand, parameter or control. The caller verified that both demands "
    "use the same UPF and that the background demand transmits above the cap; a shared UPF alone does "
    "not prove contention. offeredBps is the configured send rate per active direction, not a "
    "measurement. A received rate is the measured value of a throughput target. Loss and RTT come from "
    "a round-trip echo probe and have no direction. null or missing is unknown, never zero. Weigh the "
    "likely benefit to the protected demand against the certain harm of limiting the background demand. "
    "Hold if evidence is stale or incomplete. Hold with rtt_only_unexplained if only RTT misses, with "
    "no throughput or loss breach and nothing linking the delay to the background load. "
    "Set reason to one of the listed codes verbatim; apply uses only contention_relief_expected."
)


def _view(row, state):
    """Whitelisted fields only: no demand, UE, UPF, Pod or address identity reaches the model."""
    evidence = state.get("evidence") or {}
    direction = row.get("direction")
    return dict(
        status=state.get("status", "unknown"), consecutiveBreaches=state.get("consecutiveBreaches"),
        direction=direction,
        offeredBps={d: row.get("offeredBps") for d in ("ul", "dl") if direction in (d, "bidirectional")},
        evidenceAgeSeconds=evidence.get("ageSeconds"),
        targets=[{k: t.get(k) for k in ("metric", "direction", "statistic", "unit", "comparator",
                                        "threshold", "value", "status")}
                 for t in state.get("targets", ())],
    )


async def decide(runner, policy, state, rows):
    """Return only dict(action, reason, modelSeconds); every failure holds."""
    started = None

    def result(action, reason):
        seconds = 0.0 if started is None else round(time.monotonic() - started, 3)
        return dict(action=action, reason=reason, modelSeconds=seconds)

    try:
        by_id = {row["demandId"]: row for row in rows}
        target, protected = (by_id[policy[k]] for k in ("targetDemandId", "protectedDemandId"))
        states = state["demands"]
        harmed = states[protected["demandId"]]
        if harmed.get("status") != "violated" or not target.get("upfId") or target["upfId"] != protected.get("upfId"):
            return result("hold", "evidence_insufficient")
        # "fixed" is the user's own rule: the breach is the whole decision, no model is asked.
        if policy["controller"] == "fixed":
            return result("apply", "fixed_policy")
        if policy["controller"] != "agent":
            return result("hold", "planner_unavailable")
        runner.authorization.require_planner()
        client = (getattr(getattr(runner.context, "intent_discussion_model", None), "client", None)
                  or OpenAIClient.from_env())
        prompt = json.dumps(dict(
            sharedUpf=True,
            authorizedCapKbps={d: policy["maxKbps"][d] for d in ("ul", "dl")
                               if target.get("direction") in (d, "bidirectional")},
            protected=_view(protected, harmed),
            background=_view(target, states.get(target["demandId"], {})),
        ), allow_nan=False, separators=(",", ":"))
        schema = closed(dict(
            action={"type": "string", "enum": list(REASONS)},
            reason={"type": "string", "enum": [code for codes in REASONS.values() for code in codes]},
        ))
        started = time.monotonic()
        async with asyncio.timeout(min(TIMEOUT_SECONDS, getattr(client, "timeout", TIMEOUT_SECONDS))):
            data, _ = await request_structured(
                client, prompt, INSTRUCTIONS, name="contention_decision", schema=schema)
        validate(data, schema)
        if data["reason"] not in REASONS[data["action"]]:
            return result("hold", "model_response_invalid")
        return result(data["action"], data["reason"])
    except (TimeoutError, httpx.TimeoutException):
        return result("hold", "model_timeout")
    except ApplicationError:
        return result("hold", "planner_unavailable")
    except (StructuredOutputError, SchemaMismatch):
        return result("hold", "model_response_invalid")
    except (OpenAIError, httpx.HTTPError):
        return result("hold", "model_unavailable")
    except Exception as error:  # Fail closed; the type alone is logged since text may hold addresses.
        LOG.warning("contention_decision_failed type=%s", type(error).__name__)
        return result("hold", "decision_failed")
