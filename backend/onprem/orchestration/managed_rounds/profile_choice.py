"""Choose which user-authorized QoS profile to request: the primary, the one alternative, or hold.

The model only picks the AF application request candidate (TS 29.514 §4.2.2); the PCF authorizes it
(TS 23.503 §6.3.1). A standardized 5QI (TS 23.501 §5.7.4, Table 5.7.4-1) guarantees no measured
latency. When to ask and which choices are eligible is local policy.
"""
import asyncio
import json
import logging
import time

from backend.onprem.core import agent_gateway
from backend.onprem.agents.model.model_client import OpenAIClient
from backend.onprem.domain.intents.contracts import closed
from backend.onprem.domain.intents.proposal_schema import validate
from backend.onprem.domain.intents.quality_targets import is_rate_target
from backend.onprem.domain.scenarios.n5_app_session import GBR_FIVE_QI, PROFILE_5QI
from backend.onprem.orchestration.managed_rounds.contention import _view
from backend.onprem.orchestration.managed_rounds.decision_payload import request_structured

LOG = logging.getLogger("uvicorn.error.scenario_ai")
TIMEOUT_SECONDS = 20  # Local policy.
_APPLY = dict(primary_match="primary", alternative_match="alternative")
_HOLD = ("no_benefit", "insufficient_evidence")
INSTRUCTIONS = (
    "Choose which user-authorized QoS profile to request for one service, or hold. primary_match requests "
    "the primary profile, alternative_match the alternative; no_benefit and insufficient_evidence hold. "
    "Only one trial follows. The rate values are requested limits, not reserved or guaranteed resources. "
    "GBR names a requested resource type only: never assume real radio (RAN) resources exist for it. "
    "A 5QI does not guarantee measured latency or loss. trigger afterBaseline means the user "
    "authorizes a profile trial even when the targets are met: favor the profile whose declared "
    "characteristics fit the targets and offered rate when rateCeilingCoversOffered is true. trigger "
    "onViolation asks for relief of a measured miss: hold with no_benefit if neither profile can be "
    "expected to improve the observed violated values. Hold with "
    "insufficient_evidence if the evidence is stale or incomplete. null or missing is unknown, never zero."
)


def complete(state):
    """Local policy: a choice needs fresh evidence with every target measured, even beside a violation."""
    values = (state.get("evidence") or {}).get("values")
    return bool(values) and all(v.get("value") is not None for v in values)


def outcome(reason, seconds=0.0, primary=None, alternative=None):
    """The persisted profileChoice; a profile name appears only when applying."""
    if reason in _APPLY:
        return dict(action="apply", profile=primary if _APPLY[reason] == "primary" else alternative,
                    reason=reason, modelSeconds=seconds)
    return dict(action="hold", reason=reason, modelSeconds=seconds)


def selected(policy, choice):
    """The profile a persisted decision delegates, or None unless it matches the user's consent."""
    if type(choice) is not dict or choice.get("action") != "apply":
        return None
    role = _APPLY.get(choice.get("reason"))
    name = policy.get("profile" if role == "primary" else "agentAlternative") if role else None
    return name if name and choice.get("profile") == name else None


def _covers(maximum, rate_bps):
    # Local: the workload sends 1200 B payloads; UDP and IPv4 headers make 1228 B (see n5_app_session).
    return maximum * 1000 * 1200 >= rate_bps * 1228


async def decide(runner, policy, row, state, targets):
    """One bounded model call over closed choices. Every failure holds; no identity reaches the model."""
    started = None

    def result(reason):
        seconds = 0.0 if started is None else round(time.monotonic() - started, 3)
        return outcome(reason, seconds, policy["profile"], policy["agentAlternative"])

    try:
        if (state.get("status") not in ("met", "violated") or not complete(state)
                or policy["trigger"] == "onViolation" and state["status"] != "violated"):
            return result("insufficient_evidence")
        direction = row.get("direction")
        directions = ("ul", "dl") if direction == "bidirectional" else (direction,)
        maximum = {d: policy["maxKbps"][d] for d in directions}
        # A rate goal above the authorized maximum cannot be met by either profile.
        if any(not _covers(maximum[t["direction"].lower()], t["threshold"])
               for t in targets if is_rate_target(t) and t["direction"].lower() in maximum):
            return result("unavailable")
        names = dict(primary_match=policy["profile"], alternative_match=policy["agentAlternative"])
        # GBR needs both directions (local policy, matches pcc.py).
        reasons = [key for key, name in names.items()
                   if direction == "bidirectional" or not GBR_FIVE_QI[PROFILE_5QI[name]]]
        if runner is None or not reasons:
            return result("unavailable")
        runner.authorization.require_planner()
        client = (getattr(getattr(runner.context, "intent_discussion_model", None), "client", None)
                  or OpenAIClient.from_env())

        def profile(name):
            five_qi = PROFILE_5QI[name]
            return dict(profile=name, fiveQi=five_qi, resourceType="GBR" if GBR_FIVE_QI[five_qi] else "Non-GBR")

        offered = row.get("offeredBps")
        prompt = json.dumps(dict(
            trigger=policy["trigger"], primary=profile(policy["profile"]),
            alternative=profile(policy["agentAlternative"]), requestedMaxKbps=maximum,
            primaryRequestedGbrKbps={d: policy["gbrKbps"][d] for d in directions} if "gbrKbps" in policy else None,
            rateCeilingCoversOffered={d: _covers(v, offered) for d, v in maximum.items()} if offered else None,
            service=_view(row, state),
        ), allow_nan=False, separators=(",", ":"))
        schema = closed(dict(reason={"type": "string", "enum": [*reasons, *_HOLD]}))
        started = time.monotonic()
        async with asyncio.timeout(min(TIMEOUT_SECONDS, getattr(client, "timeout", TIMEOUT_SECONDS))):
            with agent_gateway.call("agent", "qos_profile_choice", agent="qos", phase="decision"):
                data, _ = await request_structured(
                    client, prompt, INSTRUCTIONS, name="qos_profile_choice", schema=schema, enum_only=True)
        validate(data, schema)
        return result(data["reason"])
    except Exception as error:  # Fail closed; the type alone is logged since text may hold addresses.
        LOG.warning("profile_choice_failed type=%s", type(error).__name__)
        return result("unavailable")
