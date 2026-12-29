"""Choose whether to request the user's consented background cap: apply or hold, nothing else.

With the separate allowDirectRetryCap grant and matching limiter evidence, apply_strict may also be chosen.

Nothing here reaches N5 or the user plane. The caller provisions the cap through the PCF
(TS 29.514 §4.2.2), and the PCF makes the PCC rule decision (TS 23.503 §6.3.1).
When to apply is local policy, not 3GPP.
"""
import asyncio
import json
import logging
import time

import httpx

from backend.onprem.core import agent_gateway
from backend.onprem.agents.model.model_client import OpenAIClient, OpenAIError, StructuredOutputError
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.contracts import closed
from backend.onprem.domain.intents.proposal_schema import SchemaMismatch, validate
from backend.onprem.domain.intents.quality_targets import RATE_METRIC
from backend.onprem.orchestration.managed_rounds.decision_payload import request_structured

LOG = logging.getLogger("uvicorn.error.scenario_ai")
TIMEOUT_SECONDS = 20  # Local policy: total for all attempts.
ATTEMPT_SECONDS = 10  # Local policy.
MIN_RETRY_SECONDS = 1  # Local policy.
HISTORY_SECONDS = 1  # Local policy: history is optional and must not delay the decision.
REASONS = dict(
    apply=("contention_relief_expected",),
    hold=("benefit_unproven", "harm_outweighs_benefit", "rtt_only_unexplained", "evidence_insufficient"),
)
INSTRUCTIONS = (
    "Decide whether to cap one user-selected background demand at authorizedCapKbps to protect another "
    "demand with a sustained measured breach. The only actions are {actions}. "
    "Never propose another rate, demand, parameter or control. The caller verified that both demands "
    "use the same UPF and that the background demand transmits above the cap; a shared UPF alone does "
    "not prove contention. offeredBps is the configured send rate per active direction, not a "
    "measurement. backgroundSenderBps measures the paired sending window. A congested receiver may fall "
    "below the cap despite sending above it. Matching drops plus actual excess send rate can support "
    "an initial relief trial. A received rate is the measured value of a throughput target. Loss and RTT come from "
    "a round-trip echo probe and have no direction. null or missing is unknown, never zero. Weigh the "
    "likely benefit to the protected demand against the certain harm of limiting the background demand. "
    "Hold if evidence is stale or incomplete. Hold with rtt_only_unexplained if only RTT misses, with "
    "no throughput or loss breach and nothing linking the delay to the background load. "
    "exposure is arithmetic on the same values, not a predicted gain: traffic removed by the cap need not "
    "reach the protected demand. The other-demand counts share the UPF and are not proven affected. "
    "An absent exposure value is unmeasured. matchingUpfDrops indicates fresh aggregate UPF drops in the "
    "direction of a sustained protected throughput miss and no observed gNB interface drops. It supports "
    "a reversible relief trial, not proof that these specific flows lost packets. For matching drops "
    "and measured background excess, partial relief is valuable even if one step cannot close the gap. "
    "ipv4EgressCeilingBps is a whole-interface policer rate including headers; egressBps includes other "
    "users and protocol overhead. Neither guarantees an individual rate or available bandwidth. "
    "{tier} On re-evaluation the background offered rate may already be limited upstream. "
    "history counts past trials of this cap step under matching conditions; it is not a probability "
    "or a prediction. Only protectedSustained is proven recovery; protectedMetSingleWindow is not. "
    "uncertain trials and pathTrialExcluded earn no credit. No trials or unavailable is unknown and "
    "is by itself no reason to hold. History never replaces current evidence. "
    "Set reason to one of the listed codes verbatim; apply uses only contention_relief_expected."
)
RETRY_ONLY = (
    "A laterCapKbps is conditional on persistent misses and a separate decision after measuring this step. "
    "Never skip to it."
)
FOLLOW_UP = (
    " history.followUp covers those same measured authorizedCapKbps trials where a second fresh decision "
    "then applied laterCapKbps and it was measured; its protectedSustained is recovery after that sequence, "
    "not after applying laterCapKbps directly. So even if the first cap alone never recovered, it can be the "
    "required step to the lower rate when the sequence helped, and that can justify apply. laterCapKbps "
    "after an ordinary apply still needs persistent misses and a new decision, which may hold. These "
    "counts grant no extra actions. Weigh the risk that the second step is never applied or does not "
    "help, and that it limits the background demand further. followUp.measured 0 is unknown."
)
DIRECT_CAP = (
    "The user also authorized action apply_strict, which applies laterCapKbps immediately. The caller "
    "verified from the limiter ceiling and measured send rate that the first cap plus the protected "
    "threshold do not fit while the stricter cap would. This is local arithmetic, not a promise of better "
    "service, and apply_strict limits the background demand more. apply and hold remain available. "
    "Here history and exposure describe the first cap (authorizedCapKbps), not the effect of applying "
    "laterCapKbps directly. apply_strict uses only contention_relief_expected."
)


def strict_fits(policy, state, rows, signal):
    """May the consented retry cap be chosen first? Local heuristic, not 3GPP; missing values mean no.

    One UL or DL background only, with limiter drops in that same direction. The 5% margin is local.
    The caller provisions the rate as for any cap (TS 29.514 §4.2.2, TS 23.503 §6.3.1).
    """
    if not (policy.get("allowDirectRetryCap") is True and policy.get("controller") == "agent"
            and policy.get("trigger") == "onContention" and policy.get("retryMaxKbps")
            and signal and signal.get("egressLimiter") and signal.get("ipv4EgressCeilingBps")):
        return False
    by_id = {row["demandId"]: row for row in rows}
    pair = policy["targetDemandId"], policy["protectedDemandId"]
    target = by_id[pair[0]]
    d = target.get("direction")
    if d not in ("ul", "dl") or signal.get("direction") != d:
        return False
    sender = (state.get("backgroundSenderBps") or {}).get(d)
    needed = [t["threshold"] for t in state["demands"][pair[1]]["targets"]
              if t.get("metric") == RATE_METRIC and t.get("unit") == "bps"
              and str(t.get("direction")).lower() == d and t.get("status") == "violated"]
    others = [r.get("offeredBps") for r in rows
              if r["demandId"] not in pair and r.get("upfId") == target.get("upfId")
              and r.get("state") == "traffic-active" and not r.get("trafficStopped")
              and r.get("direction") in (d, "bidirectional")]
    if not (sender and sender > policy["maxKbps"][d] * 1000 and needed) or None in others:
        return False
    first, strict = (min(sender, policy[key][d] * 1000) + max(needed) for key in ("maxKbps", "retryMaxKbps"))
    ceiling = signal["ipv4EgressCeilingBps"]
    return first > 1.05 * ceiling and 1.05 * (strict + sum(others)) <= ceiling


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


def _exposure(policy, target, protected, states, rows):
    """Local planning arithmetic on this case only; an absent value is unmeasured, never zero."""
    def rates(row):
        return {str(t.get("direction")).lower(): t for t in states.get(row["demandId"], {}).get("targets", ())
                if t.get("metric") == RATE_METRIC and t.get("unit") == "bps" and t.get("value") is not None}

    background, wanted = rates(target), rates(protected)
    directions, unknown = {}, ["contention_not_proven"]
    for d in ("ul", "dl"):
        if target.get("direction") not in (d, "bidirectional"):
            continue
        cap, entry = policy["maxKbps"][d] * 1000, {}
        if wanted.get(d, {}).get("status") == "violated":
            entry["protectedShortfallBps"] = wanted[d]["threshold"] - wanted[d]["value"]
        if d in background:
            entry["backgroundReceivedAboveCapBps"] = max(0, background[d]["value"] - cap)
        else:
            unknown.append(f"background_{d}_received_unmeasured")
        if target.get("offeredBps") is not None:
            entry["backgroundOfferedAboveCapBps"] = max(0, target["offeredBps"] - cap)
        directions[d] = entry
    if not any("protectedShortfallBps" in entry for entry in directions.values()):
        unknown.append("no_same_direction_throughput_shortfall")
    others = [states.get(r["demandId"], {}) for r in rows
              if r["demandId"] not in (target["demandId"], protected["demandId"])
              and r.get("upfId") == target["upfId"] and r.get("state") == "traffic-active"
              and not r.get("trafficStopped")]
    return dict(directions=directions, otherSameUpfDemands=len(others),
                otherSameUpfViolated=sum(s.get("status") == "violated" for s in others), uncertainty=unknown)


def drop_signal(context, run, since, protected, harmed, directions):
    from backend.onprem.orchestration.observations.data_plane import cached_segments
    from backend.onprem.runtime.ue.service_paths import relief_target

    cache = run and context.round_coordinator.direct.evidence.get(run)
    if not cache:
        return None
    segments = cached_segments(context.kube_cache, cache, time.time(), [protected])
    if since is not None and any((s.get('observedAt') or 0) <= since
                                 for group in segments.values() for s in group.values()):
        return None
    for direction in directions:
        trial = dict(measuredMetric=RATE_METRIC, measuredDirection=direction.upper())
        if relief_target(harmed, protected, segments, trial):
            sample = segments['upf'][protected['upfId']]
            interface = 'n3' if direction == 'dl' else 'n6'
            leg = sample['interfaces'].get(interface, {})
            return dict(direction=direction, ageSeconds=sample['ageSeconds'],
                        egressLimiter=bool(leg.get('policeDrops') and leg.get('policePackets')),
                        ipv4EgressCeilingBps=leg.get('ipv4EgressCeilingBps'), egressBps=leg.get('txBps'))
    return None


def limiter_removed(context, current, policy, signal, since):
    """A successful pair of empty filter dumps, not zero drops under an active cap."""
    from backend.onprem.orchestration.observations.data_plane import cached_segments

    row = next(r for r in current['startupReceipt']['demands'] if r['demandId'] == policy['protectedDemandId'])
    cache = context.round_coordinator.direct.evidence.get(current['roundId'])
    if not cache:
        return False
    segment = cached_segments(context.kube_cache, cache, time.time(), [row])['upf'].get(row.get('upfId'), {})
    interface = 'n3' if signal['direction'] == 'dl' else 'n6'
    leg = segment.get('interfaces', {}).get(interface, {})
    return (segment.get('status') == 'observed' and segment.get('freshness') == 'fresh'
            and segment['observedAt'] - segment['seconds'] >= since
            and leg.get('egressFilterAbsent') is True and leg.get('txPackets', 0) > 0
            and leg.get('txDrops') == leg.get('txErrors') == 0)


async def _history(runner, run, inputs, tighter):
    """Read-only and optional: any failure or a slow database is reported as unavailable."""
    try:
        async with asyncio.timeout(HISTORY_SECONDS):
            return await asyncio.to_thread(runner.context.round_coordinator.direct.store.pcc_history,
                                           run, inputs, tighter=tighter)
    except Exception as error:
        LOG.warning("contention_history_unavailable type=%s", type(error).__name__)
        return dict(status="unavailable")


async def decide(runner, policy, state, rows, run=None, since=None):
    """Keep the sanitized decision evidence with the result. Every failure holds."""
    started, attempts, evidence = None, 0, None

    def result(action, reason):
        seconds = 0.0 if started is None else round(time.monotonic() - started, 3)
        return dict(action=action, reason=reason, modelSeconds=seconds, attempts=attempts, evidence=evidence)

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
        caps = {d: policy["maxKbps"][d] for d in ("ul", "dl")
                if target.get("direction") in (d, "bidirectional")}
        later = policy.get("retryMaxKbps") if since is None else None
        inputs = dict(
            sharedUpf=True, authorizedCapKbps=caps,
            laterCapKbps={d: later[d] for d in caps} if later else None,
            backgroundSenderBps=state.get('backgroundSenderBps'),
            matchingUpfDrops=drop_signal(runner.context, run, since, protected, harmed, caps),
            protected=_view(protected, harmed),
            background=_view(target, states.get(target["demandId"], {})),
            exposure=_exposure(policy, target, protected, states, rows),
        )
        inputs["history"] = await _history(runner, run, inputs, since is not None)
        prompt = json.dumps(inputs, allow_nan=False, separators=(",", ":"))
        evidence = inputs
        # First decision only: a replan already is the stricter cap.
        strict = since is None and strict_fits(policy, state, rows, inputs["matchingUpfDrops"])
        instructions = INSTRUCTIONS.format(
            actions="apply (authorizedCapKbps), apply_strict (laterCapKbps) or hold" if strict
            else "apply (exactly that cap) or hold", tier=DIRECT_CAP if strict else RETRY_ONLY)
        if "followUp" in inputs["history"]:
            instructions += FOLLOW_UP
        schema = closed(dict(
            action={"type": "string", "enum": [*REASONS, *(["apply_strict"] if strict else [])]},
            reason={"type": "string", "enum": [code for codes in REASONS.values() for code in codes]},
        ))
        started = time.monotonic()
        deadline = started + min(TIMEOUT_SECONDS, getattr(client, "timeout", TIMEOUT_SECONDS))
        while True:
            attempts += 1
            try:
                async with asyncio.timeout(min(ATTEMPT_SECONDS, deadline - time.monotonic())):
                    with agent_gateway.call("agent", "contention_decision", agent="qos", phase="decision", roundId=run):
                        data, _ = await request_structured(
                            client, prompt, instructions, name="contention_decision", schema=schema, enum_only=True)
                break
            except (TimeoutError, httpx.TransportError):
                # Local policy: one more read-only call for no answer at all, never for a received one.
                if (attempts > 1 or not getattr(client, "max_retries", 1)
                        or deadline - time.monotonic() < MIN_RETRY_SECONDS):
                    raise
                runner.authorization.require_planner()
        validate(data, schema)  # Rejects apply_strict unless it was offered.
        action = "apply" if data["action"] == "apply_strict" else data["action"]
        if data["reason"] not in REASONS[action]:
            return result("hold", "model_response_invalid")
        chosen = result(action, data["reason"])
        return dict(chosen, cap="strict") if data["action"] == "apply_strict" else chosen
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
