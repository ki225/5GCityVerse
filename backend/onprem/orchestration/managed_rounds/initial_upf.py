"""Local strategy choice for new PDU sessions. SMF eligibility is checked at establishment."""
import asyncio
import json
import logging
import time
from collections import defaultdict

from backend.onprem.agents.model.model_client import OpenAIClient
from backend.onprem.domain.intents.contracts import closed
from backend.onprem.domain.intents.proposal_schema import validate
from backend.onprem.runtime.resources.upf_control import NativeSmfUpfClient
from backend.onprem.runtime.ue.direct_gnb import ready_upfs

INSTRUCTIONS = (
    "Pick a strategy for new PDU sessions only. You cannot relocate or resize. "
    "preferred keeps the nominal preferred path. sessions balances current session counts on "
    "equivalent paths. offered balances the busiest direction first, then aggregate demand, then "
    "session count. Each pair is one UE's configured [UL, DL] bps, not measured throughput. "
    "Use offered when demands differ substantially and occupancy is known and initially empty. "
    "Existing sessions have unknown traffic. Session counts do not prove available capacity."
)


def offered_rates(definition, body, policy):
    """Local load estimate. A bidirectional service generates its configured rate on both legs."""
    totals = defaultdict(lambda: [0, 0])
    for demand in definition.demands:
        traffic, _, _ = policy(definition, demand, body)
        if traffic.direction in ('uplink', 'bidirectional'):
            totals[demand.ue_id][0] += demand.traffic_bps
        if traffic.direction in ('downlink', 'bidirectional'):
            totals[demand.ue_id][1] += demand.traffic_bps
    return dict(totals)


async def choose(context, config, rates, objective):
    """At most one model call. No identifiers or untrusted text are passed to the planner."""
    from backend.onprem.orchestration.managed_rounds.decision_payload import request_structured

    begin = time.monotonic()

    def result(reason, strategy='preferred'):
        return dict(strategy=strategy, reason=reason, elapsedSeconds=round(time.monotonic() - begin, 3))

    try:
        auth = context.intent_service.scenario_iteration_runner.authorization
        auth.require_planner()
        slots = context.bootstrap_commission.compiled['city']['upfs']
        ready = ready_upfs(slots, context.kube_cache.list('Pod'))
        if len(ready) < 2:
            return result('single_path')
        smf = config['sessions']
        reader = NativeSmfUpfClient(smf['smfOrigin'], timeout=min(4, smf['requestTimeoutSeconds']))
        # TS 23.501 §6.3.3: consider dynamic load. Per-UE service, N3 and latency checks follow at binding.
        views = await asyncio.gather(*(asyncio.to_thread(reader.upf_view, name) for name in ready))
        counts = [len(v['sessions']) for v in views if all(v[k] for k in
                  ('registered', 'complete', 'pfcp_associated', 'accepting', 'services_complete'))]
        if len(counts) < 2:
            return result('insufficient_evidence')
        options = ['preferred', 'sessions']
        if not any(counts) and rates and all(sum(pair) for pair in rates.values()):
            options.append('offered')
        schema = closed(dict(strategy={'type': 'string', 'enum': options}))
        prompt = json.dumps(dict(objective=objective, demandBps=sorted(rates.values()),
                                 sessionCounts=sorted(counts), choices=options))
        client = (getattr(getattr(context, 'intent_discussion_model', None), 'client', None)
                  or OpenAIClient.from_env())
        data, _ = await request_structured(client, prompt, INSTRUCTIONS, name='new_session_strategy',
                                           schema=schema, enum_only=True)
        validate(data, schema)
        auth.require_planner()
        return result('model', data['strategy'])
    except Exception as exc:
        logging.getLogger(__name__).warning('Initial UPF choice unavailable: %s', type(exc).__name__)
        return result('unavailable')
