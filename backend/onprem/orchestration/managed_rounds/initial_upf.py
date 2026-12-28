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
    "Existing sessions have unknown individual traffic. Session counts do not prove available capacity. "
    "pathLoads lists aggregate [UL, DL] egress rates with sample ages, in the same order as sessionCounts. "
    "ceilingBps is a verified IPv4 police limit, not spare capacity. A missing reading is unknown. "
    "Prefer offered when demand could reach a directional ceiling. It accounts for UDP, GTP and echo "
    "traffic, leaving a local 10% burst margin under known limits before balancing the payload."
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


def estimated_egress(rates, rows, catalog, body, reconcile):
    """Local IPv4 estimate during an active probe window, not a granted or measured rate."""
    from backend.onprem.runtime.traffic.scenario_job import echo_profile, UDP_PAYLOAD_BYTES

    # N6 carries IPv4/UDP (RFC 791/768). N3 adds outer IPv4/UDP and the minimum 8-byte GTP-U
    # header (TS 29.281 §5.1). Optional extensions, L2 and competing traffic are unknown.
    headers = (28, 64)
    wire = {ue: [bps + (bps * h + UDP_PAYLOAD_BYTES - 1) // UDP_PAYLOAD_BYTES
                 for bps, h in zip(pair, headers, strict=True)] for ue, pair in rates.items()}
    for row in rows:
        template = catalog['templates'][catalog['slots'][row['slotId']]['template_id']]
        targets = body.get('qualityTargets', {}).get(row['demandId'], ())
        profile = row.get('echoProfile') or echo_profile(template, targets, not reconcile)
        if profile:
            # application_probe.go sends a 28-byte echo request; budget the reply even on UL-only jobs.
            for leg, header in enumerate(headers):
                wire[row['ueId']][leg] += (28 + header) * 8000 // profile['intervalMs']
    return wire


def pressure(ceilings, wire, assigned, ue):
    if not ceilings or not any(ceilings):
        return {}
    before = [sum(wire[key][leg] for key in assigned) for leg in (0, 1)]
    after = [a + b for a, b in zip(before, wire[ue], strict=True)]
    # Local tie-breaker: leave 10% for bursts, not a capacity guarantee or a 3GPP threshold.
    extra = sum(max(0, bps - max(prior, cap * 9 // 10))
                for bps, prior, cap in zip(after, before, ceilings, strict=True) if cap)
    return dict(egressCeilingBps=ceilings, estimatedEgressBps=after, addedExcessBps=extra)


async def observe_paths(kube, names, samples):
    """One concurrent pass per startup, never per UE. Keep no raw kernel state."""
    from backend.onprem.orchestration.observations.data_plane import _segment

    async def read(name):
        at = time.time()
        view, _, pod = await _segment(kube, 'upf', name)
        samples[name] = at, pod, view, {}

    async with asyncio.TaskGroup() as group:
        for name in names:
            group.create_task(read(name))


def path_load(kube, samples, name):
    from backend.onprem.orchestration.observations.data_plane import _cached_segment

    view = _cached_segment(kube, samples.get(name), time.time())
    if view['status'] != 'observed':
        return {}
    # N6 egress carries UL, N3 egress carries DL. Never treat a missing filter as unlimited capacity.
    legs = [view['interfaces'][k] for k in ('n6', 'n3')]
    return dict(ageSeconds=view['ageSeconds'], txBps=[x['txBps'] for x in legs],
                ceilingBps=[x.get('ipv4EgressCeilingBps') for x in legs])


STARTUP_INSTRUCTIONS = (
    " Exception for this request: expand_offered pre-activates one equivalent commissioned UPF before any "
    "new session exists, then balances by offered demand. startupEvidence is the aggregate estimated [UL, DL] "
    "wire demand against the verified whole-interface limits of the only ready path. Choose expand_offered "
    "if adding a path is warranted for the objective, otherwise preferred to hold."
)


def _startup_evidence(context, samples, wire):
    """Cached reads only. None unless the only ready UPF has a fresh, known limit that demand exceeds."""
    slots = context.bootstrap_commission.compiled['city']['upfs']
    ready = ready_upfs(slots, context.kube_cache.list('Pod'))
    if len(ready) != 1 or not wire:
        return None
    ceilings = path_load(context.kube_cache, samples or {}, ready[0]).get('ceilingBps')
    if not ceilings:
        return None
    total = [sum(pair[leg] for pair in wire.values()) for leg in (0, 1)]
    # Local trigger, not a 3GPP threshold. An unknown limit never counts as exceeded.
    if not any(cap and bps > cap for bps, cap in zip(total, ceilings, strict=True)):
        return None
    return dict(estimatedEgressBps=total, egressCeilingBps=ceilings)


def startup_needed(context, samples, wire):
    """Recheck the cached evidence, without I/O, before the caller writes."""
    return _startup_evidence(context, samples, wire) is not None


async def choose(context, config, rates, objective, samples=None, *, startup=None, wire=None):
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
        grow = bool(startup) and len(ready) == 1 and startup['name'] not in ready
        if len(ready) < 2 and not grow:
            return result('single_path')
        if grow and samples is None:
            samples = {}
        smf = config['sessions']
        reader = NativeSmfUpfClient(smf['smfOrigin'], timeout=min(4, smf['requestTimeoutSeconds']))
        # TS 23.501 §6.3.3: consider dynamic load. Per-UE service, N3 and latency checks follow at binding.
        names = sorted(ready)
        reads = asyncio.gather(*(asyncio.to_thread(reader.upf_view, name) for name in names))
        if samples is not None:
            views, _ = await asyncio.gather(reads, observe_paths(context.kube_cache, names, samples))
        else:
            views = await reads
        eligible = [(len(v['sessions']), name) for name, v in zip(names, views, strict=True)
                    if all(v[k] for k in ('registered', 'complete', 'pfcp_associated', 'accepting', 'services_complete'))]
        eligible.sort()
        counts = [count for count, _ in eligible]
        if len(counts) < (1 if grow else 2):
            return result('insufficient_evidence')
        evidence = None
        if grow:
            # TS 23.501 §6.3.3: UPF selection may weigh dynamic load. Pre-activating one is local policy.
            if (not counts[0] and len(rates) > 1 and all(sum(pair) for pair in rates.values())
                    and set(wire or ()) == set(rates)):
                evidence = _startup_evidence(context, samples, wire)
            if not evidence:
                return result('single_path')
            options = ['preferred', 'expand_offered']
        else:
            options = ['preferred', 'sessions']
            if not any(counts) and rates and all(sum(pair) for pair in rates.values()):
                options.append('offered')
        extra = dict(startupEvidence=evidence) if evidence else {}
        schema = closed(dict(strategy={'type': 'string', 'enum': options}))
        readings = {name: path_load(context.kube_cache, samples or {}, name) for _, name in eligible}
        prompt = json.dumps(dict(objective=objective, demandBps=sorted(rates.values()),
                                 sessionCounts=counts, choices=options, pathLoads=list(readings.values()), **extra))
        client = (getattr(getattr(context, 'intent_discussion_model', None), 'client', None)
                  or OpenAIClient.from_env())
        instructions = INSTRUCTIONS + (STARTUP_INSTRUCTIONS if evidence else '')
        data, _ = await request_structured(client, prompt, instructions, name='new_session_strategy',
                                           schema=schema, enum_only=True)
        validate(data, schema)
        auth.require_planner()
        if data['strategy'] == 'expand_offered':
            return dict(result('model', 'offered'), pathLoads=readings, startupTarget=startup['name'], **extra)
        return dict(result('model', data['strategy']), pathLoads=readings, **extra)
    except Exception as exc:
        logging.getLogger(__name__).warning('Initial UPF choice unavailable: %s', type(exc).__name__)
        return result('unavailable')
