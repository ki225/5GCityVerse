"""Bind the managed iperf3 demand catalog and scenario layout to the exact city revision."""

import json
import os
from tempfile import NamedTemporaryFile

from backend.onprem.domain.city.profiles import (
    MAX_TARGET_SEND_BPS, MIN_TARGET_SEND_BPS, ProfileCatalog, validate_workload_profile,
)
from backend.onprem.domain.city.validation import position_issues
from backend.onprem.domain.intents.quality_targets import APPLICATION_QUALITY_THRESHOLDS, QUALITY_THRESHOLDS, quality_targets
from backend.onprem.intents.planning.discussion_contracts import DiscussionBudget
from backend.onprem.intents.sources.city_demand_source import (
    CATALOG_SCHEMA,
    catalog_digest,
    project_validated_city,
)


def pinned(document):
    return {**document, 'digest': catalog_digest(document)}


def save_exact(path, document):
    data = (json.dumps(document, indent=2, ensure_ascii=False) + '\n').encode()
    if path.exists():
        if path.is_symlink() or path.read_bytes() != data:
            raise ValueError(f'Conflicting catalog artifact at {path}')
        return path
    with NamedTemporaryFile(dir=path.parent) as stream:
        stream.write(data)
        stream.flush()
        os.link(stream.name, path)
    return path


def _workload(ref, producer):
    direction = {'uplink': 'UL', 'downlink': 'DL', 'bidirectional': 'bidirectional'}[producer.direction]
    preset = APPLICATION_QUALITY_THRESHOLDS.get(ref)
    directions = ('UL', 'DL') if direction == 'bidirectional' else (direction,)
    levels = preset or QUALITY_THRESHOLDS
    if not preset and direction != 'UL':
        levels = {name: dict(t, rate_ratios={d: t['rate_ratio'] for d in directions})
                  for name, t in levels.items()}
    measured = set(levels['基本'].get('rate_ratios', ('UL',)))
    if (producer.protocol != 'UDP' or producer.measurement_window_ms != 5000
            or measured != set(directions)):
        raise ValueError(f'Traffic workload {ref} does not match the managed receiver targets (UDP, 5 s window)')
    validate_workload_profile(producer, producer.offered_bps)
    qualities = {}
    for name, thresholds in levels.items():
        targets = quality_targets(thresholds, producer.measurement_window_ms, producer.offered_bps)
        ratios = thresholds.get('rate_ratios') or {'': thresholds['rate_ratio']}
        rates = '-'.join(f'rate{key.lower()}{num}of{den}' for key, (num, den) in ratios.items())
        version = f"receiver-{rates}-rtt{thresholds['rtt_p95_ms']}ms-loss{thresholds['loss_ratio']}-v4"
        qualities[name] = pinned(dict(version=version, targets=targets))
    return dict(
        defaultBps=producer.offered_bps,
        minBps=MIN_TARGET_SEND_BPS,
        maxBps=MAX_TARGET_SEND_BPS,
        supportsTargetSendRate=True,
        protocol='udp',
        direction=direction,
        qualityProfiles=qualities,
    )


def catalog_document(commission, directory):
    city = commission.city
    profiles = ProfileCatalog(commission.source_profiles)
    public = project_validated_city(city, commission.compiled)
    positions = []
    identity = city.profile(city.definition.ues.identity_profile_ref, 'identity')
    for resident in identity.identities:
        position = resident.bootstrap_position
        if position is None or position_issues(position, city.definition, 'layout'):
            raise ValueError(f'Invalid scenario layout for {resident.ue_id}')
        positions.append(dict(ueId=resident.ue_id, position={'x': position.x, 'y': position.y}))
    (startup,) = [r for r in commission.source_profiles if r.kind == 'startup']
    template = dict(
        scenarioRunId='commissioned-city-layout',
        scenarioRevision='v1',
        configRevision=city.config_revision,
        startupPolicyRef=startup.ref,
        participants=positions,
        demands=[],
    )
    layout = save_exact(directory / 'scenario-layout.json', template)

    (app,) = [r for r in commission.source_profiles if r.kind == 'application']
    traffics = [r for r in commission.source_profiles if r.kind == 'traffic']
    _, app_config = profiles.resolve(app.ref, 'application')
    workloads = {}
    for traffic in traffics:
        workloads[traffic.ref] = _workload(traffic.ref, profiles.resolve(traffic.ref, 'traffic')[1])
    if not workloads:
        raise ValueError('At least one commissioned traffic workload is required')
    legacy = next((ref for ref in workloads if ref not in APPLICATION_QUALITY_THRESHOLDS), next(iter(workloads)))
    qualities = workloads[legacy]['qualityProfiles']
    services, mappings = {}, {}
    for key, item in public['serviceMappings'].items():
        supported = key in app_config.service_ids
        services[key] = dict(
            **item,
            qualityProfiles=qualities if supported else {},
            trafficProfiles=workloads if supported else {},
        )
        if supported:
            mappings[key] = dict(
                applicationProfileRef=app.ref,
                requiredCapabilities=[],
                trafficProfileRefs={ref: ref for ref in workloads},
                qualityQos={
                    level: dict(fiveQi=None, maxLatencyTargetId=None, minThroughputTargetId=None)
                    for level in QUALITY_THRESHOLDS
                },
            )
    budget = DiscussionBudget()
    limits = dict(
        decisionDeadlineMs=int(budget.wall_seconds * 1000),
        modelTimeoutMs=int(budget.model_timeout_seconds * 1000),
        maxActions=budget.max_actions,
        maxCandidates=budget.max_candidates,
        maxDiscussionRounds=budget.max_rounds,
        maxMessages=budget.max_messages,
        maxPayloadBytes=budget.max_context_bytes,
        maxTokens=budget.max_total_tokens,
        maxToolReads=budget.max_tool_reads,
    )
    document = dict(
        schemaVersion=CATALOG_SCHEMA,
        cityDefinitionRef=public['cityDefinitionRef'],
        catalog=pinned(dict(version='managed-iperf3-receiver-v4', services=services)),
        continuityProfile=pinned(
            dict(
                version='observe-only-v1',
                mode='observe-only',
                measurementDefinitionRef='cityverse.continuity-observation/v1',
            )
        ),
        operationProfile=pinned(dict(version=budget.profile_version, limits=limits)),
        startup=dict(scenarioDefinition={'path': str(layout)}, services=mappings),
    )
    return document


def write_catalog(commission, directory):
    return save_exact(directory / 'system-catalog.json', catalog_document(commission, directory))
