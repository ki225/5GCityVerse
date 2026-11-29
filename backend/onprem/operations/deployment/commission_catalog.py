"""Bind the managed iperf3 demand catalog and scenario layout to the exact city revision."""

import argparse
from copy import deepcopy
import json
import os
import shlex
from pathlib import Path
from tempfile import NamedTemporaryFile

from backend.onprem.domain.city.profiles import ProfileCatalog
from backend.onprem.domain.city.validation import position_issues
from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets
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
    (traffic,) = [r for r in commission.source_profiles if r.kind == 'traffic']
    _, app_config = profiles.resolve(app.ref, 'application')
    _, producer = profiles.resolve(traffic.ref, 'traffic')
    if (producer.protocol, producer.direction, producer.offered_bps, producer.measurement_window_ms) != (
        'UDP',
        'uplink',
        1_200_000,
        5000,
    ):
        raise ValueError('The managed receiver targets require the commissioned 1.2 Mbps uplink UDP workload')
    qualities = {}
    for name, thresholds in QUALITY_THRESHOLDS.items():
        targets = quality_targets(thresholds, producer.measurement_window_ms)
        version = f"receiver-{thresholds['rate_bps']}bps-rtt{thresholds['rtt_p95_ms']}ms-loss{thresholds['loss_ratio']}-v3"
        qualities[name] = pinned(dict(version=version, targets=targets))
    workload = dict(
        defaultBps=producer.offered_bps,
        minBps=producer.offered_bps,
        maxBps=producer.offered_bps,
        supportsTargetSendRate=True,
        protocol='udp',
        direction='UL',
    )
    services, mappings = {}, {}
    for key, item in public['serviceMappings'].items():
        supported = key in app_config.service_ids
        services[key] = dict(
            **item,
            qualityProfiles=qualities if supported else {},
            trafficProfiles={traffic.ref: workload} if supported else {},
        )
        if supported:
            mappings[key] = dict(
                applicationProfileRef=app.ref,
                authorizePduCreation=True,
                requiredCapabilities=[],
                trafficProfileRefs={traffic.ref: traffic.ref},
                qualityQos={
                    level: dict(fiveQi=None, maxLatencyTargetId=None, minThroughputTargetId=None)
                    for level in qualities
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
        catalog=pinned(dict(version='managed-iperf3-receiver-v3', services=services)),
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


def legacy_catalog(document):
    """Identify the exact installer-owned v1 content eligible for in-place migration."""
    old = deepcopy(document)
    catalog = old['catalog']
    catalog['version'] = 'managed-iperf3-receiver-v1'
    for service in catalog['services'].values():
        for quality in service['qualityProfiles'].values():
            target, = quality['targets']
            target['targetId'] = f"receiver-{target['threshold']}bps"
            quality['version'] = target['targetId'] + '-v1'
            quality['digest'] = catalog_digest(quality)
    catalog['digest'] = catalog_digest(catalog)
    return old


def migrate_catalog(commission, path):
    if path.name != 'system-catalog.json' or path.is_symlink():
        raise ValueError('Expected the installed regular system catalog')
    new = catalog_document(commission, path.parent)
    if not path.exists():
        return save_exact(path, new)
    old = json.loads(path.read_bytes())
    if old == new:
        return path
    if old != legacy_catalog(new):
        raise ValueError('Catalog differs from the exact commissioned v1 content')
    save_exact(path.with_name('system-catalog.v1.json'), old)
    with NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent, delete=False) as stream:
        json.dump(new, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(stream.name, path)
    return path


def main():
    """Install the demand catalog or migrate the exact commissioned v1 catalog in place."""
    from backend.onprem.runtime.sources.bootstrap_configuration import configured_commission

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path, required=True)
    args = parser.parse_args()
    directory = args.state_dir.resolve(strict=True)
    import fcntl

    with (directory / 'commission.lock').open('r') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        upgrade(directory, configured_commission)


def upgrade(directory, configured_commission):
    environment = json.loads((directory / 'environment.json').read_bytes())
    operator = directory / 'operator.env'
    current = operator.read_text(encoding='utf-8')
    for line in current.splitlines():
        if line.startswith('export CITYVERSE_DEMAND_CATALOG_FILE='):
            path = Path(shlex.split(line)[1].split('=', 1)[1])
            if not path.is_absolute() or not path.resolve().is_relative_to(directory):
                raise ValueError('Configured catalog is outside the commissioned state')
            migrate_catalog(configured_commission(environment), path)
            print(path)
            return
    path = write_catalog(configured_commission(environment), directory)
    with NamedTemporaryFile(mode='w', encoding='utf-8', dir=directory, delete=False) as stream:
        stream.write(
            current.rstrip('\n') + '\nexport CITYVERSE_DEMAND_CATALOG_FILE=' + shlex.quote(str(path)) + '\n'
        )
    os.replace(stream.name, operator)
    print(path)


if __name__ == '__main__':
    main()
