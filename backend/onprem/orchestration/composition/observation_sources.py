"""Compose pinned observation sources with their journal read scopes."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceUnavailable
from pathlib import Path
import os


class ConfiguredApplicationObservationScope:
    """Shared native residents and all durable round-owned traffic members."""
    def __init__(self, queries):
        self.queries = queries

    def capture(self, *, population_frame):
        if population_frame is None or population_frame.complete is not True:
            raise EvidenceUnavailable('Complete shared resident observation required')
        census = self.queries.durable_traffic_members_census()
        known = getattr(population_frame, 'resident_pod_uids', None)
        return dict(resident_pod_uids=(set(known) if known is not None else
                                      {row.pod_identity[1] for row in population_frame.evidence}),
                    owned_members=[dict(member, runOwners=census['owners'][member['podUid']])
                        for member in census['members']])


def configured_observation_journals(context, documents):
    """Reuse actual writer paths and catalogs, without initializing an authority."""
    from backend.onprem.runtime.sources.bootstrap_configuration import observation_document
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
    from backend.onprem.runtime.resources.bootstrap_window import CapacityJournalSource
    from backend.onprem.storage.city.allocation_repository import CityAllocationRepository
    from backend.onprem.storage.ue.generations import GenerationRepository
    from backend.onprem.storage.intents.repository import IntentRepository
    from backend.onprem.storage.city.residents import ResidentPopulationRepository
    from backend.onprem.storage.intents.applications import ApplicationCommandJournal
    from backend.onprem.storage.journals.native import UpfJournal
    value = documents['pendingSources']
    require(type(value) is dict and set(value) == CAPACITY_JOURNAL_SOURCES,
            'All six capacity writer sources must be explicit, including unavailable sources')
    result = {name: None for name in CAPACITY_JOURNAL_SOURCES}
    def existing(path):
        require(type(path) is str, 'Exact writer database path required')
        target = Path(path)
        require(target.is_absolute() and target.is_file() and not target.is_symlink()
                and target.resolve() == target, 'Existing actual writer database required')
        if os.name != 'nt':
            require(target.stat().st_uid == os.geteuid() and not target.stat().st_mode & 0o077,
                    'Private writer database ownership required')
        return target
    for name in ('city-allocations', 'intent-journal', 'resident-population', 'runtime-generations'):
        if value[name] is None:
            continue
        path = existing(value[name])
        expected = (context.intent_service.repository.path if name in {'city-allocations', 'intent-journal'}
            else context.resident_population.path if name == 'resident-population' else context.settings.ue_state_file)
        require(path == Path(expected).resolve(), 'Observation path differs from the actual application writer')
        constructors = {'city-allocations': CityAllocationRepository, 'intent-journal': IntentRepository,
                        'runtime-generations': GenerationRepository}
        result[name] = (ResidentPopulationRepository(path, initialize=False) if name == 'resident-population'
                        else constructors[name](path))
        if name == 'intent-journal':
            result[name] = CapacityJournalSource(result[name], round_authority=context.round_ledger.authority)
    site_ids = {s.id for s in context.bootstrap_commission.city.definition.facilities
                if s.kind in {'central', 'distributed', 'edge'}}
    for name in ('application-journal', 'upf-journal'):
        if value[name] is None:
            continue
        item = value[name]
        require(type(item) is dict and set(item) == {'controllerConfig', 'targetSites'},
                'Pinned native controller and exact target sites required')
        controller = observation_document(item['controllerConfig'])
        is_app = name == 'application-journal'
        require(controller.get('schema') == ('cityverse.application-controller/v1' if is_app else 'cityverse.upf-controller/v1')
                and (controller.get('context'), controller.get('namespace')) ==
                (context.bootstrap_commission.context, context.bootstrap_commission.namespace),
                'Native controller source scope differs')
        path = existing(controller['journal'])
        templates = controller['templates']
        require(type(templates) is dict and type(item['targetSites']) is dict
                and set(item['targetSites'].values()) <= site_ids, 'Exact native site catalog required')
        if is_app:
            slots = controller['slots']
            targets = set(slots)
            target_pods = {t: s['pod_name'] for t, s in slots.items()}
            application = documents['applications']
            if application is not None:
                require(path == Path(application['applicationJournal'])
                        and controller['binding_registry'] == application['routeJournal']
                        and templates == application['templates'] and slots == application['slots'],
                        'Application observation and writer catalogs differ')
            repository = ApplicationCommandJournal(path, initialize=False)
        else:
            targets = {template['pod']['metadata']['name'] for template in templates.values()} | set(controller.get('existing_targets', {}))
            target_pods = {target: target for target in targets}
            target_pods.update({target: row['pod_name'] for target, row in controller.get('existing_targets', {}).items()})
            repository = UpfJournal(path, targets, initialize=False)
            inventory = documents['inventory']
            if inventory is not None and inventory['dynamicAuthority'] is not None:
                descriptor = observation_document(inventory['dynamicAuthority'])
                require(descriptor['controllerConfig'] == item['controllerConfig'],
                        'Dynamic NF mapping and capacity source use different writers')
        require(set(item['targetSites']) == targets, 'Capacity source must cover the full controller target universe')
        result[name] = CapacityJournalSource(repository, templates=templates,
            target_sites=item['targetSites'], target_pods=target_pods, slots=slots if is_app else None)
    return result

from backend.onprem.core.errors import EvidenceIntegrityFault

from backend.onprem.orchestration.census.city_model import city_facts
from backend.onprem.runtime.traffic.manager import ConfiguredManagerCensusTransport
import hashlib
import json
import re
import time
from backend.onprem.runtime.sources.bootstrap_population_reader import CommissionedPopulationSourceReader


def _selected_observation_configuration(context, deployment):
    """Select strict current read inputs without changing deployment identity.

    Historical registration bytes are comparison evidence only, never parsed
    as an alternate runtime contract. Current readers consume canonical fields.
    """
    from backend.onprem.runtime.sources.bootstrap_configuration import ObservationSourcesConfiguration
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.domain.evidence.registration import RegistrationEvidenceConfig, RegistrationSourceTarget
    root = deployment.read()
    pinned = ObservationSourcesConfiguration(**root['observationSources'], commission=deployment.commission)
    selected = getattr(context, 'city_observation_configuration', None) or pinned
    require(type(selected) is ObservationSourcesConfiguration
        and selected.commission.digest == deployment.commission.digest,
        'Exact current observation source commission required')
    if selected.path == pinned.path:
        return selected
    original, current = pinned.read(), selected.read()
    require(all(current[key] == original[key] for key in original if key != 'population'),
        'Current observation update changes deployment source scope')
    old_population, population = original['population'], current['population']
    require(type(old_population) is dict and type(population) is dict
        and set(population) == set(old_population)
        and all(population[key] == old_population[key] for key in population if key != 'configuration'),
        'Current observation update changes population ownership scope')
    values, previous = population['configuration'], old_population['configuration']
    require(type(values) is dict and type(previous) is dict,
        'Current observation configuration must be an object')
    canonical_fields = set(RegistrationEvidenceConfig.__dataclass_fields__)
    require(set(values) == set(previous) & canonical_fields
        and not set(values) - canonical_fields
        and all(values[key] == previous[key] for key in values),
        'Current observation update changes native source identity')
    # Strict constructor rejects unknown fields. No retired-key parser, aliases
    # or ignored fields are installed on the current source path.
    parsed = dict(values)
    parsed['amf'] = RegistrationSourceTarget(**parsed['amf'])
    parsed['gnb'] = RegistrationSourceTarget(**parsed['gnb'])
    parsed['smfs'] = tuple(RegistrationSourceTarget(**row) for row in parsed['smfs'])
    registration = RegistrationEvidenceConfig(**parsed)
    require((registration.context, registration.namespace) ==
        (deployment.commission.context, deployment.commission.namespace),
        'Current observation native source scope differs')
    return selected


def compose_pinned_observation_sources(context, configuration, *, capacity_only=False, current_operation=False):
    """Construct real read adapters from private pins, never mutation ports."""
    from backend.onprem.runtime.sources.bootstrap_configuration import observation_document, observation_file
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.runtime.ue.kubernetes import KubeadmDriver
    from backend.onprem.runtime.resources.clients import KubectlResourceClient, FixedOriginSessionQerApi
    commission = context.bootstrap_commission
    require(configuration.commission.digest == commission.digest,
            'Observation configuration and application commission differ')
    doc = configuration.read()
    require(doc['commissionDigest'] == commission.digest,
            'Observation source commission differs from application')
    def exact(value, fields):
        require(type(value) is dict and set(value) == set(fields), 'Exact observation domain fields required')
    def positive(value):
        import math
        require(type(value) in (float, int) and math.isfinite(value) and value > 0,
                'Explicit positive observation read budget required')
        return value
    def deny_mutation(*args, **kwargs):
        raise EvidenceIntegrityFault('Observation-only driver cannot dispatch mutations')
    policy = commission.policy
    driver = KubeadmDriver(commission.context, commission.namespace,
        image=commission.registration.image if commission.registration else commission.init_image,
        init_image=commission.init_image, batch_interval=policy.batch_interval_seconds,
        tempo_ms=policy.tempo_ms, typed_launch_burst=policy.launch_burst,
        typed_launch_max_pending=policy.max_pending, traffic_enabled=False, final_mutation_guard=deny_mutation)
    sources = {'inventory': None, 'journal_sources': {name: None for name in (
        'city-allocations', 'application-journal', 'upf-journal', 'intent-journal',
        'resident-population', 'runtime-generations')}}
    inventory_config, registration_config = doc['inventory'], None
    if inventory_config is not None:
        from backend.onprem.domain.intents.infrastructure import InfrastructurePolicy
        from backend.onprem.runtime.resources.native_city_inventory import NativeCityInventory
        from infrastructure.onprem.city_compiler.admission import rendered_observation_mapping
        exact(inventory_config, {'policy', 'renderedManifest', 'accountingPolicy', 'admissionProfile', 'dynamicAuthority'})
        infrastructure = InfrastructurePolicy.from_dict(observation_document(inventory_config['policy']))
        require(infrastructure.namespace == commission.namespace, 'Infrastructure scope differs')
        manifest = inventory_config['renderedManifest']
        manifest_bytes = observation_file(manifest)
        mapping = rendered_observation_mapping(Path(manifest['path']), commission.compiled,
            manifest_digest='sha256:' + hashlib.sha256(manifest_bytes).hexdigest(), namespace=commission.namespace)
        require(observation_file(manifest) == manifest_bytes, 'Rendered inventory changed during validation')
        owner_targets = [t for t in infrastructure.targets if t.get('binding_mode') == 'commissioned-deployment-owners/v1']
        if owner_targets:
            from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan
            deployment = getattr(context, 'city_deployment_configuration', None)
            require(deployment is not None, 'Unbound infrastructure requires explicit deployment authority')
            deployment_root, planned_observation, planned_creates, _ = deployment_plan(deployment)
            require(_selected_observation_configuration(context, deployment).path == configuration.path
                    and planned_observation['inventory']['renderedManifest'] == manifest,
                    'Unbound inventory and deployment source pins differ')
            rows = {r['workloadName']: r for r in mapping['workloads']}
            require(len(infrastructure.targets) == len(rows)
                    and {t['manifest_entry_id'] for t in infrastructure.targets} == set(rows),
                    'Unbound policy must cover the exact rendered workload scope')
            for target in owner_targets:
                row = rows[target['manifest_entry_id']]
                kind = 'gnb' if row['kind'] == 'ran' else 'upf' if row['nfType'] == 'UPF' else 'core'
                planned = [document for item, document in planned_creates
                    if (item['kind'], item['name']) == (row['workloadKind'], row['workloadName'])]
                require(target['management_mode'] == 'bootstrap' and target['kind'] == kind
                        and target['namespace'] == commission.namespace and target['site_id'] == row['siteId']
                        and len(planned) == 1, 'Unbound target differs from commissioned create scope')
                pod = planned[0]['spec']['template']['spec']
                require(all(re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', c.get('image', ''))
                            for c in pod['containers'] + pod.get('initContainers', [])),
                        'Unbound workload requires immutable container artifacts')
        # Observation drivers are created before the managed gNB port is installed.
        driver.gnb_topology_reader = lambda: getattr(getattr(
            getattr(context, 'ue_controller', None), 'driver', None), 'gnb_topology', None)
        sources.update(inventory=NativeCityInventory(driver=driver, project_city=city_facts, policy=infrastructure,
            required_manifest=tuple(row['workloadName'] for row in mapping['workloads']),read_concurrency=8), manifest_binding=mapping,
            accounting_policy=observation_document(inventory_config['accountingPolicy']))
        if inventory_config['admissionProfile'] is not None:
            pin = observation_document(inventory_config['admissionProfile'])
            record, _ = commission.source_profile(pin, 'admission')
            sources['admission_profile'] = record
        if inventory_config['dynamicAuthority'] is not None:
            from infrastructure.onprem.city_compiler.admission import DynamicNfObservationAuthority
            ref = inventory_config['dynamicAuthority']
            observation_file(ref)
            sources['dynamic_authority'] = DynamicNfObservationAuthority.from_path(ref['path'], commission)
    if doc['population'] is not None and not capacity_only:
        from backend.onprem.runtime.ue.registration_evidence import RegistrationEvidenceReader
        from backend.onprem.domain.evidence.registration import (
            RegistrationEvidenceConfig,
            RegistrationSourceTarget,
        )
        values = doc['population']
        require(type(values) is dict and {'configuration', 'bindings'} <= set(values)
                and not set(values) - {'configuration', 'bindings', 'sourceTargets', 'bindingMode'},
                'Exact population observation fields required')
        require(commission.registration is not None or commission.count == 0,
                'Native registration profile required for positive population observations')
        config = dict(values['configuration'])
        config['amf'], config['gnb'] = RegistrationSourceTarget(**config['amf']), RegistrationSourceTarget(**config['gnb'])
        config['smfs'] = tuple(RegistrationSourceTarget(**row) for row in config['smfs'])
        registration_config = RegistrationEvidenceConfig(**config)
        require((registration_config.context, registration_config.namespace) == (commission.context, commission.namespace),
                'Population source belongs to another cluster or namespace')
        replacement = getattr(context, 'city_resident_replacement', None)
        if replacement is not None:
            from backend.onprem.runtime.ue.registration_ports import resident_image_reader
            driver.resident_image_reader = resident_image_reader(
                commission, context.city_allocation_repository, replacement['ueId'])
        if 'sourceTargets' in values:
            targets = values['sourceTargets']
            native_sources = registration_config.targets
            roles = {c['name']: c.get('nfType') or c['kind']
                     for c in commission.compiled['compiledCity']['coreComponents']}
            bootstrap = commission.compiled['bootstrap']
            deployed = (bootstrap['selectedGnbId'], *bootstrap.get('additionalGnbIds', ()))
            roles.update(dict.fromkeys(deployed, 'gnb'))
            require(type(targets) is dict and set(targets) == {t.logical_id for t in native_sources}
                    and targets[registration_config.gnb.logical_id] == deployed[0]
                    and {targets[t.logical_id] for t in registration_config.gnb_targets} == set(deployed)
                    and len(registration_config.gnb_targets) == len(deployed)
                    and all(roles.get(targets[t.logical_id], '').lower() == t.role.lower() for t in native_sources),
                    'Exact native protocol to commissioned component mapping required')
        bindings = values['bindings']
        require(type(bindings) is list and len(bindings) == commission.count,
                'Exact resident-to-Pod mapping required')
        declared = {row.ue_id: row for row in commission.bindings}
        for row in bindings:
            exact(row, {'ueId', 'podName'})
            require(row['ueId'] in declared and type(row['podName']) is str
                    and re.fullmatch('[a-z0-9][a-z0-9.-]{0,252}', row['podName']), 'Invalid resident Pod identity')
        require(len({row['ueId'] for row in bindings}) == len(bindings)
                and len({row['podName'] for row in bindings}) == len(bindings), 'Duplicate resident Pod mapping')
        dynamic = values.get('bindingMode') == 'commissioned-deployment-owners/v1'
        require('bindingMode' not in values or dynamic, 'Unsupported population source binding mode')
        if dynamic:
            require(getattr(context, 'city_deployment_configuration', None) is not None
                and sources['inventory'] is not None and 'sourceTargets' in values
                and all(t.pod_name is None for t in registration_config.targets),
                'Dynamic population sources require explicit deployment owner authority and unbound targets')
            population_reader = CommissionedPopulationSourceReader(context, configuration, sources['inventory'],
                sources['manifest_binding'], driver, registration_config, values['sourceTargets'])
            # Access gates share the formal deployment resolver, not a second
            # independently commissioned RAN registry or environment binding.
            driver.city_ran_source = population_reader
        else:
            require(all(t.pod_name is not None for t in registration_config.targets),
                'Static population sources require exact native Pod names')
            population_reader = RegistrationEvidenceReader(driver, registration_config,
                registration_profile=commission.registration)
        sources.update(population_reader=population_reader,
            population_bindings=tuple((row['podName'], declared[row['ueId']].supi) for row in bindings))
    path_reader = None
    if doc['sessions'] is not None and not capacity_only:
        from backend.onprem.runtime.sources.native_session_reader import NativeServiceSessionReader
        from backend.onprem.runtime.sources.city_session_facts import (
            CitySessionFactReader,
            CurrentCitySessionSourceReader,
        )
        from backend.onprem.runtime.resources.upf_control import KubectlUpfReadback, NativeSmfUpfClient
        value = doc['sessions']
        current_sessions = value.get('mode') == 'current-native-session-cut/v1'
        require('mode' not in value or current_sessions, 'Unsupported native session source mode')
        fields = {'smfOrigin', 'requestTimeoutSeconds', 'networkScope', 'targets', 'instanceIds'}
        fields |= {'mode'} if current_sessions else {'maximumAgeSeconds'}
        exact(value, fields | (set(value) & {'candidateObservation', 'bindingMode'}))
        dynamic_sessions = value.get('bindingMode') == 'commissioned-deployment-owners/v1'
        require('bindingMode' not in value or dynamic_sessions, 'Unsupported native session binding mode')
        require(registration_config is not None and sources['inventory'] is not None,
                'Session projection requires commissioned population and instance sources')
        targets, ids = value['targets'], value['instanceIds']
        require(type(targets) is dict and bool(targets) and type(ids) is dict
                and set(ids) == {'smf', 'upf', 'gnb'}, 'Explicit session source identities required')
        native_targets = {t['resource_id']: t for t in sources['inventory'].policy.targets}
        require(set(ids['smf']) == {t.logical_id for t in registration_config.smfs}
                and set(ids['gnb']) == {t.logical_id for t in registration_config.gnb_targets}
                and set(ids['upf']) == set(targets), 'Session source-to-instance mapping incomplete')
        pins = {}
        for target, spec in targets.items():
            exact(spec, {'pod_name', 'pod_uid', 'native_upf_id', 'container', 'n6_interface'})
            observed = native_targets.get(ids['upf'][target])
            require(observed is not None and observed['kind'] == 'upf'
                    and (not dynamic_sessions or (observed.get('binding_mode') == 'commissioned-deployment-owners/v1'
                        and all(spec[k] is None for k in ('pod_name', 'pod_uid', 'native_upf_id'))))
                    and (observed['name'], observed['native_uid']) == (spec['pod_name'], spec['pod_uid']),
                    'UPF source pin differs from commissioned instance')
            pins[target] = {key: spec[key] for key in ('pod_name', 'pod_uid')}
        for target in (*registration_config.smfs, *registration_config.gnb_targets):
            role = 'gnb' if target.role == 'gnb' else 'smf'
            observed = native_targets.get(ids[role][target.logical_id])
            require(observed is not None and observed['name'] == target.pod_name,
                    'Protocol source pin differs from commissioned instance')
        require({b.network_scope for b in commission.bindings} == {value['networkScope']},
                'Session network scope differs from exact resident roster')
        client = KubectlResourceClient(context=commission.context, namespace=commission.namespace,
            timeout=positive(value['requestTimeoutSeconds']))
        configured_age = None if current_sessions else positive(value['maximumAgeSeconds'])
        path_reader = NativeServiceSessionReader(FixedOriginSessionQerApi(value['smfOrigin'],
            timeout=value['requestTimeoutSeconds']), KubectlUpfReadback(client, pinned_pods=pins), client,
            targets, maximum_age=None if current_sessions or current_operation else configured_age)
        candidates = value.get('candidateObservation')
        require(not dynamic_sessions or (candidates is not None
            and isinstance(sources.get('population_reader'), CommissionedPopulationSourceReader)),
            'Dynamic sessions require commissioned owner resolution and exact N4 diagnostics')
        if candidates is not None:
            exact(candidates, {'mode', 'targets'})
            require(candidates['mode'] == 'commissioned-ip-reachability/v1'
                    and type(candidates['targets']) is dict and set(candidates['targets']) == set(targets),
                    'Explicit complete candidate observation policy required')
            service_dnns = {s.dnn for s in commission.city.profile(
                commission.city.definition.service_catalog_ref, 'services').services}
            for target, candidate in candidates['targets'].items():
                exact(candidate, {'sessionLimit', 'smfId', 'gnbId', 'gnbPodName', 'gnbContainer',
                                  'gnbN3Interface', 'dataNetworkId', 'probe'} | (set(candidate) & {'additionalGnbPaths'}))
                require(type(candidate['sessionLimit']) is int and candidate['sessionLimit'] > 0
                        and candidate['smfId'] in ids['smf'] and candidate['gnbId'] in ids['gnb']
                        and candidate['gnbPodName'] == next(t.pod_name for t in registration_config.gnb_targets
                                                            if t.logical_id == candidate['gnbId'])
                        and candidate['dataNetworkId'] in service_dnns,
                        'Explicit session ceiling and exact native candidate scope required')
                require(all(type(candidate[k]) is str and re.fullmatch(r'[a-zA-Z0-9_.-]{1,63}', candidate[k])
                            for k in ('gnbContainer', 'gnbN3Interface')), 'Exact gNB diagnostic interface required')
                probe = candidate['probe']
                exact(probe, {'container', 'interfaces', 'peers', 'method', 'transport'})
                same_pod_reader = probe['container'] == 'upf-evidence' and probe['method'] == 'python-icmp'
                require((probe['container'] == targets[target]['container'] or same_pod_reader) and probe['transport'] == 'kubectl'
                        and probe['method'] in {'ip-ping', 'python-icmp'}, 'Commissioned bounded IP diagnostics required')
                # Validate all interface/peer addresses now; no probe executes in composition.
                from backend.onprem.runtime.resources.upf_control import KubectlUpfPathProbe
                if 'additionalGnbPaths' in candidate:
                    extra = candidate['additionalGnbPaths']
                    require(type(extra) is list and len(extra) == len(registration_config.gnb_targets) - 1,
                            'Explicit complete additional gNB probe scopes required')
                    for path in extra:
                        exact(path, {'gnbId','gnbPodName','gnbContainer','gnbN3Interface','n3Peer'})
                    require({candidate['gnbId'], *(p['gnbId'] for p in extra)} ==
                            {t.logical_id for t in registration_config.gnb_targets},
                            'Candidate gNB probe scopes differ from registration sources')
                from backend.onprem.runtime.sources.city_session_facts import candidate_gnb_paths
                for path in candidate_gnb_paths(candidate):
                    scope = next(t for t in registration_config.gnb_targets if t.logical_id == path['gnbId'])
                    require(path['gnbPodName'] == scope.pod_name
                            and ('additionalGnbPaths' not in candidate or path['gnbContainer'] == scope.container)
                            and type(path['gnbN3Interface']) is str and re.fullmatch(r'[a-zA-Z0-9_.-]{1,63}',path['gnbN3Interface']),
                            'Candidate gNB probe does not address its registered source')
                    KubectlUpfPathProbe(client, {targets[target]['pod_name'] or target: path['probe']})
        source_reader = CurrentCitySessionSourceReader if current_sessions or current_operation else CitySessionFactReader
        sources['session_reader'] = source_reader(commission=commission, session_reader=path_reader,
            source_instance_ids=ids, network_scope=value['networkScope'], candidate_observation=candidates,
            registration_config=registration_config,
            dynamic_targets=dynamic_sessions,
            upf_control=NativeSmfUpfClient(value['smfOrigin'], timeout=value['requestTimeoutSeconds'])
                if candidates is not None else None)
        sources['session_reader'].gnb_topology_reader = getattr(driver, 'gnb_topology_reader', None)
    if doc['applications'] is not None and not capacity_only:
        from backend.onprem.storage.intents.applications import ApplicationCommandJournal
        from backend.onprem.runtime.sources.service_route_registry import ServiceRouteRegistry
        from backend.onprem.runtime.sources.service_route_registry import CityFlowFactReader
        from backend.onprem.runtime.resources.application_readback import ApplicationReadback
        from backend.onprem.runtime.scenarios.traffic_absence import NativeApplicationCensusReader
        from backend.onprem.runtime.scenarios.absence_evidence import unresolved_application_row
        from backend.onprem.runtime.resources.application_readback import pod_process_identity_matches
        app = doc['applications']
        exact(app, {'applicationJournal', 'routeJournal', 'requestTimeoutSeconds', 'maximumAgeSeconds',
                    'templates', 'slots', 'profileBindings', 'managerImage'})
        client = KubectlResourceClient(context=commission.context, namespace=commission.namespace,
            timeout=positive(app['requestTimeoutSeconds']))
        readback = ApplicationReadback(client)
        require(type(app['templates']) is dict and type(app['slots']) is dict
                and type(app['profileBindings']) is dict and set(app['slots']) == set(app['profileBindings']),
                'Exact application slots and profile bindings required')
        profiles = {}
        for target, pin in app['profileBindings'].items():
            exact(pin, {'ref', 'version', 'digest'})
            record, profile = commission.source_profile(pin, 'application')
            slot = app['slots'][target]
            require(type(slot) is dict and slot.get('template_id') in app['templates'], 'Application slot template missing')
            template = app['templates'][slot['template_id']]
            server = [c for c in template['pod']['spec']['containers'] if c['name'] == template['container']]
            require(len(server) == 1 and server[0]['image'] == profile.server_image_ref,
                    'Application native template and typed profile image differ')
            profiles[target] = record
        def dynamic_catalog(census):
            from backend.onprem.domain.intents.contracts import compact_json_digest
            slots, bindings = dict(app['slots']), dict(profiles)
            for identifier, raw in census.get('scenario_applications', ()):
                row = json.loads(raw)
                request = row['request']
                base = app['slots'].get(row['slotId'])
                require(base is not None and identifier == row['instanceId']
                    and identifier == 'app-' + compact_json_digest([row['scenarioRunId'], row['demandId']])[:40]
                    and request['scenarioRunId'] == row['scenarioRunId'] and request['demandId'] == row['demandId']
                    and request['slotDigest'] == compact_json_digest(base)
                    and request['profileDigest'] == compact_json_digest(app['templates'][base['template_id']])
                    and request['siteId'] == commission.city.definition.bootstrap.central_site_id
                    and row['slot'] == dict(base, pod_name=identifier, service_name=identifier, endpoint_id=identifier),
                    'Dynamic application catalog differs from exact commissioned slot')
                slots[identifier] = row['slot']
                bindings[identifier] = profiles[row['slotId']]
            return slots, bindings

        def profile_bindings(receipt):
            require(receipt.get('nativeComplete') is True and 'applicationJournalCensus' in receipt,
                'Native application census is incomplete; profile authority unavailable')
            return dynamic_catalog(receipt['applicationJournalCensus'])[1]

        def endpoint(target):
            from backend.onprem.domain.intents.contracts import compact_json_digest
            opening = applications.observation_census()
            slot = dynamic_catalog(opening)[0][target]
            records = [json.loads(row[1]) for row in opening['applications'] if row[0] == target]
            require(len(records) == 1, 'Exact durable application owner is unavailable')
            record = records[0]
            require(record.get('busy') is None and type(record.get('revision')) is int and record['revision'] > 0
                    and all(type(record.get(k)) is str and record[k] for k in ('owner_id', 'operation_id')),
                    'Application ownership or transition state is unknown')
            pins = [row for row in record.get('resources', ()) if row.get('kind') == 'Pod']
            require(len(pins) == 1 and pins[0].get('name') == slot['pod_name']
                    and pins[0].get('owner_id') == record['owner_id']
                    and type(pins[0].get('uid')) is str and bool(pins[0]['uid'])
                    and type(pins[0].get('operation_id')) is str and bool(pins[0]['operation_id']),
                    'Exact durable application Pod ownership is unavailable')
            native = readback.endpoint(slot, app['templates'][slot['template_id']],
                scenario_receiver=target not in app['slots'])
            pod = readback._pod(slot['pod_name'])
            labels = pod.get('metadata', {}).get('labels', {}) if pod else {}
            require(pod is not None and native.get('exists') is True
                    and (pod['metadata'].get('name'), pod['metadata'].get('namespace')) ==
                        (slot['pod_name'], commission.namespace)
                    and native.get('pod_uid') == pins[0]['uid'] == pod['metadata'].get('uid')
                    and pod_process_identity_matches(readback, pod, native,
                        app['templates'][slot['template_id']]['container'])
                    and labels.get('cityverse.io/application-target') == target
                    and labels.get('cityverse.io/application-owner') == compact_json_digest(pins[0]['owner_id'])[:32]
                    and labels.get('cityverse.io/application-operation') == compact_json_digest(pins[0]['operation_id'])[:32],
                    'Native endpoint and durable application identity differ')
            require(applications.observation_census() == opening, 'Application ownership changed during endpoint read')
            return dict(native, target_id=target, owner_id=record['owner_id'], operation_id=record['operation_id'])
        registry = ServiceRouteRegistry(app['routeJournal'], native_reader=endpoint, session_reader=path_reader,
            maximum_age=positive(app['maximumAgeSeconds']), initialize=False)
        applications = ApplicationCommandJournal(app['applicationJournal'], initialize=False)
        def lifecycle_servers(census):
            """Join retained native receivers to their exact allocation-owned claims."""
            from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
            from backend.onprem.runtime.resources.application_readback import (
                application_manifest,
                unsent_scenario_application,
            )
            from backend.onprem.domain.intents.contracts import compact_json_digest as digest
            repository = context.city_allocation_repository
            slots, _ = dynamic_catalog(census)
            rows = []
            for target, raw in census.get('scenario_applications', ()):
                scenario = json.loads(raw)
                if scenario['state'] in {'removed', 'unmet'}:
                    continue
                request, slot = scenario['request'], slots[target]
                template = app['templates'][slot['template_id']]
                allocation = repository.get_allocation(request['allocationId'])
                demand = repository.get_demand(allocation['active_demand_id']) if allocation else None
                require(allocation is not None and allocation['status'] == 'active'
                    and demand is not None and demand['status'] == 'accepted'
                    and demand['allocation_id'] == allocation['id']
                    and demand['round_id'] == scenario['scenarioRunId'], 'Application allocation census parent differs')
                if unsent_scenario_application(scenario, journal=applications, repository=repository, client=client):
                    continue
                # Fix B: one app whose deployment is still unresolved (busy claim or unknown
                # state) is REPORTED, not allowed to fail the whole census. It is never
                # counted as a ready server; readback/cleanup settle it.
                unresolved = unresolved_application_row(census['applications'], target, scenario,
                                                        commission.city.definition.deployment.host_ref)
                if unresolved is not None:
                    rows.append(unresolved)
                    continue
                native = endpoint(target)
                saved = scenario.get('endpoint')
                require(type(saved) is dict and all(saved.get(k) == native.get(k)
                    for k in ('pod_uid', 'container_id', 'restart_count', 'direction_incarnations')),
                    'Application retained listener incarnation changed')
                pod = readback._pod(slot['pod_name'])
                for kind in ('Pod', 'Service'):
                    claim_id = 'app-' + digest([target, kind])[:48]
                    claim = repository.deployment_claim(claim_id)
                    manifest = application_manifest(slot, template, target=target,
                        owner_id=scenario['scenarioRunId'], operation_id=request['operationId'],
                        node_id=request['nodeId'], node_hostname=request['nodeHostname'],
                        namespace=commission.namespace, kind=kind)
                    manifest['metadata']['labels'].update({'cityverse.io/deployment-claim': claim_id,
                        'cityverse.io/deployment-owner': 'allocation'})
                    require(claim is not None and claim['status'] == 'committed'
                        and claim['owner_kind'] == 'allocation' and claim['owner_ref'] == allocation['id']
                        and claim['operation_id'] == request['operationId'] and claim['site_id'] == request['siteId']
                        and claim['payload']['request']['request_digest'] == 'sha256:' + digest(manifest),
                        'Application native census claim differs')
                    if kind == 'Pod':
                        require(claim['payload']['pod_uid'] == native['pod_uid']
                            and pod['spec'].get('nodeName') == request['nodeId']
                            and CityDeploymentExecutor.matches_native(manifest, pod),
                            'Application native census configuration differs')
                        for container in manifest['spec']['containers']:
                            states = [s for s in pod.get('status', {}).get('containerStatuses', ())
                                if s.get('name') == container['name']]
                            require(len(states) == 1 and '@sha256:' in container['image']
                                and states[0].get('imageID', '').endswith(container['image'].split('@', 1)[1])
                                and states[0].get('ready') is True and states[0].get('containerID')
                                and states[0].get('state', {}).get('running', {}).get('startedAt'),
                                'Application native census image incarnation differs')
                activity = readback.activity(slot, template, native['pod_uid'])
                require(native.get('ready') is True and native.get('endpoint_verified') is True
                    and activity.get('listening') is True and activity['pod_uid'] == native['pod_uid'],
                    'Application native listener is not ready')
                rows.append(dict(target=target, scenario=scenario, endpoint=native, pod=pod, activity=activity,
                    hostRef=commission.city.definition.deployment.host_ref))
            require(applications.observation_census() == census, 'Application census journal changed')
            return rows
        def settled_applications(journals):
            """Prove historical rows settled without deleting or hiding them."""
            from hashlib import sha256
            from backend.onprem.storage.intents.applications import command_key
            from backend.onprem.domain.intents.contracts import compact_json_digest as digest
            from backend.onprem.runtime.resources.application_readback import unsent_scenario_application
            application_rows, route_rows = journals['applications'], journals['routes']
            slots, _ = dynamic_catalog(application_rows)
            targets, covered = {}, {}
            def cover(table, key):
                covered.setdefault(table, []).append(key)
            for target, raw in application_rows['scenario_applications']:
                scenario = json.loads(raw)
                if scenario['state'] in {'pending', 'unknown'}:
                    owner = context.round_ledger.authority.read()
                    if (owner.get('roundId') == scenario['scenarioRunId']
                            and owner.get('state') in {'starting_traffic', 'recovery_required'}
                            and not any(rows for name, rows in route_rows.items() if name != 'revision')):
                        proof = unsent_scenario_application(scenario, journal=applications,
                            repository=context.city_allocation_repository, client=client)
                        if proof is not None:
                            cover('scenario_applications', target)
                            cover('applications', target)
                            cover('application_commands', proof[0])
                if scenario['state'] != 'removed':
                    continue
                run, request = scenario['scenarioRunId'], scenario['request']
                stages = applications.scenario_run(run)
                cleaned, saved, stopped = (stages.get(k, {}) for k in ('cleaned','saved','stopped'))
                operation = cleaned.get('operationId')
                require(cleaned.get('state') == 'removed' and cleaned.get('scenarioRunId') == run
                    and target in cleaned.get('instances', ()) and type(operation) is str and bool(operation)
                    and saved.get('state') == 'saved' and saved.get('scenarioRunId') == run
                    and cleaned.get('resultId') == saved.get('resultId')
                    and stopped.get('state') == 'stopped' and stopped.get('scenarioRunId') == run
                    and stopped.get('operationId') == operation
                    and stopped.get('evidence', {}).get('complete') is True
                    and stopped['evidence'].get('native_absent') is True,
                    'Removed application lacks settled lifecycle evidence')
                result = Path(saved['path'])
                require(result.is_file() and not result.is_symlink()
                    and sha256(result.read_bytes()).hexdigest() == saved['sha256'],
                    'Removed application saved results differ')
                parents = [json.loads(value) for key,value in application_rows['applications'] if key == target]
                require(len(parents) == 1 and parents[0]['owner_id'] == run
                    and parents[0]['operation_id'] == operation + ':remove'
                    and parents[0]['busy'] is None and parents[0]['resources'] == [],
                    'Removed application owner or command remains unresolved')
                commands = []
                for key, fingerprint, raw_command in application_rows['application_commands']:
                    command = json.loads(raw_command)
                    if command.get('target_id') != target:
                        continue
                    action = command['action']
                    # A deploy that never settled ends 'abandoned' (busy released); it is
                    # still terminal once the exact drain/remove receipts below exist.
                    expected = {'deploy':(('deployed','abandoned'),request['operationId']),
                                'drain':(('drained',),operation+':drain'), 'remove':(('removed',),operation+':remove')}
                    require(action in expected and command['phase'] in expected[action][0]
                        and command['authority']['owner_id'] == run
                        and command['authority']['operation_id'] == expected[action][1]
                        and fingerprint == digest({'authority':command['authority'],'parameters':command['parameters']})
                        and key == command_key(target,action,command['authority'],command['parameters']),
                        'Removed application command is not settled exact ownership')
                    commands.append(command)
                    cover('application_commands',key)
                require(sum(c['action']=='remove' for c in commands) == 1,
                    'Removed application needs one exact removal receipt')
                claims, native = [], []
                # An abandoned deploy stopped before its Service was admitted, so only
                # the Service claim may be absent; native absence is still read below.
                abandoned = any(c['action'] == 'deploy' and c['phase'] == 'abandoned' for c in commands)
                for kind, plural, field in (('Pod','pods','pod_name'),('Service','services','service_name')):
                    claim = context.city_allocation_repository.deployment_claim('app-'+digest([target,kind])[:48])
                    service_never_admitted = kind == 'Service' and abandoned and claim is None
                    require(service_never_admitted or claim is not None and claim['status'] == 'released'
                        and claim['owner_kind'] == 'allocation' and claim['owner_ref'] == request['allocationId']
                        and claim['operation_id'] == request['operationId']
                        and claim['target_key'] == '/'.join((commission.context,commission.namespace,kind,target)),
                        'Removed application capacity release is unproven')
                    from backend.onprem.runtime.scenarios.engine import remaining_timeout
                    value = driver._read_kubectl('get',plural,'--field-selector','metadata.name='+slots[target][field],
                        '--chunk-size=0','-o','json',timeout=remaining_timeout(10))
                    if isinstance(value,str): value=json.loads(value)
                    require(value.get('items') == [] and value.get('metadata',{}).get('resourceVersion')
                        and not value['metadata'].get('continue'),
                        'Removed application native absence changed')
                    claims.append(claim)
                    native.append(value)
                uid = claims[0]['payload']['pod_uid']
                targets[target] = dict(scenario=scenario, stages=stages, claims=claims,
                    nativeAbsence=native, podUid=uid, observed_at=time.time(),
                    serviceNeverAdmitted=abandoned and claims[1] is None)
                cover('scenario_applications',target)
                cover('applications',target)
                for key, raw_binding in route_rows['service_route_bindings']:
                    binding = json.loads(raw_binding)
                    if binding.get('application_instance_id') != target:
                        continue
                    require(binding['application_pod_uid'] == uid and binding['owner_id'] == run
                        and binding['round_id'] == run and binding['accepting'] is False,
                        'Removed application has unresolved route consumer')
                    cover('service_route_bindings',key)
                for key, raw_app in route_rows['service_route_apps']:
                    if key != target:
                        continue
                    value = json.loads(raw_app)
                    require((value['pod_uid'] is None and value['owner_id'] is None and value['operation_id'] is None)
                        or (value['pod_uid'] == uid and value['owner_id'] == run and value['accepting'] is False),
                        'Removed application route incarnation differs')
                    cover('service_route_apps',key)
                for key, _, raw_operation in route_rows['service_route_operations']:
                    value = json.loads(raw_operation)
                    if value.get('application_instance_id') == target:
                        require(value.get('owner_id') == run and value.get('round_id') == run
                            and value.get('application_pod_uid') == uid
                            and value.get('binding_id') in covered.get('service_route_bindings', ()),
                            'Removed application historical route operation differs')
                    elif key.startswith('application:'+target+':'):
                        require(value.get('owner_id') == run and value.get('pod_uid') == uid
                            and value.get('operation_id') == operation+':drain' and value.get('accepting') is False,
                            'Removed application historical drain operation differs')
                    else:
                        continue
                    cover('service_route_operations',key)
                require(applications.scenario_run(run) == stages,
                    'Removed application lifecycle proof changed during capture')
            require(applications.observation_census() == application_rows
                and registry.journal.observation_census() == route_rows,
                'Historical application census changed during readback')
            return dict(targets=targets, covered=covered)
        def live_listener_activity(server):
            slot = server['scenario']['slot']
            activity = readback.activity(slot, app['templates'][slot['template_id']], server['endpoint']['pod_uid'])
            opening = server['activity']
            def identity(row):
                directions = row['per_direction']
                return ({k:v for k,v in row.items() if k not in ('per_direction','observed_at')},
                    {direction:({k:v for k,v in value.items() if k not in ('observed_at','native_tool')},
                                {k:v for k,v in value['native_tool'].items() if k!='clock_mapping'},
                                value['native_tool']['clock_mapping']['boot_id'])
                     for direction,value in directions.items()})
            if identity(opening)!=identity(activity):
                raise EvidenceUnavailable('Native application listener changed during workload measurement')
            return activity
        def live_workload_report(producer, row, original, cutoff):
            coordinator = getattr(context, 'round_coordinator', None)
            runtime = coordinator.resources.traffic_execution if coordinator is not None else None
            key = (original['binding']['sessionKey'],original['direction'])
            handle = runtime._continuous_jobs.get(key) if runtime is not None else None
            if (handle is None or runtime._continuous_stopping
                    or row['trafficRunIds'] != [handle.claim.data['job_id']]
                    or handle.job.get('scenarioRunId')!=producer['roundId']
                    or handle.job.get('demandId')!=row['demandId']
                    or handle.job['roundFence']['generation']!=producer['generation']):
                return None
            report = runtime._continuous_report(handle.job,handle,cutoff=cutoff,commit=False)
            if report:
                from backend.onprem.runtime.traffic.interval_evidence import closed_interval_trace
                trace=closed_interval_trace({row['demandId']:(handle,report,report['serviceRoute'])})
                if trace is not None:
                    report['nativeRateTrace']=trace
            return report if runtime._continuous_jobs.get(key) is handle else None
        sources.update(application_reader=NativeApplicationCensusReader(driver, commission.namespace,
            application_journal=applications, route_journal=registry.journal,
            manager_transport=ConfiguredManagerCensusTransport(app['managerImage']),
            lifecycle_servers=lifecycle_servers,
            live_listener_activity=live_listener_activity,live_workload_report=live_workload_report,
            settled_applications=settled_applications,
            resident_manager_image=app['managerImage'],
            source_max_age_seconds=commission.policy.observation_timeout_ms/1000),
            application_scope_reader=ConfiguredApplicationObservationScope(context.round_ledger.queries),
            application_profile_bindings=profile_bindings)
        if path_reader is not None:
            sources['flow_reader'] = CityFlowFactReader(registry, commission=commission, namespace=commission.namespace)
    if doc['pendingSources'] is not None:
        sources['journal_sources'] = configured_observation_journals(context, doc)
    configuration.read()  # close validity/content fence after constructing every adapter
    return sources
