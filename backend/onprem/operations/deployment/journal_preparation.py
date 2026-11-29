from __future__ import annotations
from backend.onprem.core.errors import EvidenceIntegrityFault

from backend.onprem.storage.journals.enrollment import initialize_prepared_journal
import json
import os
from pathlib import Path
from backend.onprem.storage.journals.enrollment import _validate_preparation_census, migrate_journal_enrollment


def prepare_journals(commission, documents, host_reference, writer_paths, *, apply=False):
    """Explicit local schema preparation; no native reader, deployment or adoption.

    The returned receipt is deliberately not bootstrap readiness. Cross-file
    migrations are not transactional; completed steps remain on partial failure.
    """
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        observation_document,
        configuration_file_snapshot,
    )
    from backend.onprem.storage.core.connection import controller_fence
    from backend.onprem.storage.core.host_admission import (
        preparation_host_policy,
        preparation_path,
        journal_preparation_census,
        create_preparation_file,
        JournalPreparationGate,
        HostAdmissionGate,
    )
    from backend.onprem.storage.core.private_files import private_document
    from backend.onprem.core.errors import EvidenceUnavailable
    scope = dict(commissionDigest=commission.digest, context=commission.context, namespace=commission.namespace)
    source_snapshot = configuration_file_snapshot(documents, host_reference)
    environment_policy = os.environ.get('CITYVERSE_HOST_ADMISSION_POLICY_FILE')
    if environment_policy and environment_policy != host_reference['path']:
        raise EvidenceIntegrityFault('Preparation host policy differs from the application environment')
    pending = documents['pendingSources']
    app = observation_document(pending['application-journal']['controllerConfig'])
    upf = observation_document(pending['upf-journal']['controllerConfig'])
    auxiliary = {'service-routes': app['binding_registry']}
    marker_paths = set(writer_paths.values()) | set(auxiliary.values())
    migrating = any(Path(path + '.host-admission.json').exists()
        and private_document(path + '.host-admission.json')[0] != host_reference for path in marker_paths)
    policy = observation_document(host_reference) if migrating else preparation_host_policy(
        host_reference, scope=scope, journal_paths=writer_paths, auxiliary_paths=auxiliary)
    for value, schema in ((app, 'cityverse.application-controller/v1'), (upf, 'cityverse.upf-controller/v1')):
        if value.get('schema') != schema or (value.get('context'), value.get('namespace')) != (commission.context, commission.namespace):
            raise EvidenceIntegrityFault('Preparation controller scope differs')
    application = documents['applications']
    if (writer_paths['city-allocations'] != writer_paths['intent-journal']
            or app['journal'] != writer_paths['application-journal']
            or upf['journal'] != writer_paths['upf-journal']
            or application is not None and (application['applicationJournal'] != app['journal']
                or application['routeJournal'] != app['binding_registry']
                or application['templates'] != app['templates'] or application['slots'] != app['slots'])):
        raise EvidenceIntegrityFault('Preparation differs from actual writer paths or catalogs')
    plan = [(writer_paths['intent-journal'], 'intents'),
            (writer_paths['resident-population'], 'residents'),
            (writer_paths['runtime-generations'], 'generations'),
            (app['journal'], 'applications'), (upf['journal'], 'upf'),
            (app['binding_registry'], 'routes')]
    if len({path for path, _ in plan}) != len(plan):
        raise EvidenceIntegrityFault('Distinct writer domains cannot alias one journal')
    authority_paths = {host_reference['path'], policy['lockPath'], writer_paths['runtime-generations'] + '.lock'}
    data_paths = {path for path, _ in plan} | {path + '.host-admission.json' for path, _ in plan}
    if len(authority_paths) != 3 or authority_paths & data_paths:
        raise EvidenceIntegrityFault('Preparation authority paths alias journal data')
    if migrating:
        def migration_configuration_guard():
            if configuration_file_snapshot(documents, host_reference) != source_snapshot:
                raise EvidenceUnavailable('Preparation configuration changed during enrollment')
        migration_configuration_guard()
        return migrate_journal_enrollment(commission, host_reference, writer_paths, auxiliary,
            apply=apply, configuration_guard=migration_configuration_guard)
    # Validate every late path and marker before even creating a host lock.
    for path, _ in plan:
        preparation_path(path)
        marker = preparation_path(path + '.host-admission.json')
        if marker.exists() and private_document(marker)[0] != host_reference:
            raise EvidenceIntegrityFault('Foreign journal enrollment')
    preparation_path(writer_paths['runtime-generations'] + '.lock')
    opening = {path: journal_preparation_census(path) for path, _ in plan}
    for path, role in plan:
        _validate_preparation_census(role, opening[path], commission)
    report = dict(schemaVersion='cityverse.journal-preparation/v1', **scope, applied=bool(apply),
        status='validated' if not apply else 'preparing', bootstrapReady=False, nativeActions=0,
        completed=[], failed=None, unattempted=[role for _, role in plan], globallyAtomic=False,
        writerExclusion='host-and-controller-locks',
        journals={path: row['summary'] for path, row in opening.items()})
    if not apply:
        return report
    def recheck():
        if configuration_file_snapshot(documents, host_reference) != source_snapshot:
            raise EvidenceUnavailable('Preparation configuration changed during operation')
        preparation_host_policy(host_reference, scope=scope, journal_paths=writer_paths, auxiliary_paths=auxiliary)
        for path, _ in plan:
            if journal_preparation_census(path)['summary'] != opening[path]['summary']:
                raise EvidenceUnavailable('Journal changed after preparation preflight')
    def initialize_generations(path):
        from backend.onprem.runtime.ue.allocations import GenerationStore
        GenerationStore(path)

    step = 'host-enrollment'
    try:
        recheck()
        lock = Path(policy['lockPath'])
        if not lock.exists():
            create_preparation_file(lock, b'0')
        gate = JournalPreparationGate(host_reference, scope=scope, journal_paths=writer_paths, auxiliary_paths=auxiliary)
        Path(writer_paths['runtime-generations']).parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with gate.enter(), controller_fence(Path(writer_paths['runtime-generations'])):
            recheck()
            for path, _ in plan:
                if not Path(path).exists():
                    create_preparation_file(path)
            for path, _ in plan:
                marker = Path(path + '.host-admission.json')
                if not marker.exists():
                    create_preparation_file(marker, json.dumps(host_reference, sort_keys=True).encode())
            # All runtime enrolled connections can now join the same held lock.
            strict = HostAdmissionGate(**host_reference)
            for path, step in plan:
                initialize_prepared_journal(step, Path(path), upf, initialize_generations=initialize_generations)
                report['completed'].append(step)
                report['unattempted'].remove(step)
            strict._policy()
            if configuration_file_snapshot(documents, host_reference) != source_snapshot:
                raise EvidenceUnavailable('Preparation configuration changed during migration')
            report['journals'] = {path: journal_preparation_census(path)['summary'] for path, _ in plan}
        report['status'] = 'prepared'
    except Exception as error:
        report.update(status='partial-failure', failed=step, errorType=type(error).__name__)
    return report


def prepare_configured_journals(*, apply=False, environ=None):
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        configured_commission,
        configured_deployment_sources,
        ObservationSourcesConfiguration,
        observation_document,
    )
    environment = os.environ if environ is None else environ
    commission = configured_commission(environment)
    if commission is None:
        raise ValueError('Explicit bootstrap commission required')
    deployment = configured_deployment_sources(environment, commission)
    if deployment is None:
        raise ValueError('Explicit deployment source authority required')
    root = deployment.read()
    documents = ObservationSourcesConfiguration(**root['observationSources'], commission=commission).read()
    pending = documents['pendingSources']
    paths = {key: pending[key] for key in ('city-allocations', 'intent-journal', 'resident-population', 'runtime-generations')}
    for key in ('application-journal', 'upf-journal'):
        paths[key] = observation_document(pending[key]['controllerConfig'])['journal']
    # Resolve precisely the same actual application defaults, without loading an app.
    from backend.onprem.core.settings import PROJECT_ROOT
    state = Path(environment.get('CITYVERSE_LOCAL_STATE_FILE', PROJECT_ROOT / '.tmp/cityverse-onprem-state.json'))
    ue = Path(environment.get('CITYVERSE_ONPREM_UE_STATE_FILE', PROJECT_ROOT / '.tmp/onprem-ue.sqlite3'))
    expected = {'intent-journal': str(state.with_name('intents.sqlite3').resolve()),
                'resident-population': str(ue.with_name(ue.stem + '.population.db').resolve()),
                'runtime-generations': str(ue.resolve())}
    if any(paths[key] != value for key, value in expected.items()):
        raise ValueError('Preparation journal differs from application writer settings')
    return prepare_journals(commission, documents, root['hostAdmissionPolicy'], paths,
                           apply=apply)
