"""Prepare and enroll the commissioned journals."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault

import json
import os
import re
from pathlib import Path


def _journal_tables(role):
    """Existing schema ownership, not a second writer registry or prefix grant."""
    from backend.onprem.storage.city import allocation_base as city_allocation_schema
    from backend.onprem.storage.core import sql_runtime as runtime_sql
    if role == 'intents':
        names = set('intents operations leases policy_claims qos_claims qos_effective qos_policy_definitions session_admission_resources intent_traffic_resources fleet_closing dependency_epoch infrastructure_evidence scenario_attachments population_native_state population_current_admissions native_path_current_profiles city_placement_topology city_placement_plans scenario_flow_transitions scenario_flow_transition_slots'.split())
        for value in vars(city_allocation_schema).values():
            if isinstance(value, (tuple, list)):
                for statement in value:
                    if isinstance(statement, str):
                        names.update(re.findall(r'CREATE TABLE IF NOT EXISTS (\w+)', statement))
        return names
    if role == 'generations':
        names = {'ue_verified_identity_checkpoint'}
        for query in runtime_sql.Query:
            names.update(re.findall(r'CREATE TABLE IF NOT EXISTS (\w+)', query.value))
        return names
    return {
        'residents': set('city_population_meta city_residents city_population_owners city_population_allocations city_population_seed'.split()),
        'applications': {'applications', 'application_commands', 'scenario_applications',
                         'scenario_application_runs'},
        'upf': {'targets', 'commands', 'deploy_queue'},
        'routes': set('service_route_bindings service_route_apps service_route_operations service_route_flows service_flow_operations service_flow_restorations service_session_rebuilds'.split()),
    }[role]


def _validate_preparation_census(role, census, commission):
    tables = census['tables']
    allowed = _journal_tables(role) | {'sqlite_sequence'}
    if set(tables) - allowed or any(row[0] not in {'table', 'index'} for row in census['schema']):
        raise EvidenceIntegrityFault('Foreign journal schema requires explicit migration')
    anchors = {
        'intents': 'id owner revision value state issues updated',
        'operations': 'id intent_id owner kind revision key fingerprint status stage value created updated',
        'generations': 'id desired allocation created status',
        'city_population_meta': 'singleton population_revision allocation_revision',
        'city_residents': 'device_id citizen_id subscription_key value',
        'city_population_owners': 'owner request status reason',
        'city_population_allocations': 'device_id owner group_id position',
        'city_population_seed': 'singleton fingerprint',
        'applications': 'id value', 'application_commands': 'id fingerprint value',
        'scenario_applications': 'id value',
        'scenario_application_runs': 'id value',
        'targets': 'id value', 'commands': 'id fingerprint state value',
        'deploy_queue': 'id target fingerprint state request value',
        'service_route_bindings': 'id value', 'service_route_apps': 'id value',
        'service_route_operations': 'id digest result', 'service_route_flows': 'id binding_id value',
        'service_flow_operations': 'id value', 'service_flow_restorations': 'id value',
        'service_session_rebuilds': 'id value',
    }
    if any(not set(columns.split()) <= set(tables[name]['columns'])
           for name, columns in anchors.items() if name in tables):
        raise EvidenceIntegrityFault('Existing journal columns are not a supported schema')
    for name in ('scenario_applications', 'scenario_application_runs'):
        if name in tables and set(tables[name]['columns']) != {'id', 'value'}:
            raise EvidenceIntegrityFault('Existing application journal columns are not a supported schema')
    # Terminal history is retained. Any unrecognised obligation is blocking,
    # never deleted or made terminal by schema preparation.
    passive = {'sqlite_sequence', 'dependency_epoch',
               'city_population_meta', 'city_residents', 'city_population_seed',
               'ue_reconciliation_watchdogs', 'ue_verified_identity_checkpoint',
               'city_resident_migrations', 'infrastructure_evidence'}
    for table, data in tables.items():
        rows = data['rows']
        if table in passive or not rows:
            continue
        if table == 'generations':
            latest = max(rows, key=lambda row: row['id'])
            if json.loads(latest['allocation']) or any(json.loads(latest['desired']).values()):
                raise EvidenceConflict('Existing runtime generation requires reconciliation')
        elif table == 'operations':
            if any(row.get('status') not in {'succeeded', 'cancelled', 'rejected'} for row in rows):
                raise EvidenceConflict('Existing intent operation requires reconciliation')
        elif table == 'city_population_owners':
            if any(row.get('status') != 'released' for row in rows):
                raise EvidenceConflict('Existing population owner requires reconciliation')
        elif table == 'intents':
            if any(row.get('state') not in {'succeeded', 'cancelled', 'rejected', 'released'} for row in rows):
                raise EvidenceConflict('Existing intent requires reconciliation')
        else:
            raise EvidenceConflict('Existing journal obligations require reconciliation: ' + table)
    if role != 'residents':
        return
    wanted = {row['device_id']: row for row in commission.binding['residents']}
    rows = tables.get('city_residents', {}).get('rows', [])
    if wanted and not {'city_population_meta', 'city_population_seed', 'city_population_owners',
                       'city_population_allocations'} <= set(tables):
        raise EvidenceIntegrityFault('Original population authority schema is incomplete')
    if {row.get('device_id') for row in rows} != set(wanted):
        raise EvidenceConflict('Preparation requires the exact original commissioned roster')
    for row in rows:
        old = json.loads(row['value'])
        expected = wanted[row['device_id']]
        candidate = dict(old)
        if candidate.get('service_ids', []) == []:
            candidate['service_ids'] = expected['service_ids']
        if candidate.get('subscription_ref') == '':
            candidate['subscription_ref'] = expected['subscription_ref']
        if (candidate != expected or row['citizen_id'] != old.get('citizen_id')
                or json.loads(row['subscription_key']) != [old.get('network_scope'), old.get('supi')]):
            raise EvidenceConflict('Preparation cannot change resident identity or entitlement')
    for row in tables.get('city_population_seed', {}).get('rows', []):
        if (row.get('bootstrap_binding') and json.loads(row['bootstrap_binding']) != commission.binding
                or json.loads(row.get('bootstrap_commands') or '{}')
                or json.loads(row.get('bootstrap_schedule') or '{}')):
            raise EvidenceConflict('Existing bootstrap authority requires reconciliation')
    if wanted and len(tables['city_population_seed']['rows']) != 1:
        raise EvidenceIntegrityFault('Original population seed authority is missing')


def migrate_journal_enrollment(commission, host_reference, writer_paths, auxiliary_paths, *,
                               apply=False, configuration_guard=lambda: None):
    """Move only enrollment metadata to a new policy on the SAME local journals.

    Original markers are backed up before the first replacement. The shared
    host/controller locks and a complete unchanged journal census fence the
    move. No schema, operation, claim or capacity record is modified.
    """
    import tempfile
    from backend.onprem.core.errors import EvidenceUnavailable
    from backend.onprem.storage.core.connection import controller_fence
    from backend.onprem.storage.core.host_admission import (
        HostAdmissionGate,
        journal_preparation_census,
        auxiliary_journal_paths,
        create_preparation_file,
    )
    from backend.onprem.storage.core.private_files import private_document, private_regular
    from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
    policy, _ = private_document(host_reference['path'])
    fields = {'schemaVersion', 'mode', 'commissionDigest', 'context', 'namespace', 'lockPath', 'journalPaths'}
    if (set(policy) - fields - {'auxiliaryJournalPaths'} or not fields <= set(policy)
            or policy['schemaVersion'] != 'cityverse.host-admission/v2'
            or policy['mode'] != 'bootstrap-exclusive'
            or policy['journalPaths'] != writer_paths or set(writer_paths) != CAPACITY_JOURNAL_SOURCES
            or auxiliary_journal_paths(policy) != auxiliary_paths
            or (policy['commissionDigest'], policy['context'], policy['namespace']) !=
               (commission.digest, commission.context, commission.namespace)):
        raise EvidenceConflict('Enrollment target policy differs')
    paths = sorted(set(writer_paths.values()) | set(auxiliary_paths.values()))
    markers = {path: str(path) + '.host-admission.json' for path in paths}
    opening_markers = {path: private_document(marker)[0] for path, marker in markers.items()}
    old_refs = {json.dumps(ref, sort_keys=True) for ref in opening_markers.values() if ref != host_reference}
    if len(old_refs) != 1:
        raise EvidenceConflict('Enrollment requires one exact previous policy')
    old_ref = json.loads(next(iter(old_refs)))
    if set(old_ref) not in ({'path'}, {'path', 'sha256'}):
        raise EvidenceIntegrityFault('Historical enrollment reference differs')
    old, old_hash = private_document(old_ref['path'])
    if 'sha256' in old_ref and old_ref['sha256'] != old_hash:
        raise EvidenceIntegrityFault('Historical enrollment bytes differ')
    if any(old.get(key) != policy.get(key) for key in
           ('mode', 'context', 'namespace', 'lockPath', 'journalPaths', 'auxiliaryJournalPaths')):
        raise EvidenceConflict('Enrollment cannot change host lock, journal paths or scope')
    if old.get('schemaVersion') not in {'cityverse.host-admission/v1', 'cityverse.host-admission/v2'}:
        raise EvidenceIntegrityFault('Historical enrollment policy schema differs')
    lock_path, lock_info = private_regular(policy['lockPath'])
    if lock_info.st_size < 1:
        raise EvidenceIntegrityFault('Enrollment host lock is empty')
    opening = {path: journal_preparation_census(path) for path in paths}
    seed_rows = opening[writer_paths['resident-population']]['tables'].get('city_population_seed', {}).get('rows', [])
    if len(seed_rows) != 1 or not seed_rows[0].get('bootstrap_binding'):
        raise EvidenceIntegrityFault('Enrollment requires original durable bootstrap identity')
    binding = json.loads(seed_rows[0]['bootstrap_binding'])
    if binding['digest'] != old['commissionDigest']:
        raise EvidenceConflict('Historical enrollment is not the active bootstrap binding')
    wanted = {row['device_id']: row for row in commission.binding['residents']}
    existing = {row['device_id']: json.loads(row['value']) for row in
                opening[writer_paths['resident-population']]['tables']['city_residents']['rows']}
    # Infrastructure bootstrap can precede entitlement adoption, but cannot
    # replace identities or fabricate resident rows.
    if set(existing) != set(wanted) or any(any(value.get(key) != wanted[identifier].get(key)
            for key in ('device_id', 'citizen_id', 'supi', 'network_scope', 'credential_group'))
            for identifier, value in existing.items()):
        raise EvidenceConflict('Enrollment cannot change resident identities')
    report = dict(status='enrollment-validated', nativeActions=0, journalWrites=False,
                  applied=False, globallyAtomic=False, completed=[], backupDirectory=None)
    configuration_guard()
    if not apply:
        return report
    def check():
        configuration_guard()
        if private_document(host_reference['path'])[0] != policy or private_document(old_ref['path'])[0] != old:
            raise EvidenceConflict('Enrollment policies changed')
        if any(journal_preparation_census(path)['summary'] != opening[path]['summary'] for path in paths):
            raise EvidenceUnavailable('Enrollment journal cut changed')
    class EnrollmentGate(HostAdmissionGate):
        def _policy(self):
            check()
            for path, marker in markers.items():
                if private_document(marker)[0] not in (opening_markers[path], host_reference):
                    raise EvidenceUnavailable('Enrollment marker changed')
            return policy
    gate = EnrollmentGate(host_reference['path'])
    with gate.enter(), controller_fence(Path(writer_paths['runtime-generations'])):
        check()
        # A racing successful migrator must not be silently repeated.
        if any(private_document(marker)[0] != opening_markers[path] for path, marker in markers.items()):
            raise EvidenceUnavailable('Enrollment changed while waiting for writers')
        backup = Path(tempfile.mkdtemp(prefix='enrollment-backup-', dir=Path(host_reference['path']).parent))
        report['backupDirectory'] = str(backup)
        for index, marker in enumerate(markers.values()):
            create_preparation_file(backup / (str(index) + '.json'), Path(marker).read_bytes())
        report['originalMarkers'] = {str(index) + '.json': marker for index, marker in enumerate(markers.values())}
        create_preparation_file(backup / 'transition.json', json.dumps(dict(
            previousPolicy=old_ref, currentPolicy=host_reference,
            originalMarkers=report['originalMarkers'],
            journalCut={path: opening[path]['summary'] for path in paths}), sort_keys=True).encode())
        if os.name != 'nt':
            for directory in (backup, backup.parent):
                descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
        # All original bytes are durable before the first marker replacement.
        replacement = json.dumps(host_reference, sort_keys=True).encode()
        for index, (path, marker) in enumerate(markers.items()):
            check()
            staged = backup / ('new-' + str(index) + '.json')
            create_preparation_file(staged, replacement)
            os.replace(staged, marker)
            if os.name != 'nt':
                descriptor = os.open(Path(marker).parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
            report['completed'].append(marker)
        HostAdmissionGate(**host_reference)._policy()
        report.update(status='enrollment-migrated', applied=True)
        create_preparation_file(backup / 'receipt.json', json.dumps(report, sort_keys=True).encode())
        if os.name != 'nt':
            descriptor = os.open(backup, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
    return report

def initialize_prepared_journal(role, path, upf, *, initialize_generations):
    """Existing schema owners execute their own additive migrations."""
    if role == 'intents':
        from backend.onprem.storage.intents.repository import IntentRepository
        from backend.onprem.storage.city.allocation_repository import CityAllocationRepository
        IntentRepository(path).initialize()
        CityAllocationRepository(path).initialize()
    elif role == 'residents':
        from backend.onprem.storage.city.residents import ResidentPopulationRepository
        ResidentPopulationRepository(path)
    elif role == 'generations':
        initialize_generations(path)
    elif role == 'applications':
        from backend.onprem.storage.intents.applications import ApplicationCommandJournal
        ApplicationCommandJournal(path)
    elif role == 'upf':
        from backend.onprem.storage.journals.native import UpfJournal
        targets = {v['pod']['metadata']['name'] for v in upf['templates'].values()} | set(upf.get('existing_targets', {}))
        UpfJournal(path, targets)
    elif role == 'routes':
        from backend.onprem.storage.intents.applications import ServiceRouteJournal, SessionRebuildJournal
        routes = ServiceRouteJournal(path)
        routes.initialize_flows()
        SessionRebuildJournal(routes)
