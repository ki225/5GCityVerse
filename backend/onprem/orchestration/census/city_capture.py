"""Assemble and close one city census capture from native evidence."""
from __future__ import annotations
from backend.onprem.runtime.sources.capture_timing import timed_capture_call as _timed_capture_call
from copy import deepcopy
from backend.onprem.core.errors import EvidenceUnavailable
import msgspec
from backend.onprem.domain.city.observations import CitySnapshot, snapshot_issues
from backend.onprem.domain.city.evidence import Evidence


def _finish_city_capture(
    timing, frame_data, authority_reader, before, capture_fence_failed, problem, owned_scope,
    application_scope, session_domain, unknown_ues, current_operation, app_current,
    bootstrap_native_window, journal_pairs, failure, collector_reuse, capture_sink,
    population_frame, application_receipt, projection, qualified_flow_routes,
    qualified_workload_rows):
    try:
        after = deepcopy(_timed_capture_call('authority_closing', authority_reader))
        if before != after:
            capture_fence_failed = True
            if session_domain or current_operation is not None:
                raise EvidenceUnavailable('commission/population/ownership revision changed during capture')
            problem('authority', 'commission/population/ownership revision changed during capture')
        if owned_scope is not None and owned_scope != application_scope():
            capture_fence_failed = True
            if session_domain or current_operation is not None:
                raise EvidenceUnavailable('application ownership changed during capture')
            problem('authority', 'application ownership changed during capture')
    except Exception as error:
        capture_fence_failed = True
        failure('authority', error)
    if timing.monotonic() >= timing.deadline or timing.clock() >= timing.expires:
        capture_fence_failed = True
        problem('evidence', 'capture deadline exceeded')
    if capture_fence_failed and session_domain:
        raise EvidenceUnavailable('Current session inventory or journal closure failed')
    if capture_fence_failed:
        # Retain receipts for diagnosis, but never expose stale child facts
        # as individually complete after their enclosing authority changed.
        for field in ('nf_instances', 'gnb_instances', 'ngap_associations', 'sessions', 'flows',
                      'nf_capabilities', 'pfcp_associations', 'connectivity',
                      'host', 'resource_census', 'application_census', 'lifecycle_authority_pins',
                      'scenario_definition_pins', 'startup_censuses', 'reuse_qualifications',
                      'access_qualifications', 'access_transitions'):
            frame_data.values[field] = None
        frame_data.values['ues'] = unknown_ues
    oldest = min([timing.utc(timing.started), *(r.observed_at for r in frame_data.receipts), *(w[0] for w in frame_data.source_windows)])
    earliest_expiry = min([timing.utc(timing.expires), *(r.valid_until for r in frame_data.receipts if r.valid_until is not None),
                           *(w[1] for w in frame_data.source_windows if w[1] is not None)])
    evidence = Evidence('commissioned-city-capture', oldest, earliest_expiry, frame_data.revision, 'city',
        'partial' if frame_data.issues else 'complete', tuple(ref for r in frame_data.receipts for ref in r.evidence_refs))
    result = CitySnapshot(frame_data.city_id, frame_data.config, frame_data.revision, 'city', evidence,
        collection_receipts=tuple(frame_data.receipts), collection_issues=tuple(frame_data.issues), **frame_data.values)
    whole_city = (current_operation is not None and not current_operation.session_domain
                  and current_operation.handle is not None)
    # Missing required domains or conflicting joins must also downgrade the
    # enclosing capture, not merely leave an optimistic complete flag.
    def terminal(snapshot):
        validation=snapshot_issues(snapshot,timing.utc(timing.clock()))
        if validation and snapshot.evidence.completeness=='complete':
            return msgspec.structs.replace(snapshot,
                evidence=msgspec.structs.replace(snapshot.evidence,completeness='partial'),
                collection_issues=validation)
        return snapshot
    app_closing_check = None
    if (app_current is not None and not frame_data.issues and not capture_fence_failed):
        try:
            if current_operation is not None:
                qualification = bootstrap_native_window._close_application_sources(
                    before=before, after=after, journal_pairs=journal_pairs)
                app_closing_check = qualification.closing_check
            else:
                handle = bootstrap_native_window.closed_application_capture(result,
                    before=before, after=after, journal_pairs=journal_pairs)
                with handle:
                    result = terminal(handle.snapshot)
        except Exception as error:
            failure('application_census',error)
            result=msgspec.structs.replace(result,
                evidence=msgspec.structs.replace(result.evidence,completeness='partial'),
                collection_issues=tuple(frame_data.issues))
    if whole_city and not frame_data.issues:
        # The application witness covers only its own census. Validate the
        # full snapshot in the enclosing session operation's scope.
        handle = current_operation.handle.with_snapshot(result,
            run_identity=current_operation.run_identity, collector_reuse=collector_reuse,
            closing_check=app_closing_check)
        current_operation.bind(handle)
        result = terminal(handle.snapshot)
    elif app_current is None or frame_data.issues or capture_fence_failed:
        result=terminal(result)
    if capture_sink is not None:
        # Trusted read-only adapter can derive bootstrap status from this
        # exact fenced frame; a failed city capture cannot become readiness.
        capture_sink(snapshot=result, population_frame=population_frame,
                     application_receipt=application_receipt, projection=projection,
                     **({'qualified_flow_routes':qualified_flow_routes} if qualified_flow_routes else {}),
                     **({'qualified_workload_rows':qualified_workload_rows} if qualified_workload_rows else {}))
    return result

from dataclasses import dataclass
from typing import Callable
from contextvars import ContextVar


_CURRENT_CITY_CAPTURE = ContextVar('current-city-collector-operation', default=None)


class _CurrentCityCaptureOperation:
    """One collector call's private read lifecycle, never a configuration flag."""
    def __init__(self, *, session_domain=False):
        self.run_identity, self.handle, self.scope = object(), None, None
        self.session_domain = session_domain

    def bind(self, handle):
        from backend.onprem.domain.city.evidence import current_capture_scope
        handle.assert_current(run_identity=self.run_identity)
        if self.scope is not None:
            self.scope.__exit__(None, None, None)
        self.handle = handle
        self.scope = current_capture_scope(handle, run_identity=self.run_identity)
        self.scope.__enter__()

    def reset(self):
        if self.scope is not None:
            self.scope.__exit__(None, None, None)
            self.scope = None


@dataclass(frozen=True)
class CaptureTiming:
    """Clocks and cutoffs fixed when the commissioned capture opens."""
    clock: Callable
    monotonic: Callable
    utc: Callable
    started: float
    expires: float
    deadline: float


@dataclass(frozen=True)
class CaptureFrame:
    """Snapshot identity and the evidence collections shared by capture stages."""
    city_id: str
    config: str
    revision: str
    values: dict
    receipts: list
    issues: list
    source_windows: list

from backend.onprem.core.errors import EvidenceIntegrityFault
from backend.onprem.domain.city.observations import CollectionReceipt
import hashlib


def _read_opening_authority(
    timing, authority_reader, commission, lifecycle_reader, lifecycle_cut, failure):
    if not callable(authority_reader):
        raise EvidenceIntegrityFault('City capture authority is not commissioned')
    before = deepcopy(_timed_capture_call('authority_opening', authority_reader))
    if before is None:
        raise EvidenceUnavailable('City capture authority is unavailable')

    if lifecycle_reader is not None:
        try:
            from backend.onprem.storage.scenario.lifecycle_reader import ScenarioLifecycleReader
            if type(lifecycle_reader) is not ScenarioLifecycleReader or timing.monotonic() >= timing.deadline:
                raise EvidenceUnavailable('Exact lifecycle capture adapter unavailable')
            lifecycle_cut = _timed_capture_call('lifecycle_opening', lifecycle_reader.capture_cut, commission.city, deadline_at=timing.utc(timing.expires))
        except Exception as error:
            failure('lifecycle_authority_pins', error)
    return before, lifecycle_cut


def _classify_opening_inventory(
    frame_data, manifest_binding, opening_inventory, dynamic_authority, journal_sources,
    commission, bootstrap_parent_bindings, bootstrap_claims, required_journals, read_journal,
    projection, journal_receipt, journal_openings, read_bootstrap_claims, project_instances,
    accounting_policy, admission_profile, logger, failure):
    # Classify the newly acquired inventory before collecting UE processes.
    # The two reads share their native opening and the final independent close.
    if manifest_binding is not None and opening_inventory is not None:
        try:
            mapping_options = {}
            if dynamic_authority is not None and journal_sources is None:
                raise EvidenceIntegrityFault('Dynamic NF deployment journal not commissioned')
            if bootstrap_parent_bindings is not None:
                if journal_sources is None or bootstrap_claims is None:
                    raise EvidenceUnavailable('Bootstrap identity requires the complete deployment journal')
            if journal_sources is not None:
                # Retained static Pods may have exact committed resize
                # claims too. The initial classifier needs the same native
                # resource overlay authority as the final capacity pass.
                interim = {}
                for name in sorted(required_journals):
                    closing = read_journal(journal_sources[name], 'journal_projection.' + name)
                    journal_receipt(name, 'projection', closing)
                    interim[name] = dict(opening=journal_openings[name], closing=closing)
                if (bootstrap_parent_bindings is not None
                        and read_bootstrap_claims(interim['city-allocations']['closing']) != bootstrap_claims):
                    raise EvidenceUnavailable('Bootstrap identity ownership changed before projection')
                mapping_options.update(journal_receipts=interim, ledger_receipt=interim['city-allocations'])
                if dynamic_authority is not None:
                    # The dynamic projection uses the same post-inventory
                    # journal pair as the commissioned resource projection.
                    mapping_options.update(dynamic_authority=dynamic_authority,
                                           dynamic_journal_receipt=interim['upf-journal'])
            projection = _timed_capture_call('instance_projection', project_instances, commission, opening_inventory, frame_data.revision,
                manifest_binding=manifest_binding, accounting_policy=accounting_policy,
                admission_profile=admission_profile, bootstrap_parent_bindings=bootstrap_parent_bindings,
                **({'bootstrap_deployment_claims': bootstrap_claims}
                   if bootstrap_parent_bindings is not None else {}),
                **mapping_options)
            if projection['issues']:
                logger.warning('Native workload projection incomplete issueCodes=%s',
                               projection['issues'])
            for field in ('nf_instances', 'gnb_instances'):
                frame_data.values[field] = projection[field]
        except Exception as error:
            failure('nf_instances', error)
    return projection


def _close_native_inventory(
    timing, frame_data, inventory, opening_inventory, bootstrap_native_window, commission,
    manifest_binding, dynamic_authority, population_owner_checks, canonical, capture_fence_failed,
    failure):
    # Close every native read before closing pending writer journals. A
    # reservation written during this final native read must be detected by
    # the subsequent journal fence, not hidden behind an earlier ledger cut.
    closing_inventory = None
    if opening_inventory is not None:
        try:
            if timing.monotonic() >= timing.deadline:
                raise TimeoutError()
            closing = (_timed_capture_call('inventory_closing', bootstrap_native_window.close, commission, inventory)
                if bootstrap_native_window is not None else _timed_capture_call('inventory_closing', inventory.collect_census, deadline_at=timing.utc(timing.expires),
                **({'include_owners': True} if manifest_binding is not None else {}),
                **({'include_configmaps': True} if dynamic_authority is not None else {})))
            from backend.onprem.domain.evidence.native_census import _census_row_facts
            fields = ('scope', 'pods', 'hostPods', 'commissionedTargets', 'targetBindings',
                      'controllers', 'replicaSets', 'configmaps', 'configmapsComplete')
            if (closing.get('complete') is not True
                    or [_census_row_facts(row) for row in opening_inventory['nodes']]
                        != [_census_row_facts(row) for row in closing['nodes']]
                    or any(opening_inventory.get(key) != closing.get(key) for key in fields)):
                raise EvidenceUnavailable('Native inventory changed across city capture')
            for check_owner in population_owner_checks:
                check_owner(closing)
            encoded = canonical(closing)
            ref = 'sha256:' + hashlib.sha256(encoded.encode()).hexdigest()
            frame_data.receipts.append(CollectionReceipt('kubernetes-city-closing-census', ref, 'city',
                timing.utc(timing.started), timing.utc(timing.expires), 'complete', (ref,), encoded))
            closing_inventory = closing
        except Exception as error:
            capture_fence_failed = True
            failure('nativeInventory', error)
    return closing_inventory, capture_fence_failed

from backend.onprem.core.errors import EvidenceConflict
import json


def _accept_native_bundle(
    timing, frame_data, fragment, fields):
    if type(fragment) is not CitySnapshot:
        raise EvidenceIntegrityFault('Typed native fact bundle required')
    if ((fragment.city_id, fragment.config_revision, fragment.snapshot_revision, fragment.scope)
            != (frame_data.city_id, frame_data.config, frame_data.revision, 'city')
            or fragment.evidence.revision != frame_data.revision or fragment.evidence.scope != 'city'
            or fragment.evidence.freshness(timing.utc(timing.clock())) != 'fresh'
            or not fragment.collection_receipts):
        raise EvidenceConflict('Native fact bundle authority differs')
    for receipt in fragment.collection_receipts:
        proof = Evidence(receipt.source, receipt.observed_at, receipt.valid_until,
            receipt.source_revision, receipt.scope, receipt.completeness, receipt.evidence_refs)
        from backend.onprem.domain.city.observations import current_receipt_problem
        current_problem = current_receipt_problem(receipt, timing.utc(timing.clock())) if receipt.valid_until is None else None
        if ((current_problem is not None if receipt.valid_until is None else proof.freshness(timing.utc(timing.clock())) != 'fresh')
                or not receipt.payload_json):
            raise EvidenceUnavailable('Native fact bundle source expired')
        json.loads(receipt.payload_json)
    frame_data.receipts.extend(fragment.collection_receipts)
    frame_data.issues.extend(fragment.collection_issues)
    frame_data.source_windows.append((fragment.evidence.observed_at, fragment.evidence.valid_until))
    for field in fields:
        value = getattr(fragment, field)
        # Preserve partial positive rows; absence requires a complete
        # domain and receipt, not just an empty list from a failed read.
        domain_issues = [i for i in fragment.collection_issues
                         if i.field_path in ('$.' + field, '$.evidence')]
        if value is not None and (value != () or (not domain_issues
                and fragment.evidence.completeness == 'complete'
                and all(r.completeness == 'complete' for r in fragment.collection_receipts))):
            frame_data.values[field] = value


def _merge_session_instances(
    timing, frame_data, session_snapshot, capture_fence_failed, problem):

    # Merge protocol state only after final inventory/accounting reassembly.
    # Native inventory remains the authority for placement, resources and
    # physical incarnation; protocol readers cannot replace those identities.
    if session_snapshot is not None and not capture_fence_failed:
        for field in ('nf_instances', 'gnb_instances'):
            observed, enriched = frame_data.values.get(field), getattr(session_snapshot, field)
            if observed is None or enriched is None:
                continue
            by_id = {row.instance_id: row for row in enriched}
            merged = []
            for row in observed:
                update = by_id.get(row.instance_id)
                if update is not None and update.evidence.source == 'native-candidate-observation/v1':
                    physical = msgspec.structs.replace(update, state=row.state, evidence=row.evidence)
                    if physical != row or update.evidence.revision != frame_data.revision or update.evidence.freshness(timing.utc(timing.clock())) != 'fresh':
                        capture_fence_failed = True
                        problem(field, 'Candidate protocol source differs from final physical incarnation')
                    else:
                        row = update
                merged.append(row)
            frame_data.values[field] = tuple(merged)
    return capture_fence_failed


def _read_fact_fragments(
    timing, frame_data, fact_readers, failure):
    # The existing protocol/path/accounting readers can contribute only
    # their exact declared domain; they cannot overwrite enclosing authority.
    allowed = set(CitySnapshot.__struct_fields__) - {
        'city_id', 'config_revision', 'snapshot_revision', 'scope', 'evidence',
        'collection_receipts', 'collection_issues', 'lifecycle_authority_pins',
        'scenario_definition_pins'}
    for field, reader in dict(fact_readers or {}).items():
        if field not in allowed or not callable(reader):
            raise ValueError('Unsupported city observation fact reader')
        if field in frame_data.values and field not in {'ues', 'sessions'}:
            raise ValueError('Concrete native fact domain cannot be overwritten')
        try:
            if timing.monotonic() >= timing.deadline:
                raise TimeoutError()
            fragment = reader(snapshot_revision=frame_data.revision, deadline_at=timing.utc(timing.expires))
            if type(fragment) is not CitySnapshot:
                raise ValueError('Typed CitySnapshot fragment required')
            fragment = msgspec.convert(msgspec.to_builtins(fragment), type=CitySnapshot, strict=True)
            if ((fragment.city_id, fragment.config_revision, fragment.snapshot_revision, fragment.scope)
                    != (frame_data.city_id, frame_data.config, frame_data.revision, 'city')
                    or fragment.evidence.revision != frame_data.revision or fragment.evidence.scope != 'city'
                    or fragment.evidence.freshness(timing.utc(timing.clock())) != 'fresh'
                    or fragment.evidence.completeness != 'complete'
                    or fragment.collection_issues):
                raise EvidenceConflict('Fact capture authority or evidence differs')
            if not fragment.collection_receipts:
                raise EvidenceIntegrityFault('Native fact provenance receipt required')
            for receipt in fragment.collection_receipts:
                proof = Evidence(receipt.source, receipt.observed_at, receipt.valid_until,
                    receipt.source_revision, receipt.scope, receipt.completeness, receipt.evidence_refs)
                if (proof.freshness(timing.utc(timing.clock())) != 'fresh' or receipt.completeness != 'complete'
                        or not receipt.scope or not receipt.payload_json):
                    raise EvidenceIntegrityFault('Native fact source receipt invalid')
                json.loads(receipt.payload_json)
            value = getattr(fragment, field)
            if value is None:
                raise EvidenceUnavailable('Fact census unavailable')
            frame_data.receipts.extend(fragment.collection_receipts)
            frame_data.source_windows.append((fragment.evidence.observed_at, fragment.evidence.valid_until))
            frame_data.values[field] = value
        except Exception as error:
            failure(field, error)

from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope


def _read_flow_source(
    timing, frame_data, flow_reader, scoped_paths, session_snapshot, application_receipt,
    instance_snapshot, population_frame, current_operation, qualified_flow_routes, accept_bundle,
    failure):
    endpoint_records = ()
    if flow_reader is not None:
        try:
            if application_receipt is None or timing.monotonic() >= timing.deadline:
                raise EvidenceIntegrityFault('Shared native application capture required')
            with deadline_scope(NativeDeadline.at(timing.expires, clock=timing.clock, monotonic=timing.monotonic)):
                scoped_flow = flow_reader.with_session_reader(scoped_paths) if scoped_paths is not None else flow_reader
                arguments = dict(snapshot_revision=frame_data.revision, deadline_at=timing.utc(timing.expires),
                    application_receipt=application_receipt, instance_snapshot=instance_snapshot(),
                    population_frame=population_frame, session_snapshot=session_snapshot)
                if current_operation is not None:
                    handle = _timed_capture_call('flow', scoped_flow.capture_current, session_capture=current_operation.handle,
                        run_identity=current_operation.run_identity, qualified_routes=qualified_flow_routes, **arguments)
                    prior = current_operation.handle.snapshot.collection_receipts
                    frame_data.receipts[:] = [r for r in frame_data.receipts if r not in prior]
                    current_operation.bind(handle)
                    flow_snapshot = handle.snapshot
                    session_snapshot = handle.snapshot
                    for name in ('sessions', 'nf_instances', 'gnb_instances', 'nf_capabilities',
                                 'pfcp_associations', 'connectivity'):
                        if getattr(handle.snapshot, name) is not None:
                            frame_data.values[name] = getattr(handle.snapshot, name)
                else:
                    flow_snapshot = _timed_capture_call('flow', scoped_flow.capture, **arguments)
            accept_bundle(flow_snapshot, ('flows',))
            endpoint_records = tuple(endpoint for r in flow_snapshot.collection_receipts
                if r.source == 'native-flow-binding-census'
                for endpoint in json.loads(r.payload_json).get('endpoints', ()))
        except Exception as error:
            failure('flows', error)
    return endpoint_records, session_snapshot

def _record_application_receipt(
    timing, frame_data, application_receipt, canonical, problem):
    # Whole journals are private join inputs, not public snapshot
    # payloads (they may include request/results or credentials).
    public_receipt = {key: application_receipt[key] for key in (
        'schemaVersion', 'complete', 'nativeComplete', 'namespace', 'revision',
        'observedAt', 'expiresAt', 'evidenceRef', 'activeJobs', 'inflightJobs',
        'activeConsumers', 'applicationServers', 'undeclaredWorkloads',
        'members', 'nativeReceipts', 'journalRevision', 'reasons') if key in application_receipt}
    encoded = canonical(public_receipt)
    frame_data.receipts.append(CollectionReceipt('native-application-census',
        application_receipt['revision'], 'city', timing.utc(application_receipt['observedAt']),
        None if application_receipt['expiresAt'] is None else timing.utc(application_receipt['expiresAt']),
        'complete' if application_receipt.get('nativeComplete') is True else 'partial',
        (application_receipt['evidenceRef'],), encoded))
    if (application_receipt.get('complete') is True
            and application_receipt.get('nativeComplete') is True
            and all(type(application_receipt.get(k)) is int and application_receipt[k] == 0
                for k in ('activeJobs', 'inflightJobs', 'activeConsumers',
                          'applicationServers', 'undeclaredWorkloads'))):
        frame_data.values['flows'] = ()
    elif application_receipt.get('nativeComplete') is not True:
        problem('application_census', 'full native application census unavailable')


def _project_application_census(
    frame_data, application_receipt, application_reader, endpoint_records,
    application_profile_bindings, app_current, inventory, opening_inventory, commission,
    projection, problem, failure):
    if application_receipt is not None:
        try:
            frame_data.values['application_census'] = application_reader.application_facts(application_receipt,
                endpoint_records=endpoint_records, profile_bindings=(application_profile_bindings(application_receipt)
                    if callable(application_profile_bindings) else application_profile_bindings or {}),
                **({'current_capture':app_current} if app_current is not None else {}))
            # Placement comes from native site labels plus the explicitly
            # pinned single physical backing, never from a Node name used
            # as a virtual host/site ID. Requests are scheduler accounting.
            from backend.onprem.domain.capacity.pod_requests import pod_requests
            apps = frame_data.values['application_census']
            projected_apps = []
            backing = tuple(getattr(getattr(inventory, 'policy', None), 'backing', ()))
            nodes = {n['uid']: n for n in opening_inventory.get('nodes', ())}
            pods = {p['uid']: p for p in opening_inventory.get('pods', ())}
            central = commission.city.definition.bootstrap.central_site_id
            for app in apps.instances or ():
                if (len(app.pod_uids) == 1 and len(backing) == 1 and app.owner_ref
                        and backing[0]['backing_uid'] in nodes):
                    pod = pods.get(app.pod_uids[0])
                    labels = pod['role_labels'] if pod else {}
                    sites = {labels[k] for k in ('cityverse.io/site', 'cityverse.io/compute-site-id') if k in labels}
                    placement = (projection or {}).get('classification', {}).get(app.pod_uids[0], {})
                    pinned_site = (placement.get('category') == 'application'
                        and placement.get('deployment_claim_id') and placement.get('site_id') == central
                        and placement.get('instance_id') == app.instance_id and placement.get('owner_id') == app.owner_ref)
                    if (pod and (sites == {central} or not sites and pinned_site)
                            and pod['node_name'] == nodes[backing[0]['backing_uid']]['name']):
                        app = msgspec.structs.replace(app, site_ref=central,
                            host_ref=commission.city.definition.deployment.host_ref,
                            accounting_owner_id=app.owner_ref, resources=pod_requests(pod))
                projected_apps.append(app)
            if apps.instances is not None:
                frame_data.values['application_census'] = msgspec.structs.replace(apps, instances=tuple(projected_apps))
            if apps.evidence.completeness != 'complete':
                problem('application_census', 'application domains remain partially observed')
        except Exception as error:
            failure('application_census', error)

from backend.onprem.domain.city.observations import UeObservation


def _project_population_evidence(
    timing, frame_data, frame, expected, population_projection_until, native_gnbs, problem):
    rows = {row.proof.supi: row for row in frame.evidence}
    if len(rows) != len(frame.evidence) or not set(rows) <= set(expected):
        raise EvidenceIntegrityFault('Population evidence identity mismatch')
    states = {row.supi: row for row in frame.states}
    classified_supis = {frame.focused_supi} if frame.focused_supi is not None else set(expected)
    if (len(states) != len(frame.states) or not set(states) <= set(expected)
            or states and set(states) != classified_supis
            or frame.focused_supi is not None and not set(rows) <= classified_supis):
        raise EvidenceIntegrityFault('Population state census identity mismatch')
    observed = []
    for supi, ue_id in expected.items():
        row = rows.get(supi)
        state = states.get(supi)
        classified = (state is not None and state.state in {'absent', 'pending', 'failed'}
                      and bool(state.evidence_ref))
        proof = Evidence('native-population', timing.utc(frame.observed_at), timing.utc(population_projection_until),
            frame_data.revision, 'ue:' + ue_id, 'complete' if row is not None or classified else 'missing',
            (row.evidence_ref,) if row else (state.evidence_ref,) if classified else ())
        # Native gNB identities are not CityModel instance IDs. A
        # commissioned fact reader must supply that relationship.
        observed.append(UeObservation(ue_id, None, None,
            'registered' if row else 'deregistered' if classified and state.state == 'absent' else 'unknown',
            state.connection_state if row and state is not None else 'connected' if row else 'unknown', None, proof))
        if row:
            native_gnbs[ue_id] = row.serving_gnb_id
    frame_data.values['ues'] = tuple(observed)
    if frame.complete is True and type(frame.total_smf_contexts) is int and frame.total_smf_contexts == 0:
        frame_data.values['sessions'] = ()
    if not frame.complete:
        problem('ues', 'native population frame incomplete; missing UEs remain unknown')


def _join_ngap_associations(
    timing, frame_data, population_frame, canonical, failure):
    # The dynamically resolved native producer is enclosed by this same
    # claim/owner cut. Join both endpoints, never an app-label registry.
    if population_frame is not None and getattr(population_frame, 'ran_readout', None) is not None:
        try:
            from backend.onprem.domain.city.observations import NgapAssociation
            def join_association(proof):
                gnbs = [g for g in frame_data.values.get('gnb_instances', ()) or ()
                        if g.pod_uids == (proof['gnbIdentity'][0],)]
                amfs = [n for n in frame_data.values.get('nf_instances', ()) or ()
                        if n.nf_type == 'AMF' and n.pod_uids == (proof['amfIdentity'][0],)]
                if (proof['source'] != 'commissioned-native-ngap/v1' or len(gnbs) != 1 or len(amfs) != 1
                        or proof['peer']['sctpEstablished'] is not True):
                    raise EvidenceUnavailable('Closed native NGAP endpoint mapping differs')
                for role in ('gnb', 'amf'):
                    source_rows = [r for r in population_frame.source_receipts
                        if r.target_id == proof[role + 'Target']]
                    if (not source_rows or any(r.pod_identity != proof[role + 'Identity']
                            for r in source_rows)):
                        raise EvidenceUnavailable('Closed native NGAP process or container changed')
                    process_source = ('free-ran-ue:api/gnb/info' if role == 'gnb'
                                      else 'free5gc-v4.2.2:registered-ue-context')
                    phase_rows = [r for r in source_rows if r.source == 'bootstrap-phase-native:'+role]
                    if phase_rows:
                        # A cold phase reads only the atomic membership API.
                        # Its BootEpoch is not an OS process incarnation. Join
                        # the independently emitted opening/closing process
                        # probes; never rename the membership receipt.
                        if len(phase_rows) != 2:
                            raise EvidenceUnavailable('Closed phase NGAP membership pair unavailable')
                        process_source = 'bootstrap-phase-native-process:'+role
                    process_rows = [r for r in source_rows if r.source == process_source]
                    if ((phase_rows and len(process_rows) != 2) or not process_rows
                            or any(r.process_incarnation != proof[role + 'Process']
                                               for r in process_rows)):
                        raise EvidenceUnavailable('Closed native NGAP process changed')
                ref = 'sha256:' + hashlib.sha256(canonical(proof).encode()).hexdigest()
                peer = proof['peer']
                evidence = Evidence(proof['source'], timing.utc(proof['observedAt']), timing.utc(timing.expires), frame_data.revision,
                    'city', 'complete', (ref,))
                association = NgapAssociation(gnbs[0].instance_id, amfs[0].instance_id,
                    gnbs[0].incarnation, amfs[0].incarnation, proof['gnbIdentity'][0], proof['amfIdentity'][0],
                    peer['gnbAddress'], peer['address'], peer['gnbPort'], peer['port'], evidence)
                receipt = CollectionReceipt(proof['source'], frame_data.revision, 'city', timing.utc(proof['observedAt']),
                    timing.utc(timing.expires), 'complete', (ref,), canonical(proof))
                return association, receipt
            proofs = (population_frame.ran_readout, *getattr(population_frame, 'additional_ran_readouts', ()))
            joined = [join_association(proof) for proof in proofs]
            frame_data.values['ngap_associations'] = tuple(association for association, _ in joined)
            frame_data.receipts.extend(receipt for _, receipt in joined)
        except Exception as error:
            failure('ngap_associations', error)


def _resolve_serving_gnbs(
    frame_data, native_gnbs, population_frame, problem):
    # Resolve native gNB identity only through observed, commissioned RAN
    # instances. Geography or the selected bootstrap gNB is not proof.
    resolved_ues = []
    for ue in frame_data.values['ues']:
        native_id = native_gnbs.get(ue.ue_id)
        if native_id is not None and ue.serving_gnb_instance_id is None:
            source_uids = {r.pod_identity[0] for r in population_frame.source_receipts
                if r.target_id == native_id} if population_frame is not None else set()
            matches = [g for g in frame_data.values.get('gnb_instances', ()) or ()
                       if g.evidence.completeness == 'complete' and len(source_uids) == 1
                       and source_uids <= set(g.pod_uids)]
            if len(matches) == 1:
                ue = msgspec.structs.replace(ue, serving_gnb_instance_id=matches[0].instance_id)
            else:
                problem('ues', 'native gNB to city instance relationship unresolved')
        resolved_ues.append(ue)
    frame_data.values['ues'] = tuple(resolved_ues)

def _close_capacity_journals(
    journal_sources, required_journals, read_journal, journal_receipt, failure, journal_pairs,
    journal_openings, capacity_repository):
    if journal_sources is not None:
        from concurrent.futures import ThreadPoolExecutor
        from contextvars import copy_context
        with ThreadPoolExecutor(max_workers=len(required_journals)) as readers:
            reads = {name: readers.submit(copy_context().run, read_journal,
                        journal_sources[name], 'journal_closing.' + name)
                     for name in sorted(required_journals)}
            for name, result in reads.items():
                try:
                    closing = result.result()
                    journal_receipt(name, 'closing', closing)
                except Exception as error:
                    closing = None
                    failure('resource_census', error)
                journal_pairs[name] = {'opening': journal_openings[name], 'closing': closing}
        closing_ledger = journal_pairs['city-allocations']['closing']
    else:
        closing_ledger = (read_journal(capacity_repository)
                          if capacity_repository is not None else None)
    return closing_ledger
