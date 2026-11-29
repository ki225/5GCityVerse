"""Collect native census observations for the commissioned sources."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.orchestration.census.city_capture import _read_flow_source
from backend.onprem.orchestration.census.city_capture import _close_capacity_journals
from backend.onprem.orchestration.census.city_capture import _finish_city_capture
from backend.onprem.orchestration.census.city_capture import CaptureFrame, CaptureTiming
from copy import deepcopy
from backend.onprem.runtime.sources.capture_timing import (
    capture_phase as _capture_phase,
    timed_capture_call as _timed_capture_call,
    timing_error_type as _timing_error_type,
)
from backend.onprem.runtime.resources.bootstrap_window import BootstrapNativeWindow
import json
import logging
import os
import subprocess
import time
import uuid
from threading import Lock
from backend.onprem.runtime.sources.ueransim import TunProber
from backend.onprem.runtime.sources.kubernetes import KubernetesPodRead
from backend.onprem.runtime.sources.free_ran import FreeRanTunProber
from backend.onprem.runtime.sources.cri import configured_ue_read_transport
from backend.onprem.orchestration.census.city_capture import (
    _CURRENT_CITY_CAPTURE,
    _CurrentCityCaptureOperation,
)
from backend.onprem.orchestration.census.capture_lifecycle import fresh_application_census


from backend.onprem.orchestration.census.native_session_observation import _NativeSessionObservationMixin
from backend.onprem.orchestration.census.native_session_observation import logger


from backend.onprem.orchestration.census.city_capture import (
    _read_opening_authority,
    _classify_opening_inventory,
    _close_native_inventory,
)
from backend.onprem.orchestration.census.city_capture import (
    _project_population_evidence,
    _join_ngap_associations,
    _resolve_serving_gnbs,
)
from backend.onprem.orchestration.census.city_capture import (
    _record_application_receipt,
    _project_application_census,
)
from backend.onprem.orchestration.census.city_capture import (
    _accept_native_bundle,
    _merge_session_instances,
    _read_fact_fragments,
)
from backend.onprem.orchestration.census.capture_lifecycle import (
    _close_lifecycle_authority,
)


class NativeObservation(_NativeSessionObservationMixin):
    from backend.onprem.runtime.sources.upf import read_upf as _upf
    from backend.onprem.runtime.sources.ran import read_gnb as _gnb, read_free_ran_gnb as _gnb_free_ran
    from backend.onprem.runtime.sources.kubernetes import read_collector_pods as _pod_list
    from backend.onprem.runtime.sources.ueransim import read_nas_states as _nas_states
    from backend.onprem.runtime.sources.upf import fetch_upf as _fetch
    _fetch=staticmethod(_fetch)

    @staticmethod
    def capture_city_current(**sources):
        """Return a live handle for same-operation projection/input preparation.

        Callers use ``with ... as handle`` and consume handle.snapshot before
        terminal close/revoke. Returning/decoding that DTO cannot reopen a run.
        The legacy capture_city API and its evidence semantics remain unchanged.
        """
        return NativeObservation._capture_current_domain(session_domain=False, **sources)

    @staticmethod
    def capture_session_current(**sources):
        """System preflight: return the original closed-source session handle.

        A pending listener lease is not an active flow. This port neither
        evaluates flows nor promotes a partial city capture into a complete
        AI input. Whole-city callers must still use capture_city_current.
        """
        return NativeObservation._capture_current_domain(session_domain=True, **sources)

    @staticmethod
    def _capture_current_domain(*, session_domain, **sources):
        if _CURRENT_CITY_CAPTURE.get() is not None:
            raise EvidenceIntegrityFault('Nested current city collection is not supported')
        operation = _CurrentCityCaptureOperation(session_domain=session_domain)
        token = _CURRENT_CITY_CAPTURE.set(operation)
        succeeded = False
        try:
            if session_domain:
                sources = dict(sources, flow_reader=None)
            snapshot = NativeObservation.capture_city(**sources)
            domain = operation.handle.snapshot if operation.handle is not None else None
            if (domain is None or (not session_domain and snapshot != domain)
                    or domain.evidence.completeness != 'complete' or domain.collection_issues):
                logging.getLogger(__name__).warning('native_city_current_refused %s', json.dumps({
                    'sessionOnly':session_domain, 'hasDomain':domain is not None,
                    'issues':[(item.code,item.field_path) for item in snapshot.collection_issues[:16]],
                }))
                raise EvidenceUnavailable('Complete source-closed current city capture required')
            succeeded = True
            return operation.handle
        finally:
            operation.reset()
            _CURRENT_CITY_CAPTURE.reset(token)
            if not succeeded and operation.handle is not None:
                try:
                    operation.handle.close(run_identity=operation.run_identity)
                except Exception:
                    # The original incomplete capture remains the failure; a
                    # terminal source failure must neither mask it nor revive.
                    pass
                finally:
                    operation.handle.revoke()

    @staticmethod
    @_capture_phase('city_capture')
    def capture_city(*, commission, authority_reader, inventory=None,
                     population_reader=None, population_bindings=(), fact_readers=None,
                     manifest_binding=None, accounting_policy=None, admission_profile=None,
                     capacity_repository=None, application_reader=None, application_scope_reader=None,
                     session_reader=None, flow_reader=None, application_profile_bindings=None, capture_sink=None,
                     deadline_monotonic=None, journal_sources=None, dynamic_authority=None,
                     bootstrap_parent_bindings=None, lifecycle_reader=None, bootstrap_native_window=None,
                     clock=None, monotonic=time.monotonic):
        """Capture commissioned facts without constructing a mutation driver.

        Called by the existing background observer, never by a query. Independent
        failures remain visible. Fact readers are trusted composition ports, not
        HTTP input; each returns a typed CitySnapshot fragment for this capture.
        Native clocks are preserved and all reads share one explicit deadline.
        An explicitly commissioned session source may perform bounded background
        IP diagnostics; CityModel query methods never execute those probes.
        """
        from datetime import datetime, timezone
        from dataclasses import asdict
        import hashlib
        import msgspec
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        from backend.onprem.domain.city.definitions import Issue
        from backend.onprem.domain.city.evidence import Evidence
        from backend.onprem.domain.city.observations import (
            CitySnapshot, CollectionReceipt, UeObservation)
        current_operation = _CURRENT_CITY_CAPTURE.get()
        session_domain = current_operation is not None and current_operation.session_domain

        def project_instances(*args, **kwargs):
            scope = getattr(commission, 'resident_projection_scope', None)
            if session_domain and callable(scope):
                # Bracket each independent read-side projection with complete
                # deployment source checks. Every claim and manifest is still
                # independently reconstructed from its own opening/closing rows.
                with scope():
                    return inventory.city_facts(*args, **kwargs)
            return inventory.city_facts(*args, **kwargs)

        # Journal receipts use aware datetime clocks. On Windows time.time()
        # can round a sample a microsecond ahead of datetime.now(), falsely
        # rejecting the very first receipt. Use the same clock representation,
        # without adding freshness tolerance or weakening injected-clock checks.
        if clock is None:
            clock = lambda: datetime.now(timezone.utc).timestamp()
        started = clock()
        budget = commission.observation_operation_timeout_ms / 1000
        opened_monotonic = monotonic()
        if deadline_monotonic is not None:
            import math
            if type(deadline_monotonic) not in (int, float) or not math.isfinite(deadline_monotonic):
                raise EvidenceIntegrityFault('Finite inherited city capture deadline required')
            budget = min(budget, deadline_monotonic - opened_monotonic)
        if budget <= 0:
            raise EvidenceUnavailable('City capture deadline already expired')
        deadline = opened_monotonic + budget
        expires = started + budget
        utc = lambda value: datetime.fromtimestamp(value, timezone.utc)
        if bootstrap_native_window is not None:
            if type(bootstrap_native_window) is not BootstrapNativeWindow:
                raise EvidenceConflict('Exact bootstrap native window required')
            window_cutoff=BootstrapNativeWindow.current_projection_deadline(commission,inventory,
                json.loads(bootstrap_native_window._opening))
            if window_cutoff is None:
                raise EvidenceConflict('Active original bootstrap operation cutoff required')
            # Wall/monotonic clocks are sampled independently. Mapping the
            # inherited deadline again must never extend the original typed
            # operation by even a microsecond; preserve the strict source guard.
            expires=min(expires,window_cutoff.timestamp())
            window_journals = bootstrap_native_window.journal_openings()
            # Preserve the actual earlier shared opening clock. The inherited
            # operation cutoff above is unchanged, never renewed by reuse.
            started = min(iso_datetime(row['observedAt'], normalize_z=False).timestamp()
                          for row in window_journals.values())
        revision = uuid.uuid4().hex
        city_id, config = commission.city.definition.city_id, commission.city.config_revision
        issues, receipts, values, native_gnbs = [], [], {}, {}
        opening_inventory = population_frame = application_receipt = session_snapshot = None
        qualified_workload_rows = []
        qualified_flow_routes = {}
        population_owner_checks = []
        opening_ledger = projection = None
        owned_scope = None
        source_windows = []
        capture_fence_failed = False
        journal_openings, journal_pairs = {}, {}
        bootstrap_claims = None
        lifecycle_cut = None
        collector_reuse = None
        # This is the commissioned writer universe, not a caller-selected policy
        # whitelist. None preserves the older isolated read adapter; formal
        # composition supplies the whole universe, including unavailable readers.
        required_journals = frozenset({'city-allocations', 'application-journal',
            'upf-journal', 'intent-journal', 'resident-population', 'runtime-generations'})
        def problem(field, reason):
            issues.append(Issue('evidence-unavailable', '$.' + field, reason))
        def canonical(value):
            return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
        def failure(field, error):
            # A failed read leaves this frame partial. A terminal refusal keeps its public error code.
            if isinstance(error, (EvidenceConflict, EvidenceIntegrityFault)):
                raise error
            # Native exception messages may contain URLs or credentials.
            import traceback
            logger.warning('City capture source blocked field=%s errorType=%s frames=%s',
                field, type(error).__name__, [(frame.filename, frame.name, frame.lineno)
                    for frame in traceback.extract_tb(error.__traceback__)])
            problem(field, 'source unavailable: ' + _timing_error_type(error))
        def read_journal(reader, stage='journal'):
            if monotonic() >= deadline:
                raise TimeoutError()
            if not callable(getattr(reader, 'capacity_census', None)):
                raise EvidenceIntegrityFault('Pending capacity authority not commissioned')
            return deepcopy(_timed_capture_call(stage, reader.capacity_census, deadline_at=utc(expires)))
        def journal_receipt(name, phase, value):
            from backend.onprem.domain.intents.infrastructure import digest
            if (type(value) is not dict or value.get('source') != name
                    or value.get('schemaVersion') != 'cityverse.capacity-journal-census/v1'
                    or value.get('complete') is not True
                    or value.get('revision') != digest({k: v for k, v in value.items()
                                                        if k not in {'revision', 'observedAt'}})):
                raise EvidenceUnavailable('Complete native capacity journal receipt required')
            observed = iso_datetime(value['observedAt'], normalize_z=False)
            if observed.tzinfo is None or not utc(started) <= observed <= utc(clock()):
                raise EvidenceUnavailable('Capacity journal clock differs from shared capture')
            # The native journals can contain tokens, SUPIs, serialized requests
            # and results. Persist only provenance, never their operational rows.
            public = dict(source=name, phase=phase, revision=value['revision'], complete=True,
                          observedAt=value['observedAt'])
            ref = digest(public)
            receipts.append(CollectionReceipt('capacity-journal:' + name + ':' + phase,
                value['revision'], 'city', observed, utc(expires), 'complete', (ref,), canonical(public)))
        def application_scope():
            capture = getattr(application_scope_reader, 'capture', None)
            if callable(capture):
                return deepcopy(capture(population_frame=population_frame))
            if callable(application_scope_reader):
                return deepcopy(application_scope_reader())
            raise EvidenceIntegrityFault('Durable application scope source not commissioned')
        def read_bootstrap_claims(ledger):
            if (type(ledger) is not dict or ledger.get('complete') is not True
                    or type(ledger.get('deployment_claims')) is not list
                    or not callable(getattr(capacity_repository, 'deployment_claim', None))):
                raise EvidenceUnavailable('Exact bootstrap deployment journal unavailable')
            result = {}
            for declared in ledger['deployment_claims']:
                if monotonic() >= deadline:
                    raise TimeoutError()
                row = capacity_repository.deployment_claim(declared['id'])
                if (row is None or row['id'] in result
                        or (row['revision'],row['status']) != (declared['revision'],declared['status'])):
                    raise EvidenceUnavailable('Bootstrap deployment claim changed during capture')
                result[row['id']] = deepcopy(row)
            return result
        timing = CaptureTiming(clock, monotonic, utc, started, expires, deadline)
        frame_data = CaptureFrame(city_id, config, revision, values, receipts, issues, source_windows)
        before, lifecycle_cut = _read_opening_authority(
            timing, authority_reader, commission, lifecycle_reader, lifecycle_cut, failure)

        if journal_sources is not None:
            if type(journal_sources) is not dict or set(journal_sources) != required_journals:
                raise EvidenceUnavailable('Complete pending writer journal universe required')
            if fact_readers:
                raise EvidenceIntegrityFault('Formal capture cannot append unfenced legacy fact readers')
            for name in sorted(required_journals):
                try:
                    journal_openings[name] = (deepcopy(window_journals[name])
                        if bootstrap_native_window is not None else read_journal(journal_sources[name], 'journal_opening.' + name))
                    journal_receipt(name, 'opening', journal_openings[name])
                except Exception as error:
                    journal_openings[name] = None
                    failure('resource_census', error)
            opening_ledger = journal_openings['city-allocations']
        elif capacity_repository is not None:
            try:
                opening_ledger = _timed_capture_call('journal_opening.city-allocations', capacity_repository.capacity_census, deadline_at=utc(expires))
            except Exception as error:
                failure('resource_census', error)

        if bootstrap_parent_bindings is not None:
            try:
                bootstrap_claims = read_bootstrap_claims(opening_ledger)
            except Exception as error:
                capture_fence_failed = True
                failure('nf_instances', error)

        if inventory is None:
            problem('nativeInventory', 'complete native inventory not commissioned')
        else:
            try:
                if monotonic() >= deadline:
                    raise TimeoutError()
                if bootstrap_native_window is not None and type(bootstrap_native_window) is not BootstrapNativeWindow:
                    raise EvidenceConflict('Exact bootstrap native window required')
                def inventory_opening(retry=False):
                    if bootstrap_native_window is not None:
                        raw = _timed_capture_call('inventory_opening_reuse', bootstrap_native_window.opening,
                            commission, inventory, owners=manifest_binding is not None,
                            configmaps=dynamic_authority is not None)
                    else:
                        raw = _timed_capture_call('inventory_opening_retry' if retry else 'inventory_opening',
                            inventory.collect_census, deadline_at=utc(expires),
                            **({'include_owners': True} if manifest_binding is not None else {}),
                            **({'include_configmaps': True} if dynamic_authority is not None else {}))
                    if (type(raw) is not dict or raw.get('schemaVersion') != 'cityverse.native-city-census/v1'
                            or raw.get('scope', {}).get('namespace') != commission.namespace
                            or raw.get('scope', {}).get('context') != commission.context):
                        raise EvidenceIntegrityFault('Native inventory scope mismatch')
                    return raw

                reopen_inventory = inventory_opening
                raw = inventory_opening()
                # No dependent source has consumed this opening yet. A failed
                # watch cannot anchor a session operation. Obtain at most one
                # independent opening under the original deadline.
                # The application census consumes this same opening and is also
                # read-only, so it gets the identical single bounded re-read.
                if ((session_domain or application_reader is not None)
                        and bootstrap_native_window is None and raw.get('complete') is False
                        and raw.get('reasons') and monotonic() < deadline):
                    from backend.onprem.runtime.resources.native_city_census import _only_watch_fence_unavailable
                    if _only_watch_fence_unavailable(raw):
                        raw = inventory_opening(retry=True)
                encoded = canonical(raw)
                ref = 'sha256:' + hashlib.sha256(encoded.encode()).hexdigest()
                # Request-start time is conservative; storage never renews it.
                receipts.append(CollectionReceipt('kubernetes-city-census', ref, 'city',
                    utc(started), utc(expires), 'complete' if raw.get('complete') is True else 'partial',
                    (ref,), encoded))
                if raw.get('complete') is not True:
                    problem('nativeInventory', 'native inventory incomplete; absence unproven')
                opening_inventory = deepcopy(raw)
            except Exception as error:
                failure('nativeInventory', error)

        projection = _classify_opening_inventory(
            frame_data, manifest_binding, opening_inventory, dynamic_authority, journal_sources,
            commission, bootstrap_parent_bindings, bootstrap_claims, required_journals,
            read_journal, projection, journal_receipt, journal_openings, read_bootstrap_claims,
            project_instances, accounting_policy, admission_profile, logger, failure)

        # A UE exists in the declared population even when all native reads fail.
        unknown = Evidence('native-population-unavailable', utc(started), utc(expires),
                           revision, 'city', 'missing', ())
        values['ues'] = tuple(UeObservation(b.ue_id, None, None, 'unknown', 'unknown', None,
            msgspec.structs.replace(unknown, scope='ue:' + b.ue_id)) for b in commission.bindings)
        unknown_ues = values['ues']
        if population_reader is None:
            problem('ues', 'full native population reader not commissioned')
        else:
            try:
                if monotonic() >= deadline:
                    raise TimeoutError()
                if (population_reader.config.context != commission.context
                        or population_reader.config.namespace != commission.namespace):
                    raise EvidenceIntegrityFault('Population source scope mismatch')
                observe_in_inventory = getattr(population_reader, 'observe_population_in_inventory', None)
                if (callable(observe_in_inventory) and bootstrap_native_window is None and opening_inventory
                        and opening_inventory.get('complete') and opening_inventory.get('ownersComplete')):
                    frame = _timed_capture_call('population', observe_in_inventory, tuple(population_bindings),
                        deadline=deadline, native_opening=opening_inventory, owner_checks=population_owner_checks)
                else:
                    frame = _timed_capture_call('population', population_reader.observe_population,
                                                tuple(population_bindings), deadline=deadline)
                expected = {b.supi: b.ue_id for b in commission.bindings}
                if (len(population_bindings) != len(expected)
                        or {supi for _, supi in population_bindings} != set(expected)
                        or set(frame.bindings) != set(population_bindings)):
                    raise EvidenceConflict('Population binding scope mismatch')
                population_frame = frame
                encoded = canonical(asdict(frame))
                ref = 'sha256:' + hashlib.sha256(encoded.encode()).hexdigest()
                # Projection deadline belongs to this collection operation, not
                # to the age of a native population observation.
                population_projection_until = expires
                receipts.append(CollectionReceipt('native-population', frame.revision, 'city',
                    utc(frame.observed_at), utc(population_projection_until), 'complete' if frame.complete else 'partial',
                    (ref,), encoded))
                _project_population_evidence(
                    timing, frame_data, frame, expected, population_projection_until, native_gnbs,
                    problem)
            except Exception as error:
                failure('ues', error)

        app_current = None
        if application_reader is not None:
            try:
                if monotonic() >= deadline:
                    raise TimeoutError()
                if projection is None:
                    raise EvidenceConflict('Exact workload and application ownership scope required')
                owned_scope = application_scope()
                if (type(owned_scope) is not dict
                        or set(owned_scope) != {'resident_pod_uids', 'owned_members'}):
                    raise EvidenceConflict('Exact resident and durable traffic ownership required')
                if (population_frame is None or population_frame.complete is not True
                        or set(owned_scope['resident_pod_uids']) != (set(population_frame.resident_pod_uids)
                            if population_frame.resident_pod_uids is not None else
                            {r.pod_identity[1] for r in population_frame.evidence})):
                    raise EvidenceUnavailable('Application scope must match the full native resident frame')
                app_census = opening_inventory
                if bootstrap_native_window is None:
                    app_census = fresh_application_census(application_reader, opening_inventory, clock,
                        lambda: reopen_inventory(retry=True), monotonic() < deadline)
                app_arguments=dict(deadline_at=utc(expires),
                    namespace_census=app_census, classification={uid:row for uid,row in
                        projection['classification'].items() if row.get('category') != 'ue'},
                    resident_pod_uids=owned_scope['resident_pod_uids'],
                    owned_members=owned_scope['owned_members'], scope_revision=revision)
                if bootstrap_native_window is not None:
                    if bootstrap_native_window.runtime_proof is not None:
                        app_arguments['bootstrap_runtime_proof'] = (commission,
                            bootstrap_native_window.runtime_proof, bootstrap_claims, projection['classification'])
                    app_current=_timed_capture_call('application_qualification', bootstrap_native_window.application_capture, application_reader,
                        opening_inventory,deadline_at=utc(expires))
                    application_receipt=_timed_capture_call('application', application_reader.capture_current, qualification=app_current,**app_arguments)
                else:
                    application_receipt=_timed_capture_call('application', application_reader.capture, **app_arguments)
                _record_application_receipt(
                    timing, frame_data, application_receipt, canonical, problem)
            except Exception as error:
                failure('application_census', error)

        def accept_bundle(fragment, fields):
            _accept_native_bundle(
                timing, frame_data, fragment, fields)

        def instance_snapshot():
            return CitySnapshot(city_id, config, revision, 'city',
                Evidence('shared-native-city-frame', utc(started), utc(expires), revision,
                    'city', 'complete', tuple(ref for r in receipts for ref in r.evidence_refs)),
                **values)

        scoped_paths = None
        if session_reader is not None:
            try:
                if population_frame is None or projection is None or monotonic() >= deadline:
                    raise EvidenceUnavailable('Shared native population and workload capture required')
                with deadline_scope(NativeDeadline.at(expires, clock=clock, monotonic=monotonic)):
                    capture_scoped = getattr(session_reader, 'capture_scoped', None)
                    if current_operation is not None:
                        native_fields = ('host', 'nf_instances', 'gnb_instances', 'resource_census')
                        # Compare the source envelope available at opening, not
                        # capacity enrichment first produced by the final full
                        # native/journal fence. Existing nonempty resource facts
                        # remain members and must still compare exactly.
                        source_fields = tuple(name for name in native_fields
                            if projection.get(name) is not None)
                        def source_instances():
                            return CitySnapshot(city_id, config, revision, 'city', instance_snapshot().evidence,
                                **{name: projection.get(name) for name in source_fields})
                        handle = _timed_capture_call('session', session_reader.capture_current, snapshot_revision=revision, deadline_at=utc(expires),
                            population_frame=population_frame, instance_snapshot=source_instances(),
                            closing_reader=lambda: (population_frame, source_instances()),
                            run_identity=current_operation.run_identity)
                        current_operation.bind(handle)
                        session_snapshot, scoped_paths = handle.snapshot, handle.scoped_paths
                    elif callable(capture_scoped):
                        session_snapshot, scoped_paths = _timed_capture_call('session', capture_scoped, snapshot_revision=revision, deadline_at=utc(expires),
                            population_frame=population_frame, instance_snapshot=instance_snapshot())
                    else:
                        session_snapshot = _timed_capture_call('session', session_reader.capture, snapshot_revision=revision, deadline_at=utc(expires),
                            population_frame=population_frame, instance_snapshot=instance_snapshot())
                accept_bundle(session_snapshot, ('sessions', 'flows', 'nf_capabilities',
                                                 'pfcp_associations', 'connectivity'))
            except Exception as error:
                session_snapshot = None  # Rejected bundles cannot later enrich state or feed flow capture.
                scoped_paths = None
                failure('sessions', error)
        endpoint_records, session_snapshot = _read_flow_source(
            timing, frame_data, flow_reader, scoped_paths, session_snapshot, application_receipt,
            instance_snapshot, population_frame, current_operation, qualified_flow_routes,
            accept_bundle, failure)
        _project_application_census(
            frame_data, application_receipt, application_reader, endpoint_records,
            application_profile_bindings, app_current, inventory, opening_inventory, commission,
            projection, problem, failure)

        closing_inventory, capture_fence_failed = _close_native_inventory(
            timing, frame_data, inventory, opening_inventory, bootstrap_native_window, commission,
            manifest_binding, dynamic_authority, population_owner_checks, canonical,
            capture_fence_failed, failure)

        if projection is not None:
            try:
                extras = {}
                pod_by_uid = {p['uid']: p for p in opening_inventory['pods']}
                for row in population_frame.evidence if population_frame is not None and not session_domain else ():
                    name, uid, container_id, restarts, image_id, started_at = row.pod_identity
                    pod = pod_by_uid.get(uid)
                    states = [c for c in pod['container_statuses'] if c['name'] == 'ue'] if pod else []
                    if (pod is None or pod['name'] != name or len(states) != 1
                            or (states[0]['container_id'], states[0]['restart_count'], states[0]['image_id'],
                                states[0]['state'].get('running', {}).get('startedAt'))
                            != (container_id, restarts, image_id, started_at)):
                        raise EvidenceUnavailable('Resident Pod incarnation differs from shared inventory')
                    resident = projection['classification'].get(uid, {})
                    if resident.get('category') == 'ue' and resident.get('deployment_claim_id'):
                        # Registration confirms the incarnation. The committed deployment
                        # remains the source of its resource accounting operation ID.
                        continue
                    ue_id = next(b.ue_id for b in commission.bindings if b.supi == row.proof.supi)
                    extras[uid] = dict(category='ue', instance_id=None, site_id=None,
                        owner_id='resident:' + ue_id, operation_id='population:' + population_frame.revision,
                        host_ref=commission.city.definition.deployment.host_ref, pod_uid=uid,
                        configuration_digest=pod['configuration_digest'], native_epoch=pod['native_epoch'],
                        evidence=Evidence('native-population', utc(population_frame.observed_at),
                            utc(population_projection_until), revision, 'ue:' + ue_id, 'complete', (row.evidence_ref,)))
                apps = values.get('application_census')
                for app in apps.instances or () if apps is not None and not session_domain else ():
                    if app.evidence.completeness != 'complete' or app.management != 'managed':
                        continue
                    accounting_evidence = app.evidence
                    if accounting_evidence.valid_until is None:
                        if app_current is None:
                            raise EvidenceUnavailable('Current application accounting receipt required')
                        app_current.assert_receipt(application_receipt)
                        # Only the in-operation capacity join uses a deadline.
                        # The application fact keeps its original live receipt.
                        accounting_evidence = msgspec.structs.replace(accounting_evidence, valid_until=utc(expires))
                    for uid in app.pod_uids:
                        pod = pod_by_uid.get(uid)
                        if pod is None or uid in extras or not app.accounting_owner_id:
                            raise EvidenceUnavailable('Application resource ownership unresolved')
                        classified = projection['classification'].get(uid, {})
                        extras[uid] = dict(category='application', instance_id=app.instance_id,
                            site_id=app.site_ref, owner_id=app.accounting_owner_id,
                            operation_id=classified.get('operation_id') or app.owner_scenario_run_id,
                            host_ref=app.host_ref, pod_uid=uid,
                            configuration_digest=pod['configuration_digest'], native_epoch=pod['native_epoch'],
                            evidence=accounting_evidence)
                closing_ledger = _close_capacity_journals(
                    journal_sources, required_journals, read_journal, journal_receipt, failure,
                    journal_pairs, journal_openings, capacity_repository)
                mapping_options = {}
                if dynamic_authority is not None:
                    mapping_options = dict(dynamic_authority=dynamic_authority,
                        dynamic_journal_receipt=journal_pairs.get('upf-journal'))
                # A session cut compares the same native identity projection
                # on an independently closed census. App/UE accounting
                # enrichments are a whole-city concern and age separately.
                projection_inventory = closing_inventory if session_domain else opening_inventory
                if projection_inventory is None:
                    raise EvidenceUnavailable('Closed session inventory unavailable')
                projection = _timed_capture_call('capacity_projection', project_instances, commission, projection_inventory, revision,
                    manifest_binding=manifest_binding, accounting_policy=accounting_policy,
                    admission_profile=admission_profile,
                    ledger_receipt={'opening': opening_ledger, 'closing': closing_ledger},
                    additional_classifications=extras,
                    bootstrap_parent_bindings=bootstrap_parent_bindings,
                    **({'bootstrap_deployment_claims': bootstrap_claims}
                       if bootstrap_parent_bindings is not None else {}),
                    **({'journal_receipts': journal_pairs} if journal_sources is not None else {}),
                    **mapping_options)
                if bootstrap_parent_bindings is not None:
                    if bootstrap_claims is None or read_bootstrap_claims(closing_ledger) != bootstrap_claims:
                        raise EvidenceUnavailable('Bootstrap deployment authority changed during capture')
                    for field in ('nf_instances', 'gnb_instances'):
                        values[field] = projection[field]
                    if any(reason.startswith('bootstrap_') for reason in projection['issues']):
                        raise EvidenceUnavailable('Bootstrap deployment identity projection incomplete')
                if dynamic_authority is not None:
                    for field in ('nf_instances', 'gnb_instances'):
                        values[field] = projection[field]
                    pair = journal_pairs.get('upf-journal', {})
                    opening, closing = pair.get('opening'), pair.get('closing')
                    if (not opening or not closing or opening.get('revision') != closing.get('revision')
                            or opening.get('complete') is not True or closing.get('complete') is not True
                            or any(reason.startswith('dynamic_') for reason in projection['issues'])):
                        # Path facts built using a changed deployment authority
                        # cannot survive as current facts in this capture. The
                        # mapper reports pin/identity failures as issues too;
                        # unchanged journal revisions do not validate those pins.
                        values['sessions'] = None
                        values['flows'] = None
                        capture_fence_failed = True
                        problem('nf_instances', 'dynamic deployment authority changed or incomplete')
                for field in ('host', 'resource_census'):
                    values[field] = projection[field]
                for reason in projection['issues']:
                    problem('resource_census', reason)
            except Exception as error:
                if dynamic_authority is not None or bootstrap_parent_bindings is not None:
                    capture_fence_failed = True
                    values['nf_instances'] = None
                    values['sessions'] = None
                    values['flows'] = None
                failure('resource_census', error)
        capture_fence_failed = _merge_session_instances(
            timing, frame_data, session_snapshot, capture_fence_failed, problem)

        _read_fact_fragments(
            timing, frame_data, fact_readers, failure)
        _join_ngap_associations(
            timing, frame_data, population_frame, canonical, failure)
        _resolve_serving_gnbs(
            frame_data, native_gnbs, population_frame, problem)
        collector_reuse, capture_fence_failed = _close_lifecycle_authority(
            timing, frame_data, lifecycle_cut, lifecycle_reader, commission, canonical,
            application_receipt, current_operation, app_current, application_reader,
            qualified_workload_rows, instance_snapshot, population_frame, collector_reuse,
            capture_fence_failed, failure)
        return _finish_city_capture(
            timing, frame_data, authority_reader, before, capture_fence_failed, problem,
            owned_scope, application_scope, session_domain, unknown_ues, current_operation,
            app_current, bootstrap_native_window, journal_pairs, failure, collector_reuse,
            capture_sink, population_frame, application_receipt, projection,
            qualified_flow_routes, qualified_workload_rows)

    def __init__(self, store, driver, native, subscribers, upf_urls, *, prober=None, fetch=None, runner=subprocess.run, endpoints=None):
        self.ran_evidence_transport = os.environ.get('CITYVERSE_ONPREM_RAN_EVIDENCE_TRANSPORT', 'kubectl')
        if self.ran_evidence_transport not in {'kubectl', 'pod-http'}:
            raise ValueError('Unsupported trusted RAN evidence transport')
        pod_transport = os.environ.get('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', 'kubectl')
        if pod_transport not in {'kubectl', 'api-https'}:
            raise ValueError('Unsupported trusted Kubernetes Pod read transport')
        self.pod_reader = (KubernetesPodRead(driver.context, driver.namespace)
                           if pod_transport == 'api-https' else None)
        if (not isinstance(upf_urls, dict) or not upf_urls
                or any(not isinstance(k, str) or not k.strip() or not isinstance(v, str) or not v.strip()
                       for k, v in upf_urls.items())):
            raise ValueError('Explicit native UPF identity-to-source mapping is required')
        self.endpoints = dict(endpoints or {})
        self.store, self.driver, self.native, self.subscribers = store, driver, native, subscribers
        ue_reads = configured_ue_read_transport(os.environ, driver)
        default_prober = (FreeRanTunProber(driver, read_transport=ue_reads)
                          if getattr(driver, 'backend', None) == 'free-ran-ue' else TunProber(driver))
        self.upf_urls, self.prober = upf_urls, prober or default_prober
        self.fetch, self.runner = fetch or self._fetch, runner
        self._observation_lock = Lock()
        self._observation_flights = {}

from backend.onprem.core.time_codec import timestamp


class NativeSubscriberReader:
    """Four bulk reads of UDR collections; keys never leave this object.

    Schema follows free5gc/webconsole backend/WebUI api_webui.go and
    utils.go WebAuthSubToModels (encPermanentKey / encOpcKey).
    """
    def __init__(self, database, groups):
        self.database, self.groups = database, groups


    def collect(self):
        from backend.onprem.storage.journals.history import read_subscriber_records
        from backend.onprem.domain.evidence.sessions import validate_subscriber_records
        from backend.onprem.core.settings import BASE_IMSI
        expected={f'imsi-{BASE_IMSI+index}':index for index in range(1000)}
        tables=read_subscriber_records(self.database,expected)
        validate_subscriber_records(expected,tables,self.groups)
        return {"verifiedCount":1000,"credentialsMatched":True,"observedAt":timestamp()}
