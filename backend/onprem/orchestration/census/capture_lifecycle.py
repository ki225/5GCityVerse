"""Close the city lifecycle census and qualify its observed startup state."""
from __future__ import annotations
from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.orchestration.census.city_capture import _CURRENT_CITY_CAPTURE


def fresh_application_census(reader, opening, clock, reopen, in_time):
    """Census the application read may join, never one that has aged past half its allowance.

    The population read between the opening census and the application read can
    take ~19 s, longer than the application source age allows, so the opening is
    stale by the time it is used. The age limit is not relaxed: when the opening
    is old, one independent read-only census is taken instead. An incomplete or
    late replacement is returned as is and the application read refuses it.
    """
    max_age = getattr(reader, 'source_max_age_seconds', None)
    observed = opening.get('observedAt') if type(opening) is dict else None
    if type(max_age) not in (int, float) or type(observed) is not str or not in_time:
        return opening
    try:
        stamp = iso_datetime(observed).timestamp()
    except ValueError:
        return opening
    if clock() - stamp < max_age / 2:
        return opening
    return reopen()


def project_startup_qualifications(city, snapshot, definitions, population, bindings, now):
    """Qualify observed access/bindings, never turn desired QoS into evidence.

    Only the currently observed serving gNB is supported here. Cross-gNB
    transition capability requires its own native producer. QoS not present in
    the session model remains unknown rather than authorizing a rebuild.
    """
    from datetime import datetime, timezone
    from backend.onprem.domain.city.evidence import Evidence
    from backend.onprem.core.struct_digest import digest
    from backend.onprem.domain.city.startup import fact_issues, ue_issues, session_issues, serviceability_issues
    from backend.onprem.domain.city.observations import AccessQualification, SessionReuseQualification
    from backend.onprem.domain.evidence.registration import RegistrationPopulationEvidence

    # A bootstrap source carrier is not an expiring generic scenario proof.
    current = _CURRENT_CITY_CAPTURE.get()
    if (type(population) is not RegistrationPopulationEvidence or population.complete is not True
            or current is None or current.handle is None):
        return None, None
    current.handle.assert_current(run_identity=current.run_identity)
    services = {s.id: s for s in city.profile(city.definition.service_catalog_ref, 'services').services}
    identities = {i.ue_id: i for i in city.profile(city.definition.ues.identity_profile_ref, 'identity').identities}
    native_ids = {b.ue_id: b.supi for b in bindings}
    access, reuse = [], []

    def nssai(rows):
        if not isinstance(rows, (list, tuple)):
            return None
        result = set()
        for row in rows:
            if (not isinstance(row, dict) or type(row.get('sst')) is not int
                    or not 1 <= row['sst'] <= 255):
                return None
            sd = row.get('sd')
            if sd is not None and (not isinstance(sd, str) or len(sd) != 6
                    or any(c not in '0123456789abcdefABCDEF' for c in sd)):
                return None
            key = (row['sst'], sd.upper() if sd is not None else None)
            if key in result:
                return None
            result.add(key)
        return result

    def proof(scope, facts, refs):
        return Evidence('native-startup-qualification',
            max([datetime.fromtimestamp(population.observed_at, timezone.utc),
                 *(f.evidence.observed_at for f in facts)]),
            None,
            snapshot.snapshot_revision, scope, 'complete', tuple(sorted(set(refs))))

    for observed in snapshot.ues or ():
        ue, faults = ue_issues(observed.ue_id, snapshot, now)
        gnbs = [g for g in snapshot.gnb_instances or () if g.instance_id == observed.serving_gnb_instance_id]
        rows = [r for r in population.evidence if r.proof.supi == native_ids.get(observed.ue_id)]
        identity = identities.get(observed.ue_id)
        if faults or len(gnbs) != 1 or len(rows) != 1 or identity is None:
            continue
        gnb, row = gnbs[0], rows[0]
        if serviceability_issues(gnb, snapshot, now, 'gnb:' + gnb.instance_id):
            continue
        native = row.native_snapshot
        allowed, requested = nssai(native.get('allowedNssai')), nssai(native.get('requestedNssai'))
        known = (native.get('sliceAuthorizationVerified') is True and allowed is not None
                 and requested is not None and bool(requested) and requested <= allowed)
        eligible = tuple(sorted(sid for sid in identity.service_ids if sid in services
            and known and (services[sid].sst, (services[sid].sd or '').upper() or None) in allowed
            and (services[sid].sst, (services[sid].sd or '').upper() or None) in requested))
        refs = (*ue.evidence.evidence_refs, *gnb.evidence.evidence_refs, row.evidence_ref)
        access.append(AccessQualification(ue.ue_id, gnb.instance_id, gnb.incarnation, eligible,
            bool(eligible) if known else None, proof('access:' + ue.ue_id + ':' + gnb.instance_id, (ue, gnb), refs)))

    for definition in definitions:
        for demand in definition.demands:
            ue, ue_faults = ue_issues(demand.ue_id, snapshot, now)
            qualified_access = [a for a in access if a.ue_id == demand.ue_id
                                and ue is not None and a.gnb_instance_id == ue.serving_gnb_instance_id]
            for session in snapshot.sessions or ():
                if session.key.ue_id != demand.ue_id or session.service_id != demand.service_id:
                    continue
                refs = list(session.evidence.evidence_refs)
                facts = [session]
                native_ok = not ue_faults and not session_issues(city, snapshot, session, ue, now)
                access_ok = (len(qualified_access) == 1 and qualified_access[0].allowed is True
                             and demand.service_id in qualified_access[0].service_ids)
                compatible = None if any(v is not None for v in (
                    demand.qos.max_latency_ms, demand.qos.min_throughput_bps, demand.qos.five_qi)) else True
                associations_ok = True
                for hop in session.upf_path:
                    associations = [p for p in snapshot.pfcp_associations or ()
                        if (p.upf_instance_id, p.upf_incarnation, p.smf_instance_id, p.smf_incarnation)
                        == (hop.instance_id, hop.incarnation, session.smf_instance_id, session.smf_incarnation)]
                    if len(associations) != 1 or fact_issues(associations[0], snapshot,
                            'pfcp:' + hop.instance_id + ':' + session.smf_instance_id, now):
                        associations_ok = False
                    else:
                        association = associations[0]
                        facts.append(association)
                        refs.extend(association.evidence.evidence_refs)
                        associations_ok = associations_ok and association.associated is True
                    if demand.required_capabilities:
                        caps = [c for c in snapshot.nf_capabilities or ()
                                if (c.instance_id, c.incarnation) == (hop.instance_id, hop.incarnation)]
                        if len(caps) != 1 or fact_issues(caps[0], snapshot, 'capability:' + hop.instance_id, now):
                            compatible = None
                        else:
                            facts.append(caps[0])
                            refs.extend(caps[0].evidence.evidence_refs)
                            if (demand.service_id not in caps[0].service_ids
                                    or not set(demand.required_capabilities) <= set(caps[0].capability_tags)):
                                compatible = False
                if qualified_access:
                    facts.extend(qualified_access)
                    refs.extend(ref for a in qualified_access for ref in a.evidence.evidence_refs)
                reuse.append(SessionReuseQualification(definition.scenario_run_id, definition.scenario_revision,
                    demand.demand_id, session.key, digest(session), digest(demand), compatible,
                    True if native_ok and access_ok and associations_ok else None,
                    proof('reuse:' + definition.scenario_run_id + ':' + demand.demand_id, facts, refs)))
    return tuple(access), tuple(reuse)

from backend.onprem.core.errors import EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.domain.city.evidence import Evidence
from backend.onprem.domain.city.observations import CollectionReceipt
from backend.onprem.runtime.sources.capture_timing import timed_capture_call as _timed_capture_call
import msgspec


def _close_lifecycle_authority(
    timing, frame_data, lifecycle_cut, lifecycle_reader, commission, canonical,
    application_receipt, current_operation, app_current, application_reader,
    qualified_workload_rows, instance_snapshot, population_frame, collector_reuse,
    capture_fence_failed, failure):
    if lifecycle_cut is not None:
        try:
            from backend.onprem.domain.city.observations import ScenarioDefinitionPin
            from backend.onprem.domain.city.observations import LifecycleAuthorityPin
            from backend.onprem.core.struct_digest import digest
            if (timing.monotonic() >= timing.deadline or _timed_capture_call('lifecycle_closing', lifecycle_reader.capture_cut,
                    commission.city, deadline_at=timing.utc(timing.expires)) != lifecycle_cut):
                raise EvidenceUnavailable('Scenario producer/receipt revision changed during capture')
            definitions = lifecycle_cut['definitions']
            if len({s.scenario_run_id for s in definitions}) != len(definitions):
                raise EvidenceIntegrityFault('Ambiguous scenario revisions in capture')
            frame_data.values['scenario_definition_pins'] = tuple(ScenarioDefinitionPin(frame_data.city_id, frame_data.config, frame_data.revision,
                s.scenario_run_id, s.scenario_revision, digest(s)) for s in definitions)
            frame_data.values['lifecycle_authority_pins'] = tuple(LifecycleAuthorityPin(frame_data.city_id, frame_data.config,
                commission.city.config_digest, frame_data.revision, run, str(version), ref, receipt_digest,
                Evidence('scenario-control-archive', timing.utc(timing.started), timing.utc(timing.expires), frame_data.revision,
                    'scenario:' + run, 'complete', (ref,)))
                for run, version, ref, receipt_digest in lifecycle_cut['receipts'])
            public = dict(producerRevision=lifecycle_cut['producer_revision'],
                definitions=[dict(scenarioRunId=s.scenario_run_id, scenarioRevision=s.scenario_revision,
                                  digest=digest(s)) for s in definitions],
                receipts=[dict(scenarioRunId=run, authorityRevision=str(version), receiptRef=ref,
                               digest=receipt_digest) for run, version, ref, receipt_digest
                          in lifecycle_cut['receipts']])
            frame_data.receipts.append(CollectionReceipt('scenario-authority-capture', lifecycle_cut['producer_revision'],
                'city', timing.utc(timing.started), timing.utc(timing.expires), 'complete',
                (lifecycle_cut['producer_revision'],), canonical(public)))
            # Qualification is projected only from this fenced native cut.
            # A definition/durable startup plan alone grants no access or
            # session compatibility and cannot manufacture workload flow.
            if application_receipt is not None and frame_data.values.get('application_census') is not None:
                from backend.onprem.domain.city.profiles import ProfileCatalog
                producers = lifecycle_cut.get('workload_producers', ())
                live_sources = {}
                if (current_operation is not None and app_current is not None
                        and callable(getattr(application_reader,'live_workload_report',None))
                        and any(row.get('state')=='traffic-active' for producer in producers
                                for row in (producer.get('startupReceipt') or {}).get('demands',()))):
                    live_sources = dict(live_report=application_reader.live_workload_report,
                        listener_activity=application_reader.live_listener_activity,clock=timing.clock,
                        qualified_rows=qualified_workload_rows)
                frame_data.values['application_census'] = application_reader.project_workloads(
                    frame_data.values['application_census'], application_receipt, instance_snapshot(),
                    producers, definitions, ProfileCatalog(commission.source_profiles), now=timing.utc(timing.clock()), **live_sources)
            access, reuse = project_startup_qualifications(commission.city, instance_snapshot(),
                definitions, population_frame, commission.bindings, timing.utc(timing.clock()))
            frame_data.values['access_qualifications'], frame_data.values['reuse_qualifications'] = access, reuse
            collector_reuse = reuse
            from backend.onprem.domain.scenarios.iteration import project_startup_census
            from backend.onprem.orchestration.census.city_model import CityModelService
            from backend.onprem.domain.city.profiles import ProfileCatalog
            scenario_validator = CityModelService(ProfileCatalog(commission.source_profiles))
            by_run = {s.scenario_run_id: s for s in definitions}
            startup = []
            for producer in lifecycle_cut.get('startup_producers', ()):
                definition = by_run.get(producer.get('roundId'))
                if definition is None:
                    raise EvidenceIntegrityFault('Startup producer has no exact scenario definition')
                checked = scenario_validator.validate_scenario_references(
                    commission.city, msgspec.to_builtins(definition))
                if not checked.valid or checked.normalized is None:
                    raise EvidenceIntegrityFault('Startup scenario profile pins are invalid')
                from contextlib import nullcontext
                from backend.onprem.domain.city.evidence import current_capture_scope
                handle = current_operation.handle if current_operation is not None else None
                scope = (current_capture_scope(handle, run_identity=current_operation.run_identity)
                    if handle is not None else nullcontext())
                with scope:
                    census = project_startup_census(instance_snapshot(), definition, producer,
                        validated_scenario_digest=checked.normalized.scenario_digest)
                if census is not None:
                    startup.append(census)
            frame_data.values['startup_censuses'] = tuple(startup)
        except Exception as error:
            capture_fence_failed = True
            failure('lifecycle_authority_pins', error)
    return collector_reuse, capture_fence_failed
