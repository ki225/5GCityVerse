"""Read-only native metric acquisition and projection for a persisted city cut.

The bundle uses the existing collection receipt store. It contains normalized
measurements and references, never native reports or subscriber identities.
"""
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, clamp_max_age
from datetime import datetime, timezone
import math
from typing import Literal

import msgspec

from backend.onprem.domain.city.definitions import Value
from backend.onprem.domain.city.observations import CollectionReceipt
from backend.onprem.core.struct_digest import digest

SOURCE = 'city-decision-metrics/v1'
SCHEMA = 'cityverse.city-metric-observations/v1'


class CityMetric(Value):
    metric_id: str
    name: str
    value: float | int | None
    unit: str
    statistic: str
    window_start: datetime | None
    window_end: datetime | None
    observed_at: datetime
    valid_until: datetime | None
    source: str
    subject_ref: str
    direction: str | None
    status: Literal['valid', 'missing', 'stale', 'unavailable', 'conflicting']
    measurement_definition_ref: str
    evidence_refs: tuple[str, ...]
    source_revision: str
    incarnation: str | None = None
    demand_id: str | None = None
    flow_id: str | None = None
    session_ref: str | None = None
    reason: str | None = None
    protocol: str | None = None
    sample_count: int | None = None
    coverage: float = 1.0


class MetricIssue(Value):
    domain: str
    status: str
    reason: str


class CityMetricBundle(Value):
    schema_version: str
    snapshot_revision: str
    metrics: tuple[CityMetric, ...]
    issues: tuple[MetricIssue, ...]
    resource_maximum_age_seconds: float | None = None
    packet_intervals: tuple[dict, ...] = ()
    sampler_receipts: tuple[dict, ...] = ()


def _utc(value):
    return datetime.fromtimestamp(value, timezone.utc)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _status(evidence, now):
    state = evidence.freshness(now)
    return 'valid' if state == 'fresh' and evidence.completeness == 'complete' else (
        'unavailable' if state == 'fresh' else state)


def _metric(*, name, value, unit, source, subject, observed, expires,
            evidence_refs, revision, start=None, end=None, statistic='mean',
            status='valid', direction=None, incarnation=None, demand=None,
            flow=None, session=None, reason=None, measurement_definition_ref=None,
            protocol=None, sample_count=None, coverage=1.0):
    identity = digest([name, subject, direction, statistic, measurement_definition_ref,
        protocol, start, end, revision, evidence_refs])
    return CityMetric(identity, name, value if status == 'valid' else None,
        unit, statistic, start, end, observed, expires, source, subject, direction,
        status, measurement_definition_ref or ('app-rate-v1' if name in {'app_offered_bps', 'app_received_bps'}
        else 'cityverse.measurement/' + name + '/v1'), tuple(evidence_refs),
        revision, incarnation, demand, flow, session, reason, protocol, sample_count, coverage)


def _resource_metrics(snapshot, telemetry, age, now):
    """Bind readings to actual observed Pod UIDs, not mutable Pod names."""
    output, issues = [], []
    identities = telemetry.get('target_identities', {})
    by_uid = {uid: nf for nf in snapshot.nf_instances or () for uid in nf.pod_uids}
    seen = set()
    for sample in telemetry.get('metrics', ()):
        target = sample.resource_id
        identity = identities.get(target) or identities.get(target.split('/', 1)[0])
        nf = by_uid.get(identity.get('podUid')) if isinstance(identity, dict) else None
        if nf is None or identity.get('incarnation') != nf.incarnation:
            # Node allocation is already captured by the typed resource census.
            # An unbound external target must not become an NF measurement.
            issues.append(MetricIssue('nf-resources', 'missing', 'metric_incarnation_unbound'))
            continue
        semantic = (sample.name, nf.instance_id, sample.statistic, sample.scope,
                    target.rsplit('/', 1)[-1] if '/' in target else '')
        if semantic in seen:
            continue  # Existing telemetry emits aliases for NF ID and Pod name.
        seen.add(semantic)
        state = _status(nf.evidence, now)
        if nf.evidence.revision != snapshot.snapshot_revision:
            state = 'conflicting'
        if state == 'valid':
            state = ('valid' if sample.usable(now.timestamp(), age) else
                     'stale' if sample.validity in {'valid', 'stale'} else
                     'missing' if sample.validity == 'missing' else 'conflicting')
        start = _utc(sample.observed_at - sample.window_seconds)
        end = _utc(sample.observed_at)
        # Spec/status gauges are instantaneous; window=1 in the legacy collector
        # is not a measured integration period.
        if sample.name not in {'cpu_usage_cores', 'cpu_throttled_percent'}:
            start = end = None
        refs = (digest([sample, identity, telemetry.get('target_versions', {})]),)
        output.append(_metric(name=sample.name, value=sample.value, unit=sample.unit,
            source=sample.source, subject='nf:' + nf.instance_id, observed=_utc(sample.observed_at),
            expires=min(nf.evidence.valid_until, _utc(sample.observed_at + age)),
            start=start, end=end, statistic=sample.statistic if start is not None else 'instantaneous', status=state,
            evidence_refs=refs, revision=snapshot.snapshot_revision, incarnation=nf.incarnation))
    for omission in telemetry.get('missing', ()):
        # Only known, bounded source codes enter the decision input. No native
        # exception message, URL, subscriber key or arbitrary text is retained.
        parts = str(omission).split(':')
        reason = parts[-1]
        if reason in {'not_configured', 'unavailable', 'unsupported', 'counter_reset',
                      'needs_second_sample', 'stale', 'ambiguous', 'invalid'}:
            family = next((p for p in parts if p in {
                'cpu_usage_cores', 'cpu_throttled_percent', 'memory_working_set_bytes',
                'native_nf', 'node_capacity'}), 'resources')
            issues.append(MetricIssue(family, 'unavailable', reason))
    return output, issues


def _run_binding_status(snapshot, run, now):
    if snapshot.sessions is None or snapshot.flows is None:
        return 'missing'
    sessions = [s for s in snapshot.sessions if s.key == run.session_key and s.service_id == run.service_id]
    flows = [f for f in snapshot.flows if f.flow_id == run.flow_id
        and f.session_key == run.session_key and f.scenario_run_id == run.scenario_run_id
        and f.application_instance_id == run.application_instance_id
        and f.endpoint_id == run.endpoint_id and f.endpoint_revision == run.endpoint_revision
        and f.connection_epoch == run.connection_epoch]
    if len(sessions) != 1 or len(flows) != 1 or sessions[0].state != 'active':
        return 'conflicting'
    for fact in (sessions[0], flows[0]):
        status = _status(fact.evidence, now)
        if status != 'valid':
            return status
        if fact.evidence.revision != snapshot.snapshot_revision:
            return 'conflicting'
    return 'valid'


def _native_rate_windows(report, now):
    """Use whole original bins for sustained rates under the configured target window."""
    from backend.onprem.domain.evidence.intent_observations import validate_trace
    from backend.onprem.core.errors import ContractError
    trace = report.get('nativeRateTrace')
    if trace is None:
        return None
    histories,_,_=validate_trace(trace,cutoff=0,deadline=now.timestamp(),minimum_seconds=5)
    if len(histories)!=1:
        raise ContractError('native_rate_window_job_mismatch')
    flow=histories[0]
    if (flow['native_processes']!=report['nativeProcesses'] or flow['identity']['job_id']!=report['nativeJobId']
            or flow['identity']['direction']!=report['direction']):
        raise ContractError('native_rate_window_identity_changed')
    rates={}
    refs=(digest(trace),)
    for side in ('sender','receiver'):
        interval=report[side+'Interval']
        bins=flow['streams'][flow[side+'_role']]
        if len(bins)!=3 or bins[-1]!=interval:
            raise ContractError('native_rate_window_identity_changed')
        # UTC bounds carry the actual cross-clock uncertainty. Rate accounting
        # uses the sum of the measured BOOTTIME durations of contiguous bins.
        value=sum(r['bytes'] for r in bins)*8/sum(r['seconds'] for r in bins)
        rates[side]=(bins[0]['source_start'],bins[-1]['source_end'],value,refs)
    return rates


def _workload_metrics(snapshot, rows, now, maximum_age, scenario_revision):
    output, issues = [], []
    def expiry(evidence, end):
        # Current-operation evidence has no wall-clock expiry of its own.
        # The measured interval always retains its original 15s upper bound.
        limit = _utc(end + maximum_age)
        return min(limit,evidence.valid_until) if evidence.valid_until is not None else limit
    runs = snapshot.application_census.traffic_runs if snapshot.application_census else None
    for demand, receipt, report, native_key, route in rows:
        matches = [run for run in runs or () if run.demand_id == demand.demand_id
            and run.scenario_run_id == route.get('round_id')
            and run.ue_id == demand.ue_id and run.service_id == demand.service_id
            and run.run_id == report.get('nativeJobId')
            and receipt.get('sessionKey') == msgspec.to_builtins(run.session_key)
            and run.session_key.pdu_session_id == native_key.pdu_session_id
            and run.application_instance_id == route.get('application_instance_id')
            and run.endpoint_revision == route.get('endpoint_revision')]
        if len(matches) != 1:
            issues.append(MetricIssue('traffic', 'missing', 'workload_binding_unresolved'))
            continue
        run = matches[0]
        if (run.scenario_revision != scenario_revision or _run_binding_status(snapshot, run, now) != 'valid'
                or run.observed_backend_id != report.get('receiverPodUid')
                or 'native-window:' + digest(report) not in run.evidence.evidence_refs):
            issues.append(MetricIssue('traffic', 'missing', 'workload_epoch_or_window_unbound'))
            continue
        session_ref = digest(run.session_key)
        direction = report.get('direction')
        sender, receiver = report.get('senderInterval', {}), report.get('receiverInterval', {})
        from backend.onprem.core.errors import ContractError
        try:
            native_rates=_native_rate_windows(report,now)
        except (ContractError,KeyError,TypeError,ValueError):
            issues.append(MetricIssue('traffic','unavailable','native_rate_window_invalid'))
            continue
        windows = []
        for name, interval, side in (('app_offered_bps', sender, 'sender'),
                                     ('app_received_bps', receiver, 'receiver')):
            start, end, value = (interval.get(k) for k in ('source_start', 'source_end', 'bits_per_second'))
            refs=(digest(interval),)
            if native_rates is not None:
                start,end,value,refs = native_rates[side]
            if not all(_finite(v) for v in (start, end, value)) or end <= start:
                issues.append(MetricIssue('traffic', 'missing', 'measurement_window_missing'))
                continue
            windows.append((start, end))
            state = _status(run.evidence, now)
            if run.evidence.revision != snapshot.snapshot_revision:
                state = 'conflicting'
            if state == 'valid' and not 0 <= now.timestamp() - end <= maximum_age:
                state = 'stale' if end <= now.timestamp() else 'conflicting'
            output.append(_metric(name=name, value=value, unit='bps', source='native-iperf3-' + side,
                subject='flow:' + run.flow_id, observed=_utc(end), expires=expiry(run.evidence,end),
                start=_utc(start), end=_utc(end), status=state, direction=direction.upper(),
                sample_count=3 if native_rates is not None else 1,
                evidence_refs=refs, revision=snapshot.snapshot_revision,
                incarnation=run.connection_epoch, demand=run.demand_id, flow=run.flow_id, session=session_ref))
        if len(windows) == 2 and windows[0] != windows[1]:
            issues.append(MetricIssue('traffic-comparison', 'unavailable', 'measurement_windows_differ'))
        start, end = receiver.get('source_start'), receiver.get('source_end')
        if _finite(start) and _finite(end) and end > start:
            for field, name, unit, statistic in (
                    ('packets', 'receiver_reported_packets', 'count', 'sum'),
                    ('lost_packets', 'receiver_reported_lost_packets', 'count', 'sum'),
                    ('jitter_ms', 'receiver_jitter_ms', 'ms', 'native-smoothed-estimate')):
                value = receiver.get(field)
                if not _finite(value):
                    continue
                state = _status(run.evidence, now)
                if run.evidence.revision != snapshot.snapshot_revision:
                    state = 'conflicting'
                if state == 'valid' and not 0 <= now.timestamp() - end <= maximum_age:
                    state = 'stale' if end <= now.timestamp() else 'conflicting'
                output.append(_metric(name=name, value=value, unit=unit,
                    source='native-iperf3-receiver', subject='flow:' + run.flow_id,
                    observed=_utc(end), expires=expiry(run.evidence,end),
                    start=_utc(start), end=_utc(end), status=state, statistic=statistic,
                    direction=direction.upper(), evidence_refs=(digest(receiver),),
                    revision=snapshot.snapshot_revision, incarnation=run.connection_epoch,
                    demand=run.demand_id, flow=run.flow_id, session=session_ref))
        # Bytes/rate differences are not packet loss. Native iperf lost packet
        # counters lack the packet-set/late-arrival contract required by M03.
        issues.append(MetricIssue('packet-loss', 'unsupported', 'packet_cohort_not_proven'))
    return output, issues


_SAMPLER_FIELDS = ('samplerEpoch', 'samplerStartedAt', 'samplerSequence', 'samplerRetentionFloor',
    'samplerFirstRetainedSequence', 'samplerLastSequence', 'samplerDroppedCount', 'samplerStopped')


def _probe_run(runs, row):
    route = row.get('serviceRoute') or {}
    if row.get('nativeJobId'):
        matches = [run for run in runs or () if run.run_id == row['nativeJobId']
            and run.demand_id == row.get('demandId') and run.scenario_run_id == route.get('round_id')
            and run.application_instance_id == route.get('application_instance_id')
            and run.endpoint_revision == route.get('endpoint_revision')
            and run.observed_backend_id == row.get('receiverPodUid')]
    else:
        matches = [run for run in runs or () if run.demand_id == row.get('demandId')
            and run.flow_id == row.get('flowId') and run.connection_epoch == row.get('connectionEpoch')
            and run.endpoint_id == row.get('endpointId') and run.endpoint_revision == row.get('endpointRevision')
            and digest(run.session_key) == row.get('sessionRef')]
    return matches[0] if len(matches) == 1 else None


def _sampler_receipt(run, row, now):
    return dict(scenarioRunId=run.scenario_run_id, demandId=run.demand_id, ueId=run.ue_id,
        serviceId=run.service_id, flowId=run.flow_id, sessionRef=digest(run.session_key),
        connectionEpoch=run.connection_epoch, status=row.get('status') or 'summary', observedAt=now.isoformat(),
        evidenceRefs=[row['evidenceRef']] if row.get('evidenceRef') else [],
        **{key: row[key] for key in _SAMPLER_FIELDS if key in row})


def _probe_timeline(row):
    """(sentAt, receivedAt) per sequence, or None when the compact timeline is not intact."""
    timeline = row.get('packetTimeline') or {}
    sent, received = timeline.get('sentAt'), timeline.get('receivedAt')
    if (not isinstance(sent, list) or not isinstance(received, list)
            or not len(sent) == len(received) == row.get('sent')
            or (row.get('receiverCohort') or {}).get('receivedPackets') != sum(v is not None for v in received)):
        return None
    return sent, received


def _application_probe_metrics(snapshot, bundle, now, maximum_age=EVIDENCE_MAX_AGE_SECONDS, timeline_demands=frozenset()):
    """Project the actual endpoint sequence probe without relabeling workload loss.

    Packet intervals carry per-window summaries and evidenceRef; only demands under
    active continuity (timeline_demands) also carry the per-packet timeline it needs.
    """
    output, issues, packets, samplers = [], [], [], []
    if not isinstance(bundle, dict) or bundle.get('schemaVersion') != 'cityverse.application-probes/v1':
        return output, [MetricIssue('service-latency', 'not_configured', 'application_probe_not_configured')], packets, samplers
    runs = snapshot.application_census.traffic_runs if snapshot.application_census else ()
    for row in bundle.get('samplers', ()):
        run = _probe_run(runs, row)
        if run is not None:
            samplers.append(_sampler_receipt(run, row, now))
    for row in bundle.get('rows', ()):
        run = _probe_run(runs, row)
        if run is not None and row.get('samplerEpoch'):
            samplers.append(_sampler_receipt(run, row, now))
        if row.get('status') != 'valid':
            issues.append(MetricIssue('application-probe', row.get('status', 'unavailable'), 'application_probe_unavailable'))
            continue
        if run is None or _run_binding_status(snapshot, run, now) != 'valid':
            issues.append(MetricIssue('application-probe', 'conflicting', 'application_probe_binding_unresolved'))
            continue
        start, end, observed = (row.get(k) for k in ('windowStart', 'windowEnd', 'observedAt'))
        if (not all(_finite(value) for value in (start, end, observed)) or not start < end <= observed
                or not row.get('evidenceRef') or row.get('measurementDefinitionRef') != 'udp-application-echo-roundtrip-v1'):
            issues.append(MetricIssue('application-probe', 'conflicting', 'application_probe_window_invalid'))
            continue
        state = _status(run.evidence, now)
        observed_at = _utc(observed)
        expires = min(run.evidence.valid_until, _utc(observed+maximum_age))
        # Compare the same UTC precision used by CityMetric and CitySnapshot;
        # converting a microsecond clock back to binary float can otherwise
        # make the identical native instant appear fractionally in the future.
        if state == 'valid' and observed_at > now:
            state = 'conflicting'
        elif state == 'valid' and now >= expires:
            state = 'stale'
        forward = row.get('receiverCohort') or {}
        forward_definition = row.get('forwardMeasurementDefinitionRef')
        timeline = _probe_timeline(row)
        if (forward_definition == 'udp-application-echo-forward-closed-cohort-v1'
                and _finite(row.get('forwardLossRatio')) and forward.get('clockDomain')
                and timeline is not None and forward.get('expectedPackets') == row.get('sent')):
            output.append(_metric(name='app_probe_forward_loss_ratio', value=row['forwardLossRatio'], unit='ratio',
                statistic='ratio', source='native-udp-application-echo', subject='flow:' + run.flow_id,
                observed=_utc(observed), expires=expires, start=_utc(start), end=_utc(end),
                status=state, direction='UL', evidence_refs=(row['evidenceRef'],),
                revision=snapshot.snapshot_revision, incarnation=run.connection_epoch, demand=run.demand_id,
                flow=run.flow_id, session=digest(run.session_key), protocol='udp', sample_count=row.get('sent'),
                measurement_definition_ref=forward_definition))
            sent_at, received_at = timeline
            received = forward['receivedPackets']
            packets.append(dict(scenarioRunId=run.scenario_run_id, demandId=run.demand_id,
                ueId=run.ue_id, serviceId=run.service_id, windowStart=_utc(start).isoformat(),
                windowEnd=_utc(end).isoformat(), connectionEpoch=run.connection_epoch,
                protocol='udp', direction='UL',
                flowId=run.flow_id, sessionRef=digest(run.session_key),
                sessionGeneration=run.session_key.generation, sentPackets=row['sent'], receivedPackets=received,
                lostPackets=row['sent']-received, evidenceRefs=[row['evidenceRef']],
                status='valid' if observed_at <= now else 'conflicting',
                observedAt=_utc(observed).isoformat(), freshness=state,
                measurementDefinitionRef=forward_definition, clockDomain=forward['clockDomain'],
                senderClockDomain=row.get('senderClockDomain'),
                sourceSchemaVersion=row.get('schemaVersion'), closedCohort=row.get('closedCohort') is True,
                desiredIntervalMs=row.get('desiredIntervalMs'),
                **{key: row[key] for key in _SAMPLER_FIELDS if key in row},
                receiverWindowStart=forward.get('openedAt'), receiverWindowEnd=forward.get('closedAt'),
                # Echo round-trip summary of the same cohort (no per-packet arrays).
                nativeJobId=row.get('nativeJobId'), probeBinding=row.get('probeBinding'),
                echoReceivedUnique=row.get('receivedUnique'), echoLostPackets=row.get('lost'),
                echoLossRatio=row.get('lossRatio'), rttMs=row.get('rttMs'),
                **(dict(samples=[dict(sequence=i, sentAt=at) for i, at in enumerate(sent_at)],
                        receiverPackets=[dict(sequence=i, receivedAt=at) for i, at in enumerate(received_at)
                                         if at is not None])
                   if run.demand_id in timeline_demands else {})))
        for name, values, unit in (('app_rtt_ms', row.get('rttMs') or {}, 'ms'),
                                  ('app_probe_loss_ratio', {'ratio': row.get('lossRatio')}, 'ratio')):
            for statistic, value in values.items():
                if not _finite(value) or statistic not in {'mean', 'min', 'p50', 'p95', 'p99', 'max', 'ratio'}:
                    continue
                output.append(_metric(name=name, value=value, unit=unit, statistic=statistic,
                    source='native-udp-application-echo', subject='flow:' + run.flow_id,
                    observed=_utc(observed), expires=expires, start=_utc(start), end=_utc(end),
                    status=state, direction='round-trip', evidence_refs=(row['evidenceRef'],),
                    revision=snapshot.snapshot_revision, incarnation=run.connection_epoch, demand=run.demand_id,
                    flow=run.flow_id, session=digest(run.session_key), protocol='udp',
                    sample_count=row.get('receivedUnique') if name == 'app_rtt_ms' else row.get('sent'),
                    measurement_definition_ref=row['measurementDefinitionRef']))
    return output, issues, packets, samplers


def current_workload_metric_snapshot(snapshot, rows, scenario_revision, now, maximum_age):
    metrics,issues = _workload_metrics(snapshot, rows, now, maximum_age, scenario_revision)
    bundle = CityMetricBundle(SCHEMA, snapshot.snapshot_revision, tuple(metrics), tuple(issues))
    return _with_metric_bundle(snapshot,bundle,now), (tuple(metrics),tuple(issues))


def capture_city_metric_sources(*, snapshot, observer, raw, now, application_probes=None, workload_rows=None,
                                current_workload_metrics=None, packet_timeline_demands=frozenset()):
    """Collect once during the existing round capture, then persist with it.

    Independent missing metric domains do not invalidate bindings or inventory.
    The existing workload reader verifies its durable owner and native history.
    """
    metrics, issues = [], []
    telemetry = getattr(observer, 'resource_telemetry', None)
    age = float(telemetry.maximum_age) if telemetry is not None else None
    if telemetry is None:
        issues.append(MetricIssue('nf-resources', 'not_configured', 'resource_collector_not_configured'))
    else:
        try:
            readings = telemetry.collect(())
            observed_now = max(now, _utc(telemetry.clock()))
            projected, omitted = _resource_metrics(snapshot, readings, age, observed_now)
            metrics.extend(projected)
            issues.extend(omitted)
        except Exception:
            issues.append(MetricIssue('nf-resources', 'unavailable', 'resource_collection_failed'))
    reader = getattr(observer, 'city_workload_rows', None)
    if current_workload_metrics is not None:
        rates, omissions = current_workload_metrics
        metrics.extend(rates)
        issues.extend(omissions)
    elif callable(reader) and isinstance(raw, dict) and raw.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
        try:
            definition, rows = workload_rows if workload_rows is not None else reader(raw)
            pins = [pin for pin in snapshot.scenario_definition_pins or ()
                if pin.scenario_run_id == definition.scenario_run_id
                and pin.scenario_revision == definition.scenario_revision]
            if len(pins) == 1:
                observed_now = max(now, _utc(observer.clock()))
                projected, omitted = _workload_metrics(snapshot, rows, observed_now,
                    clamp_max_age(observer.maximum_age), definition.scenario_revision)
                metrics.extend(projected)
                issues.extend(omitted)
            else:
                issues.append(MetricIssue('traffic', 'missing', 'scenario_revision_unbound'))
        except Exception:
            issues.append(MetricIssue('traffic', 'unavailable', 'workload_observation_failed'))
    else:
        issues.append(MetricIssue('traffic', 'not_configured', 'workload_source_not_configured'))
    probe_metrics, probe_issues, packet_intervals, sampler_receipts = _application_probe_metrics(snapshot, application_probes, now,
        clamp_max_age(float(getattr(observer, 'maximum_age', EVIDENCE_MAX_AGE_SECONDS))), frozenset(packet_timeline_demands))
    metrics.extend(probe_metrics)
    issues.extend(probe_issues)
    bundle = CityMetricBundle(SCHEMA, snapshot.snapshot_revision, tuple(metrics), tuple(issues), age,
        tuple(packet_intervals), tuple(sampler_receipts))
    return _with_metric_bundle(snapshot,bundle,now)


def _with_metric_bundle(snapshot,bundle,now):
    encoded = msgspec.json.encode(bundle).decode()
    evidence_ref = digest(bundle)
    receipt = CollectionReceipt(SOURCE, snapshot.snapshot_revision, 'city', now,
        snapshot.evidence.valid_until, 'partial' if bundle.issues else 'complete', (evidence_ref,), encoded)
    return msgspec.structs.replace(snapshot, collection_receipts=tuple(
        row for row in snapshot.collection_receipts if row.source != SOURCE) + (receipt,))


def project_city_metrics(*, snapshot, now, frames=()):
    """Project typed native facts without renewing evidence or inventing rates."""
    metrics, issues, packet_intervals, sampler_receipts = [], [], [], []
    receipts = [r for r in snapshot.collection_receipts if r.source == SOURCE]
    if len(receipts) == 1:
        try:
            document = msgspec.json.decode(receipts[0].payload_json)
            bundle = msgspec.convert(document, type=CityMetricBundle)
            if (bundle.schema_version != SCHEMA or bundle.snapshot_revision != snapshot.snapshot_revision
                    or receipts[0].source_revision != snapshot.snapshot_revision
                    or receipts[0].evidence_refs != (digest(document),)):
                raise ValueError('metric receipt differs')
            metrics.extend(bundle.metrics)
            issues.extend(bundle.issues)
            packet_intervals.extend(bundle.packet_intervals)
            sampler_receipts.extend(bundle.sampler_receipts)
        except (ValueError, msgspec.ValidationError, msgspec.DecodeError):
            issues.append(MetricIssue('native-metrics', 'conflicting', 'metric_receipt_invalid'))
    elif receipts:
        issues.append(MetricIssue('native-metrics', 'conflicting', 'metric_receipt_ambiguous'))
    else:
        issues.append(MetricIssue('native-metrics', 'not_configured', 'metric_receipt_missing'))
    for run in snapshot.application_census.traffic_runs or () if snapshot.application_census else ():
        for reading in run.measurements or ():
            status = _status(reading.evidence, now)
            binding_status = _run_binding_status(snapshot, run, now)
            if binding_status != 'valid':
                status = binding_status
            if reading.evidence.revision != snapshot.snapshot_revision:
                status = 'conflicting'
            if (reading.session_key != run.session_key or reading.endpoint_revision != run.endpoint_revision
                    or reading.connection_epoch != run.connection_epoch or reading.backend_id != run.observed_backend_id
                    or reading.purpose != run.purpose):
                status = 'conflicting'
            if reading.bytes_observed is None:
                status = 'missing'
            metrics.append(_metric(name=reading.side + '_bytes_observed', value=reading.bytes_observed,
                unit='bytes', statistic='sum', source=reading.evidence.source,
                subject='flow:' + run.flow_id, observed=reading.evidence.observed_at,
                expires=reading.evidence.valid_until, status=status,
                evidence_refs=reading.evidence.evidence_refs, revision=reading.evidence.revision,
                incarnation=reading.connection_epoch, demand=run.demand_id, flow=run.flow_id,
                session=digest(run.session_key), reason='measurement_window_not_supplied'))
    result, seen = [], set()
    for metric in metrics:
        if metric.metric_id in seen:
            continue
        seen.add(metric.metric_id)
        status = metric.status
        if metric.source_revision != snapshot.snapshot_revision:
            status = 'conflicting'
        if status == 'valid' and metric.observed_at > now:
            status = 'conflicting'
        elif status == 'valid' and metric.valid_until is not None and now >= metric.valid_until:
            status = 'stale'
        row = msgspec.to_builtins(msgspec.structs.replace(metric, status=status,
            value=metric.value if status == 'valid' else None))
        row['evidenceRef'] = digest(metric.evidence_refs)
        result.append(row)
    unique_issues = sorted({(i.domain, i.status, i.reason) for i in issues})
    valid_counts = {}
    for row in result:
        if row['status'] == 'valid':
            family = 'nf-resources' if row['subjectRef'].startswith('nf:') else 'traffic'
            valid_counts[family] = valid_counts.get(family, 0) + 1
    expected_nfs = {nf.instance_id for nf in snapshot.nf_instances or ()}
    nf_coverage = []
    for name in ('cpu_usage_cores', 'cpu_throttled_percent', 'memory_working_set_bytes'):
        measured = {row['subjectRef'][3:] for row in result
            if row['name'] == name and row['status'] == 'valid' and row['subjectRef'].startswith('nf:')}
        nf_coverage.append(dict(domain='nf-resources', metric=name,
            status='available' if expected_nfs and measured == expected_nfs else 'partial' if measured else 'missing',
            observedCount=len(measured), expectedCount=len(expected_nfs),
            censusKnown=snapshot.nf_instances is not None, complete=bool(expected_nfs) and measured == expected_nfs,
            missingSubjects=sorted('nf:' + identifier for identifier in expected_nfs - measured),
            cohortDigest=digest(sorted((nf.instance_id, nf.incarnation) for nf in snapshot.nf_instances or ()))))
    return dict(schemaVersion=SCHEMA, metrics=result, packetIntervals=packet_intervals, samplerReceipts=sampler_receipts,
        sourceCoverage=[dict(domain=d, status='available', metricCount=n) for d, n in sorted(valid_counts.items())]
            + nf_coverage + [dict(domain=d, status=s, reason=r) for d, s, r in unique_issues],
        issues=[dict(domain=d, status=s, reason=r) for d, s, r in unique_issues])
