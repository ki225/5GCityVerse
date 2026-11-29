"""Read-only continuity timelines and verified capacity domains for city demands.

Uses the existing immutable city snapshot store and native capacity receipts.
It neither creates a second journal nor treats equal endpoint states as evidence
that an intervening protocol transition did not occur.
"""
from backend.onprem.core.time_codec import iso_datetime
from collections import defaultdict
from copy import deepcopy
from backend.onprem.storage.core.connection import open_db
from dataclasses import asdict
from datetime import datetime
import json
import math
from pathlib import Path

from backend.onprem.domain.capacity.configuration import CapacityProfile
from backend.onprem.core.struct_digest import digest
from backend.onprem.core.errors import ContractError
from backend.onprem.storage.journals.calibration import load_capacity_receipt


def _time(value):
    result = value if isinstance(value, datetime) else iso_datetime(value)
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError('An explicit clock offset is required')
    return result


def _number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def read_city_snapshot_window(history, *, city_id, config_revision, window_start, window_end):
    """Read actual SQLite history plus one bracketing cut on either side.

    Exact reads perform the existing hash/schema verification. No new schema,
    file, latest-version fallback or native calls are introduced.
    """
    start, end = _time(window_start), _time(window_end)
    if end < start:
        raise ValueError('Invalid continuity observation window')
    path = Path(history.path)
    if not path.is_file():
        return ()
    if path.is_symlink():
        raise ValueError('City snapshot store cannot be a symlink')
    with open_db(path, mode='ro', timeout=2) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='city_snapshots'").fetchone() is None:
            return ()
        rows = db.execute('SELECT snapshot_revision,json_extract(value,\'$.evidence.observedAt\') '
                          'FROM city_snapshots WHERE city_id=? AND config_revision=?',
                          (city_id, config_revision)).fetchall()
    timestamps = sorted((_time(stamp), revision) for revision, stamp in rows)
    selected = [row for row in timestamps if start <= row[0] <= end]
    before, after = [row for row in timestamps if row[0] < start], [row for row in timestamps if row[0] > end]
    if before:
        selected.insert(0, before[-1])
    if after:
        selected.append(after[0])
    return tuple(history.read_city_snapshot(city_id, revision) for _, revision in selected)


def _native_registration(snapshot, ue, sample_at):
    """Consume the already corroborated native population producer, not logs.

    The pinned managed UE increments its revision on begin/finish registration
    and retirement. Matching process incarnation and unchanged revision bracket
    no managed registration operation; a revision change is not guessed to be
    re-registration because activation also increments this counter.
    """
    found = []
    for receipt in snapshot.collection_receipts:
        if (receipt.source != 'native-population' or receipt.completeness != 'complete'
                or receipt.observed_at > sample_at
                or receipt.valid_until is None or receipt.valid_until <= sample_at):
            continue
        try:
            document = json.loads(receipt.payload_json)
            for row in document.get('evidence', []):
                if row.get('evidence_ref') not in ue.evidence.evidence_refs:
                    continue
                native = row['native_snapshot']
                if (native.get('schemaVersion') != 'cityverse.ue-control/v1'
                        or native.get('capability') != 'cityverse.free-ran-ue.registration-only/v1'
                        or type(native.get('revision')) is not int or native['revision'] < 1
                        or not native.get('incarnation') or not row.get('pod_identity')
                        or native.get('registrationState') != ue.registration):
                    continue
                if _time(native['lastProtocolEventAt']) > receipt.observed_at:
                    continue
                found.append(dict(incarnation=native['incarnation'], revision=native['revision'],
                    podIdentity=row['pod_identity'], lastProtocolEventAt=native['lastProtocolEventAt'],
                    evidenceRefs=list(receipt.evidence_refs)))
        except (ValueError, TypeError, KeyError):
            continue
    return found[0] if found and all(row == found[0] for row in found) else None


def _sample(snapshot, *, ue_id, service_id, demand_id, scenario_run_id):
    ue = [row for row in snapshot.ues or () if row.ue_id == ue_id]
    sessions = sorted([row for row in snapshot.sessions or () if row.key.ue_id == ue_id and row.service_id == service_id],
                      key=lambda row: (row.key.pdu_session_id, row.key.generation))
    census = snapshot.application_census
    runs = ([row for row in (census.traffic_runs or ())
             if row.scenario_run_id == scenario_run_id and row.demand_id == demand_id]
            if census is not None else [])
    flows = [row for row in snapshot.flows or () if row.scenario_run_id == scenario_run_id
             and row.session_key.ue_id == ue_id and any(run.flow_id == row.flow_id for run in runs)]
    objects = ue + sessions + runs + flows
    at = max([snapshot.evidence.observed_at, *(row.evidence.observed_at for row in objects)])
    def valid_facts(rows):
        return (snapshot.evidence.completeness in {'complete', 'partial'}
            and snapshot.evidence.freshness(at) == 'fresh'
            and all(row.evidence.completeness == 'complete'
                    and row.evidence.revision == snapshot.snapshot_revision
                    and row.evidence.freshness(at) == 'fresh' for row in rows))
    validity = dict(registration=bool(len(ue) == 1 and valid_facts(ue)),
                    session=bool(sessions and valid_facts(sessions)),
                    application=bool(runs and valid_facts(runs)), flow=bool(flows and valid_facts(flows)))
    valid = valid_facts(objects)
    expiry = [snapshot.evidence.valid_until, *(row.evidence.valid_until for row in objects)]
    return dict(observedAt=at.isoformat(), snapshotRevision=snapshot.snapshot_revision,
        evidenceRefs=sorted({ref for row in objects for ref in row.evidence.evidence_refs}),
        registration=ue[0].registration if len(ue) == 1 else 'unknown',
        validUntil=min(expiry).isoformat() if all(expiry) else None,
        nativeRegistration=_native_registration(snapshot, ue[0], at) if len(ue) == 1 else None,
        sessionGenerations=[row.key.generation for row in sessions],
        sessionIds=[row.key.pdu_session_id for row in sessions],
        sessionRefs=[digest(row.key) for row in sessions], flowIds=[row.flow_id for row in flows],
        sessionStates=[row.state for row in sessions], ueIps=[row.ue_ip for row in sessions],
        sessionAbsenceProven=(not sessions and snapshot.sessions is not None
            and snapshot.evidence.completeness == 'complete'
            and snapshot.evidence.freshness(at) == 'fresh'),
        connectionEpochs=[row.connection_epoch for row in flows],
        applicationRunIds=[row.run_id for row in runs],
        appStates=[row.state for row in runs],
        bound=(len(ue) == len(sessions) == len(runs) == len(flows) == 1
               and runs[0].session_key == sessions[0].key == flows[0].session_key
               and runs[0].connection_epoch == flows[0].connection_epoch),
        factValidity=validity, valid=valid)


def _cover(intervals, start, end):
    cursor, gaps = start, []
    for left, right in sorted(intervals):
        left, right = max(start, left), min(end, right)
        if right <= left:
            continue
        if left > cursor:
            gaps.append(dict(start=cursor.isoformat(), end=left.isoformat()))
        cursor = max(cursor, right)
    if cursor < end:
        gaps.append(dict(start=cursor.isoformat(), end=end.isoformat()))
    return gaps


def _packet_timeline(row):
    """Bound sampled forward outages, retaining the sampling uncertainty.

    Successful delivery is the closed receiver cohort, not echo response.
    Consecutive unsuccessful send timestamps use one sender monotonic clock.
    A successful probe on either side bounds recovery; no clock subtraction
    between sender and receiver occurs. Interarrival silence is a separate
    observation and never treats normal probe cadence as a service failure.
    """
    if (row.get('closedCohort') is not True
            or row.get('sourceSchemaVersion') != 'cityverse.application-probe/v1'
            or row.get('measurementDefinitionRef') != 'udp-application-echo-forward-closed-cohort-v1'
            or row.get('protocol') != 'udp' or row.get('direction') != 'UL'
            or not isinstance(row.get('senderClockDomain'), str)
            or not row['senderClockDomain'].startswith('traffic-manager-process:')
            or not isinstance(row.get('clockDomain'), str)
            or not row['clockDomain'].startswith('application-echo-process:')):
        return None
    samples, received = row.get('samples'), row.get('receiverPackets')
    if not isinstance(samples, list) or not samples or not isinstance(received, list):
        return None
    if len(samples) != row['sentPackets']:
        return None
    try:
        ordered = sorted(samples, key=lambda item: item['sequence'])
        sequences = [item['sequence'] for item in ordered]
        sent = [item['sentAt'] for item in ordered]
        if (any(type(value) is not int for value in sequences) or len(set(sequences)) != len(sequences)
                or any(not _number(value) for value in sent)
                or any(b <= a for a, b in zip(sent, sent[1:]))
                or any(b != a + 1 for a, b in zip(sequences, sequences[1:]))):
            return None
        # These producer timestamps and the projected UTC window originate in
        # the same sender process. The receiver has a different clock and is
        # deliberately not subtracted from them. Tolerance is only the UTC
        # projection's microsecond precision, not an unobserved coverage margin.
        if (abs(sent[0] - _time(row['windowStart']).timestamp()) > 1e-6
                or abs(sent[-1] - _time(row['windowEnd']).timestamp()) > 1e-6):
            return None
        delivered = {item['sequence'] for item in received}
        if (len(delivered) != len(received) or not delivered <= set(sequences)
                or len(delivered) != row['receivedPackets']
                or len(set(sequences) - delivered) != row['lostPackets']):
            return None
        opened, closed = row['receiverWindowStart'], row['receiverWindowEnd']
        arrival = sorted(item['receivedAt'] for item in received)
        if (not _number(opened) or not _number(closed) or closed <= opened
                or any(not _number(value) or not opened <= value <= closed for value in arrival)):
            return None
        silence = max(b-a for a, b in zip([opened, *arrival], [*arrival, closed])) * 1000
        if len(sent) < 2:
            return dict(observedReceiverSilenceMs=silence, lowerBoundMs=None,
                        upperBoundMs=None, sampleResolutionMs=None)
        resolution = max(b-a for a, b in zip(sent, sent[1:])) * 1000
        lower, upper, missing_start = 0., resolution, None
        for index, sample in enumerate(ordered):
            if sample['sequence'] not in delivered:
                if missing_start is None:
                    missing_start = index
                lower = max(lower, (sent[index]-sent[missing_start])*1000)
            elif missing_start is not None:
                if missing_start == 0:
                    upper = None
                elif upper is not None:
                    upper = max(upper, (sent[index]-sent[missing_start-1])*1000)
                missing_start = None
        if missing_start is not None:
            upper = None
        return dict(observedReceiverSilenceMs=silence, lowerBoundMs=lower,
                    upperBoundMs=upper, sampleResolutionMs=resolution)
    except (KeyError, TypeError, ValueError):
        return None


def _sampled_window(packets, receipts, *, start, end, cut):
    """Bound real unsent gaps; never fill them with fictitious deliveries.

    The unit is a commissioned forward echo probe, not the separate workload.
    A stable sampler sequence proves which closed cohorts exist. Actual
    successful sends bracket both window edges. Sender and receiver gaps are
    computed separately within their own process clocks, never subtracted.
    """
    answer = dict(definition='closed-forward-probe-sampler-window-bounds/v1',
        measuredTrafficScope='application-probe',
        complete=False, reasonCodes=[], upperBoundMs=None,
        lowerBoundMs=None,
        senderSuccessGapMs=None, receiverSuccessGapMs=None,
        observationDelayBoundMs=None, sentPackets=None, lostPackets=None,
        samplerEpoch=None, firstSequence=None, lastSequence=None)
    if not packets:
        answer['reasonCodes'] = ['sampler_packet_timeline_unavailable']
        return answer
    entries = []
    for row in packets:
        delivered = {item['sequence']: item['receivedAt'] for item in row['receiverPackets']}
        for sample in row['samples']:
            entries.append((sample['sentAt'], row, sample['sequence'], delivered.get(sample['sequence'])))
    entries.sort(key=lambda item: item[0])
    left = [i for i, item in enumerate(entries) if item[0] <= start.timestamp()+1e-6 and item[3] is not None]
    right = [i for i, item in enumerate(entries) if item[0] >= end.timestamp()-1e-6 and item[3] is not None]
    if not left or not right:
        answer['reasonCodes'] = ['sampler_successes_do_not_bracket_window']
        return answer
    first, last = left[-1], right[0]
    selected_entries = entries[first:last+1]
    selected = list({id(item[1]): item[1] for item in selected_entries}.values())
    epochs = {(row.get('samplerEpoch'), row.get('senderClockDomain'), row.get('clockDomain')) for row in selected}
    if len(epochs) != 1 or not next(iter(epochs))[0]:
        answer['reasonCodes'] = ['sampler_or_packet_clock_incarnation_changed']
        return answer
    if any(b['receiverWindowStart'] < a['receiverWindowEnd'] for a,b in zip(selected,selected[1:])):
        answer['reasonCodes'] = ['sampler_receiver_clock_reversed_or_overlapping']
        return answer
    epoch = next(iter(epochs))[0]
    sequences = [row.get('samplerSequence') for row in selected]
    if (any(type(value) is not int or value < 1 for value in sequences)
            or any(b != a+1 for a, b in zip(sequences, sequences[1:]))):
        answer['reasonCodes'] = ['sampler_cohort_sequence_gap_or_duplicate']
        return answer
    answer.update(samplerEpoch=epoch, firstSequence=sequences[0], lastSequence=sequences[-1])
    summaries = []
    scope = ('scenarioRunId', 'demandId', 'ueId', 'serviceId', 'flowId', 'sessionRef', 'connectionEpoch')
    for receipt in receipts:
        if receipt.get('samplerEpoch') != epoch or any(receipt.get(k) != selected[0].get(k) for k in scope):
            continue
        try:
            observed = _time(receipt['observedAt'])
            floor, tail = receipt['samplerFirstRetainedSequence'], receipt['samplerLastSequence']
            if (observed > cut or observed < end or type(floor) is not int or type(tail) is not int
                    or floor < 1 or tail < floor or receipt.get('samplerRetentionFloor', floor) != floor
                    or receipt.get('samplerDroppedCount') != floor-1
                    or type(receipt.get('samplerStopped')) is not bool
                    or not _number(receipt.get('samplerStartedAt'))
                    or receipt['samplerStartedAt'] > selected_entries[0][0]
                    or tail < sequences[-1]):
                continue
            if receipt.get('status') not in (None, 'valid', 'observed', 'summary'):
                if type(receipt.get('samplerSequence')) is int and sequences[0] <= receipt['samplerSequence'] <= sequences[-1]:
                    answer['reasonCodes'] = ['sampler_attempt_failed_inside_window']
                    return answer
                continue
            summaries.append(receipt)
        except (KeyError, TypeError, ValueError):
            continue
    if not summaries:
        answer['reasonCodes'] = ['sampler_retention_or_completion_evidence_unavailable']
        return answer
    # Every retained cohort between the successful boundaries is present.
    # Historical receipts may recover evicted cohorts; no need to fabricate a
    # missing interval merely because a later in-memory buffer has advanced.
    successful = [item for item in selected_entries if item[3] is not None]
    sender_gap = max((b[0]-a[0])*1000 for a, b in zip(successful, successful[1:])) if len(successful)>1 else None
    receiver_times = sorted(item[3] for item in successful)
    receiver_gap = max((b-a)*1000 for a, b in zip(receiver_times, receiver_times[1:])) if len(receiver_times)>1 else None
    try:
        # Closing acknowledgement bounds delivery observation without assuming
        # sender/receiver clock synchronisation. It remains explicit overhead,
        # not a claim that each delivered packet had this latency.
        delays = [(_time(item[1]['observedAt']).timestamp()-item[0])*1000 for item in successful]
        if any(not _number(value) for value in delays):
            raise ValueError()
        delay = max(delays)
    except (KeyError, TypeError, ValueError):
        answer['reasonCodes'] = ['sampler_delivery_observation_bound_unavailable']
        return answer
    actual = [item for item in selected_entries if start.timestamp()-1e-6 <= item[0] <= end.timestamp()+1e-6]
    if sender_gap is None or receiver_gap is None or not actual:
        answer['reasonCodes'] = ['sampler_successes_do_not_bracket_window']
        return answer
    lower, missing_at = 0., None
    for item in actual:
        if item[3] is not None:
            missing_at = None
        else:
            missing_at = item[0] if missing_at is None else missing_at
            lower = max(lower,(item[0]-missing_at)*1000)
    answer.update(complete=True, lowerBoundMs=lower, senderSuccessGapMs=sender_gap,
        receiverSuccessGapMs=receiver_gap, observationDelayBoundMs=delay,
        upperBoundMs=max(sender_gap+delay, receiver_gap),
        sentPackets=len(actual), lostPackets=sum(item[3] is None for item in actual))
    return answer


def build_continuity_assurance(*, snapshots, scenario_run_id, demand_id, ue_id, service_id,
        window_start, window_end, now, max_sample_gap_ms=None, packet_intervals=(), events=(),
        maximum_outage_ms=None, maximum_loss_ratio=None, sampler_receipts=()):
    """Evaluate observed violations first, then explicit evidence coverage.

    Sampling resolution is returned separately from identity/event coverage.
    Packet counts alone do not prove the maximum packet outage. A missing
    threshold or producer is represented as unknown, never as numeric zero.
    """
    start, end, cut = _time(window_start), _time(window_end), _time(now)
    if end <= start or end > cut:
        raise ValueError('A non-empty past continuity window is required')
    if max_sample_gap_ms is not None and (not _number(max_sample_gap_ms) or max_sample_gap_ms == 0):
        raise ValueError('A positive observation resolution is required')
    if maximum_outage_ms is not None and not _number(maximum_outage_ms):
        raise ValueError('A nonnegative outage threshold is required')
    if maximum_loss_ratio is not None and (not _number(maximum_loss_ratio) or maximum_loss_ratio > 1):
        raise ValueError('Packet loss ratio must be in [0, 1]')
    ordered = sorted(snapshots, key=lambda row: row.evidence.observed_at)
    identities = {(row.city_id, row.config_revision) for row in ordered}
    reasons, violations = [], []
    if len(identities) > 1:
        reasons.append('cross_city_or_configuration_history')
        ordered = []
    timeline = [_sample(row, ue_id=ue_id, service_id=service_id,
                        demand_id=demand_id, scenario_run_id=scenario_run_id) for row in ordered
                if row.evidence.observed_at <= cut]
    if any(_time(row['observedAt']) > cut for row in timeline):
        reasons.append('component_observation_after_evaluation_cut')
    timeline = [row for row in timeline if _time(row['observedAt']) <= cut]
    relevant = [row for row in timeline if start <= _time(row['observedAt']) <= end]
    before = [row for row in timeline if _time(row['observedAt']) <= start]
    after = [row for row in timeline if _time(row['observedAt']) >= end]
    bracket = ([before[-1]] if before else []) + relevant + ([after[0]] if after else [])
    # Remove repeated exact cuts while preserving all distinct intermediate cuts.
    bracket = list({row['snapshotRevision']: row for row in bracket}.values())
    bracket.sort(key=lambda row: row['observedAt'])
    usable = [row for row in bracket if row['valid']]
    in_window = [row for row in bracket if start <= _time(row['observedAt']) <= end]
    for row in in_window:
        if row['factValidity']['registration'] and row['registration'] == 'deregistered':
            violations.append('registration_lost')
        if row['sessionAbsenceProven'] or row['factValidity']['session'] and 'inactive' in row['sessionStates']:
            violations.append('pdu_session_not_active')
        if row['factValidity']['application'] and any(state in {'failed', 'completed', 'stopping'} for state in row['appStates']):
            violations.append('application_connection_stopped')
    for field, code in (('sessionGenerations', 'pdu_generation_changed'), ('sessionIds', 'pdu_session_changed'),
                        ('ueIps', 'ue_ip_changed'), ('connectionEpochs', 'application_connection_changed'),
                        ('applicationRunIds', 'application_run_replaced')):
        validity = 'flow' if field == 'connectionEpochs' else 'application' if field == 'applicationRunIds' else 'session'
        known = [tuple(row[field]) for row in in_window if row['factValidity'][validity] and row[field] and None not in row[field]]
        if len(set(known)) > 1:
            violations.append(code)
    native = [row['nativeRegistration'] for row in usable if row['nativeRegistration'] is not None]
    in_window_native = [row['nativeRegistration'] for row in in_window
                        if row['factValidity']['registration'] and row['nativeRegistration'] is not None]
    if len({(row['incarnation'], json.dumps(row['podIdentity'], sort_keys=True)) for row in in_window_native}) > 1:
        violations.append('registered_ue_process_replaced')
    boundaries = bool(before and after and before[-1]['valid'] and after[0]['valid']
                      and before[-1]['validUntil'] is not None
                      and _time(before[-1]['validUntil']) > start)
    all_bound = boundaries and all(row['valid'] and row['bound'] and row['registration'] == 'registered'
        and row['sessionStates'] == ['active'] and row['appStates'] == ['running']
        and all(row['ueIps']) and all(row['sessionGenerations']) and all(row['connectionEpochs']) for row in bracket)
    native_unchanged = (all_bound and len(native) == len(bracket)
        and len({(row['incarnation'], row['revision'], row['lastProtocolEventAt'],
                  json.dumps(row['podIdentity'], sort_keys=True)) for row in native}) == 1)
    stable_binding = all_bound and all(len({tuple(row[field]) for row in bracket}) == 1
        for field in ('sessionGenerations', 'sessionIds', 'ueIps', 'connectionEpochs', 'applicationRunIds'))
    if not stable_binding:
        reasons.append('protected_identity_history_incomplete_or_change_not_localized')
    if not boundaries:
        reasons.append('observation_window_not_bracketed')
    if not all_bound:
        reasons.append('protected_binding_timeline_incomplete')
    if not native_unchanged:
        reasons.append('registration_protocol_timeline_incomplete_or_changed')
    if not relevant:
        reasons.append('no_in_window_sample')
    sample_gaps = []
    if max_sample_gap_ms is not None:
        for left, right in zip(bracket, bracket[1:]):
            duration = (_time(right['observedAt']) - _time(left['observedAt'])).total_seconds() * 1000
            if duration > max_sample_gap_ms:
                sample_gaps.append(dict(start=left['observedAt'], end=right['observedAt'], durationMs=duration))
        if sample_gaps:
            reasons.append('sampling_resolution_exceeded')
    # Existing native managed revisions provide a real producer path. Explicit
    # events may additionally prove a short transition even between two cuts.
    event_rows, event_groups = [], defaultdict(list)
    protected_flows = {(flow.flow_id, digest(flow.session_key), flow.connection_epoch)
        for snapshot in ordered for flow in snapshot.flows or ()
        if flow.scenario_run_id == scenario_run_id and flow.session_key.ue_id == ue_id
        and any(run.demand_id == demand_id and run.service_id == service_id
                and run.flow_id == flow.flow_id and run.session_key == flow.session_key
                for run in ((snapshot.application_census.traffic_runs or ()) if snapshot.application_census else ()))}
    event_kinds = {'registration-lost', 'registration-recreated', 'pdu-released', 'pdu-created',
                   'ue-ip-changed', 'application-reconnected', 'application-stopped'}
    for event in events:
        if (event.get('scenarioRunId'), event.get('demandId'), event.get('ueId')) != (scenario_run_id, demand_id, ue_id):
            continue
        if event.get('kind') not in {'registration-lost', 'registration-recreated', 'nf-crash', 'nf-recovered'}:
            if event.get('serviceId') != service_id:
                continue
            if (event.get('flowId'), event.get('sessionRef'), event.get('connectionEpoch')) not in protected_flows:
                reasons.append('event_protected_binding_unavailable')
                continue
        try:
            at, received = _time(event['eventTime']), _time(event['receivedAt'])
            if not (start <= at <= end and at <= received <= cut and event.get('evidenceRefs')
                    and event.get('source') and event.get('sourceEpoch') and type(event.get('sequence')) is int):
                reasons.append('event_late_or_evidence_unavailable')
                continue
        except (KeyError, TypeError, ValueError):
            reasons.append('event_clock_or_identity_invalid')
            continue
        event_rows.append(event)
        event_groups[(event['source'], event['sourceEpoch'])].append(event['sequence'])
        if event.get('kind') in event_kinds:
            violations.append(event['kind'].replace('-', '_'))
    for sequences in event_groups.values():
        sequence = sorted(set(sequences))
        if len(sequences) != len(sequence) or any(right != left + 1 for left, right in zip(sequence, sequence[1:])):
            reasons.append('event_sequence_gap_or_duplicate')
    packets, intervals, outages = [], [], []
    valid_binding_tuples = {(row['sessionGenerations'][0], row['sessionRefs'][0],
                            row['flowIds'][0], row['connectionEpochs'][0])
                           for row in usable if row['bound']}
    for row in packet_intervals:
        if (row.get('scenarioRunId'), row.get('demandId'), row.get('ueId'), row.get('serviceId')) != (
                scenario_run_id, demand_id, ue_id, service_id):
            continue
        try:
            left, right = _time(row['windowStart']), _time(row['windowEnd'])
            if row.get('observedAt') is not None and not right <= _time(row['observedAt']) <= cut:
                raise ValueError()
            if (row.get('status') != 'valid' or not row.get('evidenceRefs') or not left < right
                    or right > cut or not row.get('measurementDefinitionRef') or not row.get('clockDomain')
                    or not all(type(row.get(key)) is int and row[key] >= 0
                                             for key in ('sentPackets', 'receivedPackets', 'lostPackets'))
                    or row['sentPackets'] <= 0 or row['receivedPackets'] + row['lostPackets'] != row['sentPackets']):
                raise ValueError()
            if any(max(left, a) < min(right, b) for a, b in intervals):
                reasons.append('overlapping_packet_intervals')
                continue
            if (row.get('sessionGeneration'), row.get('sessionRef'), row.get('flowId'), row.get('connectionEpoch')) not in valid_binding_tuples:
                raise ValueError()
            observation = _packet_timeline(row)
            if observation is None:
                raise ValueError()
            intervals.append((left, right))
            packets.append(row)
            outages.append(observation)
            if (start <= left and right <= end and maximum_outage_ms is not None and observation['lowerBoundMs'] is not None
                    and observation['lowerBoundMs'] > maximum_outage_ms):
                violations.append('packet_outage_limit_exceeded')
        except (KeyError, TypeError, ValueError):
            reasons.append('packet_interval_invalid_or_unbound')
    packet_gaps = _cover(intervals, start, end)
    sampled = _sampled_window(packets, sampler_receipts, start=start, end=end, cut=cut) if packet_gaps else None
    actual = [(row, sample) for row in packets for sample in row['samples']
              if start.timestamp()-1e-6 <= sample['sentAt'] <= end.timestamp()+1e-6]
    sent = len(actual) if actual else None
    lost = sum(sample['sequence'] not in {p['sequence'] for p in row['receiverPackets']}
               for row, sample in actual) if actual else None
    loss = lost / sent if sent else None
    cohort_complete = not packet_gaps or sampled is not None and sampled['complete']
    if (cohort_complete and all(row.get('closedCohort') is True for row in packets)
            and maximum_loss_ratio is not None and loss is not None and loss > maximum_loss_ratio):
        violations.append('packet_loss_limit_exceeded')
    if packet_gaps and not (sampled and sampled['complete']):
        reasons.append('packet_observation_window_incomplete')
        reasons.extend(sampled['reasonCodes'])
    if maximum_outage_ms is None or maximum_loss_ratio is None:
        reasons.append('packet_acceptance_threshold_undefined')
    if len(outages) != len(packets) or not packets:
        reasons.append('packet_arrival_timeline_unavailable')
    if not (sampled and sampled['complete']) and any(item['upperBoundMs'] is None or maximum_outage_ms is None
           or item['upperBoundMs'] > maximum_outage_ms + 1e-6 for item in outages):
        reasons.append('packet_outage_sampling_bound_exceeds_target_or_unknown')
    if sampled and sampled['complete'] and (maximum_outage_ms is None or sampled['upperBoundMs'] > maximum_outage_ms+1e-6):
        reasons.append('packet_outage_sampling_bound_exceeds_target_or_unknown')
    if (sampled and sampled['complete'] and maximum_outage_ms is not None
            and sampled['lowerBoundMs'] > maximum_outage_ms):
        violations.append('packet_outage_limit_exceeded')
    status = 'violated' if violations else 'unknown' if reasons else 'satisfied'
    observed_bounds = [item['lowerBoundMs'] for item in outages if item['lowerBoundMs'] is not None]
    if sampled and sampled['complete']:
        observed_bounds.append(sampled['lowerBoundMs'])
    return dict(schemaVersion='cityverse.continuity-assurance/v1', scenarioRunId=scenario_run_id,
        demandId=demand_id, ueId=ue_id, serviceId=service_id, status=status,
        windowStart=start.isoformat(), windowEnd=end.isoformat(), evaluatedAt=cut.isoformat(),
        reasonCodes=sorted(set(reasons)), violations=sorted(set(violations)), samples=bracket,
        events=event_rows, sampleGaps=sample_gaps, registrationProtocolUnchanged=native_unchanged,
        sampledBindingsUnchanged=all_bound and not violations, packetCoverageGaps=packet_gaps,
        packetMeasuredTrafficScope='application-probe',
        packetSamplingWindow=sampled, packetCohortComplete=cohort_complete,
        packetLossRatio=loss, sentPackets=sent, lostPackets=lost,
        maxObservedOutageMs=max(observed_bounds) if observed_bounds else None,
        packetOutageObservations=outages,
        outageMeasurementDefinitionRef='closed-forward-probe-consecutive-loss-span-bounds/v1',
        evidenceRefs=sorted({ref for sample in bracket for ref in sample['evidenceRefs']}
                            | {ref for row in packets + event_rows for ref in row['evidenceRefs']}))


def project_capacity_evidence(profiles, requirements=(), *, now):
    """Expose the existing native measured envelope, never predict from CPU.

    A configured profile becomes verified only after the existing native trace
    loader independently reproduces it. Paths remain private; public references
    contain its digest. Domain mismatch is unknown, never extrapolated capacity.
    """
    instant = _time(now).timestamp()
    output = []
    for raw in profiles:
        profile = raw if isinstance(raw, CapacityProfile) else CapacityProfile(**raw)
        domain = {key: value for key, value in asdict(profile).items() if key != 'calibration_evidence'}
        answer = dict(profileId=profile.profile_id, status='unknown', verifiedDomain=domain,
                      evidenceRefs=[], reasonCodes=[], matches=[])
        try:
            scheme, sha, path = profile.calibration_evidence.split(':', 2)
            if scheme != 'sha256':
                raise ValueError('Pinned native receipt required')
            result = load_capacity_receipt(Path(path), sha, now=instant)
            if result['capacity_profile'] != asdict(profile):
                raise ValueError('Configured profile differs from native receipt')
            answer.update(status='verified', evidenceRefs=['sha256:' + sha],
                          definition=result['definition'], measuredTargetId=result['measured_target_id'],
                          resourceClass=result['calibration_resource_class'])
            effect = result.get('service_effect_calibration')
            if effect:
                answer['serviceEffectSource'] = dict(schemaVersion=effect['schemaVersion'],
                    definitionRef=effect['definitionRef'], metric=effect['metric'],
                    unit=effect['unit'], statistic=effect['statistic'],
                    trialCount=len(effect['trials']), limitations=deepcopy(effect['limitations']),
                    evidenceRefs=sorted({row['evidenceRef'] for row in effect['trials']}),
                    validUntil=min(row['validUntil'] for row in effect['trials']))
        except (OSError, ValueError, KeyError, TypeError, ContractError):
            answer['reasonCodes'] = ['native_capacity_receipt_unavailable_or_outdated']
        for requirement in requirements:
            needed = ('nf_type', 'hardware_id', 'software_version', 'traffic_profile',
                      'cpu_cores', 'memory_bytes', 'load_bps')
            exact_metric = all(requirement.get(key) == getattr(profile, key)
                               for key in ('load_metric_name', 'load_metric_source', 'load_metric_scope'))
            exact_class = (answer['status'] == 'verified'
                and requirement.get('calibration_resource_class') == answer['resourceClass']
                and requirement.get('measurement_source_target_id', requirement.get('target_id')) == answer['measuredTargetId'])
            try:
                supported = (answer['status'] == 'verified' and exact_metric and exact_class
                    and profile.supports(**{key: requirement[key] for key in needed}, now=instant))
            except (KeyError, ValueError, TypeError, ContractError):
                supported = False
            answer['matches'].append(dict(targetId=requirement.get('target_id'),
                status='supported' if supported else 'unknown',
                reasonCodes=[] if supported else ['capacity_query_outside_verified_domain']))
        answer['selectionStatus'] = 'evaluated' if requirements else 'not_requested'
        output.append(answer)
    return output
