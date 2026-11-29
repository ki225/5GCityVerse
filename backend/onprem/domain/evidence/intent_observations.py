"""intent observations responsibilities."""
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, NO_SKEW_WINDOW, age_fresh
from backend.onprem.domain.intents.contracts import spaced_json_digest
import math
from copy import deepcopy
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.evidence.observations import Metric, ObservationSnapshot
from backend.onprem.domain.intents.contracts import finite, objective_targets
from backend.onprem.domain.intents.quality_targets import PROBE_OBJECTIVE_METRICS


def measurement_plan(config=None):
    config = config or {}
    duration = finite(config.get('window_seconds', 5), 'effect window', 1)
    import math
    count = config.get('consecutive_windows', max(3, math.ceil(30 / duration)+1))
    if type(count) is not int or not 3 <= count <= 12:
        raise ContractError('invalid_effect_window_count')
    minimum = finite(config.get('minimum_evaluation_seconds', 30), 'effect duration', 30)
    if duration * count < minimum:
        raise ContractError('effect_evaluation_duration_too_short')
    # A number alone cannot establish a commissioned native warmup bound.
    warmup = config.get('warmup_seconds')
    source = config.get('warmup_source_ref')
    if warmup is not None:
        warmup = finite(warmup, 'effect warmup', 0)
        if not isinstance(source, str) or not source.strip():
            raise ContractError('effect_warmup_source_missing')
    elif source:
        raise ContractError('effect_warmup_duration_missing')
    return dict(minimum_window_seconds=duration, consecutive_windows=count,
                minimum_evaluation_seconds=minimum, warmup_seconds=warmup,
                warmup_source_ref=source, warmup_status='configured_unverified' if warmup is not None else 'unknown',
                # The current native capability has no burst/warmup attestation.
                # A source label in configuration is not such an attestation.
                warmup_bound_verified=False,
                acquisition_alignment_budget_seconds=duration,
                closing_native_budget_seconds=finite(config.get('closing_native_budget_seconds', 15), 'closing native budget', 15),
                required_remaining_seconds=duration * count + duration + (warmup or 0) + finite(config.get('closing_native_budget_seconds', 15), 'closing native budget', 15),
                basis='receiver-contiguous-multi-window-protocol/v1')

def declared_directions(snapshot, tokens):
    """Typed workload scope is immutable input, never inferred from missing metrics."""
    from backend.onprem.domain.intents.contracts import compact_json_digest
    context = snapshot.spatial_context
    if context.get('source') != 'typed-native-scenario-workload':
        return {(t,d) for t in tokens for d in ('ul','dl')}
    declaration = context.get('workloadDeclaration') or {}
    scenario = context.get('scenario') or {}
    directions = declaration.get('directions')
    if (declaration.get('schemaVersion') != 'cityverse.typed-workload-declaration/v1'
            or declaration.get('definitionDigest') != compact_json_digest(scenario)
            or declaration.get('scenarioRunId') != scenario.get('scenarioRunId')
            or not declaration.get('scenarioRunId') or type(directions) is not dict
            or set(directions) != {s.key.token for s in snapshot.sessions}
            or any(type(ds) is not list or not ds or len(set(ds)) != len(ds)
                   or not set(ds) <= {'ul','dl'} for ds in directions.values())
            or not set(tokens) <= directions.keys()):
        raise ContractError('typed_workload_direction_declaration_invalid')
    return {(t,d) for t in tokens for d in directions[t]}


def directional_metrics(snapshot, tokens, suffix):
    names = {d + suffix for d in ('ul', 'dl')}
    rows = [m for m in snapshot.metrics if m.resource_id in tokens and m.name in names]
    expected = {(t, d+suffix) for t,d in declared_directions(snapshot,tokens)}
    values = {(m.resource_id, m.name): m for m in rows}
    if (set(values) != expected or len(rows) != len(expected) or any(
            m.unit != 'bps' or m.scope != 'per_session' or m.statistic != 'mean'
            or m.validity != 'valid' or m.value is None or m.value < 0 for m in rows)):
        return {}
    return values


def normalize_protocol(plan):
    """Revalidate a producer's descriptor against the minimum evaluation gates."""
    if not isinstance(plan, dict):
        raise ContractError('invalid_effect_measurement_protocol')
    return measurement_plan(dict(window_seconds=plan.get('minimum_window_seconds', 5),
        consecutive_windows=plan.get('consecutive_windows', 7),
        minimum_evaluation_seconds=plan.get('minimum_evaluation_seconds', 30),
        warmup_seconds=plan.get('warmup_seconds'), warmup_source_ref=plan.get('warmup_source_ref'),
        closing_native_budget_seconds=plan.get('closing_native_budget_seconds', 15)))


def series_evidence(before, windows, tokens, not_before, plan, *, handoff_keys=()):
    """Check every supplied window in acquisition order; never select a best one."""
    reasons, intervals, offered, received = [], [], [], []
    stream_ends={}; stream_starts={}
    if len(windows) != plan['consecutive_windows']:
        reasons.append('continuous_window_count_mismatch')
    cutoff = not_before + (plan['warmup_seconds'] or 0)
    def identity(snapshot, exclude=()):
        # Exclude measurement clocks, retaining the producer's actual identities.
        fields = ('session_key','upf_target_id','upf_epoch','pfcp_seid','pdr_ids','far_ids',
                  'application_instance_id','application_pod_uid','endpoint_revision')
        return (tuple(s for s in snapshot.sessions if s.key.token not in exclude), tuple(tuple((k,repr(p.get(k))) for k in fields) +
            (('receivers',repr(sorted((r.get('flow_id'),r.get('receiver_id'))
                for r in p.get('receiver_path_evidence',())))),) for p in snapshot.path_evidence if p.get('session_key') not in exclude))
    if windows and identity(before, handoff_keys) != identity(windows[0], handoff_keys):
        reasons.append('baseline_receiver_flow_or_native_identity_changed')
    for snapshot in windows:
        rx = directional_metrics(snapshot, tokens, '_throughput')
        tx = directional_metrics(snapshot, tokens, '_offered_bps')
        if not rx or not tx:
            reasons.append('typed_receiver_or_sender_evidence_missing')
            continue
        for key,metric in {**rx,**tx}.items():
            start,end=metric.observed_at-metric.window_seconds,metric.observed_at
            if start<cutoff or metric.window_seconds<plan['minimum_window_seconds']:
                reasons.append('window_before_warmup_or_too_short')
            if key in stream_ends and abs(start-stream_ends[key])>.001:
                reasons.append('receiver_windows_not_contiguous')
            stream_starts.setdefault(key,start); stream_ends[key]=end
        intervals.append((max(m.observed_at-m.window_seconds for m in (*rx.values(),*tx.values())),
                          min(m.observed_at for m in (*rx.values(),*tx.values()))))
        if identity(snapshot) != identity(windows[0]):
            reasons.append('receiver_flow_or_native_identity_changed')
        if (not before.traffic_request_id or snapshot.traffic_request_id != before.traffic_request_id
                or not before.demand_revision or snapshot.demand_revision != before.demand_revision
                or not before.cohort_digest or snapshot.cohort_digest != before.cohort_digest
                or tuple(s.key for s in snapshot.sessions) != tuple(s.key for s in before.sessions)):
            reasons.append('measurement_identity_or_demand_changed')
        offered.append({k: m.value for k, m in tx.items()})
        received.append({k: m.value for k, m in rx.items()})
    old_tx = directional_metrics(before, tokens, '_offered_bps')
    old_rx = directional_metrics(before, tokens, '_throughput')
    if not old_tx or not old_rx:
        reasons.append('baseline_typed_evidence_missing')
    elif any(set(tx) != set(old_tx) or any(abs(tx[k] - m.value) > max(1, m.value * .05)
                for k, m in old_tx.items()) for tx in offered):
        reasons.append('sender_offered_load_changed')
    if old_rx and old_tx and intervals:
        baseline={**old_rx,**old_tx}
        first={**directional_metrics(windows[0],tokens,'_throughput'),
               **directional_metrics(windows[0],tokens,'_offered_bps')}
        if any(k not in first or abs(m.window_seconds-first[k].window_seconds)>.1 for k,m in baseline.items()):
            reasons.append('baseline_receiver_sender_window_mismatch')
    if stream_ends and min(stream_ends.values())-max(stream_starts.values()) < plan['minimum_evaluation_seconds']:
        reasons.append('insufficient_evaluation_duration')
    if len({s.observation_id for s in windows}) != len(windows):
        reasons.append('duplicate_receiver_window')
    complete = not reasons and bool(received)
    stable = complete and all(max(row[k] for row in received) - min(row[k] for row in received)
                             <= max(1, max(row[k] for row in received) * .05) for k in received[0])
    improvements = []
    if complete:
        for key, metric in old_rx.items():
            baseline = metric.value
            current = sum(row[key] for row in received) / len(received)
            improvements.append(dict(session_key=key[0], metric=key[1], before_bps=baseline,
                after_bps=current, delta_bps=current-baseline,
                percent=(current-baseline)*100/baseline if baseline else None))
    return dict(measurement_protocol=plan, evaluation_window_ids=[s.observation_id for s in windows],
        evaluation_intervals=intervals, continuous_windows_verified=complete,
        observed_stable=stable, steady_state_verified=False,
        steady_state_status=('burst_warmup_unverified' if stable and plan['warmup_seconds'] is not None else
                             'burst_warmup_unknown' if stable else 'unconfirmed'),
        measurement_reasons=sorted(set(reasons)), throughput_changes=improvements,
        improved=bool(complete and stable and any(x['delta_bps'] > max(1, x['before_bps']*.05)
                      for x in improvements) and all(x['delta_bps'] >= -max(1, x['before_bps']*.05)
                      for x in improvements)), physical_capacity={'status':'unknown','fact':None})


def authority_projection(value):
    if not isinstance(value,dict):raise ContractError('native_consistency_authority_unavailable')
    result=deepcopy({k:v for k,v in value.items() if k not in {'result','lastEstablishedAt'}})
    result['reservedSessions']=deepcopy(value.get('result',{}).get('reservedSessions'))
    return result


def changed_paths(first,second,path='root'):
    if type(first) is not type(second):return [path]
    if isinstance(first,dict):
        result=[]
        for key in sorted(set(first)|set(second)):
            if key not in first or key not in second:result.append(path+'.'+key)
            else:result.extend(changed_paths(first[key],second[key],path+'.'+key))
        return result[:32]
    if isinstance(first,(list,tuple)):
        if len(first)!=len(second):return [path+'.length']
        return [p for i,(a,b) in enumerate(zip(first,second)) for p in changed_paths(a,b,path+'['+str(i)+']')][:32]
    return [] if first==second else [path]


def _number(value):
    if type(value) not in (int,float) or not math.isfinite(value) or value<0:
        raise ContractError('continuous_trace_numeric_invalid')
    return value


def validate_trace(trace, *, cutoff, deadline, minimum_seconds=30):
    """All whole intervals, in source acquisition order, with separate clocks."""
    if not isinstance(trace,dict) or not 1<=len(trace.get('streams',()))<=200:
        raise ContractError('continuous_trace_invalid')
    coverage=[]; ids=set(); jobs=set(); processes=set(); histories=[]
    fields=('job_id','ue_pod_uid','server_pod_uid','session_key','direction','offered_bps',
            'generation','binding','round_fence','route')
    for flow in trace['streams']:
        identity=flow['identity']; key=(identity['session_key'],identity['direction'])
        if (key in ids or identity.get('job_id') in jobs or key[1] not in ('ul','dl')
                or any(not identity.get(k) for k in fields[:6])):
            raise ContractError('continuous_trace_identity_invalid')
        ids.add(key)
        jobs.add(identity['job_id'])
        if set(flow.get('native_processes',{}))!={'client','server'}:
            raise ContractError('continuous_trace_native_process_missing')
        rx='server' if key[1]=='ul' else 'client'; tx='client' if rx=='server' else 'server'
        if flow.get('receiver_role')!=rx or flow.get('sender_role')!=tx:
            raise ContractError('continuous_trace_direction_invalid')
        cookie=None
        for role in (rx,tx):
            native=flow['native_processes'][role]
            if (type(native.get('pid')) is not int or native['pid']<=0
                    or not native.get('starttime') or not native.get('boot_id')):
                raise ContractError('continuous_trace_native_process_missing')
            process=(identity['ue_pod_uid'] if role=='client' else identity['server_pod_uid'],
                     native['pid'],str(native['starttime']),native['boot_id'])
            if process in processes:
                raise ContractError('continuous_trace_native_process_reused')
            processes.add(process)
            rows=flow['streams'][role]
            if not 3<=len(rows)<=120:
                raise ContractError('continuous_trace_history_invalid')
            first=rows[0]; previous=None
            for row in rows:
                if (any(row.get(k)!=identity.get(k) for k in fields)
                        or row.get('role')!=role or row.get('sender') is not (role==tx)
                        or row.get('source')!='native-iperf3-json-stream'
                        or row.get('source_clock_verified') is not True):
                    raise ContractError('continuous_trace_identity_or_clock_changed')
                if not row.get('cookie') or cookie is not None and row['cookie']!=cookie:
                    raise ContractError('continuous_trace_cookie_changed')
                cookie=row['cookie']
                for field in ('source_epoch_lower','source_epoch_upper','accounting_timestamp','clock_mapping'):
                    if row.get(field)!=first.get(field):
                        raise ContractError('continuous_trace_accounting_phase_changed')
                phase=row.get('accounting_timestamp') or {}; mapping=row.get('clock_mapping') or {}
                if (phase.get('schema')!='cityverse.iperf-accounting/v2'
                        or phase.get('clock')!='CLOCK_BOOTTIME' or mapping.get('boot_id')!=native['boot_id']):
                    raise ContractError('continuous_trace_accounting_clock_invalid')
                pb,pa=_number(phase.get('before_usec')),_number(phase.get('after_usec'))
                wb,wa=_number(mapping.get('wall_before')),_number(mapping.get('wall_after'))
                bb,ba=_number(mapping.get('boottime_before')),_number(mapping.get('boottime_after'))
                resolution=_number(mapping.get('resolution_seconds',0))
                if pb>pa or pa-pb>1_000_000 or wb>wa or bb>ba or resolution>.1:
                    raise ContractError('continuous_trace_accounting_clock_invalid')
                if mapping.get('resolution_applied') is not True:ba+=resolution
                a,b=_number(row['relative_start']),_number(row['relative_end'])
                seconds=_number(row['seconds']); size=row['bytes']; rate=_number(row['bits_per_second'])
                if (seconds<=0 or b<=a or abs(b-a-seconds)>.001 or type(size) is not int or size<0
                        or abs(rate-size*8/seconds)>max(1,rate*.001)
                        or previous is not None and abs(a-previous)>.001):
                    raise ContractError('continuous_trace_gap_duplicate_or_counter_invalid')
                previous=b
                lo,hi=_number(row['source_start_lower']),_number(row['source_start_upper'])
                elo,ehi=_number(row['source_end_lower']),_number(row['source_end_upper'])
                if (lo>hi or elo>ehi or hi>=elo or lo<cutoff or ehi>deadline
                        or row.get('source_start')!=hi or row.get('source_end')!=elo):
                    raise ContractError('continuous_trace_outside_phase_or_deadline')
                epoch_lo,epoch_hi=_number(row['source_epoch_lower']),_number(row['source_epoch_upper'])
                if (abs(epoch_lo-(pb/1_000_000+wb-ba))>.000001 or
                        abs(epoch_hi-(pa/1_000_000+wa-bb))>.000001 or
                        epoch_lo>epoch_hi or any(abs(left-right)>.000001 for left,right in
                        ((lo,epoch_lo+a),(hi,epoch_hi+a),(elo,epoch_lo+b),(ehi,epoch_hi+b)))):
                    raise ContractError('continuous_trace_accounting_epoch_invalid')
                if role==rx:
                    packets,lost=row.get('packets'),row.get('lost_packets')
                    if type(packets) is not int or type(lost) is not int or not 0<=lost<=packets:
                        raise ContractError('continuous_trace_receiver_packets_missing')
            coverage.append((rows[0]['source_start_upper'],rows[-1]['source_end_lower']))
        histories.append(flow)
    begin=max(a for a,b in coverage); end=min(b for a,b in coverage)
    if end-begin<minimum_seconds:
        raise ContractError('continuous_trace_common_coverage_insufficient')
    for field,actual in (('common_coverage_start',begin),('common_coverage_end',end),('common_coverage_seconds',end-begin)):
        if abs(_number(trace.get(field))-actual)>.001:
            raise ContractError('continuous_trace_common_coverage_mismatch')
    return histories,begin,end


def historical_snapshots(trace):
    """Receiver-only frames carry receipt identities, never copied native facts."""
    frames=[]
    for flow in trace['streams']:
        identity=flow['identity']; direction=identity['direction']; token=identity['session_key']
        for row in flow['streams'][flow['receiver_role']]:
            ident=spaced_json_digest(row, allow_nan=True)
            frames.append(ObservationSnapshot(ident,row['source_end_lower'],identity['job_id'],
                metrics=(Metric(direction+'_throughput',row['bits_per_second'],'bps',row['source'],
                    row['source_end_lower'],row['seconds'],token),),
                traffic_request_id=(identity.get('round_fence') or {}).get('roundId','')))
    return tuple(frames)


def matched_baseline(before_trace,after_trace,tokens,action_cutoff,valid_from=0,effect_bridges=(),expected_directions=None):
    """Require two journal-fenced native phases, never a point-rate baseline."""
    if before_trace is None:return None,[],['baseline_continuous_policy_phase_unavailable']
    try:
        if not all((t.get('journal_witness') or {}).get('verified') is True for t in (before_trace,after_trace)):
            return None,[],['policy_phase_journal_unverified']
        for trace in (before_trace,after_trace):
            witness=trace['journal_witness']
            if witness.get('opening')!=witness.get('closing') or witness.get('opening',{}).get('verified') is not True:
                return None,[],['policy_phase_journal_changed']
        if (before_trace['phase_started_at']<valid_from or action_cutoff>=before_trace['phase_deadline']):
            return None,[],['baseline_original_validity_expired']
        previous_journal=before_trace['journal_witness']['closing']
        current_journal=after_trace['journal_witness']['opening']
        if (not previous_journal.get('other_operations_digest') or
                previous_journal.get('other_operations_digest')!=current_journal.get('other_operations_digest') or
                previous_journal.get('operation_id')!=current_journal.get('operation_id')):
            return None,[],['policy_timeline_changed_between_phases']
        old,_,_=validate_trace(before_trace,cutoff=before_trace['phase_started_at'],
            deadline=min(before_trace['phase_deadline'],before_trace['phase_closed_at'],action_cutoff))
        bridges=_authorized_bridges(effect_bridges,before_trace,after_trace)
        def scope(trace):
            value=deepcopy(trace['phase_scope'])
            value.get('authority',{}).pop('policyRevision',None)
            return value
        if scope(before_trace)!=scope(after_trace) and not bridges:
            return None,[],['baseline_policy_demand_or_owner_changed']
        for trace in (before_trace,after_trace):
            if not trace.get('native_configuration_revision'):
                return None,[],['native_qer_phase_readback_missing']
            rates={(m.get('resource_id'),m.get('name')):m for m in trace.get('native_qer_readback',())}
            wanted={(t,'qer_'+d+'_cap_bps') for t in tokens for d in ('ul','dl')}
            if not wanted<=rates.keys():return None,[],['native_qer_phase_readback_missing']
            for key in wanted:
                metric=rates[key]
                if (metric.get('source')!='native-upf-qer' or metric.get('unit')!='bps' or
                        metric.get('validity')!='valid' or metric.get('value') is None or
                        not age_fresh(trace['phase_closed_at']-metric['observed_at'], NO_SKEW_WINDOW)):
                    return None,[],['native_qer_phase_readback_invalid']
        previous={(f['identity']['session_key'],f['identity']['direction']):f for f in old}
        current={(f['identity']['session_key'],f['identity']['direction']):f for f in after_trace['streams']}
        changes=[]
        expected = expected_directions if expected_directions is not None else {(t,d) for t in tokens for d in ('ul','dl')}
        for token in tokens:
            for direction in sorted(d for t,d in expected if t==token):
                key=(token,direction);old_flow=previous.get(key);new_flow=current.get(key)
                bridged=any(token in b.session_keys for b in bridges)
                if old_flow is None or new_flow is None:
                    return None,[],['baseline_continuous_job_or_identity_changed']
                if bridged:
                    allowed={'job_id','server_pod_uid','route','scenario_transition'}
                    a={k:v for k,v in old_flow['identity'].items() if k not in allowed}
                    b={k:v for k,v in new_flow['identity'].items() if k not in allowed}
                    if a!=b:return None,[],['transition_changed_pdu_or_offered_identity']
                elif (old_flow['identity']!=new_flow['identity'] or
                        old_flow['native_processes']!=new_flow['native_processes']):
                    return None,[],['baseline_continuous_job_or_identity_changed']
                for role in (old_flow['receiver_role'],old_flow['sender_role']):
                    a,b=old_flow['streams'][role],new_flow['streams'][role]
                    same_job_clock=(a[0]['cookie']==b[0]['cookie'] and a[0]['accounting_timestamp']==b[0]['accounting_timestamp']
                                    and a[0]['clock_mapping']==b[0]['clock_mapping'])
                    if (not bridged and not same_job_clock or abs(sum(r['seconds'] for r in a)-sum(r['seconds'] for r in b))>
                                max(.1,sum(r['seconds'] for r in a)*.05)):
                        return None,[],['baseline_window_or_accounting_phase_changed']
                    if role==old_flow['sender_role']:
                        ar=sum(r['bytes'] for r in a)*8/sum(r['seconds'] for r in a)
                        br=sum(r['bytes'] for r in b)*8/sum(r['seconds'] for r in b)
                        if abs(ar-br)>max(1,ar*.05) or min(ar,br)<old_flow['identity']['offered_bps']*.8:
                            return None,[],['baseline_sender_offered_load_changed']
                a=old_flow['streams'][old_flow['receiver_role']];b=new_flow['streams'][new_flow['receiver_role']]
                old_rate=sum(r['bytes'] for r in a)*8/sum(r['seconds'] for r in a)
                new_rate=sum(r['bytes'] for r in b)*8/sum(r['seconds'] for r in b)
                changes.append(dict(session_key=token,metric=direction+'_throughput',before_bps=old_rate,
                    after_bps=new_rate,delta_bps=new_rate-old_rate,
                    percent=(new_rate-old_rate)*100/old_rate if old_rate else None))
        return True,changes,[]
    except (KeyError,TypeError,ValueError):
        return None,[],['baseline_native_trace_invalid_or_after_installation']


def historical_throughput_verdict(objective, tokens, flows, coverage_seconds):
    from backend.onprem.domain.evidence.observations import ObjectiveVerdict
    supported = (objective.scope == 'per_session' and objective.statistic == 'mean'
                 and objective.unit == 'bps' and objective.metric in ('ul_throughput', 'dl_throughput')
                 and coverage_seconds >= objective.window_seconds)
    missing, failed = [], []
    for token in tokens:
        flow = flows.get((token, objective.metric[:2])) if supported else None
        if flow is None:
            missing.append(token)
            continue
        rows = flow['streams'][flow['receiver_role']]
        if any(row['bits_per_second'] < objective.target if objective.direction == 'at_least'
               else row['bits_per_second'] > objective.target for row in rows):
            failed.append(token)
    status = 'unknown' if not tokens or missing else 'failed' if failed else 'passed'
    return ObjectiveVerdict(objective.metric, status, tuple(tokens), tuple(missing), tuple(failed))


def trace_evidence(intent,before,after,tokens,trace,cutoff,protocol,now,maximum_regression_percent=5,
                   baseline_trace=None,action_cutoff=None,effect_bridges=()):
    deadline = trace['phase_deadline']
    if intent.valid_until is not None:
        deadline = min(intent.valid_until, deadline)
    flows,begin,end=validate_trace(trace,cutoff=cutoff,deadline=deadline,
                                 minimum_seconds=protocol['minimum_evaluation_seconds'])
    expected=declared_directions(before,tokens)
    selected={(f['identity']['session_key'],f['identity']['direction']):f for f in flows
              if f['identity']['session_key'] in tokens}
    reasons=[]; comparison=[]; changes=[]; stable=True
    if set(selected)!=expected:reasons.append('continuous_target_direction_coverage_missing')
    if declared_directions(after,tokens)!=expected:
        reasons.append('continuous_target_direction_declaration_changed')
    if (before.spatial_context.get('workloadDeclaration') != after.spatial_context.get('workloadDeclaration')):
        reasons.append('continuous_target_direction_declaration_changed')
    current={s.key.token:s for s in after.sessions}
    baseline={s.key.token:s for s in before.sessions}
    all_flows={(f['identity']['session_key'],f['identity']['direction']):f for f in flows}
    protected_met=True
    protected = (set(baseline)&set(current))-set(tokens)
    protected_directions=declared_directions(before,protected)
    if declared_directions(after,protected)!=protected_directions:
        protected_met=False
    for token in protected:
        for direction in sorted(d for t,d in protected_directions if t==token):
            flow=all_flows.get((token,direction))
            old=[m for m in before.metrics if m.resource_id==token and m.name==direction+'_throughput'
                 and m.unit=='bps' and m.validity=='valid' and m.value is not None]
            protected_met &= bool(flow is not None and len(old)==1 and all(
                r['bits_per_second']>=old[0].value*(1-maximum_regression_percent/100)
                for r in flow['streams'][flow['receiver_role']]))
    for (token,d),flow in selected.items():
        identity=flow['identity']; binding=identity.get('binding') or {}; session=current.get(token)
        if (session is None or binding.get('supi')!=session.key.supi
                or str(binding.get('sessionId'))!=str(session.key.pdu_session_id)
                or binding.get('smContextRef')!=session.key.established_epoch
                or binding.get('podUid')!=identity['ue_pod_uid']):
            reasons.append('continuous_native_session_binding_changed')
        rows=flow['streams'][flow['receiver_role']]; senders=flow['streams'][flow['sender_role']]
        if any(now-group[-1]['source_end_lower']>EVIDENCE_MAX_AGE_SECONDS or group[-1]['source_end_upper']>now
               for group in (rows,senders)):
            reasons.append('continuous_final_receiver_not_current')
        rx_values=[r['bits_per_second'] for r in rows]
        stable &= max(rx_values)-min(rx_values)<=max(1,max(rx_values)*.05)
        old_rx=[m for m in before.metrics if m.resource_id==token and m.name==d+'_throughput'
                and m.unit=='bps' and m.validity=='valid']
        old_tx=[m for m in before.metrics if m.resource_id==token and m.name==d+'_offered_bps'
                and m.unit=='bps' and m.validity=='valid']
        same_load=len(old_tx)==1 and all(abs(r['bits_per_second']-old_tx[0].value)<=max(1,old_tx[0].value*.05) for r in senders)
        sender_limited=any(r['bits_per_second']<identity['offered_bps']*.8 for r in senders)
        comparable=bool(same_load and not sender_limited and len(old_rx)==1 and baseline.get(token)==session
                        and all(abs(r['seconds']-old_rx[0].window_seconds)<=.1 for r in rows))
        comparison.append(comparable)
        if sender_limited:reasons.append('sender_offered_below_configured_load')
        if comparable:
            seconds=sum(r['seconds'] for r in rows); rate=sum(r['bytes'] for r in rows)*8/seconds
            old=old_rx[0].value
            changes.append(dict(session_key=token,metric=d+'_throughput',before_bps=old,after_bps=rate,
                                delta_bps=rate-old,percent=(rate-old)*100/old if old else None))
    # Each requested per-session throughput SLA must pass EVERY complete interval.
    # RTT/p95/group objectives need their own synchronized historical producer.
    historical = [(o, historical_throughput_verdict(o, objective_targets(o, intent.intent_id, tokens), selected,
                                                   end-begin).status == 'passed') for o in intent.objectives]
    objectives_met = all(met for _, met in historical)
    # RTT/loss are judged on the echo probe; this is the throughput-only series verdict.
    rate_objectives_met = all(met for o, met in historical if o.metric not in PROBE_OBJECTIVE_METRICS)
    valid=not reasons and set(selected)==expected
    # The opening snapshot is one current window, not a matched 30s baseline
    # phase. Do not upgrade that point comparison into protocol comparability.
    comparable,changes,comparison_reasons=matched_baseline(baseline_trace,trace,tokens,
        cutoff if action_cutoff is None else action_cutoff,intent.valid_from,effect_bridges,expected)
    if not valid:comparable=False;changes=[]
    improved=bool(comparable is True and stable and changes and any(
        row['delta_bps']>max(1,row['before_bps']*.05) for row in changes) and all(
        row['delta_bps']>=-max(1,row['before_bps']*.05) for row in changes))
    bridges=_authorized_bridges(effect_bridges,baseline_trace,trace)
    evaluation_gap=None
    if baseline_trace is not None:
        try:
            _,_,old_end=validate_trace(baseline_trace,cutoff=baseline_trace['phase_started_at'],
                deadline=min(baseline_trace['phase_deadline'],baseline_trace['phase_closed_at']))
            if begin>=old_end:evaluation_gap=begin-old_end
        except (KeyError,TypeError,ValueError):pass
    return dict(measurement_protocol={k:v for k,v in protocol.items() if k!='native_trace'},
        evaluation_window_ids=[s.observation_id for s in historical_snapshots(trace)],
        evaluation_intervals=[dict(session_key=f['identity']['session_key'],direction=f['identity']['direction'],
            role=role,start=rows[0]['source_start_upper'],end=rows[-1]['source_end_lower'])
            for f in flows for role,rows in f['streams'].items()],
        common_coverage_start=begin,common_coverage_end=end,common_coverage_seconds=end-begin,
        continuous_windows_verified=valid,observed_stable=bool(valid and stable),steady_state_verified=False,
        steady_state_status='burst_warmup_unknown',measurement_reasons=sorted(set(reasons)),
        throughput_changes=changes,improved=improved,comparison_eligible=comparable,
        comparison_reasons=comparison_reasons,
        evaluation_gap_seconds=evaluation_gap,outage_seconds=None,disrupted_flow=bool(bridges),
        comparison_basis=('authorized_scenario_transition' if bridges else 'same_native_job')
            if comparable is True else 'unknown',
        historical_protected_services_met=bool(protected_met),
        historical_objectives_met=bool(objectives_met),historical_rate_objectives_met=bool(rate_objectives_met),
        physical_capacity={'status':'unknown','fact':None})


def _authorized_bridges(bridges,before_trace,after_trace):
    if not bridges or before_trace is None:return ()
    from backend.onprem.domain.intents.action_contracts import EffectTransitionBridge
    result=[]
    for bridge in bridges:
        try:
            if type(bridge) is EffectTransitionBridge and bridge.matches(before_trace,after_trace):result.append(bridge)
        except (ValueError,TypeError,AttributeError):
            continue
    return tuple(result)

