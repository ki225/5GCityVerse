"""Verify workload continuity against durable session handoff evidence."""
from dataclasses import replace
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import compact_json_digest, session_supi


def effective_cohort(binding, history):
    members = set(binding['cohort'])
    scope = binding['nativeIntent']['managed_run'] if history else {}
    for link in history:
        old, new = link['oldSessionKey'], link['newSessionKey']
        if (link['scenarioRunId'] != scope['scenario_run_id'] or link['requestId'] != scope['traffic_request_id']
                or link['generation'] != scope['generation'] or old not in members or new in members
                or session_supi(old) != link['supi'] or session_supi(new) != link['supi']):
            raise ContractError('managed_handoff_cohort_changed')
        members.remove(old)
        members.add(new)
    return sorted(members)


def current_jobs(started, links):
    jobs = {r['demandId']: r['trafficRunIds'][0] for r in started if len(r.get('trafficRunIds', ())) == 1}
    for link in links:
        demand = link['demandId']
        if jobs.get(demand) != link['oldNativeJobId'] or link['newNativeJobId'] in jobs.values():
            raise ContractError('managed_handoff_job_changed')
        jobs[demand] = link['newNativeJobId']
    return jobs


def map_keys(keys, links):
    result = list(keys)
    for link in links:
        result = [link['newSessionKey'] if k == link['oldSessionKey'] else k for k in result]
    return result


def comparison_snapshot(before, after, links, windows=(), native_trace=None):
    """Map the earlier measurement labels for comparison, preserving both native snapshots."""
    expected_jobs = current_jobs(before.spatial_context['startupReceipt']['demands'], links)
    if native_trace is not None:
        expected = {r['workloadReports'][0]['binding']['sessionKey']: expected_jobs[r['demandId']]
                    for r in after.spatial_context['startupReceipt']['demands'] if r['demandId'] in expected_jobs}
        identities = [flow['identity'] for flow in native_trace['streams']]
        if ({i['session_key'] for i in identities} != set(expected)
                or any(i['job_id'] != expected[i['session_key']] for i in identities)):
            raise ContractError('managed_handoff_trace_job_changed')
    for snapshot in ((after,) if native_trace is not None else (*windows, after)):
        actual = current_jobs(snapshot.spatial_context['startupReceipt']['demands'], ())
        if actual != expected_jobs:
            raise ContractError('managed_handoff_measurement_job_changed')
    old = {s.key.token:s for s in before.sessions}
    new = {s.key.token:s for s in after.sessions}
    mapping = dict(zip(old, map_keys(old, links)))
    if (set(mapping.values()) != set(new) or len(new) != len(old)
            or before.cohort_digest != compact_json_digest(sorted(old))
            or after.cohort_digest != compact_json_digest(sorted(new))
            or before.demand_revision != after.demand_revision):
        raise ContractError('managed_handoff_measurement_scope_changed')
    for a, b in mapping.items():
        if a != b and any(getattr(old[a], f) != getattr(new[b], f) for f in (
                's_nssai', 'dnn', 'slice_instance_id', 'service_type', 'service_profile_id', 'flows')):
            raise ContractError('managed_handoff_service_changed')
    spatial = dict(before.spatial_context)
    if 'workloadDeclaration' in spatial:
        declaration = spatial['workloadDeclaration']
        spatial['workloadDeclaration'] = dict(declaration, directions={
            mapping[k]:v for k,v in declaration['directions'].items()})
    return replace(before, sessions=tuple(replace(s,key=new[mapping[s.key.token]].key) for s in before.sessions),
                   metrics=tuple(replace(m,resource_id=mapping.get(m.resource_id,m.resource_id)) for m in before.metrics),
                   cohort_digest=compact_json_digest(sorted(mapping.values())), spatial_context=spatial)


def interruption_verdicts(natives, links, limit):
    """The interruption bound is per action across the full stop-to-restored-window interval."""
    import math
    results = {}
    for operation in {link['operationId'] for link in links}:
        receipts = [n for n in natives.values() if n.request.operation_id == operation]
        rows = [link for link in links if link['operationId'] == operation]
        results[operation] = bool(receipts) and all(
            n.request.action in {'reattach_ue','assign_sessions'}
            and n.installed.get('handoffBindings') == rows and n.installed.get('withinInterruptionBudget') is True
            and type(duration := n.installed.get('interruptionUpperBoundSeconds')) in (int, float)
            and math.isfinite(duration) and 0 <= duration <= limit for n in receipts)
    return results

def verify_handoff_effect(receipt, record, after, effect, now):
    """Verify a break-before-make receipt against the replacement producer and post-action measurement."""
    from backend.onprem.domain.intents.action_contracts import ActionReceipt
    req = receipt.request
    checked = ActionReceipt.from_dict(receipt.to_dict())
    checked.evidence['effect'] = dict(effect)
    installed = receipt.installed
    links = record['bindings']
    attached = record['events']['attached']
    if (installed.get('handoffBindings') != links or receipt.state != 'installation_confirmed'
            or record['operationId'] != req.operation_id or effect.get('operation_id') != req.operation_id
            or effect.get('owner_id') != req.owner_id or not effect.get('observation_id')
            or not effect.get('met') or not effect.get('protected_services_met')
            or effect.get('interruptionBudgetByOperation', {}).get(req.operation_id) is not True
            or not (receipt.started_at <= receipt.installation_confirmed_at <= effect['window_started_at']
                    < effect['observed_at'] <= now and now - effect['observed_at'] <= 60)):
        return checked
    sessions = {s.key.token:s for s in after.sessions}
    rows = {r['demandId']:r for r in after.spatial_context['startupReceipt']['demands']}
    for link in links:
        row = rows[link['demandId']]
        key = link['newSessionKey']
        if (key not in sessions or key not in effect['evaluation_session_keys']
                or sessions[key].key.supi != link['supi'] or row not in record['newRows']
                or row['trafficRunIds'] != [link['newNativeJobId']]
                or observation_target(row)['podIdentity'][1] != attached['pod_uid']
                or observation_path(row)['gnbInstanceId'] != attached['serving_gnb_id']):
            return checked
        if req.action == 'assign_sessions' and (req.parameters.get('mode') != 'reestablish'
                or req.session_keys != (link['oldSessionKey'],) or req.target_id != attached['targetUpfId']
                or sessions[key].upf_id != req.target_id):
            return checked
    checked.state = 'effect_verified'
    checked.verified_at = now
    return checked

def _reused(row):
    return (row.get('reuseObservation') or {}) if row.get('branch') == 'reuse' and not row.get('activation') else {}


def observation_target(row):
    return (row.get('activation') or {}).get('target') or _reused(row).get('target')


READBACK_REQUIRED_REASON = 'application-or-workload-readback-required'


def historical_readback_eligible(row):
    """True when a saved demand can have its original receiver read after the job ended."""
    if type(row) is not dict:
        return False
    run_ids = row.get('trafficRunIds')
    try:
        if type(run_ids) is not list or not run_ids or type(observation_target(row)) is not dict:
            return False
    except (AttributeError, TypeError):
        return False
    if row.get('reason') == READBACK_REQUIRED_REASON:
        return True
    reports = row.get('workloadReports')
    if row.get('state') != 'traffic-active' or type(reports) is not list:
        return False
    return all(any(type(r) is dict and r.get('nativeJobId') == run_id for r in reports) for run_id in run_ids)


def historical_readback_first(row):
    """Rows already marked readback-required never had current proof; others try current proof first."""
    return type(row) is dict and row.get('reason') == READBACK_REQUIRED_REASON


def historical_readback_failure_reason(error):
    """The manager hides why it refused (a job that ended naturally is the usual cause)."""
    from backend.onprem.domain.intents.policy_errors import ManagerResponseRejected
    return 'manager-refused-readback' if isinstance(error, ManagerResponseRejected) else 'receiver-readback-unavailable'


def observation_session_key(row):
    binding = (row.get('admission') or {}).get('binding') or {}
    return binding.get('session_key') or _reused(row).get('sessionKey')


def observation_path(row):
    attempts = row.get('attempts') or []
    if row.get('activation') and attempts:
        return attempts[-1].get('candidate')
    return _reused(row).get('path')
