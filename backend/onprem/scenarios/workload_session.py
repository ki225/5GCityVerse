"""Read-only session evidence for the current scenario's workload."""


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
    from backend.onprem.policy.errors import ManagerResponseRejected
    return 'manager-refused-readback' if isinstance(error, ManagerResponseRejected) else 'receiver-readback-unavailable'


def observation_session_key(row):
    binding = (row.get('admission') or {}).get('binding') or {}
    return binding.get('session_key') or _reused(row).get('sessionKey')


def observation_path(row):
    attempts = row.get('attempts') or []
    if row.get('activation') and attempts:
        return attempts[-1].get('candidate')
    return _reused(row).get('path')
