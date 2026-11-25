"""Read-only session evidence for the current scenario's workload."""


def _reused(row):
    return (row.get('reuseObservation') or {}) if row.get('branch') == 'reuse' and not row.get('activation') else {}


def observation_target(row):
    return (row.get('activation') or {}).get('target') or _reused(row).get('target')


def observation_session_key(row):
    binding = (row.get('admission') or {}).get('binding') or {}
    return binding.get('session_key') or _reused(row).get('sessionKey')


def observation_path(row):
    attempts = row.get('attempts') or []
    if row.get('activation') and attempts:
        return attempts[-1].get('candidate')
    return _reused(row).get('path')
