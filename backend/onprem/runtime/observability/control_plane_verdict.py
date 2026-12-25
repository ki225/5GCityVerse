"""Assess control plane load per network function."""
OK, BUSY, SATURATED, UNKNOWN = "ok", "busy", "saturated", "unknown"
_WORST_FIRST = (SATURATED, BUSY, UNKNOWN, OK)

THROTTLE_SATURATED = 0.10
THROTTLE_BUSY = 0.03
UTIL_SATURATED = 0.90
UTIL_BUSY = 0.60
IDLE_UTIL = 0.10
MIN_PERIODS = 10
SLOW_BUSY = 0.30
MIN_SBI_REQUESTS = 5
ERROR_WARN = 0.05


def explain_nf(row):
    row = row or {}
    if not row.get("pods"):
        return UNKNOWN, "no cAdvisor series for the container"
    limit, cpu = row.get("limitCores"), row.get("cpuCores")
    if limit is None or limit <= 0:
        return UNKNOWN, "cpu limit unreadable or none"
    if cpu is None:
        return UNKNOWN, "cpu usage unreadable"
    util = cpu / limit
    throttle, periods = row.get("throttleRatio"), row.get("cfsPeriods")
    trusted = throttle is not None and (periods is None or periods >= MIN_PERIODS)
    if trusted and throttle >= THROTTLE_SATURATED:
        return SATURATED, f"throttled {throttle:.0%} of cfs periods"
    if util >= UTIL_SATURATED:
        return SATURATED, f"cpu at {util:.0%} of its limit"
    if trusted and throttle >= THROTTLE_BUSY:
        return BUSY, f"throttled {throttle:.0%} of cfs periods"
    if util >= UTIL_BUSY:
        return BUSY, f"cpu at {util:.0%} of its limit"
    requests, slow = row.get("sbiRequests"), row.get("sbiSlowRatio")
    if requests is not None and requests >= MIN_SBI_REQUESTS and slow is not None and slow >= SLOW_BUSY:
        return BUSY, f"{slow:.0%} of SBI requests slower than 50 ms (uncalibrated)"
    if throttle is None and util >= IDLE_UTIL:
        return UNKNOWN, "cpu is in use but no cfs period reading"
    errors = row.get("sbiErrorRatio")
    if errors is not None and errors >= ERROR_WARN and (requests or 0) >= MIN_SBI_REQUESTS:
        return OK, f"{errors:.0%} of SBI requests failed"
    return OK, None


def classify_nf(row):
    """ok | busy | saturated | unknown for one controlPlane row."""
    return explain_nf(row)[0]


def worst(verdicts):
    found = set(verdicts)
    return next((v for v in _WORST_FIRST if v in found), OK)


REGISTRATION_PATH = ("amf", "ausf", "udm", "udr", "nrf", "smf")


def registration_risk(control_plane):
    rows = {row.get("nf"): row.get("verdict") for row in (control_plane or {}).get("nfs") or () if isinstance(row, dict)}
    hot = [(nf, rows[nf]) for nf in REGISTRATION_PATH if rows.get(nf) in (SATURATED, BUSY)]
    if not hot:
        return None
    nf, verdict = min(hot, key=lambda item: (item[1] != SATURATED, REGISTRATION_PATH.index(item[0])))
    return dict(nf=nf, verdict=verdict, affected=[f"{n}:{v}" for n, v in hot])
