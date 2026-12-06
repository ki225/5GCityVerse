"""Is a core network function CPU-starved? Pure functions over one controlPlane row, no I/O.

A row is one NF as `core_reads.control_plane` builds it (docs/control-plane-load-design-2026-12-06.md section 6): pods,
cpuCores, limitCores, throttleRatio (cfs throttled periods / cfs periods), cfsPeriods (periods in the window), sbiRequests,
sbiSlowRatio, sbiErrorRatio. The verdict is a risk signal for the decision loop; it is never a goal and blocks no action.

Thresholds come from the B0 experiment (docs/data/2026-12-06-b0-control-plane/SUMMARY.txt), 20 UEs re-registered in a burst:
- 2-core limits (baseline, 3 bursts): throttle 0 on every NF, median registration 0.33-0.39 s.
- UDR limit 50m (6 bursts): throttle 0.15, 0.23, 0.55, 0.60, 0.70, 0.87; median registration 0.94-2.41 s (about 4.7x the baseline).
  The two smallest throttle ratios (0.15 and 0.23) still slowed registration to 1.94 s and 1.57 s: the design's first guess
  (saturated at 0.25) would have missed both.
- AMF limit 100m (3 bursts): throttle 0.30, 0.30, 0.49; median registration 1.37-1.76 s.
- AMF limit 500m (3 bursts): throttle 0.01-0.02; median registration 0.34-0.39 s, same as the baseline.
So throttle at or above 0.15 meant slow registration and at or below 0.02 meant normal; saturated starts at 0.10 (margin under
0.15) and busy at 0.03 (above the 0.02 seen on a healthy 500m limit).
cpuUtil (cpu / limit) cannot gate saturation as the design suggested: with the NF throttled the 20 s peak cpu was only 0.13-0.65 of
its 50m limit and the burst's average over the window 0.02-0.27 (cAdvisor is scraped about every 15 s and a burst lasts 10-15 s).
It stands alone only at the extremes (a window average near the limit is throttling by definition).
sbiSlowRatio has no B0 data (the histogram stops at 50 ms); its rule is an uncalibrated guard and says so in the reason.
"""
OK, BUSY, SATURATED, UNKNOWN = "ok", "busy", "saturated", "unknown"
_WORST_FIRST = (SATURATED, BUSY, UNKNOWN, OK)

THROTTLE_SATURATED = 0.10
THROTTLE_BUSY = 0.03
UTIL_SATURATED = 0.90
UTIL_BUSY = 0.60
IDLE_UTIL = 0.10        # below this an NF with no cfs period reading has simply nothing running
MIN_PERIODS = 10        # a throttle ratio over fewer cfs periods in the window is one short burst, not evidence
SLOW_BUSY = 0.30        # share of SBI requests slower than 50 ms (uncalibrated)
MIN_SBI_REQUESTS = 5
ERROR_WARN = 0.05       # reported in the reason; never changes the verdict


def explain_nf(row):
    """(verdict, reason) of one row: ok | busy | saturated | unknown. unknown is returned whenever a reading that the rule needs is
    missing; it is never reported as ok."""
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
    """The worst of several verdicts (saturated, busy, unknown, ok); ok for none."""
    found = set(verdicts)
    return next((v for v in _WORST_FIRST if v in found), OK)


# NFs a UE's registration goes through (AMF, then 5G AKA at AUSF/UDM/UDR, NRF discovery, SMF for the session); NSSF and PCF are left out.
REGISTRATION_PATH = ("amf", "ausf", "udm", "udr", "nrf", "smf")


def registration_risk(control_plane):
    """The risk an action that makes a UE register again runs: dict(nf, verdict, affected=["amf:saturated", ...]) naming the worst
    busy or saturated NF of REGISTRATION_PATH, or None when none is (an unreadable controlPlane is no evidence of risk)."""
    rows = {row.get("nf"): row.get("verdict") for row in (control_plane or {}).get("nfs") or () if isinstance(row, dict)}
    hot = [(nf, rows[nf]) for nf in REGISTRATION_PATH if rows.get(nf) in (SATURATED, BUSY)]
    if not hot:
        return None
    nf, verdict = min(hot, key=lambda item: (item[1] != SATURATED, REGISTRATION_PATH.index(item[0])))
    return dict(nf=nf, verdict=verdict, affected=[f"{n}:{v}" for n, v in hot])
