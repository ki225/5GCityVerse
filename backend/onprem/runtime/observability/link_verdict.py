"""Is a link (a gNB cell or a UPF interface) the bottleneck? Pure functions over tc-measured rows, no I/O.

A row is one direction of one link, as `core_reads.link_loads` builds it (docs/cell-measured-load-design-2026-12-06.md
section 5.2): sentMbps, capacityMbps, drops, sentPkts, dropPct, backlogBytes, minBacklogBytes10s, netemDelayMs, ageS.
The thresholds are defaults, to be calibrated on the cluster.
"""
FRESH_S = 15  # three 5 s scrapes
MIN_ACTIVE_MBPS = 1.0
SAT_HI = 0.95
SAT_LO = 0.80
DROP_MIN_PKTS = 20
DROP_PCT_CONGESTED = 0.5
DROP_PCT_QUIET = 0.1
QUEUE_MS_STANDING = 10
QUEUE_MS_QUIET = 5

CONGESTED, MARGINAL, NOT_CONGESTED, UNKNOWN = "congested", "marginal", "not_congested", "unknown"
_WORST_FIRST = (CONGESTED, MARGINAL, UNKNOWN, NOT_CONGESTED)


def excess_queue_ms(backlog_bytes, sent_mbps, netem_delay_ms):
    """Queueing delay of the backlog beyond what the netem delay line holds (Little: backlog / rate - delay)."""
    if not backlog_bytes or not sent_mbps or sent_mbps <= 0:
        return 0.0
    return max(0.0, backlog_bytes * 8 / (sent_mbps * 1e6) * 1000 - (netem_delay_ms or 0.0))


def classify(row):
    """congested | marginal | not_congested | unknown for one direction row."""
    capacity = row.get("capacityMbps")
    age = row.get("ageS")
    if not row or not capacity or age is None or age > FRESH_S or row.get("sentMbps") is None:
        return UNKNOWN
    sent = row["sentMbps"]
    if sent < MIN_ACTIVE_MBPS:
        return NOT_CONGESTED
    drops, drop_pct = row.get("drops"), row.get("dropPct")
    saturation = sent / capacity
    delay = row.get("netemDelayMs")
    # A loss counted in a leaf is the leaf's own ceil or an HTB limit above it: a row that stands for one capacity of a
    # shared path (dropSat, set by core_reads for a UPF and for a gNB downlink) is congested only when that capacity is
    # nearly full; below it the bottleneck is another limit on the path.
    if row.get("dropSat") and saturation < row["dropSat"]:
        return NOT_CONGESTED
    standing = row.get("minBacklogBytes10s")
    # Without the netem delay the backlog cannot be told from packets in flight: the queue rule is off.
    if (delay is not None and saturation >= SAT_HI and standing
            and excess_queue_ms(standing, sent, delay) >= QUEUE_MS_STANDING):
        return CONGESTED
    if drops is None or drop_pct is None:
        return UNKNOWN
    if drops >= DROP_MIN_PKTS and drop_pct >= DROP_PCT_CONGESTED and saturation >= SAT_LO:
        return CONGESTED
    # <= (the design's rule says <, but its case 7 is exactly 40/50 = 0.8 and expects not_congested)
    if (drop_pct < DROP_PCT_QUIET and saturation <= SAT_LO
            and excess_queue_ms(row.get("backlogBytes"), sent, delay) < QUEUE_MS_QUIET):
        return NOT_CONGESTED
    return MARGINAL


def explain(row):
    """Why a row with drops or a queue is not called congested (its own capacity is not full), None when it is not that case."""
    capacity, sent = row.get("capacityMbps"), row.get("sentMbps")
    if not row.get("dropSat") or not capacity or sent is None or sent / capacity >= row["dropSat"]:
        return None
    if not (row.get("drops") or row.get("backlogBytes")):
        return None
    return (f"it sends {sent:g} of its {capacity:g} Mbit/s (below {row['dropSat']:.0%}): the loss and the queue come from another "
            "limit on the path, not from this capacity")


def cell_verdict(rows):
    """Worst verdict over the direction rows ({direction: row} or a list); a direction with traffic that is not
    congested stands for the link when the other direction is unknown."""
    rows = list(rows.values()) if isinstance(rows, dict) else list(rows)
    verdicts = [(classify(row), row) for row in rows]
    if not verdicts:
        return UNKNOWN
    names = {v for v, _ in verdicts}
    for name in (CONGESTED, MARGINAL):
        if name in names:
            return name
    if UNKNOWN in names:
        active_ok = any(v == NOT_CONGESTED and (row.get("sentMbps") or 0) >= MIN_ACTIVE_MBPS for v, row in verdicts)
        return NOT_CONGESTED if active_ok else UNKNOWN
    return NOT_CONGESTED
