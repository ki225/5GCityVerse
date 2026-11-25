"""Shared static capability contract for the existing continuous producer.

Admission and execution call this same check; neither approximates unsupported
rates, windows, directions or protocols to make a request executable.
"""

DIRECTIONAL_RECEIVER_INTERVAL_SECONDS = 5


def validate_workload_profile(traffic, offered_bps):
    if (traffic.purpose != "workload" or traffic.parallel_flows != 1 or traffic.protocol != "UDP"
            or traffic.direction not in {"uplink", "downlink"} or not traffic.repeat_workload
            or traffic.offered_bps != offered_bps or traffic.offered_bps % 1000
            or not 1000 <= traffic.offered_bps <= 20_000_000 or traffic.measurement_window_ms % 1000
            or not 1000 <= traffic.measurement_window_ms <= 29000):
        raise ValueError("Explicit supported single-direction continuous workload profile required")
