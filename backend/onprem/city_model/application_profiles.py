"""Explicit application execution policy shapes; values are never product defaults."""
from typing import Literal

from .definitions import Value


class ApplicationPort(Value):
    name: str
    protocol: Literal["TCP", "UDP"]
    port: int
    purpose: Literal["control", "probe", "workload"]
    direction: Literal["uplink", "downlink", "bidirectional"]


class BoundedOperationPolicy(Value):
    max_attempts: int
    timeout_ms: int


class DrainPolicy(Value):
    timeout_ms: int
    on_timeout: Literal["retain-and-wait-for-user"]


class RetentionPolicy(Value):
    mode: Literal["manual-removal", "ttl"]
    ttl_seconds: int | None
    results_store_ref: str
    require_content_digest: bool


class ApplicationExecutionPolicy(Value):
    probe: BoundedOperationPolicy
    startup_retry: BoundedOperationPolicy
    drain: DrainPolicy
    retention: RetentionPolicy
    require_ue_user_plane_probe: bool
    require_return_path: bool
    stop_scope: Literal["scenario-owned-traffic"]
    require_stop_proof: bool
    require_saved_results_before_cleanup: bool
    require_empty_consumer_census: bool


class TrafficProfile(Value):
    adapter: Literal["iperf3-traffic-manager"]
    purpose: Literal["workload", "probe"]
    protocol: Literal["TCP", "UDP"]
    direction: Literal["uplink", "downlink", "bidirectional"]
    offered_bps: int
    parallel_flows: int
    measurement_window_ms: int
    repeat_workload: bool
