"""Validate managed decision settings."""
import os
import sys


SCALE_DEFAULTS = {"min_replicas": 1, "max_replicas": 3, "ready_timeout_seconds": 120}
ITERATION_DEFAULTS = {
    "maxRounds": 5,
    "intervalSeconds": 30,
    "decisionTimeoutSeconds": 150,
    "actionTimeoutSeconds": 180,
    "upfActionTimeoutSeconds": 300,
    "negotiationMaxToolCalls": 8,
    "negotiationMaxToolRounds": 4,
    "negotiationTimeoutSeconds": 300,
    "negotiationTokenBudget": 64000,
    "reviewReserveRatio": 0.25,
}


def scale_settings(options):
    if not isinstance(options, dict):
        raise ValueError("Invalid kubernetes_scale settings")
    limits = {k: options.get(k, v) for k, v in SCALE_DEFAULTS.items()}
    if any(type(v) is not int or v < 1 for v in limits.values()) or limits["min_replicas"] > limits["max_replicas"]:
        raise ValueError("Invalid kubernetes_scale limits")
    return limits


def validate_providers(providers):
    if not isinstance(providers, dict):
        raise ValueError("providers must be an object")
    if "kubernetes_scale" in providers:
        scale_settings(providers["kubernetes_scale"])
    qos = providers.get("qos", {})
    if not isinstance(qos, dict):
        raise ValueError("Invalid QoS settings")
    if "timeout" in qos:
        value = qos["timeout"]
        if type(value) not in (float, int) or not 0 < value < float("inf"):
            raise ValueError("Invalid QoS timeout")


def iteration_settings(options):
    if not isinstance(options, dict):
        raise ValueError("scenario_ai_iteration must be an object")
    legacy = options.get("measurementProtocol")
    if "intervalSeconds" not in options and isinstance(legacy, dict) and "minimum_evaluation_seconds" in legacy:
        options = dict(options, intervalSeconds=legacy["minimum_evaluation_seconds"])
    result = {}
    for key, default in ITERATION_DEFAULTS.items():
        value = options.get(key, default)
        if key == "reviewReserveRatio":
            valid = type(value) in (int, float) and 0 <= value < 1
        elif key.endswith("TimeoutSeconds"):
            valid = type(value) in (int, float) and 0 < value <= 86400
        elif key in ("maxRounds", "intervalSeconds"):
            valid = type(value) is int and 0 < value <= (1000 if key == "maxRounds" else 86400)
        else:
            minimum = 0 if key.startswith("negotiationMaxTool") else 1
            valid = type(value) is int and minimum <= value <= sys.maxsize
        if not valid:
            raise ValueError(f"Invalid scenario_ai_iteration.{key}")
        result[key] = value
    return result


def _limit(name, default, *, minimum=0, maximum=sys.maxsize):
    key = "CITYVERSE_DECISION_" + name
    raw = os.environ.get(key)
    try:
        value = default if raw is None else type(default)(raw)
    except ValueError:
        raise ValueError(f"Invalid {key}") from None
    if not (minimum <= value <= maximum and value > 0):
        raise ValueError(f"Invalid {key}")
    return value


UPF_TARGET_MAX = _limit("UPF_TARGET_MAX", 0.8, maximum=1)
REATTACH_COOLDOWN = _limit("REATTACH_COOLDOWN", 2)
PLACEMENT_COOLDOWN = _limit("PLACEMENT_COOLDOWN", 2)
MIN_RTT_GAIN = _limit("MIN_RTT_GAIN", 0.10, maximum=1)
HOST_PRESSURE_LIMIT = _limit("HOST_PRESSURE_LIMIT", 20.0, maximum=100)
DRAIN_COOLDOWN = _limit("DRAIN_COOLDOWN", 2)
SCALE_COOLDOWN = _limit("SCALE_COOLDOWN", 2)
MIN_SLOT_DECISIONS = _limit("MIN_SLOT_DECISIONS", 3)
QOS_RESTRICT_COOLDOWN = _limit("QOS_RESTRICT_COOLDOWN", 2)
POLICED_PERCENT = _limit("POLICED_PERCENT", 2.0, maximum=100)
AMBR_HEADROOM = _limit("AMBR_HEADROOM", 1.25, minimum=1)
SESSION_AMBR_MBPS = _limit("SESSION_AMBR_MBPS", 100)
DEFAULT_SESSION_AMBR_KBPS = SESSION_AMBR_MBPS * 1000
AMBR_CEILING_KBPS = _limit("AMBR_CEILING_KBPS", 500000, minimum=DEFAULT_SESSION_AMBR_KBPS)
MIN_RESTRICT_KBPS = _limit("MIN_RESTRICT_KBPS", 1000, maximum=DEFAULT_SESSION_AMBR_KBPS)
RESTRICT_FRACTIONS = (_limit("RESTRICT_HIGH", 0.75, maximum=1), _limit("RESTRICT_LOW", 0.50, maximum=1))
if not RESTRICT_FRACTIONS[1] < RESTRICT_FRACTIONS[0] < 1:
    raise ValueError("Invalid session restriction fractions")

WINDOW_SAMPLES = 5
NOISE_MIN_SAMPLES = 3
MIN_SIDE_SAMPLES = _limit("MIN_SIDE_SAMPLES", NOISE_MIN_SAMPLES, minimum=NOISE_MIN_SAMPLES, maximum=WINDOW_SAMPLES)
CHANGE_RATIO = _limit("CHANGE_RATIO", 0.10, maximum=1)
MEASURE_DEADLINE_SECONDS = _limit("MEASURE_DEADLINE_SECONDS", 180)
ROAD_MAX_AGE_SECONDS = _limit("ROAD_MAX_AGE_SECONDS", 300)
