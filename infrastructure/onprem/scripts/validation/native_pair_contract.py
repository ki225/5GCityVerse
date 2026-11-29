"""Structural pair checks; trust is supplied separately by city/OCI admission."""
import re
from oci_artifact import require
from native_artifact_profiles import PAIR_VERSION


def validate_pair(pair, image, configured):
    require(type(pair) is dict and set(pair) == {"adapterVersion", "image", "pduLifecycleMode",
            "pduCompletionTimeoutMilliseconds", "registrationProfileDigest", "registrationTimeouts", "expectedUeCount"},
            "explicit versioned native pair contract required")
    timeout = pair["pduCompletionTimeoutMilliseconds"]
    count = pair["expectedUeCount"]
    require(pair["adapterVersion"] == PAIR_VERSION and pair["image"] == image
            and re.fullmatch(r"[^@\s]+@sha256:[0-9a-f]{64}", image)
            and pair["pduLifecycleMode"] == "deferred"
            and type(timeout) is int and 0 < timeout <= 86400000
            and configured.get("pduLifecycleMode") == "deferred"
            and type(configured.get("pduCompletionTimeoutMilliseconds")) is int
            and configured["pduCompletionTimeoutMilliseconds"] == timeout
            and type(count) is int and count >= 0, "native pair deferred configuration mismatch")
    budgets, profile = pair["registrationTimeouts"], pair["registrationProfileDigest"]
    if count:
        require(isinstance(profile, str) and re.fullmatch(r"[0-9a-f]{64}", profile)
                and type(budgets) is dict and set(budgets) == {"registrationMilliseconds", "activationMilliseconds",
                    "controlMilliseconds", "stopMilliseconds"}
                and all(type(v) is int and 0 < v <= 86400000 for v in budgets.values())
                and budgets["controlMilliseconds"] > budgets["activationMilliseconds"],
                "native pair registration profile and all budgets required")
    else:
        require(profile is None and budgets is None, "zero UE population cannot assert registration profile")
