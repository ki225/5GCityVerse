"""Explicit private native commissioning profile; no guessed identity or budget."""
import re
from typing import Literal

import msgspec
from backend.onprem.domain.city.definitions import Value
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.evidence.registration import RegistrationOnlyProfile


class NativePair(Value):
    adapter_version: Literal["cityverse.native-pair/registration-v1"]
    image: str
    pdu_lifecycle_mode: Literal["deferred"]
    pdu_completion_timeout_milliseconds: int
    registration_profile: dict | None = None


def compile_pair(pair, *, count, services):
    if pair is None:
        return None
    if (not re.fullmatch(r"[^@\s]+@sha256:[0-9a-f]{64}", pair.image)
            or not 0 < pair.pdu_completion_timeout_milliseconds <= 86400000):
        raise ValueError("explicit immutable pair image and bounded deferred timeout required")
    profile = pair.registration_profile
    if count and profile is None:
        raise ValueError("positive UE count requires explicit private registration profile")
    if profile is not None:
        parsed = RegistrationOnlyProfile.from_document(profile)
        allowed = {(s.dnn, s.sst, s.sd.lower()) for s in services}
        if (len(parsed.authorizations) != count
                or any((s.dnn, s.sst, s.sd) not in allowed for _, rows in parsed.authorizations for s in rows)):
            raise ValueError("native population or service authorization differs")
    # Do not publish a private SUPI roster in the Helm ConfigMap.
    result = msgspec.to_builtins(pair)
    result.pop("registrationProfile")
    result["registrationProfileDigest"] = digest(profile) if profile is not None else None
    result["registrationTimeouts"] = profile["timeouts"] if profile is not None else None
    result["expectedUeCount"] = count
    return result
