"""Reviewed, versioned build recipes; receipt contents never select a policy."""
from dataclasses import dataclass


@dataclass(frozen=True)
class ArtifactProfile:
    mode: str
    builder: str
    archive: str
    capability_patch: str
    capabilities: tuple[str, ...]
    pinned_patches: tuple[tuple[str, str], ...] = ()


MULTISLICE = "cityverse.free-ran-gnb.snssai-list/v1"
REGISTRATION = "cityverse.free-ran-ue.registration-only/v1"
DEFERRED = "cityverse.free-ran-gnb.deferred-pdu/v1"
MEMBERSHIP = "cityverse.ran-membership/v1"
NSSAI_AUTHORIZATION = "cityverse.ue-nssai-authorization/v1"
PER_SESSION_UL_TNL = "cityverse.free-ran-gnb.per-session-ul-tnl/v1"
UL_TNL_PATCH = ("fru-gnb-per-session-ul-tnl.patch", "5e334e55be26cbecbd3b3807106e6abca2de404fbfade03c72cce07206c9129a")
LEGACY_UL_TNL_PATCH = (UL_TNL_PATCH[0], "045aafaea00b228160c2903825f96fe62ddbd44f0252102c9e1adfd7f0cdcc94")
PAIR_VERSION = "cityverse.native-pair/registration-v1"
HISTORICAL_GNB = ArtifactProfile("gnb", "fru-gnb-image", "free-ran-ue-service-slices.oci.tar",
    "fru-gnb-service-slices.patch", (MULTISLICE,))
REGISTRATION_PAIR = ArtifactProfile("registration", "fru-registration-image-v1",
    "free-ran-ue-registration.oci.tar", "fru-registration-nssai-v1.patch",
    (REGISTRATION, MULTISLICE, DEFERRED, MEMBERSHIP, NSSAI_AUTHORIZATION))
REGISTRATION_PAIR_UL_TNL = ArtifactProfile("registration", "fru-registration-image-v1",
    "free-ran-ue-registration.oci.tar", "fru-registration-nssai-v1.patch",
    REGISTRATION_PAIR.capabilities + (PER_SESSION_UL_TNL,), (UL_TNL_PATCH,))
# Known pair profiles. A receipt is matched to exactly one by mode and exact capability list; it never
# names or vouches for its own profile.
PAIR_PROFILES = (REGISTRATION_PAIR, REGISTRATION_PAIR_UL_TNL)
