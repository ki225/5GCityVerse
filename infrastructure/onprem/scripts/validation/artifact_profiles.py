"""Reviewed, versioned build recipes; receipt contents never select a policy."""
from dataclasses import dataclass


@dataclass(frozen=True)
class ArtifactProfile:
    mode: str
    builder: str
    archive: str
    capability_patch: str
    capabilities: tuple[str, ...]


MULTISLICE = "cityverse.free-ran-gnb.snssai-list/v1"
REGISTRATION = "cityverse.free-ran-ue.registration-only/v1"
DEFERRED = "cityverse.free-ran-gnb.deferred-pdu/v1"
MEMBERSHIP = "cityverse.ran-membership/v1"
NSSAI_AUTHORIZATION = "cityverse.ue-nssai-authorization/v1"
PAIR_VERSION = "cityverse.native-pair/registration-v1"
HISTORICAL_GNB = ArtifactProfile("gnb", "fru-gnb-image", "free-ran-ue-service-slices.oci.tar",
    "fru-gnb-service-slices.patch", (MULTISLICE,))
REGISTRATION_PAIR = ArtifactProfile("registration", "fru-registration-image-v1",
    "free-ran-ue-registration.oci.tar", "fru-registration-nssai-v1.patch",
    (REGISTRATION, MULTISLICE, DEFERRED, MEMBERSHIP, NSSAI_AUTHORIZATION))
