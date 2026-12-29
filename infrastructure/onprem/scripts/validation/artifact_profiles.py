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
PAIR_VERSION = "cityverse.native-pair/registration-v1"
REGISTRATION_PAIR = ArtifactProfile("registration", "fru-registration-image-v1",
    "free-ran-ue-registration.oci.tar", "fru-registration-nssai-v1.patch",
    (REGISTRATION, MULTISLICE, DEFERRED, MEMBERSHIP, NSSAI_AUTHORIZATION))

# The current pair always ships these capabilities, including for single-UPF previews.
PAIR_PATCHES = {
    "fru-registration-v1.patch": "8fe1aa39fef9998f19aaa4487881180644572aab460641f05b06e321ff17aa16",
    "fru-gnb-serving-cell.patch": "c14ca2e5b67b811b468cc99ee35baf124189b61bc12f32c4180a8c9748abf30b",
    "fru-multi-upf.patch": "c230283e89e1dd19900b5da23415efc2a200681ff48333b96e42c280e741b030",
    "fru-ue-reconnect.patch": "ed5347c9de225d51a66ebad7483dbb5dc7bef876efd63bbb43f6a2953f905c11",
    "fru-dynamic-qos.patch": "6a067cb8efa883444d96f36f5ed8e662f242e788a9f489ed9bfa2e04e75579a4",
}
