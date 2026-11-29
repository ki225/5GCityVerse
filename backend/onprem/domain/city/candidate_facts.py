"""Define the observed resource and capability facts needed to qualify city placement."""
from .definitions import Value
from .evidence import Evidence


class NfCapability(Value):
    instance_id: str
    incarnation: str
    service_ids: tuple[str, ...]
    capability_tags: tuple[str, ...]
    available_sessions: int | None
    evidence: Evidence


class PfcpAssociation(Value):
    upf_instance_id: str
    upf_incarnation: str
    smf_instance_id: str
    smf_incarnation: str
    associated: bool | None
    evidence: Evidence


class ConnectivityFact(Value):
    from_ref: str
    to_ref: str
    interface: str
    reachable: bool | None
    evidence: Evidence


class ProvisioningQualification(Value):
    site_id: str
    nf_type: str
    service_ids: tuple[str, ...]
    capability_tags: tuple[str, ...]
    image_ref: str | None
    address_pool_ref: str | None
    native_identity_available: bool | None
    evidence: Evidence

from datetime import datetime
from typing import Literal

from backend.onprem.domain.city.definitions import Resources


class ResourceAccount(Value):
    owner_id: str
    operation_id: str
    host_ref: str
    site_ref: str | None
    category: Literal["nf", "ran", "ue", "application", "system", "platform"]
    state: Literal["pending", "allocated", "unknown"]
    resources: Resources
    instance_id: str | None
    nf_type: str | None
    expires_at: datetime | None
    evidence: Evidence
    # Stable identity of the actual chargeable allocation, not its collector row
    # or accounting owner. A category/owner rename cannot charge it twice.
    subject_ref: str | None = None


def verified_bootstrap_hold(account: ResourceAccount) -> bool:
    """Read-only charged hold from the exact private-claim/native journal join.

    The producer stamps this source only after commission inspection. This is
    not a send permit or a release rule; normal scoped/current evidence checks
    still apply to the account in both model validators.
    """
    return (account.state == 'pending' and account.category == 'platform'
        and account.expires_at is None
        and account.instance_id is None and account.nf_type is None
        and account.subject_ref == 'deployment-claim:'+account.owner_id
        and bool(account.owner_id) and bool(account.operation_id)
        and account.evidence.source == 'native-verified-bootstrap-hold/v1')


class ResourceCensus(Value):
    accounts: tuple[ResourceAccount, ...]
    evidence: Evidence
    # Site caps must be pinned to the admitted execution configuration. A later
    # catalog reload is not authority to increase caps for an already running city.
    admitted_config_revision: str
    accounting_policy_ref: str
    accounting_policy_digest: str
