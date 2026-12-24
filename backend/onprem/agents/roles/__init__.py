"""The negotiation roles; DOMAIN_OF (candidate kind -> proposing role) is derived from each role's proposal_kinds."""
from backend.onprem.agents.roles.base import Role
from backend.onprem.agents.roles.core import CORE
from backend.onprem.agents.roles.ran import RAN
from backend.onprem.agents.roles.service import SERVICE

ROLES = {role.name: role for role in (SERVICE, RAN, CORE)}
TRAFFIC = Role(name="traffic", goal="Assess an observed road speed against the operator's threshold.",
               tools=(), evidence_kinds=("roadObservation",), application_tasks=("road_congestion",))
APPLICATION_ROLES = {**ROLES, TRAFFIC.name: TRAFFIC}
PROPOSERS = tuple(name for name, role in ROLES.items() if role.can_propose)
DOMAIN_OF = {kind: role.name for role in ROLES.values() for kind in role.proposal_kinds}

__all__ = ["ROLES", "PROPOSERS", "DOMAIN_OF", "Role", "SERVICE", "RAN", "CORE", "APPLICATION_ROLES"]
