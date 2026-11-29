"""The only online AI role registry: three bounded, read-only domain agents."""
from . import capacity_deployment, qos_policy, session_continuity
from backend.onprem.agents.roles.domain_roles import DomainAgent, ROLE_CONTRACT_VERSION
from .domain_roles import TOOL_CONTRACT_VERSION

AGENTS = {module.definition.key: module for module in
          (capacity_deployment, qos_policy, session_continuity)}
ROLES = tuple(AGENTS)
BASELINE_CONTRACT_VERSION = 'cityverse.offline-combined-reviewer/v1'


def baseline_definition():
    """Offline comparison only: one reviewer gets the identical tool union.

    This is not a fourth registered production role or a fallback route.
    Keep its envelope identity while combining domain responsibilities.
    """
    return DomainAgent('OfflineCombinedDomainReviewer', ROLES[0],
        'Offline combined capacity, quality and continuity reviewer',
        'Assess all three domains with the same complete city input, total budget, read tools '
        'and independent feasibility checker as the multi-domain experiment.',
        'You are the explicit offline single-reviewer control, not a production fallback. '
        'Apply the combined expertise of the three domain specialists without delegation, '
        'relaxed constraints, extra authority or fabricated observations.',
        tuple(tool for agent in AGENTS.values() for tool in agent.definition.tools))


def definitions():
    return dict(roleContractVersion=ROLE_CONTRACT_VERSION, toolContractVersion=TOOL_CONTRACT_VERSION,
                agents=[module.definition.to_dict() for module in AGENTS.values()],
                offlineBaseline=dict(contractVersion=BASELINE_CONTRACT_VERSION,
                                     agent=baseline_definition().to_dict()))
