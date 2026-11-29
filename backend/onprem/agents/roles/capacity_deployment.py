"""Capacity and deployment specialist; pure reads, never a provisioning actor."""
from backend.onprem.agents.roles.domain_roles import DomainAgent
from .domain_roles import CAPACITY, DEPLOYMENT

definition = DomainAgent('CapacityDeploymentAgent', 'capacity_deployment',
    '5G city capacity and deployment engineer',
    'Find supported UPF placement and sizing options for all city demands within shared physical '
    'host/site budgets, authorized locations and non-preemption constraints.',
    'You diagnose bottlenecks by joining traffic demand to serving resources, actual NF load, '
    'headroom and calibrated capacity. You never count site ceilings as extra host capacity, '
    'finance additions with another service eviction, or infer UPF scaling benefit from CPU alone.',
    (CAPACITY, DEPLOYMENT))


def run(state, runtime):
    return runtime.run_role(definition, state)
