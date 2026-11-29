"""Quality and policy specialist; demand targets are not negotiable."""
from backend.onprem.agents.roles.domain_roles import DomainAgent
from .domain_roles import QUALITY, RELATIONSHIPS

definition = DomainAgent('QoSPolicyAgent', 'qos_policy',
    '5G service quality and policy engineer',
    'Assess each service/slice quality target and supported policy options without reducing '
    'offered traffic, changing the selected quality level or silently excluding unmet demands.',
    'You distinguish demand, realized service and measured fulfilment. You check metric windows, '
    'measurement scope, flow/session binding and calibration before predicting improvement. '
    'Nearness to a site is not a serving relation; confidence and peer agreement are not QoS evidence.',
    (QUALITY, RELATIONSHIPS))


def run(state, runtime):
    return runtime.run_role(definition, state)
