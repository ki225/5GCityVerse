"""Intent attachment contracts. Scenario traffic remains owned by Part 1."""
from copy import deepcopy
from backend.onprem.domain.intents.contracts import AttachmentDefinitionError




TRAFFIC_LIFECYCLE_ACTIONS=frozenset({'start_service_flows','stop_service_flows'})


def attachment_control_options(options=None):
    from backend.onprem.domain.intents.action_contracts import ACTIONS
    result=deepcopy(options or {})
    allowed=set(result.get('allowed_actions',ACTIONS))-TRAFFIC_LIFECYCLE_ACTIONS
    result['allowed_actions']=sorted(allowed)
    return result


def validate_binding(binding):
    if (not isinstance(binding, dict) or set(binding) != {'roundId','generation','requestId','scenarioId'}
            or any(not isinstance(binding[k],str) or not binding[k] for k in ('roundId','requestId','scenarioId'))
            or type(binding['generation']) is not int or binding['generation'] < 1
            or binding['scenarioId'] != binding['roundId']):
        raise AttachmentDefinitionError('SCENARIO_BINDING_INVALID','An exact scenario round, generation and request identity is required')
    return deepcopy(binding)
