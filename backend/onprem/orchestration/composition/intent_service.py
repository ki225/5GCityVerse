"""Wire city intents and the direct decision runner to the same action catalog."""
import os
from backend.onprem.intents.interfaces.configuration import load_configuration
from backend.onprem.intents.application.city_demand_workspace import CityIntentApplicationService
from backend.onprem.orchestration.managed_rounds.direct_decision import DirectDecisionRunner
from backend.onprem.storage.city.demands import CityIntentRepository


class CityIntentService:
    def __init__(self, context, source):
        self.config = load_configuration()
        self.city_intents = CityIntentApplicationService(
            CityIntentRepository(context.settings.state_file.with_name('intents.sqlite3')), source=source)
        self.scenario_iteration_runner = DirectDecisionRunner(context, self.config)

    async def capabilities(self):
        runner = getattr(self, 'scenario_iteration_runner', None)
        catalog = runner.catalog if runner else {}
        actions = [dict(action=k, status='configured', reason=v) for k, v in catalog.items()]
        readiness = [dict(action=k, provider=v, provider_configured=True, native_capability_status='configured',
                          configured_authorized=True, execution_requirements=['running_round'],
                          native_execution_verified=False, authorized_target_count=0,
                          budget_authorized=False, authority_configured=None, capacity_commissioned=None)
                     for k, v in catalog.items()]
        policies = self.config.get("policy_catalog", {})
        value = dict(actions=actions, policy_catalog={key: policies.get(key, []) for key in
                     ("priority_policy_ids", "degradation_policy_ids", "resource_budget_ids", "allowed_metrics")}, identity_mode='local',
                    observation_available=bool(runner), planner_available=bool(runner and
                        os.environ.get("OPENAI_API_KEY")),
                    resource_readiness=dict(schema='cityverse.resource-action-readiness/v1', actions=readiness),
                    scenario_attachment=dict(configured=bool(actions), actions=actions,
                                             unsupported_actions=[], reason=None))
        return value


def configured_intent_service(context, source):
    return CityIntentService(context, source)
