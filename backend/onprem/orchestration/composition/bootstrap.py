"""Compose the direct city runtime and own the lifetime of its workers."""
import asyncio
import logging
import os
from contextlib import asynccontextmanager

from backend.onprem.core.resource_locks import ResourceLocks
from backend.onprem.runtime.resources.kube_cache import KubeCache, Kubectl
from backend.onprem.runtime.resources.upf_slots import registry_for
from backend.onprem.runtime.sources.bootstrap_configuration import (
    CommissionedSlotReader, configured_commission, configured_deployment_sources, configured_observation_sources,
)
from backend.onprem.runtime.ue.registration_driver import ResidentPodRenderer
from backend.onprem.storage.core.connection import RoundDatabase
from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
from backend.onprem.storage.city.residents import ResidentPopulationRepository
from backend.onprem.storage.city.demands import CityDemandRepository
from backend.onprem.runtime.scenarios.coordinator import RoundCoordinator
from backend.onprem.orchestration.city_bootstrap.bootstrap_runtime import CityBootstrap
from backend.onprem.orchestration.city_bootstrap.city import CityService
from backend.onprem.orchestration.city_bootstrap.city_deployment import configured_city_deployment
from backend.onprem.orchestration.commission.intent_population import ResidentPopulationService
from backend.onprem.orchestration.composition.intent_service import configured_intent_service
from backend.onprem.orchestration.observations.topology import TopologyMonitor
from backend.onprem.orchestration.scenario_runs.service import ScenarioCommands, ScenarioScheduler
from backend.onprem.intents.application.city_demand_workspace import CityDemandWorkspace
from backend.onprem.intents.sources.city_demand_source import FrozenCityDemandSource, OperatorCityDemandAuthority


LOG = logging.getLogger("uvicorn.error.upf_slots")


class ApplicationContext:
    def __init__(self, settings):
        self.settings = settings
        commission = self.bootstrap_commission = configured_commission(os.environ)
        self.city_deployment_configuration = configured_deployment_sources(os.environ, commission)
        self.city_observation_configuration = configured_observation_sources(os.environ)
        self.resource_locks = ResourceLocks()
        self.kube_cache = KubeCache(Kubectl(commission.context, commission.namespace)) if commission else None
        self.resident_renderer = ResidentPodRenderer(commission) if commission and commission.count else None
        population = settings.ue_state_file.with_suffix('.population.db')
        self.resident_population = ResidentPopulationRepository(population)
        self.scenario_schedule = ScenarioScheduleRepository(RoundDatabase(settings.round_state_file), initialize=False)
        self.city_bootstrap = CityBootstrap(self)
        if self.city_deployment_configuration:
            configured_city_deployment(self)
        self.round_coordinator = (RoundCoordinator(self) if commission and
            os.environ.get('CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED', '').lower() == 'true' else None)
        self.service = CityService(self)

    async def recover_upf_slots(self):
        """Reconcile the declared UPF slots with kube and the SMF (a restart of either side loses the other's view)."""
        registry = registry_for(self)
        if registry is None:
            return
        try:
            recovered = await registry.recover()
            LOG.info("scenario_upf_slot phase=recover result=%s", recovered)
        except Exception:
            LOG.warning("scenario_upf_slot phase=recover result=failed", exc_info=True)

    @asynccontextmanager
    async def application_lifespan(self, app):
        self.settings.round_state_file.parent.mkdir(parents=True, exist_ok=True)
        self.settings.state_file.parent.mkdir(parents=True, exist_ok=True)
        roster = self.bootstrap_commission.bindings if self.bootstrap_commission else ()
        await asyncio.to_thread(self.resident_population.initialize, [b.resident() for b in roster])
        await asyncio.to_thread(self.scenario_schedule.initialize)
        await asyncio.to_thread(self.city_demand_workspace.repository.initialize)
        await asyncio.to_thread(self.intent_service.city_intents.repository.initialize)
        stop = asyncio.Event()
        observer = None
        try:
            if self.kube_cache:
                self.kube_cache.start()
                observer = asyncio.create_task(self.topology_monitor.run(stop))
            await self.city_bootstrap.open()
            await self.recover_upf_slots()
            if self.round_coordinator:
                await self.round_coordinator.recover()
                await self.scenario_scheduler.start()
            yield
        finally:
            stop.set()
            await self.scenario_scheduler.close()
            if self.round_coordinator:
                await self.round_coordinator.close()
            await self.city_bootstrap.close()
            if observer:
                await observer
            if self.kube_cache:
                await self.kube_cache.close()


def compose_application(context, *, publisher_factory):
    context.scenario_service = ScenarioCommands(context)
    context.scenario_scheduler = ScenarioScheduler(context)
    context.population_service = ResidentPopulationService(context)
    context.city_demand_workspace = CityDemandWorkspace(
        CityDemandRepository(context.settings.round_state_file), OperatorCityDemandAuthority(
            context.bootstrap_commission, context.city_observation_configuration.scenario_resources()
            if context.city_observation_configuration else {}),
        scenario_commands=context.scenario_service,
        ai_managed_enabled=lambda: bool(context.intent_service.scenario_iteration_runner.policy),
        slot_reader=CommissionedSlotReader(os.environ))
    context.intent_service = configured_intent_service(context, FrozenCityDemandSource(context.city_demand_workspace))
    from backend.onprem.orchestration.system_state.service import SystemState
    context.system_state = SystemState(context)
    context.city_demand_workspace.system_state = context.system_state
    context.topology_monitor = TopologyMonitor.from_context(context)
    context.event_publisher = publisher_factory()
    return context
