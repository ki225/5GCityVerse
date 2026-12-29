"""Compose the direct city runtime and own the lifetime of its workers."""
import asyncio
import logging
import os
from contextlib import asynccontextmanager

from backend.onprem.core import agent_gateway, agent_telemetry
from backend.onprem.core.resource_locks import ResourceLocks
from backend.onprem.governance.registry import AgentRegistry
from backend.onprem.storage.journals.agents import AgentJournal
from backend.onprem.runtime.resources.kube_cache import KubeCache, Kubectl
from backend.onprem.runtime.resources.upf_slots import recovery_incomplete, registry_for
from backend.onprem.runtime.sources.bootstrap_configuration import (
    CommissionedSlotReader, configured_commission, configured_deployment_sources, configured_observation_sources,
)
from backend.onprem.runtime.ue.registration_driver import ResidentPodRenderer
from backend.onprem.storage.core.agent_ledger import AgentLedger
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
from backend.onprem.orchestration.observations.recorder import Recorder
from backend.onprem.orchestration.observations.logs import run_logs
from backend.onprem.storage.journals.logs import LogArchive
from backend.onprem.orchestration.scenario_runs.service import ScenarioCommands, ScenarioScheduler
from backend.onprem.intents.application.city_demand_workspace import CityDemandWorkspace
from backend.onprem.intents.sources.city_demand_source import FrozenCityDemandSource, OperatorCityDemandAuthority


LOG = logging.getLogger("uvicorn.error.upf_slots")

# Slot recovery that ended in error or skipped (the SMF was not up yet on a first start) is retried at most this many
# times, each after the delay in seconds, and only once the city is ready; waiting for that is itself bounded.
UPF_RECOVERY_RETRY_DELAYS = (5, 15, 45, 120)
UPF_RECOVERY_READY_WAIT = 1800
UPF_RECOVERY_READY_POLL = 5


class ApplicationContext:
    def __init__(self, settings):
        self.settings = settings
        commission = self.bootstrap_commission = configured_commission(os.environ)
        self.city_deployment_configuration = configured_deployment_sources(os.environ, commission)
        self.city_observation_configuration = configured_observation_sources(os.environ)
        self.resource_locks = ResourceLocks()
        self.agent_registry = AgentRegistry()
        self.agent_journal = AgentJournal(settings.state_file.with_name('agents.sqlite3'))
        self.kube_cache = KubeCache(Kubectl(commission.context, commission.namespace)) if commission else None
        self.resident_renderer = ResidentPodRenderer(commission) if commission and commission.count else None
        population = settings.ue_state_file.with_suffix('.population.db')
        self.resident_population = ResidentPopulationRepository(population)
        self.scenario_schedule = ScenarioScheduleRepository(RoundDatabase(settings.round_state_file), initialize=False)
        self.recorder = Recorder(self)
        self.logs = LogArchive(settings.round_state_file.with_name('observability-logs.sqlite3'))
        if self.kube_cache:
            self.kube_cache.observe = self.recorder.resource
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
            return None
        try:
            recovered = await registry.recover()
            LOG.info("scenario_upf_slot phase=recover result=%s", recovered)
            return recovered
        except Exception:
            LOG.warning("scenario_upf_slot phase=recover result=failed", exc_info=True)
            return {}

    async def _sleep_unless_stopped(self, stop, seconds):
        try:
            await asyncio.wait_for(stop.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass
        return stop.is_set()

    async def _city_ready(self, stop, wait, poll):
        """Wait (bounded) for the city to reach CITY_READY: its core, SMF included, is then up."""
        waited = 0
        while True:
            try:
                if self.city_bootstrap.snapshot()['state'] == 'ready':
                    return True
            except Exception:
                pass
            if waited >= wait or await self._sleep_unless_stopped(stop, poll):
                return False
            waited += poll

    async def retry_upf_slot_recovery(self, stop, recovered, *, delays=UPF_RECOVERY_RETRY_DELAYS,
                                      ready_wait=UPF_RECOVERY_READY_WAIT, ready_poll=UPF_RECOVERY_READY_POLL):
        """Retry the slot recovery that did not finish at startup, once the city is ready, with a bounded backoff.
        Never raises. recover() takes each slot's lock, so a round's UPF action in flight is waited for, not raced."""
        for attempt, delay in enumerate(delays, 1):
            if not recovery_incomplete(recovered):
                return recovered
            if await self._sleep_unless_stopped(stop, delay):
                return recovered
            if not await self._city_ready(stop, ready_wait, ready_poll):
                LOG.warning("scenario_upf_slot phase=recover-retry result=abandoned reason=city not ready")
                return recovered
            LOG.info("scenario_upf_slot phase=recover-retry attempt=%s/%s", attempt, len(delays))
            recovered = await self.recover_upf_slots()
            ready_wait = 0  # the city was ready once; later attempts do not wait for it again
        if recovery_incomplete(recovered):
            LOG.warning("scenario_upf_slot phase=recover-retry result=gave-up attempts=%s", len(delays))
        return recovered

    @asynccontextmanager
    async def application_lifespan(self, app):
        self.agent_ledger = AgentLedger(self.settings.round_state_file)
        async with agent_telemetry.running(ledger=self.agent_ledger), self._runtime():
            yield

    @asynccontextmanager
    async def _runtime(self):
        self.settings.round_state_file.parent.mkdir(parents=True, exist_ok=True)
        self.settings.state_file.parent.mkdir(parents=True, exist_ok=True)
        roster = self.bootstrap_commission.bindings if self.bootstrap_commission else ()
        await asyncio.to_thread(self.resident_population.initialize, [b.resident() for b in roster])
        await asyncio.to_thread(self.scenario_schedule.initialize)
        await asyncio.to_thread(self.agent_journal.initialize)
        await asyncio.to_thread(self.logs.initialize)
        for agent_id in await asyncio.to_thread(self.agent_journal.disabled):
            self.agent_registry.set_active(agent_id, False)
        await asyncio.to_thread(self.city_demand_workspace.repository.initialize)
        await asyncio.to_thread(self.intent_service.city_intents.repository.initialize)
        agent_gateway.open_gateway()
        stop = asyncio.Event()
        observer = None
        retry = None
        closing = asyncio.Event()
        self.recorder.add('system', 'backend_started')
        recording = asyncio.create_task(self.recorder.run(closing))
        collecting = asyncio.create_task(run_logs(self, stop))
        from backend.onprem.orchestration.observations.metrics import collect_usage
        usage = asyncio.create_task(collect_usage(self, stop)) if self.kube_cache else None
        try:
            if self.kube_cache:
                self.kube_cache.start()
                observer = asyncio.create_task(self.topology_monitor.run(stop))
            await self.city_bootstrap.open()
            recovered = await self.recover_upf_slots()
            if self.kube_cache and recovery_incomplete(recovered):
                retry = asyncio.create_task(self.retry_upf_slot_recovery(stop, recovered))
            if self.round_coordinator:
                await self.round_coordinator.recover()
                await self.scenario_scheduler.start()
            yield
        finally:
            agent_gateway.close_gateway("the application is shutting down")
            stop.set()
            if retry:
                await retry
            await collecting
            if usage:
                await usage
            await self.scenario_scheduler.close()
            if self.round_coordinator:
                await self.round_coordinator.close()
            await self.city_bootstrap.close()
            if observer:
                await observer
            if self.kube_cache:
                await self.kube_cache.close()
            self.recorder.add('system', 'backend_stopped')
            closing.set()
            await recording


def compose_application(context, *, publisher_factory):
    context.scenario_service = ScenarioCommands(context)
    context.scenario_scheduler = ScenarioScheduler(context)
    context.population_service = ResidentPopulationService(context)
    from backend.onprem.orchestration.observations.service_planning import draft_paths
    context.city_demand_workspace = CityDemandWorkspace(
        CityDemandRepository(context.settings.round_state_file), OperatorCityDemandAuthority(
            context.bootstrap_commission, context.city_observation_configuration.scenario_resources()
            if context.city_observation_configuration else {}),
        scenario_commands=context.scenario_service,
        path_reader=(lambda source, resolved: draft_paths(context, source, resolved)) if context.bootstrap_commission else None,
        ai_managed_enabled=lambda: bool(context.intent_service.scenario_iteration_runner.policy),
        slot_reader=CommissionedSlotReader(os.environ))
    context.intent_service = configured_intent_service(context, FrozenCityDemandSource(context.city_demand_workspace))
    context.city_demand_workspace.capacity_bps = context.intent_service.config.get("capacity_bps")
    from backend.onprem.orchestration.system_state.service import SystemState
    context.system_state = SystemState(context)
    context.city_demand_workspace.system_state = context.system_state
    context.topology_monitor = TopologyMonitor.from_context(context)
    context.event_publisher = publisher_factory()
    return context
