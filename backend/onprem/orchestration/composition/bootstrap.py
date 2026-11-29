"""Compose the application context and bind its scenario services and lifespan."""
from __future__ import annotations
def configured_scenario_control(context):
    from backend.onprem.orchestration.scenario_runs.service import ScenarioControlPorts
    from backend.onprem.orchestration.scenario_runs.service import ScenarioControlReads
    return ScenarioControlReads(ScenarioControlPorts(
        context.round_ledger, context.ue_controller, context.resident_population,
        lambda: context.round_coordinator, lambda: context.application_shutting_down,
        context.maintenance_blocked))


def configured_scenario_commands(context):
    from backend.onprem.orchestration.scenario_runs.service import ScenarioCommandPorts
    from backend.onprem.orchestration.scenario_runs.service import ScenarioCommands
    return ScenarioCommands(ScenarioCommandPorts(
        context.round_ledger, context.scenario_schedule, context.application_admission_lock,
        lambda: context.round_coordinator, lambda: context.scenario_scheduler,
        lambda: context.application_shutting_down, context.maintenance_blocked,
        context.runtime_policy_clear, lambda: context.round_unavailable_reason,
        city_demand_authority=lambda: context.city_demand_authority,
        city_demand_lifecycle=lambda: context.city_demand_lifecycle,
        city_context=lambda: context), configured_scenario_control(context))


def configured_scenario_scheduler(context):
    from backend.onprem.orchestration.scenario_runs.service import ScenarioSchedulerPorts
    from backend.onprem.orchestration.scenario_runs.service import ScenarioScheduler
    return ScenarioScheduler(ScenarioSchedulerPorts(
        context.round_ledger, context.scenario_schedule, context.application_admission_lock,
        lambda: context.round_coordinator, lambda: getattr(context, 'intent_service', None),
        lambda: context.application_shutting_down, lambda: context.application_maintenance,
        context.runtime_policy_clear,
        allocation_demand=lambda: context.city_allocation_demand,
        city_demand_authority=lambda: context.city_demand_authority,
        city_demand_lifecycle=lambda: context.city_demand_lifecycle,
        workspace_commands=lambda: context.scenario_service))


def configured_resident_population(context):
    from backend.onprem.orchestration.commission.intent_population import (
        ResidentPopulationPorts,
        ResidentPopulationService,
    )
    return ResidentPopulationService(ResidentPopulationPorts(
        context.resident_population, context.ue_controller, context.round_ledger,
        context.application_admission_lock, lambda: context.round_coordinator,
        lambda:getattr(getattr(context,'intent_service',None),'repository',None),
        lambda:context.application_shutting_down, context.maintenance_blocked,
        context.runtime_policy_clear, context.service.broadcast,
        lambda:getattr(getattr(context,'intent_service',None),'resource_configuration',{}),
        lambda:getattr(context,'population_network_scope',''),
        bootstrap_commission=lambda:getattr(context,'bootstrap_commission',None)))

from backend.onprem.core.settings import ApiSettings
from backend.onprem.core.errors import RoundRuntimeBlocked
from contextlib import asynccontextmanager
from pathlib import Path
import asyncio
import json
import os
from backend.onprem.orchestration.composition.runtime_lifespan import (
    CapacityStartupBlocked,
    bind_runtime,
    drain_native_task,
    topology_lifespan,
)
from backend.onprem.orchestration.composition.census_controllers import (
    bind_commissioned_ran_driver,
    configured_driver,
    configured_formal_bootstrap_ports,
)
from backend.onprem.orchestration.city_bootstrap.city_deployment import configured_city_deployment
from backend.onprem.orchestration.census.city_observation import configured_city_observation
from backend.onprem.orchestration.composition.census_controllers import (
    configured_city_service,
    configured_ue_controller,
    policy_quarantine_registry_from_environment,
    scenario_runtime_enabled,
)
from backend.onprem.orchestration.composition.census_controllers import configured_daily_native_observer
from backend.onprem.orchestration.scenario_runs.startup import configured_round_coordinator


class ApplicationContext:
    """Own stores, services, admission lock and lifecycle without module globals."""

    def __init__(self, settings: ApiSettings, *, ue_controller=None, city_service=None,
                 round_ledger=None, coordinator=None, bootstrap_commission=None, bootstrap_ports=None,
                 city_observation_sources=None):
        from backend.onprem.orchestration.commission.admission import AdmissionGate
        from backend.onprem.orchestration.city_bootstrap.bootstrap_runtime import CityBootstrap
        from backend.onprem.storage.rounds.commands import RoundServices
        self.settings = settings
        if os.environ.get('CITYVERSE_DEPLOYMENT_SOURCES_FILE') and any(value is not None for value in
                    (ue_controller, city_service, round_ledger, coordinator, bootstrap_commission,
                     bootstrap_ports, city_observation_sources)):
            raise ValueError('Formal deployment authority cannot be overridden by injected application ports')
        from backend.onprem.runtime.sources.bootstrap_configuration import configured_commission
        self.bootstrap_commission = (bootstrap_commission if bootstrap_commission is not None
                                     else configured_commission(os.environ))
        self.bootstrap_ports = bootstrap_ports
        # Trusted in-process read ports; never decoded from a browser/API body.
        self.city_observation_sources = dict(city_observation_sources or {})
        self.city_ran_source = None
        from backend.onprem.runtime.sources.bootstrap_configuration import configured_observation_sources
        self.city_observation_configuration = configured_observation_sources(os.environ, self.bootstrap_commission)
        if self.city_observation_configuration is not None and city_observation_sources is not None:
            raise ValueError('Pinned observation configuration cannot be overridden by injected sources')
        from backend.onprem.runtime.sources.bootstrap_configuration import configured_deployment_sources
        self.city_deployment_configuration = configured_deployment_sources(os.environ, self.bootstrap_commission)
        self.city_deployment_executor = None
        self.city_prepare_infrastructure = None
        self.city_deployment_artifact_admission = None
        self.city_deployment_parent_binding = None
        self.city_deployment_parent_bindings = None
        self.city_deployment_dependencies = None
        self.city_deployment_execution_scope = None
        self.city_continue_infrastructure = None
        self.city_infrastructure_operation_id = None
        self.city_validate_infrastructure_resume = None
        self.city_bootstrap_adoption = None
        self.city_registration_placement = None
        self.city_model_service = None
        self.city_observation_prepare_current = None
        self.ue_controller = ue_controller if ue_controller is not None else configured_ue_controller(
            settings, bootstrap_commission=self.bootstrap_commission, bootstrap_ports=bootstrap_ports,
            defer_driver=self.city_deployment_configuration is not None)
        self.service = city_service if city_service is not None else configured_city_service(settings, self.ue_controller)
        self.round_ledger = round_ledger if round_ledger is not None else RoundServices(
            settings.round_state_file, canonical_reports=settings.canonical_reports, initialize=False)
        from backend.onprem.storage.journals.audit import MeasurementTimingRepository
        self.measurement_timings = MeasurementTimingRepository(self.round_ledger.path)
        from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
        self.scenario_schedule = ScenarioScheduleRepository(self.round_ledger.database, initialize=False)
        self.round_coordinator = coordinator
        # Declared, explicit city dependencies; composition never relies on
        # optional attributes being monkey-patched by a launcher.
        self.city_infrastructure = None
        self.city_demand_lifecycle = None
        self.city_allocation_demand = None
        self.city_allocation_provisioner = None
        self.city_allocation_inventory_reader = None
        self.city_allocation_observation_reader = None
        self.city_demand_release_workflow = None
        self.city_release_command_reader = None
        from backend.onprem.storage.city.residents import ResidentPopulationRepository
        self.resident_population = ResidentPopulationRepository(
            settings.ue_state_file.with_name(settings.ue_state_file.stem + '.population.db'), initialize=False)
        self.admission = AdmissionGate.create()
        self.application_shutting_down = False
        self.application_maintenance = False
        self.scenario_scheduler = configured_scenario_scheduler(self)
        self.round_unavailable_reason = 'Native scenario traffic/policy capability verification is incomplete'
        self.policy_quarantine_registry = policy_quarantine_registry_from_environment(os.environ)
        self.city_bootstrap = CityBootstrap(self.ue_controller, commission=self.bootstrap_commission,
            ports=bootstrap_ports, repository=self.resident_population, guard=self.bootstrap_blocker,
            active_scenario=self.bootstrap_active_scenario)

    @property
    def application_admission_lock(self):
        return self.admission.lock

    @property
    def application_shutting_down(self):
        return self.admission.shutting_down

    @application_shutting_down.setter
    def application_shutting_down(self, value):
        self.admission.shutting_down = value

    @property
    def application_maintenance(self):
        return self.admission.maintenance

    @application_maintenance.setter
    def application_maintenance(self, value):
        self.admission.maintenance = value

    def bootstrap_active_scenario(self):
        # Typed admission reserves the city before the first native producer exists.
        control = self.round_ledger.authority.read()
        if (control.get('state') == 'preparing_scenario' and control.get('queueId')
                and control.get('requestId') and control.get('principalId')
                and control.get('roundId') and control['roundId'] == control.get('pendingRoundId')):
            return control['roundId']
        current = self.round_ledger.queries.batch_control()
        if current.get('roundId') and current.get('stage') != 'completed':
            return current['roundId']
        return None

    def bootstrap_blocker(self):
        if self.application_shutting_down or self.maintenance_blocked():
            return 'Runtime is draining or maintenance is unresolved'
        if self.bootstrap_active_scenario() is not None:
            return 'An active scenario owns UE resources'
        if not self.runtime_policy_clear():
            return 'Policy ownership is unresolved'
        return None

    def configured_daily_native_observer(self):
        return configured_daily_native_observer(self)

    async def configured_round_coordinator(self):
        return await configured_round_coordinator(self)

    def maintenance_blocked(self):
        return self.application_maintenance or self.round_ledger.queries.has_pending_maintenance()

    def runtime_policy_clear(self):
        from backend.onprem.core.settings import PROJECT_ROOT
        from backend.onprem.runtime.policy.safety import policy_inventory_clear
        from backend.onprem.runtime.policy.safety import policy_quarantine_clear
        if not policy_quarantine_clear(self.policy_quarantine_registry):
            return False
        if not scenario_runtime_enabled():
            return True  # Preserve the older optional quarantine contract.
        inventory = Path(os.environ.get("CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY",
                                       PROJECT_ROOT / ".tmp" / "onprem-policy-journal-inventory.json"))
        return inventory.is_absolute() and policy_inventory_clear(inventory)

    def initialize_local_stores(self):
        """Create local schemas only while the UE controller owns its process fence."""
        if getattr(self, '_local_stores_initialized', False):
            return
        native = getattr(getattr(self.ue_controller, 'adapter', None), 'native', None)
        for store, method in ((getattr(self, 'round_ledger', None), 'initialize'),
                              (getattr(self, 'scenario_schedule', None), 'initialize'),
                              (getattr(self, 'resident_population', None), 'initialize_schema'),
                              (native, 'initialize_references')):
            initializer = getattr(store, method, None)
            if callable(initializer):
                initializer()
        self._local_stores_initialized = True

    @asynccontextmanager
    async def lifespan(self, _app):
        from backend.onprem.core.errors import LocalKubernetesError
        from backend.onprem.orchestration.city_bootstrap.city import recover_executions
        await self.service.state.load()
        recover_executions(self.service.state.executions)
        # Read the durable retirement marker only after acquire obtains the UE
        # process lock, before acquire can rewrite its raw status bytes.
        self._local_stores_initialized = False
        def startup_quarantine_check():
            self.initialize_local_stores()
            return self.round_ledger.queries.has_pending_maintenance()
        self.ue_controller.startup_quarantine_check = startup_quarantine_check
        self.ue_controller.acquire()
        try:
            self.service.daily_observer = await asyncio.to_thread(self.configured_daily_native_observer)
        except (LocalKubernetesError, ValueError, TypeError, OSError, json.JSONDecodeError):
            self.service.daily_observer = None
        self.service._daily_observation_cache = None
        self.service._daily_observation_cached_at = float("-inf")
        if self.ue_controller.driver is not None:
            self.ue_controller.driver.terminal_authorizer = None
        self.application_shutting_down = False
        stop = asyncio.Event()
        ue_task = None
        intent_started = False
        self.round_coordinator = None
        self.round_unavailable_reason = "Native scenario runtime is disabled unless explicitly configured"
        try:
            self.initialize_local_stores()
            placement_initializer = getattr(getattr(self, 'placement_service', None), 'initialize', None)
            if callable(placement_initializer):
                await asyncio.to_thread(placement_initializer)
            city_repository = getattr(self, 'city_allocation_repository', None)
            if city_repository is not None:
                # The UE process fence is held; migrate the shared Intent DB before city writes.
                await asyncio.to_thread(self.intent_service.repository.initialize)
                await asyncio.to_thread(city_repository.initialize)
            # No autonomous controller, transport, or round recovery may start until
            # the startup reservation gate has run under the exclusive OS fence.
            startup_maintenance = self.round_ledger.queries.has_pending_maintenance()
            self.application_maintenance = bool(getattr(self.ue_controller, "_startup_quarantined", False)) or startup_maintenance
            if self.application_maintenance:
                self.round_unavailable_reason = "Startup maintenance quarantine; physical recovery is not wired"
            else:
                # Compiled resident bootstrap owns process birth. The legacy
                # whole-generation loop would infer zero residents from its old
                # allocation shape and must not reconcile this independent roster.
                if getattr(self, 'bootstrap_commission', None) is None:
                    ue_task = asyncio.create_task(self.ue_controller.run(self.service.broadcast, stop=stop))
                try:
                    self.round_coordinator = await self.configured_round_coordinator()
                    if self.round_coordinator is not None:
                        intent_repository = getattr(getattr(self, 'intent_service', None), 'repository', None)
                        attachment_reader = getattr(intent_repository, 'active_scenario_attachment', None)
                        if not callable(attachment_reader):
                            raise RuntimeError('Durable scenario attachment ownership is unavailable')
                        if callable(attachment_reader):
                            # Recovery must see durable policy attachments before
                            # any native UE/PDU cleanup can begin.
                            await asyncio.to_thread(intent_repository.initialize)
                            self.round_coordinator.scenario_attachment_reader = attachment_reader
                        self.round_coordinator.resources.service_routes = getattr(self, 'intent_service_routes', None)
                        city_bundle = getattr(self, 'city_infrastructure', None)
                        if city_bundle is not None and city_bundle.policy is not None:
                            configure_dispatch = getattr(self.round_coordinator.resources,
                                                         'configure_city_dispatch', None)
                            if not callable(configure_dispatch):
                                raise RoundRuntimeBlocked('City native dispatch authority is unavailable')
                            configure_dispatch(self.round_ledger.authority)
                except CapacityStartupBlocked:
                    raise
                except RoundRuntimeBlocked as exc:
                    self.round_unavailable_reason = str(exc)
                if self.round_coordinator is not None:
                    bind_runtime(self)
                    intent_start = getattr(getattr(self, 'intent_service', None), 'start', None)
                    if callable(intent_start):
                        await intent_start()
                        intent_started = True
                    if getattr(self, 'city_infrastructure', None) is not None:
                        await self.city_infrastructure.start()
                    await self.round_coordinator.recover()
                    await self.scenario_scheduler.start()
            if not intent_started:
                intent_start = getattr(getattr(self, 'intent_service', None), 'start', None)
                if callable(intent_start):
                    await intent_start()
                    intent_started = True
            from backend.onprem.operations.deployment.qer_campaign import local_operator
            async with local_operator(self):
                yield
        finally:
            async with self.application_admission_lock:
                self.application_shutting_down = True
            try:
                await self.scenario_scheduler.close()
                if getattr(self, 'city_infrastructure', None) is not None:
                    await self.city_infrastructure.close()
                if intent_started:
                    await self.intent_service.close()
                if self.round_coordinator is not None and not self.application_maintenance:
                    await drain_native_task(asyncio.create_task(self.round_coordinator.close()))
                    traffic = getattr(getattr(self.round_coordinator, "resources", None), "traffic", None)
                    close_traffic = getattr(traffic, "close", None)
                    if callable(close_traffic):
                        await drain_native_task(asyncio.create_task(asyncio.to_thread(close_traffic)))
            finally:
                stop.set()
                try:
                    if ue_task is not None:
                        await drain_native_task(ue_task)
                finally:
                    await asyncio.to_thread(self.measurement_timings.close, 5.)
                    self.ue_controller.release()
                    self.round_coordinator = None
                    self.application_shutting_down = False
                    self.application_maintenance = False
            for task in list(self.service.tasks):
                task.cancel()
            if self.service.tasks:
                await asyncio.gather(*self.service.tasks, return_exceptions=True)


def compose_application(context, *, publisher_factory):
    """The only system entry for service wiring and composed lifespan ordering."""
    from backend.onprem.orchestration.composition.intent_service import configured_intent_service
    from backend.onprem.intents.planning.placement_runtime import configured_placement_service
    from backend.onprem.orchestration.observations.topology import TopologyMonitor
    from backend.onprem.storage.city.demands import CityDemandRepository
    from backend.onprem.runtime.scenarios.workload_handoff import observers_detached
    from backend.onprem.intents.sources.city_demand_source import (
        OperatorCityDemandAuthority, FrozenCityDemandSource, read_operator_city_observation)
    from backend.onprem.intents.application.city_demand_workspace import CityDemandWorkspace
    if getattr(context, 'scenario_service', None) is None:
        context.scenario_service = configured_scenario_commands(context)
    def committed_deployment_successor(previous, current):
        from backend.onprem.storage.core.connection import DatabaseError as SQLiteError
        from backend.onprem.domain.intents.bootstrap_continuation import validate_continuation_history
        from backend.onprem.orchestration.city_bootstrap.deployment_maintenance import (
            continuation_operational_inputs,
            continuation_operational_revision,
        )
        population = context.resident_population
        commission = context.bootstrap_commission
        try:
            transition = validate_continuation_history(population.bootstrap_continuation_history())
            if (not transition or transition['previousDigest'] != previous or transition['currentDigest'] != current
                    or commission.digest != current
                    or population.bootstrap_record()['binding'] != transition['currentBinding']):
                return False
            prior_binding = transition['previousBinding']
            binding = transition['currentBinding']
            changed = {name for name in binding if prior_binding.get(name) != binding[name]}
            if changed != {'digest', 'runtimeProfile', 'registrationProfileDigest'}:
                return False
            continuation_operational_revision(transition, commission)
            _, prior, old_compiled = continuation_operational_inputs(
                transition['operationalRevision']['previousCommission'])
            return (old_compiled['images']['gnb'] == commission.compiled['images']['gnb']
                    and prior['registration']['image'] != commission.registration.image)
        except (AttributeError, KeyError, ValueError, TypeError, OSError, SQLiteError):
            return False
    context.city_demand_workspace = CityDemandWorkspace(
        CityDemandRepository(context.settings.round_state_file, observers_detached=lambda producer:
            observers_detached(getattr(getattr(getattr(context, 'round_coordinator', None),
                'resources', None), 'traffic_execution', None), producer)),
        OperatorCityDemandAuthority(
            observation_reader=lambda commission: context.city_observation_configuration.read()
            if getattr(context, 'city_observation_configuration', None) is not None
            else read_operator_city_observation(commission)),
        scenario_commands=context.scenario_service, deployment_successor=committed_deployment_successor,
        ai_managed_enabled=lambda: getattr(getattr(getattr(context, 'intent_service', None),
            'scenario_iteration_runner', None), 'policy', None) is not None,
        slot_reader=lambda: context.city_observation_configuration.read()['applications']['profileBindings'])
    context.city_demand_source = FrozenCityDemandSource(context.city_demand_workspace)
    if not hasattr(context, 'intent_service'):
        context.intent_service = configured_intent_service(context,
            scenario_service=context.scenario_service)
    from backend.onprem.storage.city.allocation_repository import CityAllocationRepository
    from backend.onprem.intents.application.allocation_context import AllocationContextReader
    from backend.onprem.intents.application.allocation_admission import CityCapacityLedger
    from backend.onprem.intents.application.allocation_admission import CityDemandAuthority
    from backend.onprem.domain.city.projections import city_values
    if getattr(context, 'city_allocation_repository', None) is None:
        context.city_allocation_repository = CityAllocationRepository(
            context.intent_service.repository.path, site_catalog_reader=city_values)
    if getattr(context, 'city_deployment_configuration', None) is not None:
        context.city_deployment_executor = configured_city_deployment(context)
        configured_formal_bootstrap_ports(context)
        configured_city_observation(context)  # Fills the actual common read port before native driver creation.
        context.ue_controller.driver = configured_driver(commission=context.bootstrap_commission,
            ports=context.bootstrap_ports)
        replacement = context.city_resident_replacement
        if context.ue_controller.driver is not None and replacement is not None:
            from backend.onprem.runtime.ue.registration_ports import resident_image_reader
            context.ue_controller.driver.resident_image_reader = resident_image_reader(
                context.bootstrap_commission, context.city_allocation_repository, replacement['ueId'])
        bind_commissioned_ran_driver(context)
        from backend.onprem.orchestration.managed_rounds.reattach import install_context_reattach_port
        install_context_reattach_port(context)
        from backend.onprem.runtime.ue.gnb_deployment import install_context_gnb_port
        from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan
        install_context_gnb_port(context, plan_reader=deployment_plan)
    from backend.onprem.orchestration.city_bootstrap.city_infrastructure import configured_city_infrastructure
    context.city_infrastructure = configured_city_infrastructure(context, context.city_allocation_repository)
    city_bundle = context.city_infrastructure
    context.city_allocation_provisioner = city_bundle.provisioner
    context.city_allocation_inventory_reader = city_bundle.inventory
    context.city_allocation_observation_reader = (
        city_bundle.session_snapshot if city_bundle.native_demand is not None else None)
    context.city_demand_release_workflow = city_bundle.release_workflow
    context.city_demand_lifecycle = city_bundle.lifecycle
    context.city_allocation_demand = city_bundle.allocation_demand
    if getattr(context, 'city_capacity_ledger', None) is None:
        context.city_capacity_ledger = CityCapacityLedger(
            context.city_allocation_repository,
            inventory_reader=getattr(context, 'city_allocation_inventory_reader', None))
    if getattr(context, 'city_demand_authority', None) is None:
        context.city_demand_authority = city_bundle.authority or CityDemandAuthority(
            context.city_allocation_repository, context.intent_service,
            catalog_reader=city_values,
            allocation_provisioner=getattr(context, 'city_allocation_provisioner', None),
            release_workflow=getattr(context, 'city_demand_release_workflow', None),
            commissioning=city_bundle.commissioned)
    if getattr(context, 'city_allocation_context_reader', None) is None:
        context.city_allocation_context_reader = AllocationContextReader(
            context.city_allocation_repository, catalog_reader=city_values,
            inventory_reader=city_bundle.resource_snapshot if city_bundle.inventory is not None else None,
            observation_reader=getattr(context, 'city_allocation_observation_reader', None))
    if not hasattr(context, 'placement_service'):
        context.placement_service = configured_placement_service(context)
    if getattr(context, 'topology_monitor', None) is None:
        context.topology_monitor = TopologyMonitor.from_context(context)
    if getattr(context,'city_bootstrap',None) is not None:
        context.city_bootstrap.observation_scope=getattr(context.topology_monitor,'foreground_scope',None)
    if getattr(context, 'event_publisher', None) is None:
        context.event_publisher = publisher_factory()
    context.service.publisher = context.event_publisher
    if getattr(context, 'population_service', None) is None:
        context.population_service = configured_resident_population(context)
    bind_runtime(context)
    context.application_lifespan = topology_lifespan(context)
    return context
