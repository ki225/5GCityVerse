from __future__ import annotations

from backend.onprem.core.errors import EvidenceError
from backend.onprem.core.errors import RoundRuntimeBlocked
from contextlib import asynccontextmanager
import asyncio
import logging
import subprocess
from backend.onprem.orchestration.composition.observation_sources import compose_pinned_observation_sources
from backend.onprem.orchestration.scenario_runs.application_deployment import configured_scenario_application_deployment


async def drain_native_task(task):
    """Keep the process fence until thread-backed work has actually returned."""
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            continue
    return task.result()


class CapacityStartupBlocked(RoundRuntimeBlocked):
    """Stop backend startup when neither allowed capacity mode is configured."""


def topology_lifespan(context):
    """Stop the read-only observer before the existing context releases its fence."""
    @asynccontextmanager
    async def lifespan(app):
        async with context.lifespan(app):
            await asyncio.to_thread(context.city_demand_workspace.repository.initialize)
            stop = asyncio.Event()
            task = asyncio.create_task(context.topology_monitor.run(stop))
            adapter = getattr(getattr(context, 'city_bootstrap', None), 'registration_batch_adapter', None)

            async def preverify_registration_artifact():
                try:
                    await asyncio.to_thread(adapter.preverify_artifact)
                except (EvidenceError, OSError, ValueError, subprocess.TimeoutExpired) as error:
                    logging.getLogger(__name__).warning('UE artifact preverification unavailable (%s)',
                                                       type(error).__name__)

            preverification = (asyncio.create_task(preverify_registration_artifact())
                               if adapter is not None else None)
            try:
                yield
            finally:
                stop.set()
                await task
                if preverification is not None:
                    await preverification
    return lifespan


def bind_runtime(context):
    coordinator = getattr(context, 'round_coordinator', None)
    if coordinator is not None:
        coordinator.resources.city_context = context
        from backend.onprem.orchestration.composition.resource_providers import configured_application_controller_adapter
        from backend.onprem.orchestration.scenario_runs.city_lifecycle import ScenarioApplicationHandoff
        coordinator.resources.city_sources_factory = lambda: compose_pinned_observation_sources(
            context, context.city_observation_configuration)
        coordinator.resources.city_application_controller_factory = configured_application_controller_adapter
        coordinator.resources.city_application_deployment_factory = lambda controller: configured_scenario_application_deployment(context, controller)
        coordinator.resources.city_handoff_factory = ScenarioApplicationHandoff
        if getattr(context, 'bootstrap_commission', None) is not None:
            # Typed startup owns this exact continuous execution instance.
            # Expose history reads without creating or restarting native jobs.
            context.intent_continuous_raw_reader = coordinator.resources.read_continuous
            coordinator.capabilities.update(start=True, reason='typed-city-scenario-demand-required')
            driver = coordinator.resources.controller.driver
            if (driver is not None and getattr(driver, '_city_native_dispatch', None) is None
                    and getattr(getattr(context, 'city_infrastructure', None), 'native_ports', None) is None):
                driver.bind_city_native_dispatch(context.round_ledger.authority,
                                                 context.round_ledger.queries.live_snapshot)
        bundle = getattr(context, 'city_infrastructure', None)
        if bundle is not None and bundle.policy is not None:
            native_bind = getattr(bundle.native_ports, 'bind_runtime', None)
            if callable(native_bind):
                native_bind(coordinator)
            else:
                bundle.configuration_error = 'infrastructure.not_configured'
        coordinator.city_demand_observer = (context.city_demand_lifecycle.observe_snapshot
            if getattr(context, 'city_demand_lifecycle', None) is not None else None)
        coordinator.intent_traffic_restorer = getattr(context, 'intent_traffic_restorer', None)
        coordinator.intent_traffic_renewer = getattr(context, 'intent_traffic_renewer', None)
        population = getattr(context, 'resident_population', None)
        if population is not None and getattr(getattr(coordinator, 'resources', None), 'controller', None) is not None:
            coordinator.resident_population = population
            coordinator.resources.resident_population = population
            if not hasattr(coordinator.resources, 'resident_native'):
                from backend.onprem.runtime.ue.residents import NativeResidentReconciler
                coordinator.resources.resident_native = NativeResidentReconciler(coordinator.resources.controller)
        def read(round_id):
            repository = getattr(getattr(context, 'intent_service', None), 'repository', None)
            reader = getattr(repository, 'active_scenario_attachment', None)
            if not callable(reader):
                raise RuntimeError('Durable scenario attachment reader is unavailable')
            return reader(round_id)
        coordinator.scenario_attachment_reader = read
