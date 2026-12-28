"""Queue frozen city demands and dispatch each direct round."""
import asyncio
import logging
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.scenarios.lifecycle import submission_receipt
from backend.onprem.orchestration.observations.telemetry import links
from backend.onprem.storage.scenario.direct_rounds import DirectRounds


class ScenarioControlReads:
    def __init__(self, context):
        self.context = context
        self.store = DirectRounds(context.scenario_schedule)

    async def progress(self, round_id, after=0, limit=200):
        from backend.onprem.domain.scenarios.connection_progress import project_connections
        value = await asyncio.to_thread(self.store.display, round_id)
        if not value:
            raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')
        context = self.context
        cells = context.bootstrap_commission.compiled['city']['gnbs'] if context.bootstrap_commission else ()
        live_demands = await asyncio.to_thread(context.city_bootstrap.live_demands, value)
        result = project_connections(value, context.city_bootstrap.current_residents(), context.kube_cache, after, limit,
                                     cells=cells, live_demands=live_demands)
        result['readiness']['populationRevision'] = context.city_bootstrap.revisions.get('populationRevision')
        return result

    async def readiness(self, round_id):
        return (await self.progress(round_id))['readiness']


class ScenarioCommands:
    def __init__(self, context):
        self.context = context
        self.control = ScenarioControlReads(context)

    def _validate_spatial(self, body):
        """Validate demand IDs, positions and profile references."""
        import msgspec
        context = self.context
        commission = getattr(context, 'bootstrap_commission', None)
        if commission is None:
            raise ApplicationError(422, 'scenario.commission_missing', 'City configuration is missing')
        from backend.onprem.domain.city.profiles import ProfileCatalog
        from backend.onprem.domain.city.scenario import validate_scenario_references
        raw = body.get('cityScenarioDefinition') if type(body) is dict else None
        checked = validate_scenario_references(commission.city, raw, ProfileCatalog(commission.source_profiles))
        if not checked.valid:
            raise ApplicationError(422, 'scenario.definition_invalid',
                                   str(msgspec.to_builtins(checked.errors)))
        from backend.onprem.domain.scenarios.spatial import check_application_start
        check_application_start(commission, checked.normalized.scenario.demands)
        demand_ids = {d.demand_id for d in checked.normalized.scenario.demands}
        traffic = body.get('trafficProfileRefs', {})
        if (type(traffic) is not dict or set(traffic) - demand_ids
                or any(type(v) is not str or not v.strip() for v in traffic.values())):
            raise ApplicationError(422, 'scenario.execution_policy_invalid',
                                   'Exact demand IDs and explicit profile references required')
        return checked.normalized.scenario

    async def start(self, payload, *, defer_workspace_start=False, expected_queue_id=None):
        self._validate_spatial(payload)
        coordinator = self.context.round_coordinator
        if coordinator is None:
            raise ApplicationError(503, 'scenario.runtime_unavailable', 'Native runtime unavailable')
        if defer_workspace_start:
            queue = await asyncio.to_thread(coordinator.direct.store.enqueue, payload)
            self.context.scenario_scheduler.wake()
            return await asyncio.to_thread(self.context.scenario_schedule.find, queue_id=queue)
        return await coordinator.start(payload, queue_id=expected_queue_id)

    async def reconcile_startup(self, round_id, **options):
        value = await self.context.round_coordinator.reconcile_city_startup(round_id)
        return dict(commandKey=options.get('command_key'), result=dict(value['startupReceipt']),
                    roundId=round_id, stage=value['stage'])

    async def retry_iterations(self, round_id):
        coordinator = self.context.round_coordinator
        if coordinator is None:
            raise ApplicationError(404, 'ROUND_NOT_FOUND', 'No running round')
        return await coordinator.start_city_iterations_retry(round_id)

    async def cancel_queued(self, queue_id):
        store = self.context.round_coordinator.direct.store
        receipt = await asyncio.to_thread(store.cancel_queued, queue_id)
        self.context.scenario_scheduler.wake()
        return submission_receipt(receipt)

    async def cancel(self, round_id, **options):
        return await self.context.round_coordinator.end_city_scenario(round_id)


class ScenarioScheduler:
    def __init__(self, context):
        self.context = context
        self.repository = context.scenario_schedule
        self._stop = asyncio.Event()
        self._wake = asyncio.Event()
        self._task = None

    def wake(self):
        self._wake.set()

    async def start(self):
        self._stop.clear()
        self._task = asyncio.create_task(self.run())

    async def close(self):
        self._stop.set()
        self._wake.set()
        if self._task:
            await self._task

    async def tick(self):
        work = await asyncio.to_thread(self.repository.pending_workspace_start)
        traceparent = await asyncio.to_thread(self.repository.start_trace, work[0]) if work else None
        if not work or self._stop.is_set():
            return
        queue_id, body = work
        error = None
        with self.context.telemetry.span('scenario.schedule', links=links(traceparent)):
            try:
                result = await self.context.scenario_service.start(body, expected_queue_id=queue_id)
                if result and result.get('stage') == 'failed':
                    self.context.telemetry.fail('scenario.schedule', 'startup_failed')
            except Exception as exc:
                error = str(exc) or type(exc).__name__
                self.context.telemetry.fail('scenario.schedule', type(exc).__name__)
                logging.exception('Workspace startup failed')  # Root logger: console only, with traceback.
                self.context.telemetry.log('backend', f'Workspace startup failed: {type(exc).__name__}', level='error')
            # Inside the span so that the durable startup_failed event carries its trace id.
            await asyncio.to_thread(self.repository.finish_workspace_start, queue_id, error)

    async def run(self):
        while not self._stop.is_set():
            self._wake.clear()
            try:
                await self.tick()
            except Exception as error:
                # Durable blocked state is exposed by the API; no blind retry.
                logging.exception('Scenario scheduler failed')
                self.context.telemetry.log('backend', f'Scenario scheduler failed: {type(error).__name__}', level='error')
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=1)
            except TimeoutError:
                pass
