"""One durable FIFO dispatcher; network execution stays with the coordinator."""
import asyncio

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
        await asyncio.to_thread(self.repository.recover_dispatches)
        self._stop.clear()
        self._task = asyncio.create_task(self.run())

    async def close(self):
        self._stop.set()
        self._wake.set()
        if self._task:
            await self._task

    async def dispatch(self, entry):
        ctx = self.context
        drained = getattr(ctx.round_coordinator, 'execution_drained', None)
        if callable(drained) and not drained():
            self.wake()
            return entry  # Final native/fixture cleanup still owns the task.
        self.repository.transition(entry['queueId'], 'dispatching', expected={'queued'})
        try:
            result = await ctx.round_coordinator.start(entry['configuration'])
        except Exception:
            # A native reservation may have committed before the transport failed.
            reserved = await asyncio.to_thread(ctx.round_ledger.replay_request, entry['configuration'])
            self.repository.transition(entry['queueId'], 'active' if reserved else 'blocked',
                round_id=reserved['roundId'] if reserved else None, error=None if reserved else 'DISPATCH_UNAVAILABLE')
            raise
        self.repository.transition(entry['queueId'], 'active', round_id=result['roundId'])
        return result

    async def tick(self):
        ctx = self.context
        async with ctx.application_admission_lock:
            if ctx.application_shutting_down or ctx.maintenance_blocked() or ctx.round_coordinator is None:
                return
            entries = await asyncio.to_thread(self.repository.entries)
            if not entries or entries[0]['status'] != 'queued':
                return
            current = await asyncio.to_thread(ctx.round_ledger.current)
            state = self.repository.lifecycle(current)
            if current.get('roundId') and current['stage'] != 'completed':
                if state['scenarioState'] == 'running' and state['evaluationState'] == 'completed':
                    await ctx.round_coordinator.cancel(current['roundId'])
                return  # Never overlap cohorts or bypass release proof.
            if not await asyncio.to_thread(ctx.runtime_policy_clear):
                return
            await self.dispatch(entries[0])

    async def run(self):
        while not self._stop.is_set():
            self._wake.clear()
            try:
                await self.tick()
            except Exception:
                # Durable blocked state is exposed by the API; no blind retry.
                pass
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=1)
            except TimeoutError:
                pass
