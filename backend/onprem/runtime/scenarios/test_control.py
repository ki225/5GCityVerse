import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from backend.onprem.runtime.scenarios.coordinator import NativeRoundCoordinator


class ControlTest(unittest.IsolatedAsyncioTestCase):
    async def test_takeover_and_resumption(self):
        snapshot = dict(stage="running")
        runner = Mock(max_rounds=1, run=AsyncMock())
        context = SimpleNamespace(intent_service=SimpleNamespace(scenario_iteration_runner=runner),
                                  agent_journal=Mock(), scenario_schedule=None)
        coordinator = NativeRoundCoordinator(context)

        async def save(run, **fields):
            snapshot.update(fields)

        direct = SimpleNamespace(store=SimpleNamespace(current=lambda run: snapshot), stopping=set(), save=save)
        coordinator._direct_execution = direct
        schedule = asyncio.create_task(asyncio.sleep(30))
        coordinator._decision_schedules["r"] = schedule
        await coordinator.control("r", "manual")
        self.assertTrue(schedule.cancelled())
        runner.authorization.revoke.assert_called_once_with("r")
        coordinator._schedule_startup_ai("r")
        await coordinator._decision_schedules["r"]
        runner.run.assert_not_awaited()
        snapshot["roundId"] = "r"
        response = await coordinator.start_city_iterations_retry("r", trigger="admission")
        self.assertEqual(response["status"], "blocked")
        runner.run.assert_not_awaited()
        await coordinator.control("r", "automatic")
        await coordinator._decision_schedules["r"]
        runner.run.assert_awaited_once_with(scenario_run_id="r", trigger="automatic")
        self.assertEqual(snapshot["agentControlRevision"], 2)
