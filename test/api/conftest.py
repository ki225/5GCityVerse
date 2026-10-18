"""API contracts use real services/stores and substitute network adapters only."""
from contextlib import closing
from copy import deepcopy
from types import SimpleNamespace

import pytest
from starlette.testclient import TestClient

from backend.onprem.api.app import create_app
from backend.onprem.application.city import CityService
from backend.onprem.application.context import ApplicationContext
from backend.onprem.application.views import configured_slices, unavailable_metrics, unavailable_free5gc_status
from backend.onprem.runtime.ue import GenerationStore, UEController
from backend.onprem.scenarios.contracts import RoundConflict
from backend.onprem.settings import ApiSettings
from backend.onprem.storage.executions import ExecutionRepository


class KubernetesStub:
    """An unavailable external network is reported as unavailable, never success."""
    def snapshot(self, **_kwargs):
        return {"runtime": {"configured": False, "status": "not_configured"},
                "free5gc": unavailable_free5gc_status(),
                "slices": configured_slices(), "metrics": unavailable_metrics()}


class UePort:
    """Mutation/evidence adapter double. Lifecycle never launches a network process."""
    def __init__(self, store):
        self.real_reader = UEController(store, adapter=SimpleNamespace(), driver=None)
        self.store = store
        self.driver = None
        self.adapter = SimpleNamespace()
        self.requests = []
        self.acquired = False
        self.blocker = None

    def status(self):
        return self.real_reader.status()

    def mutation_blocker(self, _counts):
        return self.blocker

    async def request(self, counts):
        self.requests.append(dict(counts))
        return {**self.status(), "requested": sum(counts.values())}

    def acquire(self):
        assert not self.acquired
        self.acquired = True

    def release(self):
        self.acquired = False

    async def run(self, _broadcast, *, stop):
        await stop.wait()


class CoordinatorPort:
    """Only native execution is replaced; admission/idempotency use the real ledger."""
    def __init__(self, ledger):
        self.ledger = ledger
        self.starts = []
        self.cancels = []
        self.failure = None

    async def start(self, body):
        if self.failure is not None:
            raise self.failure
        self.starts.append(deepcopy(body))
        return self.ledger.reserve(body, baseline_verified=True,
                                   capabilities={"start": True, "aiPolicy": True, "staticPolicy": False})

    async def cancel(self, round_id):
        if self.ledger.current()["roundId"] != round_id:
            raise RoundConflict("Round not found")
        self.cancels.append(round_id)
        return {**self.ledger.current(), "stage": "cleaning", "executionOutcome": "cancelled"}

    async def snapshot(self):
        return {**self.ledger.current(), "capabilities": {"start": True, "aiPolicy": True, "staticPolicy": False}}

    async def summary_snapshot(self):
        from backend.onprem.scenarios.presentation import project_round_summary
        return project_round_summary(await self.snapshot())


@pytest.fixture
def api(tmp_path, monkeypatch):
    # These tests deliberately never read .env or call the live WSL backend.
    for name in ("CITYVERSE_ONPREM_EVIDENCE_MODE", "CITYVERSE_ONPREM_AMF_OAM_URL",
                 "CITYVERSE_ONPREM_POLICY_QUARANTINE_REGISTRY", "CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY",
                 "CITYVERSE_ONPREM_MAINTENANCE_ENABLED", "CITYVERSE_ONPREM_MAINTENANCE_PLAN_FILE",
                 "CITYVERSE_ONPREM_MAINTENANCE_PLAN_SHA256", "CITYVERSE_ONPREM_MAINTENANCE_DRAIN_FILE",
                 "CITYVERSE_ONPREM_MAINTENANCE_DRAIN_SHA256", "CITYVERSE_ONPREM_GEN13_UE_STOP_INTENT_FILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CITYVERSE_ONPREM_RUNTIME", "legacy")
    monkeypatch.setenv("CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED", "false")
    settings = ApiSettings(tmp_path / "events.json", tmp_path / "ues.sqlite3",
                           tmp_path / "rounds.sqlite3", ("http://localhost:5173",))
    ue = UePort(GenerationStore(settings.ue_state_file))
    city = CityService(ExecutionRepository(settings.state_file), KubernetesStub(), ue_controller=ue)
    context = ApplicationContext(settings, ue_controller=ue, city_service=city)
    context.policy_quarantine_registry = tmp_path / "quarantine.json"
    coordinator = CoordinatorPort(context.round_ledger)
    context.round_coordinator = coordinator
    app = create_app(context=context)
    # No lifespan here: endpoint contracts should not start autonomous recovery.
    with closing(TestClient(app, raise_server_exceptions=True)) as client:
        yield SimpleNamespace(client=client, app=app, context=context, ue=ue, coordinator=coordinator, city=city)


@pytest.fixture
def allocation():
    return {"requestId": "api-request", "baselineUes": 10,
            "events": {"concert": 10, "typhoon": 5, "accident": 5, "medical": 5, "iot_surge": 5},
            "strategy": "ai"}
