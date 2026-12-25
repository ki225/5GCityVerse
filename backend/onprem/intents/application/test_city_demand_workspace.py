from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.quality_targets import QUALITY_THRESHOLDS, quality_targets
from backend.onprem.intents.application.city_demand_workspace import CityDemandWorkspace, SCHEMA
from backend.onprem.storage.city.demands import CityDemandRepository
from backend.onprem.storage.core.connection import RoundDatabase
from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository


def city_source():
    ref = dict(cityId="city", revision="1")
    pin = dict(version="v1", digest="test")
    quality = {level: dict(pin, targets=quality_targets(t, 5000, 1_200_000))
               for level, t in QUALITY_THRESHOLDS.items()}
    profile = dict(defaultBps=1_200_000, minBps=1000, maxBps=20_000_000,
                   protocol="udp", direction="UL", supportsTargetSendRate=True)
    service = dict(trafficProfiles=dict(flow=profile), qualityProfiles=quality, dnn="test", slice=dict(sst=1))
    limits = dict.fromkeys(("decisionDeadlineMs", "modelTimeoutMs", "maxDiscussionRounds", "maxCandidates",
                           "maxMessages", "maxPayloadBytes", "maxTokens", "maxToolReads", "maxActions"), 1)
    source = dict(
        cityDefinitionRef=ref, scenarioDemandRef=dict(scenarioRunId="catalog", revision="1"),
        cityDefinition=dict(cityId="city", sites=[], hosts=[], ueRoster=[dict(ueId="ue-1", serviceIds=["video"])]),
        catalog=dict(pin, services=dict(video=service)), serviceDemands=[],
        continuityProfile=dict(pin, mode="observe-only", measurementDefinitionRef="cityverse.continuity-observation/v1"),
        operationProfile=dict(pin, limits=limits))
    authority = Mock(commission=None, resources={})
    authority.read.side_effect = lambda city: deepcopy(source)
    authority.city.return_value = source
    return source, authority


class WorkspaceTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        path = Path(directory) / "rounds.db"
        ScenarioScheduleRepository(RoundDatabase(path))
        repo = CityDemandRepository(path)
        repo.initialize()
        self.source, authority = city_source()
        self.ref = self.source["cityDefinitionRef"]
        self.workspace = CityDemandWorkspace(repo, authority)

    def understand(self, text):
        return self.workspace.understand("city", dict(cityDefinitionRef=self.ref, text=text))

    def test_preflight_and_revision(self):
        preview = self.understand("ue-1 video flow 6 Mbps 高品質 僅觀測連線狀態 可協商")
        draft = self.workspace.create("city", dict(schemaVersion=SCHEMA, requestId="req", cityDefinitionRef=self.ref,
                                                 serviceDemands=preview["serviceDemands"]))
        run = draft["scenarioRunId"]
        payload = dict(expectedRevision="1", negotiableIds=["flow-1"], budgetBps=4_800_000)
        result = self.workspace.evaluate("city", run, payload)
        option, = result["alternatives"]
        self.assertEqual(option["targets"]["flow-1"][0]["threshold"], 4_400_000)
        self.assertEqual(self.workspace.negotiations("city", run)["items"], [])
        self.assertIn("capacity_unknown", result["reasons"])
        self.assertEqual(self.workspace.evaluate("city", run, dict(payload, negotiableIds=[]))["alternatives"], [])
        offer = self.workspace.negotiate("city", run, payload)
        decision = dict(expectedRevision="1", choice=0, offerId=offer["offerId"])
        self.workspace.capacity_bps = 4_000_000
        with self.assertRaises(ApplicationError):
            self.workspace.settle("city", run, decision)
        self.workspace.capacity_bps = 5_000_000
        accepted = self.workspace.settle("city", run, decision)
        self.assertEqual(accepted["revision"], "2")
        self.assertEqual(accepted["serviceDemands"], option["serviceDemands"])
        self.workspace.authority.prepare_startup.assert_not_called()

    def test_explicit_observation_and_rate_targets(self):
        self.assertEqual(self.understand("ue-1 影音串流")["status"], "clarify")
        preview = self.understand("ue-1 video flow 6 Mbps 高品質 僅觀測連線狀態 可協商")
        self.assertEqual(preview["status"], "ready", preview)
        self.assertEqual(preview["targets"]["flow-1"][0]["threshold"], 5_500_000)
        self.workspace.authority.prepare_startup.assert_not_called()
