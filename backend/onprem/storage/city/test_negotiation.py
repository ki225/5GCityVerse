from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from backend.onprem.core.errors import ApplicationError
from backend.onprem.storage.city.demands import CityDemandRepository
from backend.onprem.storage.core.connection import RoundDatabase
from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository

NOW = "2026-01-01T00:00:00Z"
ORIGINAL = [{"demandId": "d1", "rate": 2000}]
REDUCED = [{"demandId": "d1", "rate": 1000}]
TERMS = {"negotiableIds": ["d1"], "alternatives": [{"serviceDemands": REDUCED}]}


def accept(source):
    pass


class NegotiationTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "rounds.db"
        ScenarioScheduleRepository(RoundDatabase(path))
        self.repository = CityDemandRepository(path)
        self.repository.initialize()
        source = {"cityDefinitionRef": {"cityId": "city"}, "serviceDemands": ORIGINAL,
                  "catalog": {"version": "1", "digest": "digest"}}
        self.run_id = self.repository.create(
            {"cityDefinitionRef": {"cityId": "city"}, "requestId": "request"}, source, NOW)["scenarioRunId"]

    def offer(self, revision="1"):
        return self.repository.offer("city", self.run_id, revision, TERMS, NOW)["offerId"]

    def settle(self, offer_id, index, revision="1", validate=accept):
        return self.repository.settle("city", self.run_id, revision, offer_id, index, NOW, validate)

    def statuses(self):
        return [item["status"] for item in self.repository.history("city", self.run_id)]

    def assert_code(self, code, call, *args):
        with self.assertRaises(ApplicationError) as caught:
            call(*args)
        self.assertEqual(code, caught.exception.code)

    def freeze(self):
        return self.repository.freeze("city", self.run_id, "1", NOW, {"payload": {"requestId": "start"}})

    def test_accept_creates_revision_once(self):
        offer_id = self.offer()
        view = self.settle(offer_id, 0)
        self.assertEqual(("2", REDUCED), (view["revision"], view["serviceDemands"]))
        item = self.repository.history("city", self.run_id)[0]
        self.assertEqual(("accepted", 0, "2"), (item["status"], item["choice"], item["resultRevision"]))
        self.assert_code("draft.version_conflict", self.settle, offer_id, 0)
        self.assert_code("negotiation.not_pending", self.settle, offer_id, 0, "2")

    def test_reject_then_counteroffer(self):
        first = self.offer()
        self.assertEqual("1", self.settle(first, None)["revision"])
        self.assert_code("negotiation.not_pending", self.settle, first, None)
        self.offer()
        self.offer()
        self.assertEqual(["pending", "superseded", "rejected"], self.statuses())

    def test_invalid_choice_and_failed_validation_keep_offer_pending(self):
        offer_id = self.offer()
        for index in (-1, 1, True, "0"):
            self.assert_code("negotiation.invalid_choice", self.settle, offer_id, index)
        self.assert_code("negotiation.not_found", self.settle, "offer-missing", None)

        def refuse(source):
            raise ValueError("refused")

        with self.assertRaises(ValueError):
            self.settle(offer_id, 0, "1", refuse)
        self.assertEqual(["pending"], self.statuses())
        self.assertEqual("1", self.repository.get("city", self.run_id)["revision"])

    def test_edit_supersedes_and_stale_offer_is_refused(self):
        offer_id = self.offer()
        self.repository.update("city", self.run_id, "1", REDUCED, NOW, accept)
        self.assertEqual(["superseded"], self.statuses())
        self.assert_code("negotiation.not_pending", self.settle, offer_id, 0, "2")
        self.assert_code("draft.version_conflict", self.offer)

    def test_pending_blocks_freeze_and_frozen_blocks_negotiation(self):
        offer_id = self.offer()
        self.assert_code("negotiation.pending", self.freeze)
        self.settle(offer_id, None)
        self.assertEqual("frozen", self.freeze()["status"])
        self.assert_code("draft.frozen", self.offer)
        self.assert_code("draft.frozen", self.settle, offer_id, None)


if __name__ == "__main__":
    unittest.main()
