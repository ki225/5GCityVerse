import unittest

from backend.onprem.domain.intents.understanding import understand


def _profile(direction, protocol, editable=True):
    return dict(direction=direction, protocol=protocol, supportsTargetSendRate=editable,
                minBps=1_000_000, maxBps=20_000_000, defaultBps=5_000_000)


def _service(**profiles):
    return dict(trafficProfiles=profiles, qualityProfiles={"基本": {}, "高品質": {}})


CATALOG = dict(
    cityDefinition=dict(
        coordinates=dict(system="local-cartesian", unit="m", displayBounds="same-as-city-bounds",
                         bounds=dict(xMin=0, xMax=100, yMin=0, yMax=100)),
        ueRoster=[dict(ueId="ue-1", serviceIds=["video"]), dict(ueId="ue-2", serviceIds=["video", "web"])]),
    catalog=dict(services=dict(video=_service(down=_profile("downlink", "udp")),
                               web=_service(down=_profile("dl", "tcp"), up=_profile("ul", "tcp", False)))),
    continuityRequirements=["嚴格連線保持"], limits=dict(maxDemands=4))


class UnderstandingTest(unittest.TestCase):
    def test_defaults(self):
        result = understand("請讓 ue-1 使用服務", CATALOG)
        self.assertEqual("ready", result["status"], result)
        self.assertEqual({"targetSendRateBps": 5_000_000}, result["serviceDemands"][0]["traffic"]["loadParameters"])
        self.assertEqual("hard", result["constraints"][0]["preference"])
        self.assertTrue(result["assumptions"])

    def test_explicit_flows(self):
        result = understand("ue-1 影音串流 高品質 8 Mbps，位置（10, 20），可協商；"
                            "Add web upload for ue-2 with basic quality, strict continuity.", CATALOG)
        self.assertEqual("ready", result["status"], result)
        first, second = result["serviceDemands"]
        self.assertEqual(("高品質", {"x": 10.0, "y": 20.0}), (first["qualityLevel"], first["position"]))
        self.assertEqual(("up", {}), (second["traffic"]["profileId"], second["traffic"]["loadParameters"]))
        self.assertEqual(["negotiable", "hard"], [c["preference"] for c in result["constraints"]])

    def test_clarifies(self):
        for text in ("", "x" * 5000, "ue-1 不要高品質", "ue-1 不可高品質", "ue-1 not high quality",
                     "ue-1 5-8 Mbps", "ue-1 5 to 8 Mbps", "ue-1 至少 5 Mbps", "ue-1 .5 Mbps",
                     "ue-1 500 kbps", "ue-1 50 Mbps", "ue-1 5.0000001 Mbps", "ue-1 latency 10 ms",
                     "ue-1 晚上八點", "ue-1 遊戲服務", "ue-1 web", "ue-2", "ue-2 web", "ue-9 video",
                     "它 video", "ue-1 和 ue-2 video", "ue-1 僅觀測連線狀態", "ue-2 web upload 5 Mbps",
                     "ue-1 可協商 必須", "ue-1 位置 (500, 1)", "ue-1; ue-1 位置 (1, 1)",
                     "ue-1; 以上皆可協商", ";".join(["ue-1"] * 5)):
            with self.subTest(text=text[:40]):
                result = understand(text, CATALOG)
                self.assertEqual("clarify", result["status"])
                self.assertEqual([], result["serviceDemands"])
                self.assertTrue(result["questions"])


if __name__ == "__main__":
    unittest.main()
