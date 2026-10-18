from copy import deepcopy

import pytest

from backend.onprem.operations.diagnostics.native_session_readback import produce_native_session_readback
from backend.onprem.runtime.ue import EvidenceUnavailable, SLICES, timestamp


NOW = 1000.0
SUPI = "imsi-208930000000001"


def generation():
    return {"generation": 7, "created": 990.0, "desired": {"embb": 1, "urllc": 0, "mmtc": 0, "v2x": 0},
            "allocation": [{"supi": SUPI, "slice": "embb"}]}


def evidence():
    observed = timestamp(999.0)
    sources = {name: {"available": True, "source": name, "observedAt": observed}
               for name in ("amf", "smf", "ue", "traffic")}
    sources["upf"] = {"available": True, "source": "gtp5g-netlink:four-upf",
                      "observedAt": observed,
                      "epoch": __import__("json").dumps({name: f"boot-{name}" for name in SLICES}, sort_keys=True)}
    return {"schemaVersion": "cityverse.evidence/v1", "generation": 7, "observedAt": observed,
            "sources": sources, "gnb": {}, "ues": [{
                "supi": SUPI, "generation": 7,
                "amf": {"registered": True, "observedAt": observed},
                "smf": {"established": True, "sessionId": "1", "sessionCount": 1,
                        "ip": "10.101.0.2", "sst": 1, "sd": "000001", "dnn": "internet",
                        "upf": "upf-embb", "observedAt": observed},
                "upf": {"upf": "upf-embb", "sessionId": "1", "ip": "10.101.0.2",
                        "pfcpSeid": "91", "uplinkTeid": 101, "downlinkTeid": 102,
                        "observedAt": observed},
                "ue": {"running": True, "podUid": "pod-uid-1", "tun": "uesimtun0",
                       "ip": "10.101.0.2", "sessionId": "1", "observedAt": observed},
                "traffic": {"success": True, "interface": "uesimtun0", "podUid": "pod-uid-1",
                            "sourceIp": "10.101.0.2", "sessionId": "1", "endpoint": "172.22.61.20",
                            "received": 1, "transmitted": 1, "observedAt": observed},
            }]}


def produce(snapshots, current=None):
    values = iter(deepcopy(snapshots))
    durable = generation() if current is None else current
    return produce_native_session_readback(
        run_id="run-1", epoch="benchmark-epoch-1", generation=7, supi=SUPI,
        pdu_session_id="1", ue_ip="10.101.0.2", tun="uesimtun0",
        current=lambda: deepcopy(durable), observe=lambda _: next(values), now=lambda: NOW)


def test_emits_traceable_native_session_readback():
    result = produce([evidence(), evidence()])
    assert result["schemaVersion"] == "cityverse.native-session-readback/v1"
    assert result["generation"] == 7
    assert result["amf"] == {"supi": SUPI, "pduSessionId": "1", "state": "registered"}
    assert result["upf"]["tun"] == "uesimtun0"
    assert result["ue"]["podUid"] == "pod-uid-1"
    assert result["native"]["sourceEpochs"]["embb"] == "boot-embb"
    assert len(result["provenance"]) == 2
    assert all(len(item["responseSha256"]) == 64 for item in result["provenance"])


def test_missing_native_source_fails_closed():
    broken = evidence()
    del broken["sources"]["amf"]
    with pytest.raises(EvidenceUnavailable, match="established session"):
        produce([broken, broken])


def test_upf_epoch_drift_fails_closed():
    first, second = evidence(), evidence()
    second["sources"]["upf"]["epoch"] = second["sources"]["upf"]["epoch"].replace("boot-embb", "reboot-embb")
    with pytest.raises(EvidenceUnavailable, match="epoch changed"):
        produce([first, second])


def test_pod_uid_drift_fails_closed():
    first, second = evidence(), evidence()
    second["ues"][0]["ue"]["podUid"] = "replacement-pod"
    second["ues"][0]["traffic"]["podUid"] = "replacement-pod"
    with pytest.raises(EvidenceUnavailable, match="identity changed"):
        produce([first, second])


def test_generation_mismatch_fails_before_observation():
    stale = generation()
    stale["generation"] = 8
    with pytest.raises(EvidenceUnavailable, match="durable generation"):
        produce([evidence(), evidence()], current=stale)
