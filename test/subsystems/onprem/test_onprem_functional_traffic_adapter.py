from copy import deepcopy

import pytest

from backend.onprem.operations.validation.functional_traffic_adapter import FunctionalTrafficBlocked, NativeFunctionalTraffic, validate_functional_traffic_config


RUNNER = {"generation": 7, "supi": "imsi-208930000000001", "pduSessionId": "1",
          "ueIp": "10.101.0.2", "tun": "uesimtun0", "ueUid": "ue-uid",
          "uePod": "cv-ue-g7-0", "receiverPod": "n6-embb", "receiverUid": "n6-uid",
          "endpoint": "172.22.61.20", "port": 15000}


def status():
    return {"status": "established", "perUe": [{"supi": RUNNER["supi"], "slice": "embb",
        "generation": 7, "trafficVerified": True, "sessionId": "1", "ip": "10.101.0.2",
        "interface": "uesimtun0", "podUid": "ue-uid", "upf": "upf-embb",
        "pfcpSeid": "91", "upfEpoch": "boot-embb", "smContextRef": "urn:uuid:one",
        "dnn": "internet", "sst": 1, "sd": "000001"}]}


class Traffic:
    def __init__(self): self.calls = []
    def sample(self, binding, ue_pod, receiver_pod, receiver_uid, endpoint, port, **kwargs):
        self.calls.append((deepcopy(binding), ue_pod, receiver_pod, receiver_uid, endpoint, port, kwargs))
        assert kwargs["guard"](binding) is True
        return {"binding": deepcopy(binding), "receiverPodUid": receiver_uid,
                "endpoint": endpoint, "port": port, "direction": kwargs["direction"]}


def adapter(monkeypatch, states=None):
    store = type("Store", (), {"current": lambda self: {"generation": 7}})()
    collector = type("Collector", (), {"observe": lambda self, generation: {"generation": generation}})()
    traffic = Traffic()
    values = iter(states) if states else None
    def evaluate(self, generation, evidence):
        return deepcopy(next(values) if values else status())
    monkeypatch.setattr("backend.onprem.operations.validation.functional_traffic_adapter.EvidenceVerifier.evaluate", evaluate)
    return NativeFunctionalTraffic(store, collector, traffic, RUNNER), traffic


def identity():
    return {"supi": RUNNER["supi"], "pduSessionId": "1", "ueIp": RUNNER["ueIp"],
            "tun": RUNNER["tun"], "receiverId": RUNNER["receiverUid"]}


def test_runs_fixed_bidirectional_samples_with_fresh_guard(monkeypatch):
    producer, traffic = adapter(monkeypatch)
    result = producer.run(run_id="run-1", epoch="epoch-1", identity=identity())
    assert result["status"] == "complete" and [r["direction"] for r in result["reports"]] == ["ul", "dl"]
    assert [call[5] for call in traffic.calls] == [15000, 15001]
    assert all(call[6]["offered_mbps"] == 10 and call[6]["duration"] == 5 for call in traffic.calls)
    assert traffic.calls[0][0]["podUid"] == "ue-uid"
    assert traffic.calls[0][0]["pfcpSeid"] == "91"


def test_missing_native_identity_fails_before_traffic(monkeypatch):
    bad = status(); bad["perUe"][0]["pfcpSeid"] = None
    producer, traffic = adapter(monkeypatch, [bad])
    with pytest.raises(FunctionalTrafficBlocked, match="UPF/PFCP"):
        producer.run(run_id="run-1", epoch="epoch-1", identity=identity())
    assert traffic.calls == []


def test_guard_fails_closed_on_pod_uid_drift(monkeypatch):
    good, drift = status(), status(); drift["perUe"][0]["podUid"] = "replacement"
    producer, traffic = adapter(monkeypatch, [good, drift])
    with pytest.raises(AssertionError):
        producer.run(run_id="run-1", epoch="epoch-1", identity=identity())
    assert len(traffic.calls) == 1


def test_foreign_run_identity_fails_before_traffic(monkeypatch):
    producer, traffic = adapter(monkeypatch)
    foreign = identity(); foreign["ueIp"] = "10.101.0.99"
    with pytest.raises(FunctionalTrafficBlocked, match="identity mismatch"):
        producer.run(run_id="run-1", epoch="epoch-1", identity=foreign)
    assert traffic.calls == []


def test_live_config_requires_existing_explicit_files_and_same_kubernetes_target(tmp_path):
    kubeconfig, ledger = tmp_path / "kubeconfig", tmp_path / "ue.sqlite3"
    kubeconfig.write_text("fixture", encoding="utf-8")
    ledger.write_bytes(b"fixture")
    config = {"runner": {**RUNNER, "context": "cityverse-kubeadm-lab",
                         "kubeconfig": str(kubeconfig.resolve()), "namespace": "free5gc-onprem"},
              "producerEnvironment": {
                  "CITYVERSE_NATIVE_SESSION_GENERATION": "7",
                  "CITYVERSE_ONPREM_AMF_OAM_URL": "http://amf.invalid",
                  "CITYVERSE_ONPREM_SMF_OAM_URL": "http://smf.invalid",
                  "CITYVERSE_ONPREM_UPF_EVIDENCE_URLS": __import__("json").dumps(
                      {name: f"http://{name}.invalid" for name in ("embb", "urllc", "mmtc", "v2x")}),
                  "CITYVERSE_ONPREM_UE_LEDGER": str(ledger.resolve()),
                  "CITYVERSE_ONPREM_KUBE_CONTEXT": "cityverse-kubeadm-lab",
                  "CITYVERSE_ONPREM_NAMESPACE": "free5gc-onprem"}}
    validate_functional_traffic_config(config)
    config["producerEnvironment"]["CITYVERSE_ONPREM_KUBE_CONTEXT"] = "foreign-lab"
    with pytest.raises(FunctionalTrafficBlocked, match="targets differ"):
        validate_functional_traffic_config(config)
