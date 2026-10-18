import asyncio

import pytest

from backend.onprem.runtime.ue import EvidenceUnavailable, GenerationStore, UEController


def counts(embb):
    return {"embb": embb, "urllc": 0, "mmtc": 0, "v2x": 0}


class RecordingDriver:
    def __init__(self):
        self.calls = []

    def cleanup(self, *args):
        self.calls.append(("cleanup", args))

    def reconcile(self, *args):
        self.calls.append(("reconcile", args))


def test_direct_internal_request_cannot_replace_quarantined_generation(tmp_path, monkeypatch):
    store = GenerationStore(tmp_path / "ue.sqlite3")
    original, _ = store.request(counts(1))
    driver = RecordingDriver()
    controller = UEController(store, driver=driver)
    monkeypatch.setattr(controller, "status", lambda: {
        "generation": original["generation"],
        "status": "verification_unavailable",
        "errors": ["Residual UE evidence from another generation"],
        "perUe": [{"supi": original["allocation"][0]["supi"], "generation": 186}],
    })

    with pytest.raises(EvidenceUnavailable, match="operator reconciliation"):
        asyncio.run(controller.request(counts(0)))

    current = store.current()
    assert current["generation"] == original["generation"]
    assert current["desired"] == counts(1)
    assert driver.calls == []


def test_idempotent_request_does_not_mutate_quarantined_generation(tmp_path, monkeypatch):
    store = GenerationStore(tmp_path / "ue.sqlite3")
    original, _ = store.request(counts(1))
    controller = UEController(store)
    monkeypatch.setattr(controller, "status", lambda: {
        "generation": original["generation"],
        "status": "verification_unavailable",
        "errors": ["Residual UE evidence from another generation"],
        "perUe": [{"supi": original["allocation"][0]["supi"], "generation": 186}],
    })

    result = asyncio.run(controller.request(counts(1)))

    assert result["generation"] == original["generation"]
    assert store.current()["generation"] == original["generation"]
