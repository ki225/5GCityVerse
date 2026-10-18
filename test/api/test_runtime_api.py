"""API admission across ordinary counters and actual historical recovery state."""
import builtins
import json
from types import SimpleNamespace

import pytest

from backend.onprem.application.city import CityService
from backend.onprem.runtime.ue import UEController, blank_status, timestamp

ZERO = dict.fromkeys(("embb", "urllc", "mmtc", "v2x"), 0)


def seed_generation(api, generation):
    """Temporary fixture data; never a claim of live network verification."""
    store = api.ue.store
    result = blank_status(generation, ZERO)
    result.update(status="stopped", observedAt=timestamp(), errors=[])
    with store.connect() as db:
        db.execute("INSERT INTO generations(id,desired,allocation,created,status) VALUES (?,?,?,?,?)",
                   (generation, json.dumps(ZERO), "[]", 1.0, json.dumps(result)))
    controller = UEController(store, adapter=SimpleNamespace())
    api.context.ue_controller = controller
    api.city.ue_controller = controller
    return controller, result


@pytest.mark.parametrize("generation", [262, 263])
def test_native_api_crosses_263_without_loading_historical_tools(api, monkeypatch, generation):
    controller, observed = seed_generation(api, generation)
    controller.acquire()
    try:
        controller.store.save(observed)
        monkeypatch.setenv("CITYVERSE_ONPREM_RUNTIME", "kubeadm")
        original_import = builtins.__import__

        def unavailable_archive(name, *args, **kwargs):
            if name.startswith("archive.legacy"):
                raise AssertionError("Ordinary native operation must work without archived tools")
            return original_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", unavailable_archive)
        api.context.service = CityService(api.city.state, ue_controller=controller)
        assert api.client.get("/health").status_code == 200
        assert api.client.get("/api/onprem/ue").json()["generation"] == generation
        response = api.client.post("/api/onprem/ue", json={**ZERO, "embb": 1})
        assert response.status_code == 202
        assert response.json()["generation"] == generation + 1
        assert response.json()["requested"] == 1
        assert response.json()["status"] == "requested"
        assert api.client.get("/api/onprem/ue").json()["generation"] == generation + 1
    finally:
        controller.release()


@pytest.mark.parametrize("generation", [263, 264])
def test_pending_recovery_blocks_api_even_an_idempotent_zero_request(api, generation):
    controller, _ = seed_generation(api, generation)
    with controller.store.connect() as db:
        db.execute("INSERT INTO ue_exceptional_recoveries VALUES (?,?,?,?,?)",
                   (generation, "a" * 64, "b" * 64, "reserved", "{}"))
    response = api.client.post("/api/onprem/ue", json=ZERO)
    assert response.status_code == 409
    assert response.json()["error"] == "UE_GENERATION_RECONCILIATION_REQUIRED"
    assert controller.store.current()["generation"] == generation
    with controller.store.connect() as db:
        assert db.execute("SELECT phase FROM ue_exceptional_recoveries").fetchone() == ("reserved",)


@pytest.mark.parametrize("suffix", [".host-loss-intent.json", ".unrecorded-reboot-quarantine.json"])
def test_durable_recovery_marker_is_not_ignored_after_relocation(api, suffix):
    controller, _ = seed_generation(api, 7)
    marker = controller.store.path.with_name(controller.store.path.name + suffix)
    marker.write_text("{}", encoding="utf-8")
    response = api.client.post("/api/onprem/ue", json=ZERO)
    assert response.status_code == 409
    assert response.json()["error"] == "UE_GENERATION_RECONCILIATION_REQUIRED"
    assert marker.read_text(encoding="utf-8") == "{}"
    assert controller.store.current()["generation"] == 7
