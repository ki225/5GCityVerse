"""Internal AF listener regression uses a disposable local callback database."""
from contextlib import closing

from starlette.testclient import TestClient

from backend.onprem.api.policy_callback_asgi import create_app
from backend.onprem.storage.callbacks import CallbackStore


def test_management_auth_registration_and_notification_peer_identity(tmp_path):
    store = CallbackStore(tmp_path / "callback.sqlite3", "test-signing-secret-" * 3, ["127.0.0.1"])
    with closing(TestClient(create_app(store, "test-admin-secret-" * 3), client=("127.0.0.1", 50000))) as client:
        assert client.get("/health").json()["oauthClaimed"] is False
        assert client.get("/health?query=rejected").status_code == 404
        assert client.get("/admin/actions/owned").status_code == 403
        headers = {"Authorization": "Bearer " + "test-admin-secret-" * 3}
        assert client.get("/admin/actions/owned", headers=headers).status_code == 404
        uri = "http://pcf.local/npcf-policyauthorization/v1/app-sessions/owned"
        response = client.post("/admin/actions/owned", headers=headers, json={"fingerprint": "a" * 64, "uri": uri})
        assert response.status_code == 200
        notification = response.json()["path"]
        assert client.get("/admin/actions/owned", headers=headers).status_code == 200
        assert client.post(notification, json={"evSubsUri": uri + "/events-subscription"}).status_code == 204
        assert client.post("/notifications/owned/invalid", json={}).status_code == 403
        assert client.post("/admin/actions/other", headers=headers, content="{invalid").status_code == 400
        assert client.get("/unknown").status_code == 404


def test_callback_never_uses_forwarded_peer_identity(tmp_path):
    store = CallbackStore(tmp_path / "callback.sqlite3", "test-signing-secret-" * 3, ["127.0.0.1"])
    with closing(TestClient(create_app(store, "test-admin-secret-" * 3), client=("127.0.0.2", 50000))) as client:
        assert client.post("/notifications/owned/token", headers={"X-Forwarded-For": "127.0.0.1"}, json={}).status_code == 403
