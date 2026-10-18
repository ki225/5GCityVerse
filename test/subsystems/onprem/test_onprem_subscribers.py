"""Pinned WebConsole v4.2.2 HTTP contract, not a live MongoDB acceptance."""
from copy import deepcopy
from io import BytesIO
import json
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from backend.onprem.operations.provisioning.subscribers import WebConsole, provision, subscriber, managed_projection

GROUPS = [{"key": f"{index + 1:032x}", "opc": f"{index + 5:032x}"} for index in range(4)]


class PinnedConsole:
    """Emulates the pinned HTTP shapes; runtime SQN is stored separately."""
    def __init__(self):
        self.rows = {}
        self.runtime_sqns = {}
        self.writes = []
        self.corrupt = None

    def request(self, method, path, body=None):
        if path == "/api/subscriber":
            return 200, [{"ueId": row["ueId"], "plmnID": row["plmnID"], "gpsi": row["AccessAndMobilitySubscriptionData"]["gpsis"][0]} for row in self.rows.values()]
        if method == "GET":
            if path not in self.rows:
                # GetSubscriberByID constructs zero-value SubsData on missing DB docs.
                return 200, {"ueId": path.split("/")[3], "plmnID": "20893", "AuthenticationSubscription": {"sequenceNumber": ""}}
            value = deepcopy(self.rows[path])
            value["FlowRules"], value["QosFlows"], value["ChargingDatas"] = [], [], []
            value["AuthenticationSubscription"]["permanentKey"].update(encryptionKey=0, encryptionAlgorithm=0)
            value["AuthenticationSubscription"]["opc"].update(encryptionKey=0, encryptionAlgorithm=0)
            if self.corrupt:
                self.corrupt(value)
            return 200, value
        assert method == "POST", "Unsafe PUT/PATCH must never be called"
        assert path.endswith("/1"), "Create one subscriber explicitly"
        assert len(body["AccessAndMobilitySubscriptionData"]["gpsis"]) == 1
        assert "AuthenticationSubscription" in body and "WebAuthenticationSubscription" not in body
        self.writes.append((method, path))
        path = path.removesuffix("/1")
        if path in self.rows:
            return 409, {}
        self.rows[path] = deepcopy(body)
        self.runtime_sqns[path] = body["AuthenticationSubscription"]["sequenceNumber"]
        return 201, {}


def test_creation_uses_pinned_json_tag_gpsi_suffix_and_1000_unique_readbacks():
    client = PinnedConsole()
    result = provision(client, GROUPS)
    assert result["changed"] == result["verifiedCount"] == 1000
    assert result["webCredentialsMatched"] is True
    assert result["runtimeCredentialsVerified"] is False
    assert "credentialsMatched" not in result
    assert len(client.writes) == len(client.rows) == 1000
    assert len({row["ueId"] for row in client.rows.values()}) == 1000
    assert len({row["AccessAndMobilitySubscriptionData"]["gpsis"][0] for row in client.rows.values()}) == 1000


def test_rerun_ignores_server_defaults_and_preserves_advanced_live_sqn():
    client = PinnedConsole()
    first = provision(client, GROUPS)
    for key in client.runtime_sqns:
        client.runtime_sqns[key] = "000001000000"
    before = deepcopy(client.runtime_sqns)
    second = provision(client, GROUPS)
    assert second["changed"] == 0
    assert second["contentChecksum"] == first["contentChecksum"]
    assert client.runtime_sqns == before
    assert len(client.writes) == 1000


@pytest.mark.parametrize("kind", ["credentials", "slice", "gpsi", "empty_auth", "wrong_json_key"])
def test_drift_never_overwrites_auth_using_stale_web_sqn(kind):
    client = PinnedConsole()
    provision(client, GROUPS)
    before = deepcopy(client.runtime_sqns)
    def corrupt(row):
        if kind == "credentials": row["AuthenticationSubscription"]["opc"]["opcValue"] = "f" * 32
        if kind == "slice": row["SessionManagementSubscriptionData"].pop()
        if kind == "gpsi": row["AccessAndMobilitySubscriptionData"]["gpsis"] = []
        if kind == "empty_auth": row["AuthenticationSubscription"] = {}
        if kind == "wrong_json_key": row["WebAuthenticationSubscription"] = row.pop("AuthenticationSubscription")
    client.corrupt = corrupt
    with pytest.raises(RuntimeError, match="refusing unsafe"):
        provision(client, GROUPS)
    assert len(client.writes) == 1000
    assert client.runtime_sqns == before


@pytest.mark.parametrize("listed", [None, {}, [None], [{"plmnID": "20893"}], [{"ueId": "same"}, {"ueId": "same"}]])
def test_malformed_or_duplicate_list_prevents_any_writes(listed):
    class BadList:
        def request(self, method, path, body=None):
            assert method == "GET" and path == "/api/subscriber"
            return 200, listed
    with pytest.raises(RuntimeError):
        provision(BadList(), GROUPS)


def test_scalar_bool_does_not_match_numeric_profile():
    expected = subscriber(0, GROUPS)
    actual = deepcopy(expected)
    actual["SessionManagementSubscriptionData"][0]["singleNssai"]["sst"] = True
    assert managed_projection(actual, expected) != managed_projection(expected, expected)


def test_login_uses_private_body_and_never_returns_token_in_report(capsys):
    class Response(BytesIO):
        status = 200
    requests = []
    def opener(request, **kwargs):
        requests.append(request)
        return Response(json.dumps({"access_token": "test-private-token"}).encode())
    client = WebConsole("http://webconsole.local:5000", opener=opener)
    assert client.login("test-user", "test-password") is None
    assert client.token == "test-private-token"
    assert requests[0].full_url.endswith("/api/login")
    assert json.loads(requests[0].data) == {"username": "test-user", "password": "test-password"}
    assert capsys.readouterr().out == ""


def test_login_failure_is_secret_safe():
    class Response(BytesIO):
        status = 403
    client = WebConsole("http://webconsole.local", opener=lambda *_args, **_kwargs: Response(b'{"error":"private-echo"}'))
    with pytest.raises(RuntimeError, match="^WebConsole login failed$"):
        client.login("test-user", "private-password")


def test_only_aggregate_subscriber_read_receives_longer_bounded_timeout():
    class Response(BytesIO):
        status = 200
    timeouts = []
    def opener(_request, **kwargs):
        timeouts.append(kwargs["timeout"])
        return Response(b'[]')
    client = WebConsole("http://webconsole.local", opener=opener)
    client.request("GET", "/api/subscriber")
    client.request("GET", "/api/subscriber/imsi-208930100000001/20893")
    client.request("POST", "/api/subscriber/imsi-208930100000001/20893/1", {})
    assert timeouts == [30, 10, 10]


def test_transport_failure_never_retries_a_subscriber_write():
    calls = []
    def opener(request, **kwargs):
        calls.append(request.method)
        raise TimeoutError("transport detail must not escape")
    client = WebConsole("http://webconsole.local", opener=opener)
    with pytest.raises(RuntimeError, match="^On-prem WebConsole request failed$"):
        client.request("POST", "/api/subscriber/imsi-208930100000001/20893/1", {})
    assert calls == ["POST"]
