import base64
from copy import deepcopy
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import sqlite3

import pytest

from backend.onprem.policy.group_qer import GroupQerBlocked
from backend.onprem.policy.group_qer_provider import OnpremGroupQerProvider, TOKEN_PATH
from backend.onprem.runtime.ue import SLICES


IMAGE = "registry.example/smf@sha256:" + "a" * 64
STAMP = datetime.fromtimestamp(1000, timezone.utc).isoformat()


class Response(io.BytesIO):
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class Opener:
    def __init__(self):
        self.requests = []
        self.error = None
        self.post_error = None

    def open(self, request, timeout):
        self.requests.append(request)
        if self.error:
            raise self.error
        if request.get_method() == "GET":
            return Response(b'{"status":"Service Available"}')
        if self.post_error:
            raise self.post_error
        body = json.loads(request.data)
        return Response(json.dumps({"matchedSessions": 1, "appliedSessions": 1,
            "uplinkMbrKbps": body["uplinkMbrKbps"], "downlinkMbrKbps": body["downlinkMbrKbps"],
            "results": [{"smContextRef": "ctx-1", "status": "applied", "sst": 2, "sd": "000002"}]}).encode())


def fixture():
    volume = {"name": "qer-actuator-token", "secret": {"secretName": "smf-qer-actuator-token",
              "items": [{"key": "token", "path": "token"}]}}
    container = {"name": "smf", "image": IMAGE,
                 "env": [{"name": "SMF_QER_ACTUATOR_TOKEN_FILE", "value": TOKEN_PATH},
                         {"name": "SMF_QER_ACTUATOR_SUPI_ONLY", "value": "true"}],
                 "volumeMounts": [{"name": "qer-actuator-token",
                                   "mountPath": TOKEN_PATH.rsplit("/", 1)[0], "readOnly": True}]}
    spec = {"containers": [container], "volumes": [volume]}
    deployment = {"spec": {"template": {"spec": spec}}}
    pod = {"metadata": {"namespace": "free5gc-onprem"}, "spec": spec,
           "status": {"phase": "Running", "containerStatuses": [
               {"name": "smf", "ready": True, "imageID": "registry.example/smf@sha256:" + "a" * 64}]}}
    secret = {"metadata": {"namespace": "free5gc-onprem"}, "data": {
              "token": base64.b64encode(b"private-token").decode()}}
    service = {"metadata": {"namespace": "free5gc-onprem"},
               "spec": {"ports": [{"port": 8000, "protocol": "TCP"}]}}
    upf = {"schemaVersion": "cityverse.upf/v1", "source": "gtp5g-netlink", "available": True,
           "upf": "upf-urllc", "errors": [], "residuals": [], "epoch": "epoch-1",
           "observedAt": STAMP, "sessions": [{"upf": "upf-urllc", "ip": "10.102.0.1",
                "pfcpSeid": "101", "evidence": "kernel-installed-pdr-far"}],
           "qers": [{"pfcpSeid": "101", "id": 7, "pdrIds": [10],
                     "mbrKbps": {"ul": 1000, "dl": 1000}}],
           "pdrs": [{"seid": 101, "id": 10, "qerIds": [7]}]}

    class Driver:
        namespace = "free5gc-onprem"

        def __init__(self):
            self.calls = []
            self.fail = False

        def kubectl(self, *args):
            self.calls.append(args)
            if self.fail:
                raise TimeoutError()
            if args[:3] == ("get", "deployment", "smf"):
                return deepcopy(deployment)
            if args[:2] == ("get", "pods"):
                return {"items": [deepcopy(pod)]}
            if args[:2] == ("get", "secret"):
                return deepcopy(secret)
            if args[:2] == ("get", "service"):
                assert args[2] == "smf"
                return deepcopy(service)
            if args[:2] == ("get", "--raw"):
                assert args[2].endswith("/v1/upf-state")
                return deepcopy(upf)
            raise AssertionError(args)

    driver, opener = Driver(), Opener()
    proof = {"schemaVersion": "cityverse.group-qer-commissioning/v1",
             "status": "independently_accepted", "proofId": "accepted-1",
             "acceptedAt": 900, "expiresAt": 1100}
    calls = []
    def verify(scope, snapshot):
        calls.append((scope, snapshot))
        return {**proof, "scope": scope}
    provider = OnpremGroupQerProvider(driver, smf_url="http://127.0.0.1:8080",
        patched_image=IMAGE, smf_service="smf", commissioning_verifier=verify,
        opener=opener, clock=lambda: 1000)
    row = {"supi": "imsi-208930100000001", "slice": "urllc", "ueIp": "10.102.0.1",
           "pfcpSeid": "101", "upfEpoch": "epoch-1", "upf": "upf-urllc",
           "sessionId": "1", "smContextRef": "ctx-1", "sst": SLICES["urllc"]["sst"],
           "sd": SLICES["urllc"]["sd"]}
    snapshot = {"roundId": "round-1", "generation": 1, "perUe": [row]}
    return provider, driver, opener, deployment, pod, secret, upf, proof, calls, snapshot


def authority(provider, snapshot, tmp_path):
    snapshot["perUe"][0]["scenario"] = "typhoon"
    other = deepcopy(snapshot["perUe"][0])
    other.update(supi="imsi-208930100000002", smContextRef="ctx-2", sessionId="2",
                 pfcpSeid="102", ueIp="10.102.0.2")
    snapshot["perUe"].append(other)
    snapshot.update(sequence=1, policyRevision=0, fleetLease=None)
    reader = lambda: snapshot
    profiles = {"event-2mbps": {"ul": 2000, "dl": 3000}}
    adapter = provider.adapter(tmp_path / "group.db", reader, profiles)
    record = {"id": "group-qer-owned", "roundId": "round-1", "eventId": "typhoon",
              "profileId": "event-2mbps", "treatmentSupis": ["imsi-208930100000001"],
              "holdoutSupis": ["imsi-208930100000002"], "state": "intent",
              "fence": adapter._fence(snapshot), "snapshot": deepcopy(snapshot),
              "baseline": {"imsi-208930100000001": {"qers": [
                  {"id": 7, "pdrIds": [10], "mbrKbps": {"ul": 1000, "dl": 1000}}]}}}
    adapter._put(record)
    return provider.begin(record, reader, profiles)


def test_transport_uses_only_supi_and_kubernetes_secret_in_memory(tmp_path):
    provider, driver, opener, _, _, _, _, _, _, snapshot = fixture()
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 2000, 3000)
    assert opener.requests == []
    grant = authority(provider, snapshot, tmp_path)
    status, body = provider.request("imsi-208930100000001", 2000, 3000,
                                    authority=grant, phase="apply")
    assert status == 200 and body["appliedSessions"] == 1
    request = opener.requests[-1]
    assert json.loads(request.data) == {"supi": "imsi-208930100000001",
                                        "uplinkMbrKbps": 2000, "downlinkMbrKbps": 3000}
    assert request.get_header("X-smf-qer-actuator-token") == "private-token"
    assert ("get", "secret", "smf-qer-actuator-token", "-o", "json") in driver.calls
    assert "private-token" not in str(body)
    provider.end(grant)
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 2000, 3000,
                         authority=grant, phase="apply")
    assert [r.get_method() for r in opener.requests] == ["GET", "GET", "POST"]


def test_restore_grant_survives_round_sequence_advance_but_not_owner_change(tmp_path):
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    apply_grant = authority(provider, snapshot, tmp_path)
    provider.end(apply_grant)
    with sqlite3.connect(provider._journal_path) as db:
        record = json.loads(db.execute("SELECT record FROM group_qer_actions").fetchone()[0])
        record["state"] = "rollback"
        db.execute("UPDATE group_qer_actions SET record=? WHERE id=?",
                   (json.dumps(record, sort_keys=True), record["id"]))
    snapshot["sequence"] += 5
    snapshot["policyRevision"] += 1
    restore_grant = provider.begin_restore(record, provider._round_reader)
    status, _ = provider.request("imsi-208930100000001", 1000, 1000,
                                 authority=restore_grant, phase="restore")
    assert status == 200 and opener.requests[-1].get_method() == "POST"
    snapshot["perUe"][0]["smContextRef"] = "changed"
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 1000, 1000,
                         authority=restore_grant, phase="restore")
    provider.end(restore_grant)


def test_native_reader_joins_independent_seid_qer_pdr_epoch():
    provider, _, _, _, _, _, _, _, _, snapshot = fixture()
    result = provider.native(snapshot)
    assert result["source"] == "native-upf-qer" and result["observedAt"] == STAMP
    assert result["sessions"] == [{"supi": "imsi-208930100000001", "slice": "urllc",
        "sessionId": "1", "smContextRef": "ctx-1", "pfcpSeid": "101",
        "upfEpoch": "epoch-1", "upf": "upf-urllc", "sst": 2, "sd": "000002",
        "qers": [{"id": 7, "pdrIds": [10], "mbrKbps": {"ul": 1000, "dl": 1000}}]}]


@pytest.mark.parametrize("change", ["epoch", "seid", "qer", "pdr", "stale", "residual"])
def test_native_reader_rejects_mismatched_or_incomplete_state(change):
    provider, _, _, _, _, _, _, _, _, snapshot = fixture()
    # Provider reads a copy from the driver's closure; intercept its response.
    original = provider.driver.kubectl
    def altered(*args):
        value = original(*args)
        if args[:2] == ("get", "--raw"):
            if change == "epoch": value["epoch"] = "changed"
            if change == "seid": value["sessions"][0]["pfcpSeid"] = "999"
            if change == "qer": value["qers"] = []
            if change == "pdr": value["pdrs"][0]["qerIds"] = [99]
            if change == "stale": value["observedAt"] = datetime.fromtimestamp(900, timezone.utc).isoformat()
            if change == "residual": value["residuals"] = [{"reason": "foreign"}]
        return value
    provider.driver.kubectl = altered
    with pytest.raises(GroupQerBlocked):
        provider.native(snapshot)


def test_capability_requires_deployed_patch_secret_endpoint_and_independent_proof():
    provider, _, opener, _, _, _, _, _, calls, snapshot = fixture()
    result = provider.capability(snapshot, ["event-2mbps"])
    assert result == {"verified": True, "source": "onprem-smf-group-qer-commissioning",
        "scope": "supi-only", "imageDigest": IMAGE, "observedAt": STAMP,
        "profileIds": ["event-2mbps"], "proofId": "accepted-1"}
    assert calls[0][0]["smfImage"] == IMAGE
    assert calls[0][0]["profileIds"] == ["event-2mbps"]
    assert opener.requests[0].get_method() == "GET"


def test_uncommissioned_or_wrong_image_fails_closed():
    provider, _, _, _, _, _, _, _, _, snapshot = fixture()
    provider.commissioning_verifier = None
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    provider, _, _, _, pod, _, _, _, _, snapshot = fixture()
    provider.driver.kubectl = (lambda original=provider.driver.kubectl:
        lambda *args: ({"items": [{**deepcopy(pod), "status": {"phase": "Running",
            "containerStatuses": [{"name": "smf", "ready": True, "imageID": "other@sha256:" + "b" * 64}]}}]}
            if args[:2] == ("get", "pods") else original(*args)))()
    assert provider.capability(snapshot, ["event-2mbps"]) is None


def test_wrong_smf_service_or_missing_supi_only_mode_fails_closed():
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    provider.smf_service = "wrong-service"
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    original = provider.driver.kubectl
    def without_mode(*args):
        value = original(*args)
        if args[:3] == ("get", "deployment", "smf"):
            value["spec"]["template"]["spec"]["containers"][0]["env"].pop()
        return value
    provider.driver.kubectl = without_mode
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    assert opener.requests == []


def test_smf_patch_opt_in_supi_only_preserves_default_selector_contract():
    patch = (Path(__file__).resolve().parents[3] / "infrastructure/cloud/k8s/images/smf/patches/qer-actuator.patch").read_text()
    assert 'SMF_QER_ACTUATOR_SUPI_ONLY' in patch
    assert 'request.SUPI == ""' in patch
    assert 'selectors != 1' in patch
    assert 'request.DNN != ""' in patch and 'request.SST != 0 || request.SD != ""' in patch


def test_missing_secret_and_http_timeout_fail_closed(tmp_path):
    provider, _, opener, _, _, secret, _, _, _, snapshot = fixture()
    secret["data"] = {}
    original = provider.driver.kubectl
    provider.driver.kubectl = lambda *args: ({"metadata": {"namespace": "free5gc-onprem"}, "data": {}}
        if args[:2] == ("get", "secret") else original(*args))
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 2000, 2000)
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    grant = authority(provider, snapshot, tmp_path)
    opener.error = TimeoutError("private remote details")
    assert provider.capability(snapshot, ["event-2mbps"]) is None
    opener.error = None
    opener.post_error = TimeoutError("private remote details")
    with pytest.raises(GroupQerBlocked, match="outcome unknown") as exc:
        provider.request("imsi-208930100000001", 2000, 3000,
                         authority=grant, phase="apply")
    assert "private remote details" not in str(exc.value)


def test_revoked_commissioning_after_grant_cannot_post(tmp_path):
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    grant = authority(provider, snapshot, tmp_path)
    provider.commissioning_verifier = None
    with pytest.raises(GroupQerBlocked, match="expired before write"):
        provider.request("imsi-208930100000001", 2000, 3000,
                         authority=grant, phase="apply")
    assert all(req.get_method() != "POST" for req in opener.requests)


@pytest.mark.parametrize("supi,ul,dl,phase", [
    ("imsi-208930100000002", 2000, 3000, "apply"),  # holdout
    ("imsi-208930100000001", 2001, 3000, "apply"),  # uncommissioned rate
    ("imsi-208930100000001", 2000, 3000, "restore"),  # not pinned baseline
])
def test_grant_cannot_expand_supi_or_profile(tmp_path, supi, ul, dl, phase):
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    grant = authority(provider, snapshot, tmp_path)
    with pytest.raises(GroupQerBlocked):
        provider.request(supi, ul, dl, authority=grant, phase=phase)
    assert all(req.get_method() != "POST" for req in opener.requests)


def test_no_verifier_cannot_grant_or_post_even_with_valid_secret(tmp_path):
    provider, _, opener, _, _, _, _, _, _, snapshot = fixture()
    provider.commissioning_verifier = None
    with pytest.raises(GroupQerBlocked):
        authority(provider, snapshot, tmp_path)
    with pytest.raises(GroupQerBlocked):
        provider.request("imsi-208930100000001", 2000, 3000,
                         authority="forged", phase="apply")
    assert all(req.get_method() != "POST" for req in opener.requests)
