import json
import time
from copy import deepcopy

import pytest

from backend.onprem.policy.operator_reconcile import HttpOriginalAbsenceVerifier, OperatorReconcileBlocked, _bundle_digest, main, reconcile_operator_release
from backend.onprem.scenarios.round_runtime import action
from backend.onprem.scenarios.rounds import EVENT_SLICES, RoundConflict, RoundLedger
from backend.onprem.runtime.ue import SLICES, timestamp


ROUND_ID = "415c0220-d5f3-4e66-97ce-1c1d4ebf3695"


def intent():
    return {"requestId": "round96", "baselineUes": 1,
            "events": {event: 0 for event in EVENT_SLICES}, "strategy": "none"}


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, sort_keys=True), encoding="utf-8")


class Store:
    def __init__(self):
        self.current_value = {"generation": 97, "desired": dict.fromkeys(SLICES, 0), "allocation": []}

    def current(self):
        return deepcopy(self.current_value)


class NativeResources:
    def __init__(self, proof=None, on_release=None):
        self.proof = proof or {"trafficStopped": True, "policiesAbsent": True,
                               "rulesRestored": True, "uesReleased": True,
                               "podsAbsent": True, "observedAt": timestamp(),
                               "proofAgeSeconds": 0.0,
                               "scope": "known-round-and-managed-runtime",
                               "globalSmfInventoryComplete": False}
        self.on_release = on_release
        self.calls = 0

    def _release_proof(self, snapshot):
        self.calls += 1
        assert snapshot["roundId"] == ROUND_ID
        if self.on_release:
            self.on_release()
        return deepcopy(self.proof)


class GenericCollector:
    def observe_release(self, generation):
        return {"generation": generation, "observedAt": timestamp(), "ues": [],
                "sources": {key: {"available": True, "observedAt": timestamp()}
                            for key in ("ue", "amf", "smf", "upf")}}


class OriginalAbsence:
    def __init__(self, fail=False):
        self.fail = fail
        self.calls = []

    def verify(self, identities, policy_ids):
        self.calls.append((deepcopy(identities), list(policy_ids)))
        if self.fail:
            raise OperatorReconcileBlocked("Fresh original-session absence is incomplete")
        return {"absent": True, "supis": sorted(identities), "policyIds": sorted(policy_ids),
                "observedAt": timestamp()}


class Lock:
    def __init__(self):
        self.held = False
        self.acquired = 0

    def acquire(self):
        self.held = True
        self.acquired += 1

    def release(self):
        self.held = False


def make_round(tmp_path, *, count=1, shared_pod=False):
    ledger = RoundLedger(tmp_path / "rounds.sqlite3")
    body = intent()
    body["baselineUes"] = count
    first = ledger.reserve(body, baseline_verified=True,
                           capabilities={"start": True, "staticPolicy": False, "aiPolicy": False})
    with ledger.connection() as db:
        snapshot = json.loads(db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (first["roundId"],)).fetchone()[0])
        snapshot["roundId"] = ROUND_ID
        snapshot["generation"] = 96
        snapshot["stage"] = "cleaning"
        snapshot["executionOutcome"] = "failed"
        snapshot["cleanupStatus"] = "blocked"
        snapshot["perUe"] = [{
            "supi": f"imsi-{208930100000001 + index}",
            "podUid": "shared-pod-uid" if shared_pod else f"pod-uid-{index + 1}",
            "sessionId": "1",
            "smContextRef": f"http://smf.local/nsmf-pdusession/v1/sm-contexts/{208930100000001 + index}",
            "pfcpSeid": str(1000 + index),
            "ueIp": f"10.1.0.{index + 1}",
            "tun": f"uesimtun{index}",
            "upf": "upf-embb", "slice": "embb", "scenario": "baseline",
            "dnn": "internet", "sst": 1, "sd": "000001",
        } for index in range(count)]
        snapshot["actions"] = [action("ue_allocation", counts={"embb": count, "urllc": 0, "mmtc": 0, "v2x": 0})]
        snapshot["errors"] = ["Execution blocked: PolicyBlocked [batch.cleanup_unverified]",
                              "Cleanup probe: release.known_resources_remain"]
        db.execute("UPDATE rounds SET round_id=?, snapshot=? WHERE round_id=?",
                   (ROUND_ID, json.dumps(snapshot), first["roundId"]))
    return ledger


def make_bundles(tmp_path, snapshot, mutate=None):
    release = tmp_path / "operator-release-gen96-01"
    nf = tmp_path / "operator-release-nf-02"
    pcf = tmp_path / "operator-release-pcf-01"
    supis = [row["supi"] for row in snapshot["perUe"]]
    policy_ids = [row["supi"] + "-" + row["sessionId"] for row in snapshot["perUe"]]
    values = {
        release / "round-before.json": snapshot,
        release / "persistent-stop-intent.json": {
            "previousGeneration": 96,
            "current": {"generation": 97, "desired": dict.fromkeys(SLICES, 0), "allocation": []},
        },
        nf / "final-independent-readback.json": {
            "summary": {
                "scope": "operator teardown, not normal round completion or global SMF inventory",
                "amfEmpty": True, "smfHealth": True, "knownFullSmfRefsAbsent": len(supis),
                "knownSmPoliciesAbsent": len(supis),
                "upf": {name: {"sessions": 0, "residuals": 0, "pdrs": 0, "qers": 0}
                        for name in SLICES},
            },
            "results": ([{"name": "smf:" + supi, "http": 404} for supi in supis] +
                        [{"name": "sm-policy:" + supi, "http": 404} for supi in supis] +
                        [{"name": "am-policy:" + supi, "http": 200, "data": []} for supi in supis]),
        },
        pcf / "final-known10.json": [{"policyAssociationId": policy_id, "http": 404}
                                     for policy_id in policy_ids],
    }
    for row, policy_id in zip(snapshot["perUe"], policy_ids):
        values[release / f"pcf-release-{row['supi']}-{row['sessionId']}.json"] = {"policyId": policy_id}
    if mutate:
        mutate(values)
    for path, value in values.items():
        write_json(path, value)
    return release, nf, pcf


def run_reconcile(tmp_path, *, ledger=None, store=None, collector=None, policy_quiet=lambda: True,
                  mutate_bundles=None, release_sha=None, original_absence=None, execute=True):
    ledger = ledger or make_round(tmp_path)
    snapshot = ledger.current()
    release, nf, pcf = make_bundles(tmp_path, snapshot, mutate_bundles)
    return reconcile_operator_release(
        ledger=ledger, store=store or Store(), collector=collector or NativeResources(), policy_quiet=policy_quiet,
        original_absence=original_absence or OriginalAbsence(),
        expected_round_id=ROUND_ID, expected_generation=96, expected_current_generation=97,
        release_bundle=release, nf_bundle=nf, pcf_bundle=pcf,
        release_bundle_id="operator-release-gen96-01", nf_bundle_id="operator-release-nf-02",
        pcf_bundle_id="operator-release-pcf-01",
        release_bundle_sha256=release_sha or _bundle_digest(release),
        nf_bundle_sha256=_bundle_digest(nf), pcf_bundle_sha256=_bundle_digest(pcf),
        lock=Lock(), execute=execute)


def test_operator_reconcile_completes_failed_round_with_provenance(tmp_path):
    ledger = make_round(tmp_path)
    snapshot = ledger.current()
    release, nf, pcf = make_bundles(tmp_path, snapshot)
    kwargs = dict(
        ledger=ledger, store=Store(), collector=NativeResources(), policy_quiet=lambda: True,
        original_absence=OriginalAbsence(),
        expected_round_id=ROUND_ID, expected_generation=96, expected_current_generation=97,
        release_bundle=release, nf_bundle=nf, pcf_bundle=pcf,
        release_bundle_id="operator-release-gen96-01", nf_bundle_id="operator-release-nf-02",
        pcf_bundle_id="operator-release-pcf-01",
        release_bundle_sha256=_bundle_digest(release), nf_bundle_sha256=_bundle_digest(nf),
        pcf_bundle_sha256=_bundle_digest(pcf), lock=Lock())
    result = reconcile_operator_release(**kwargs)
    assert result["stage"] == "completed"
    assert result["executionOutcome"] == "failed"
    assert result["cleanupStatus"] == "verified"
    assert result["errors"] == snapshot["errors"]
    assert any(a["kind"] == "operator_reconciliation" for a in result["actions"])
    proof = result["releaseProof"]
    assert proof["normalGracefulTeardown"] is False
    assert proof["operatorReconciliation"]["globalInventoryClaim"] is False
    assert reconcile_operator_release(**kwargs) == result


@pytest.mark.parametrize("mutate, message", [
    (lambda values: values.pop(next(path for path in values if path.name == "final-independent-readback.json")),
     "bundle path"),
    (lambda values: values[next(path for path in values if path.name == "round-before.json")].update(roundId="11111111-1111-1111-1111-111111111111"),
     "expected failed cleaning round"),
    (lambda values: values[next(path for path in values if path.name == "round-before.json")]["perUe"][0].update(podUid="other"),
     "lineage"),
    (lambda values: values[next(path for path in values if path.name == "persistent-stop-intent.json")]["current"].update(generation=98),
     "zero intent"),
    (lambda values: values[next(path for path in values if path.name == "final-independent-readback.json")]["summary"].update(knownSmPoliciesAbsent=0),
     "incomplete"),
    (lambda values: values[next(path for path in values if path.name == "final-known10.json")][0].update(http=200),
     "PCF absence"),
])
def test_operator_reconcile_rejects_bad_bundles_without_ledger_change(tmp_path, mutate, message):
    ledger = make_round(tmp_path)
    before = ledger.current()
    with pytest.raises(OperatorReconcileBlocked, match=message):
        run_reconcile(tmp_path, ledger=ledger, mutate_bundles=mutate)
    assert ledger.current() == before


def test_operator_reconcile_rejects_tampered_digest(tmp_path):
    ledger = make_round(tmp_path)
    before = ledger.current()
    with pytest.raises(OperatorReconcileBlocked, match="digest mismatch"):
        run_reconcile(tmp_path, ledger=ledger, release_sha="0" * 64)
    assert ledger.current() == before


def test_operator_reconcile_rejects_stale_or_active_native_evidence(tmp_path):
    for patch, match in (
        ({"observedAt": timestamp(time.time() - 30)}, "Fresh native release proof"),
        ({"trafficStopped": False}, "Fresh native release proof"),
        ({"policiesAbsent": False}, "Fresh native release proof"),
        ({"rulesRestored": False}, "Fresh native release proof"),
        ({"scope": "generic-collector"}, "Fresh native release proof"),
    ):
        ledger = make_round(tmp_path / str(len(str(patch))))
        proof = deepcopy(NativeResources().proof)
        proof.update(patch)
        collector = NativeResources(proof)
        before = ledger.current()
        with pytest.raises(OperatorReconcileBlocked, match=match):
            run_reconcile(tmp_path / str(len(str(patch))), ledger=ledger, collector=collector)
        assert ledger.current() == before


def test_operator_reconcile_rejects_generic_collector_even_when_ues_empty(tmp_path):
    ledger = make_round(tmp_path)
    before = ledger.current()
    with pytest.raises(OperatorReconcileBlocked, match="resources are not wired"):
        run_reconcile(tmp_path, ledger=ledger, collector=GenericCollector())
    assert ledger.current() == before


def test_operator_reconcile_requires_fresh_original_smf_and_pcf_absence(tmp_path):
    ledger = make_round(tmp_path)
    absence = OriginalAbsence(fail=True)
    before = ledger.current()
    with pytest.raises(OperatorReconcileBlocked, match="Fresh original-session absence"):
        run_reconcile(tmp_path, ledger=ledger, original_absence=absence)
    assert ledger.current() == before
    assert absence.calls


def test_operator_reconcile_accepts_real_shared_25_pod_lineage(tmp_path):
    ledger = make_round(tmp_path, count=25, shared_pod=True)
    absence = OriginalAbsence()
    result = run_reconcile(tmp_path, ledger=ledger, original_absence=absence)
    assert result["stage"] == "completed"
    assert result["executionOutcome"] == "failed"
    identities, policy_ids = absence.calls[0]
    assert len(identities) == 25
    assert len({row["podUid"] for row in identities.values()}) == 1
    assert len(policy_ids) == 25


def test_operator_reconcile_rejects_changed_zero_intent_and_policy_or_epoch_reservation(tmp_path):
    ledger = make_round(tmp_path / "intent")
    store = Store()
    store.current_value["desired"]["embb"] = 1
    with pytest.raises(OperatorReconcileBlocked, match="zero generation"):
        run_reconcile(tmp_path / "intent", ledger=ledger, store=store)

    ledger = make_round(tmp_path / "policy")
    with pytest.raises(OperatorReconcileBlocked, match="Policy journal"):
        run_reconcile(tmp_path / "policy", ledger=ledger, policy_quiet=lambda: False)

    ledger = make_round(tmp_path / "maintenance")
    with ledger.connection() as db:
        current = json.loads(db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (ROUND_ID,)).fetchone()[0])
        current["actions"].append({"id": "m", "kind": "traffic_window", "maintenance": {"state": "reserved"}})
        db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(current), ROUND_ID))
    with pytest.raises(OperatorReconcileBlocked, match="epoch reservation"):
        run_reconcile(tmp_path / "maintenance", ledger=ledger)


def test_operator_reconcile_requires_exact_detached_token_cleanup_before_failed_fleet_release(tmp_path):
    ledger = make_round(tmp_path)
    with ledger.connection() as db:
        current = json.loads(db.execute(
            "SELECT snapshot FROM rounds WHERE round_id=?", (ROUND_ID,)).fetchone()[0])
        current["actions"].append({
            "id": "detached-shard", "kind": "traffic_window", "mode": "batch",
            "executionMode": "detached-shard-v1", "token": "a" * 32,
            "cleanupVerified": False,
        })
        db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?",
                   (json.dumps(current), ROUND_ID))
    before = ledger.current()
    with pytest.raises(OperatorReconcileBlocked, match="Detached traffic cleanup"):
        run_reconcile(tmp_path, ledger=ledger)
    assert ledger.current() == before


def test_operator_reconcile_accepts_verified_detached_cleanup_but_preserves_failed_outcome(tmp_path):
    ledger = make_round(tmp_path)
    with ledger.connection() as db:
        current = json.loads(db.execute(
            "SELECT snapshot FROM rounds WHERE round_id=?", (ROUND_ID,)).fetchone()[0])
        current["actions"].append({
            "id": "detached-shard", "kind": "traffic_window", "mode": "batch",
            "executionMode": "detached-shard-v1", "token": "a" * 32,
            "cleanupVerified": True,
        })
        db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?",
                   (json.dumps(current), ROUND_ID))
    result = run_reconcile(tmp_path, ledger=ledger)
    assert result["stage"] == "completed"
    assert result["executionOutcome"] == "failed"
    assert result["releaseProof"]["normalGracefulTeardown"] is False


def test_operator_reconcile_accepts_no_policy_round_only_with_explicit_empty_policy_bundle(tmp_path):
    def no_policy(values):
        for path in [path for path in values if path.name.startswith('pcf-release-')]:
            del values[path]
        values[next(path for path in values if path.name == 'final-known10.json')] = []
    result = run_reconcile(tmp_path, mutate_bundles=no_policy)
    assert result['stage'] == 'completed' and result['executionOutcome'] == 'failed'


def test_operator_reconcile_rejects_missing_policy_receipts_for_applied_policy_round(tmp_path):
    ledger = make_round(tmp_path)
    with ledger.connection() as db:
        current = json.loads(db.execute(
            "SELECT snapshot FROM rounds WHERE round_id=?", (ROUND_ID,)).fetchone()[0])
        current['actions'].append({'id': 'policy', 'kind': 'policy_plan', 'applied': True})
        db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(current), ROUND_ID))
    def missing_policy(values):
        archived = values[next(path for path in values if path.name == 'round-before.json')]
        archived['actions'].append({'id': 'policy', 'kind': 'policy_plan', 'applied': True})
        for path in [path for path in values if path.name.startswith('pcf-release-')]:
            del values[path]
        values[next(path for path in values if path.name == 'final-known10.json')] = []
    with pytest.raises(OperatorReconcileBlocked, match='PCF release receipts'):
        run_reconcile(tmp_path, ledger=ledger, mutate_bundles=missing_policy)


def test_operator_reconcile_requires_native_collector_context(tmp_path):
    ledger = make_round(tmp_path)
    with pytest.raises(OperatorReconcileBlocked, match="resources are not wired"):
        run_reconcile(tmp_path, ledger=ledger, collector=object())


def test_operator_reconcile_rollback_on_atomic_sequence_race(tmp_path):
    ledger = make_round(tmp_path)
    collector = NativeResources()
    original = collector._release_proof

    def race(snapshot):
        current = ledger.current()
        ledger.update(current["roundId"], current["sequence"], {"errors": [*current["errors"], "raced"]})
        return original(snapshot)

    collector._release_proof = race
    before = ledger.current()
    with pytest.raises(RoundConflict, match="current cleaning snapshot"):
        run_reconcile(tmp_path, ledger=ledger, collector=collector)
    assert ledger.current()["stage"] == "cleaning"
    assert ledger.current()["executionOutcome"] == before["executionOutcome"]


def test_operator_reconcile_rechecks_bundle_digest_at_commit(tmp_path):
    ledger = make_round(tmp_path)
    snapshot = ledger.current()
    release, nf, pcf = make_bundles(tmp_path, snapshot)
    def mutate_bundle():
        write_json(release / "late-change.json", {"changed": True})
    before = ledger.current()
    with pytest.raises(OperatorReconcileBlocked, match="bundle digest changed"):
        reconcile_operator_release(
            ledger=ledger, store=Store(), collector=NativeResources(on_release=mutate_bundle),
            policy_quiet=lambda: True, original_absence=OriginalAbsence(),
            expected_round_id=ROUND_ID, expected_generation=96, expected_current_generation=97,
            release_bundle=release, nf_bundle=nf, pcf_bundle=pcf,
            release_bundle_id="operator-release-gen96-01", nf_bundle_id="operator-release-nf-02",
            pcf_bundle_id="operator-release-pcf-01",
            release_bundle_sha256=_bundle_digest(release), nf_bundle_sha256=_bundle_digest(nf),
            pcf_bundle_sha256=_bundle_digest(pcf), lock=Lock())
    assert ledger.current() == before


def test_operator_reconcile_rechecks_policy_quiet_after_collection(tmp_path):
    calls = {"count": 0}
    def quiet():
        calls["count"] += 1
        return calls["count"] < 3
    ledger = make_round(tmp_path)
    before = ledger.current()
    with pytest.raises(OperatorReconcileBlocked, match="Policy journal"):
        run_reconcile(tmp_path, ledger=ledger, policy_quiet=quiet)
    assert ledger.current() == before


def test_operator_reconcile_rejects_zero_intent_change_during_collection(tmp_path):
    ledger = make_round(tmp_path)
    store = Store()
    def mutate_intent():
        store.current_value["allocation"] = [{"supi": "imsi-208930100000001"}]
    before = ledger.current()
    with pytest.raises(OperatorReconcileBlocked, match="during native collection"):
        run_reconcile(tmp_path, ledger=ledger, store=store,
                      collector=NativeResources(on_release=mutate_intent))
    assert ledger.current() == before


def test_operator_reconcile_preflight_does_not_commit(tmp_path):
    ledger = make_round(tmp_path)
    before = ledger.current()
    result = run_reconcile(tmp_path, ledger=ledger, execute=False)
    assert result["preflight"] is True
    assert ledger.current() == before


def test_operator_reconcile_cli_defaults_to_preflight(monkeypatch, tmp_path, capsys):
    ledger = make_round(tmp_path)
    snapshot = ledger.current()
    release, nf, pcf = make_bundles(tmp_path, snapshot)
    monkeypatch.setattr("backend.onprem.policy.operator_reconcile._readonly_provider_context",
                        lambda: (ledger, Store(), NativeResources(), OriginalAbsence(), lambda: True, Lock()))
    main([
        "--round-id", ROUND_ID, "--generation", "96", "--current-generation", "97",
        "--release-bundle", str(release), "--release-bundle-id", "operator-release-gen96-01",
        "--release-bundle-sha256", _bundle_digest(release),
        "--nf-bundle", str(nf), "--nf-bundle-id", "operator-release-nf-02",
        "--nf-bundle-sha256", _bundle_digest(nf),
        "--pcf-bundle", str(pcf), "--pcf-bundle-id", "operator-release-pcf-01",
        "--pcf-bundle-sha256", _bundle_digest(pcf),
    ])
    assert json.loads(capsys.readouterr().out)["mode"] == "preflight"
    assert ledger.current()["stage"] == "cleaning"


def test_live_absence_routes_full_urn_and_separate_am_sm_policies():
    calls = []
    def fetch(url):
        calls.append(url)
        if url.endswith('/nsmf-oam/v1/'):
            return 200, {'status': 'Service Available'}
        if '/npcf-oam/' in url:
            return 200, []
        return 404, {'cause': 'CONTEXT_NOT_FOUND'}
    verifier = HttpOriginalAbsenceVerifier(smf_base='http://smf:8000', pcf_base='http://pcf:8080', fetch=fetch)
    supi = 'imsi-208930100000001'
    ref = 'urn:uuid:0c1f0167-edde-4c59-b4d8-716f34b43da4'
    proof = verifier.verify({supi: {'smContextRef': ref, 'sessionId': '1'}}, [supi + '-44'])
    assert proof['absent'] is True
    assert 'http://smf:8000/nsmf-oam/v1/ue-pdu-session-info/urn%3Auuid%3A0c1f0167-edde-4c59-b4d8-716f34b43da4' in calls
    assert 'http://pcf:8080/npcf-smpolicycontrol/v1/sm-policies/' + supi + '-1' in calls
    assert 'http://pcf:8080/npcf-am-policy-control/v1/policies/' + supi + '-44' in calls
    assert not any('/sm-policies/' + supi + '-44' in url for url in calls)


def test_live_absence_rejects_arbitrary_archived_url_and_generic_pcf_404():
    verifier = HttpOriginalAbsenceVerifier(smf_base='http://smf:8000', pcf_base='http://pcf:8080',
        fetch=lambda url: (200, {}) if url.endswith('/nsmf-oam/v1/') else (404, {}))
    with pytest.raises(OperatorReconcileBlocked, match='complete URN'):
        verifier._smf_url('http://unexpected-host/private')
    with pytest.raises(OperatorReconcileBlocked, match='absence is incomplete'):
        verifier.verify({'imsi-208930100000001': {
            'smContextRef': 'urn:uuid:0c1f0167-edde-4c59-b4d8-716f34b43da4', 'sessionId': '1'}}, [])


def test_operator_reconcile_rechecks_intent_after_original_absence(tmp_path):
    store = Store()
    absence = OriginalAbsence()
    original = absence.verify
    def changed(identities, policy_ids):
        store.current_value['allocation'] = [{'supi': 'imsi-208930100000001'}]
        return original(identities, policy_ids)
    absence.verify = changed
    with pytest.raises(OperatorReconcileBlocked, match='zero generation|before commit'):
        run_reconcile(tmp_path, store=store, original_absence=absence)


def test_operator_reconcile_requires_lock_before_any_read():
    with pytest.raises(OperatorReconcileBlocked, match='lock is mandatory'):
        reconcile_operator_release(ledger=None, store=None, collector=None, policy_quiet=None,
            expected_round_id=ROUND_ID, expected_generation=96, expected_current_generation=97,
            release_bundle=None, nf_bundle=None, pcf_bundle=None, release_bundle_id='', nf_bundle_id='',
            pcf_bundle_id='', release_bundle_sha256='', nf_bundle_sha256='', pcf_bundle_sha256='',
            original_absence=None)
