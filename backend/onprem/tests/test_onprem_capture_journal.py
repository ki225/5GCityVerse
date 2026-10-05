import json
import multiprocessing
import sqlite3
import time
import hashlib
from copy import deepcopy

import pytest

from backend.onprem.policy.policy import PolicyBlocked, PolicyJournal
from backend.onprem.policy.policy_safety import policy_inventory_clear
from backend.onprem.evidence.capture_contract import sign_intent, verify_intent, canonical
from backend.onprem.tests.test_onprem_capture_contract_v2 import fixture as capture_fixture


def setup(tmp_path):
    journal = PolicyJournal(tmp_path / "one.sqlite")
    other = PolicyJournal(tmp_path / "two.sqlite")
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "journals": [str(other.path), str(journal.path)]}))
    intent, _ = capture_fixture()
    intent.update(actionId="a", roundId="r", generation=1, expiresAt=150)
    target = intent["target"]
    journal.reserve({"id": "a", "roundId": "r", "fingerprint": "f", "state": "create_inflight",
        "binding": {"generation": 1, "supi": target["supi"], "ip": target["ip"],
                    "podUid": target["uePodUid"], "tun": target["tun"], "smContextRef": target["smContextRef"],
                    "dnn": "internet", "sst": 1, "sd": "000001"},
        "snapshot": {"generation": 1, "policyRevision": 0, "sequence": intent["sourceSequence"]}})
    return journal, other, inventory, intent


def reserve(j, inv, intent):
    return j.reserve_capture(inv, "a", intent, "a" * 64, "image@sha256:" + "b" * 64, now=100)


def frame(kind, sequence):
    result = {"schema": "cityverse.capture-worker/v1", "type": kind, "sequence": sequence,
              "actionId": "a", "token": "a" * 64, "policyEffectClaimed": False}
    if kind == "ready":
        result["process"] = {"pid": 42, "startTicks": 100, "bootId": "boot"}
    return result


def test_restart_double_claim_and_checkpoint_replay(tmp_path):
    j, _, inv, intent = setup(tmp_path)
    assert reserve(j, inv, intent)[1]
    assert not reserve(j, inv, intent)[1]
    assert j.claim_capture(inv, "capture:a", now=101)[1]
    j = PolicyJournal(j.path)
    assert not j.claim_capture(inv, "capture:a", now=102)[1]
    ready = frame("ready", 1)
    j.checkpoint_capture(inv, "capture:a", ready, now=103)
    assert len(j.checkpoint_capture(inv, "capture:a", ready, now=104)["checkpoints"]) == 1
    with pytest.raises(PolicyBlocked):
        j.checkpoint_capture(inv, "capture:a", {**ready, "extra": True}, now=105)
    with pytest.raises(PolicyBlocked):
        j.transition("capture:a", {"capture_ready"}, "released")


def test_sealed_is_not_release_and_parent_rejection_does_not_clear(tmp_path):
    j, _, inv, intent = setup(tmp_path)
    reserve(j, inv, intent)
    j.claim_capture(inv, "capture:a", now=101)
    for n, kind in enumerate(("ready", "pfcp_accepted", "sealed"), 1):
        j.checkpoint_capture(inv, "capture:a", frame(kind, n), now=101+n)
    j.transition("a", {"create_inflight"}, "guard_rejected")
    assert not policy_inventory_clear(inv)
    proof = {"token": "a"*64, "actionId": "a", "upfPodUid": intent["upfPodUid"], "epoch": intent["upfEpoch"],
             "process": frame("ready", 1)["process"], "processAbsent": True,
             "socketsClosed": True, "observedAt": 105}
    for key, value in (("epoch", "wrong"), ("processAbsent", False), ("observedAt", 103),
                       ("process", {"pid": 42}), ("token", "wrong")):
        with pytest.raises(PolicyBlocked):
            j.close_capture(inv, "capture:a", {**proof, key: value}, now=106)
    j.close_capture(inv, "capture:a", proof, now=106)
    assert policy_inventory_clear(inv)
    assert j.close_capture(inv, "capture:a", proof, now=200)["state"] == "released"


@pytest.mark.parametrize("kind,sequence", [("sealed", 1), ("ready", 2), ("pfcp_accepted", 1)])
def test_checkpoint_order(tmp_path, kind, sequence):
    j, _, inv, intent = setup(tmp_path)
    reserve(j, inv, intent)
    j.claim_capture(inv, "capture:a", now=101)
    with pytest.raises(PolicyBlocked):
        j.checkpoint_capture(inv, "capture:a", frame(kind, sequence), now=102)


def test_expiry_disconnect_never_rearms(tmp_path):
    j, _, inv, intent = setup(tmp_path)
    reserve(j, inv, intent)
    assert j.claim_capture(inv, "capture:a", now=151)[0]["state"] == "capture_unknown"
    assert not j.claim_capture(inv, "capture:a", now=110)[1]
    j.mark_capture_unknown(inv, "capture:a", now=152)
    with pytest.raises(PolicyBlocked):
        j.close_capture(inv, "capture:a", {}, now=153)


def test_failure_original_retained_and_new_policy_blocked(tmp_path):
    j, _, inv, intent = setup(tmp_path)
    reserve(j, inv, intent)
    j.claim_capture(inv, "capture:a", now=101)
    failure = frame("failed", 1)
    failure["code"] = "capture.socket_failed"
    j.checkpoint_capture(inv, "capture:a", failure, now=102)
    j.transition("a", {"create_inflight"}, "guard_rejected")
    assert j.get("capture:a")["checkpoints"][0]["frame"] == failure
    with pytest.raises(PolicyBlocked):
        j.reserve({"id": "b", "roundId": "r", "fingerprint": "b", "state": "create_inflight",
                   "binding": {"supi": "imsi-2"}})
    assert not j.claim_capture(inv, "capture:a", now=103)[1]


def test_missing_database_not_created(tmp_path):
    j, _, inv, intent = setup(tmp_path)
    missing = tmp_path / "missing.sqlite"
    inv.write_text(json.dumps({"version": 1, "journals": [str(j.path), str(missing)]}))
    with pytest.raises(PolicyBlocked):
        reserve(j, inv, intent)
    assert not missing.exists()


def test_inventory_missing_changed_and_conflicts(tmp_path):
    j, other, inv, intent = setup(tmp_path)
    other.reserve({"id": "b", "roundId": "other", "fingerprint": "b", "state": "accepted",
                   "binding": {"supi": "imsi-2"}})
    with pytest.raises(PolicyBlocked):
        reserve(j, inv, intent)
    with pytest.raises(PolicyBlocked):
        reserve(j, tmp_path / "absent", intent)
    with pytest.raises(PolicyBlocked):
        with j._capture_transaction(inv):
            inv.write_text("{}")
    assert not any(r.get("kind") == "capture_ownership" for r in j.unresolved())


def test_lock_timeout_is_bounded_and_releases_earlier_locks(tmp_path):
    j, other, inv, intent = setup(tmp_path)
    db = sqlite3.connect(other.path)
    db.execute("BEGIN IMMEDIATE")
    started = time.monotonic()
    try:
        with pytest.raises(PolicyBlocked):
            j.reserve_capture(inv, "a", intent, "a"*64, "image@sha256:"+"b"*64, now=100, timeout=.1)
    finally:
        db.close()
    assert time.monotonic() - started < 1
    assert reserve(j, inv, intent)[1]


def _claim(path, inv, event, queue):
    j = PolicyJournal(path)
    event.wait(5)
    queue.put(j.claim_capture(inv, "capture:a", now=101)[1])


def test_multiprocess_one_launch(tmp_path):
    j, _, inv, intent = setup(tmp_path)
    reserve(j, inv, intent)
    ctx = multiprocessing.get_context("spawn")
    event, queue = ctx.Event(), ctx.Queue()
    workers = [ctx.Process(target=_claim, args=(j.path, inv, event, queue)) for _ in range(2)]
    for worker in workers:
        worker.start()
    event.set()
    outcomes = [queue.get(timeout=10) for _ in workers]
    for worker in workers:
        worker.join(10)
        assert worker.exitcode == 0
    assert sorted(outcomes) == [False, True]


def test_real_signed_v2_intent_is_persisted_unchanged_without_resigning(tmp_path):
    j, _, inv, intent = setup(tmp_path)
    envelope = sign_intent(intent, key=b'x'*32, key_id='test', now=100)
    validated = verify_intent(envelope, keys={'test': b'x'*32}, now=100)
    digest = hashlib.sha256(canonical(envelope)).hexdigest()
    before = deepcopy(envelope)
    record, fresh = j.reserve_capture(inv, 'a', validated, digest, 'image@sha256:'+'b'*64, now=100)
    assert fresh and record['intent'] == envelope['intent'] and envelope == before
    assert 'epoch' not in record['intent'] and record['intent']['upfEpoch'] == intent['upfEpoch']
    assert record['envelopeDigest'] == digest
    assert j.claim_capture(inv, record['id'], now=101)[1]


def test_pre_disconnect_closure_proof_cannot_release_new_uncertainty(tmp_path):
    j, _, inv, intent = setup(tmp_path)
    reserve(j, inv, intent)
    j.claim_capture(inv, 'capture:a', now=101)
    j.checkpoint_capture(inv, 'capture:a', frame('ready', 1), now=102)
    j.mark_capture_unknown(inv, 'capture:a', now=110)
    proof = {'token': 'a'*64, 'actionId': 'a', 'upfPodUid': intent['upfPodUid'], 'epoch': intent['upfEpoch'],
        'process': frame('ready', 1)['process'], 'processAbsent': True, 'socketsClosed': True, 'observedAt': 103}
    with pytest.raises(PolicyBlocked): j.close_capture(inv, 'capture:a', proof, now=111)
    assert j.get('capture:a')['state'] == 'capture_unknown'
    with pytest.raises(PolicyBlocked): j.mark_capture_unknown(inv, 'capture:a', now=109)
    proof['observedAt'] = 110
    assert j.close_capture(inv, 'capture:a', proof, now=111)['state'] == 'released'


@pytest.mark.parametrize('mutation', ['terminal', 'supi', 'ip', 'podUid', 'tun', 'smContextRef',
                                    'generation', 'source_revision', 'source_sequence', 'baseline', 'fingerprint'])
def test_parent_change_between_reservation_and_claim_never_launches(tmp_path, mutation):
    j, _, inv, intent = setup(tmp_path)
    reserve(j, inv, intent)
    parent = j.get('a')
    fields = {}
    state = 'create_inflight'
    if mutation == 'terminal': state = 'guard_rejected'
    elif mutation in {'supi', 'ip', 'podUid', 'tun', 'smContextRef', 'generation'}:
        binding = deepcopy(parent['binding']); binding[mutation] = 'changed'
        fields['binding'] = binding
    elif mutation in {'source_revision', 'source_sequence'}:
        snapshot = deepcopy(parent['snapshot'])
        snapshot['policyRevision' if mutation == 'source_revision' else 'sequence'] += 1
        fields['snapshot'] = snapshot
    elif mutation == 'baseline': fields['baseline'] = {'changed': True}
    elif mutation == 'fingerprint': fields['fingerprint'] = 'changed'
    j.transition('a', {'create_inflight'}, state, **fields)
    record, launch = j.claim_capture(inv, 'capture:a', now=101)
    assert not launch and record['state'] == 'capture_unknown'
    assert not j.claim_capture(inv, 'capture:a', now=102)[1]
    assert not policy_inventory_clear(inv)


@pytest.mark.parametrize('field', ['ip', 'supi', 'tun', 'uePodUid', 'smContextRef'])
def test_capture_target_must_match_parent_at_reservation(tmp_path, field):
    j, _, inv, intent = setup(tmp_path)
    intent['target'][field] = 'changed'
    with pytest.raises(PolicyBlocked): reserve(j, inv, intent)
    assert not any(r.get('kind') == 'capture_ownership' for r in j.unresolved())

def test_foreign_legacy_reservation_between_reserve_and_claim_is_durable_unknown(tmp_path):
    j, other, inv, intent = setup(tmp_path)
    reserve(j, inv, intent)
    other.reserve({'id':'foreign','roundId':'foreign-round','fingerprint':'foreign',
                   'state':'create_inflight','binding':{'supi':'other'}})
    value, launch=j.claim_capture(inv,'capture:a',now=101)
    assert not launch and value['state']=='capture_unknown'
    restarted=PolicyJournal(j.path)
    assert restarted.get('capture:a')['state']=='capture_unknown'
    assert not restarted.claim_capture(inv,'capture:a',now=102)[1]
    assert other.get('foreign')['state']=='create_inflight'

def test_owned_conflicting_replay_commits_quarantine_before_raising(tmp_path):
    j, _, inv, intent=setup(tmp_path)
    reserve(j,inv,intent);j.claim_capture(inv,'capture:a',now=101)
    ready=frame('ready',1)
    j.checkpoint_capture(inv,'capture:a',ready,now=102)
    original=deepcopy(j.get('capture:a')['checkpoints'])
    with pytest.raises(PolicyBlocked,match='Conflicting capture frame replay'):
        j.checkpoint_capture(inv,'capture:a',{**ready,'extra':'never persist payload'},now=105)
    restarted=PolicyJournal(j.path); value=restarted.get('capture:a')
    assert value['state']=='capture_unknown' and value['uncertaintyAt']==105
    assert value['uncertaintyCode']=='capture.checkpoint_conflict'
    assert value['checkpoints']==original and 'never persist payload' not in json.dumps(value)
    with pytest.raises(PolicyBlocked):
        restarted.checkpoint_capture(inv,'capture:a',frame('pfcp_accepted',2),now=106)
    assert restarted.checkpoint_capture(inv,'capture:a',ready,now=106)['state']=='capture_unknown'

@pytest.mark.parametrize('field,value',[('token','f'*64),('actionId','foreign')])
def test_foreign_replay_cannot_quarantine_owned_capture(tmp_path,field,value):
    j,_,inv,intent=setup(tmp_path)
    reserve(j,inv,intent);j.claim_capture(inv,'capture:a',now=101)
    ready=frame('ready',1);j.checkpoint_capture(inv,'capture:a',ready,now=102)
    original=j.get('capture:a')
    with pytest.raises(PolicyBlocked):
        j.checkpoint_capture(inv,'capture:a',{**ready,field:value},now=103)
    assert PolicyJournal(j.path).get('capture:a')==original
