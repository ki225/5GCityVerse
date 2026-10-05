"""Offline real-create to stage custody contract; no network or UE operations."""
from copy import deepcopy
import hashlib

import pytest

from backend.onprem.scenarios.batch_traffic import COMMISSIONING_PROFILE, build_jobs
from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal
from backend.onprem.policy.policy import PolicyBlocked, canonical
from backend.onprem.policy.policy_stage_traffic import PolicyStageTrafficJournal
from backend.onprem.tests.test_onprem_batch_traffic import binding as batch_binding
from backend.onprem.tests.test_onprem_commissioning_traffic_journal import closure, raw
from backend.onprem.tests.test_onprem_policy_v2_create import wired
from backend.onprem.tests.test_onprem_commissioning_capture import phase
from backend.onprem.tests.test_onprem_policy_v2_builder import prepared


def test_real_v2_accepted_parent_enters_stage_and_tampering_refuses(wired):
    phase, source, current, transport, other, calls, create = wired
    journal = phase.adapter.journal
    original_prepare = phase.prepare
    now = [100.]
    stage = PolicyStageTrafficJournal(journal, phase.resources.inventory,
                                      enabled=True, clock=lambda: now[0])

    def prepare_with_closed_baseline(action_id):
        parent = journal.get('action')
        native = parent['baseline']['native']
        bindings = []
        for index, role in enumerate(('target', 'control')):
            actual = native[role]['binding']
            row = batch_binding(index)
            row.update(supi=actual['supi'], ip=actual['ueIp'], generation=parent['snapshot']['generation'],
                       podUid=actual['podUid'], tun=actual['tun'], sessionId=actual['sessionId'],
                       pfcpSeid=native[role]['session']['pfcpSeid'], smContextRef=actual['smContextRef'],
                       dnn=actual['dnn'], sst=actual['sst'], sd=actual['sd'], upf=actual['upf'],
                       upfEpoch=native['upf']['epoch'], receiverUid=native['receiver']['podUid'],
                       pod='cv-ue-g132-'+str(index))
            bindings.append(row)
        jobs = build_jobs(bindings, aggregate_kbps=8000, profile=COMMISSIONING_PROFILE)
        pins = [{'pod': name, 'podUid': uid, 'container': 'traffic',
                 'containerID': 'containerd://'+'a'*64,
                 'imageID': 'docker.io/cityverse/traffic@sha256:'+'b'*64,
                 'restartCount': 0, 'startedAt': 90.}
                for name, uid in sorted({(job.ue_pod, job.ue_uid) for job in jobs}
                                        | {(job.receiver_pod, job.receiver_uid) for job in jobs})]
        baseline = CommissioningTrafficJournal(journal, phase.resources.inventory,
                                                enabled=True, clock=lambda: now[0])
        record, fresh = baseline.reserve('action', token='a'*32, jobs=jobs,
                                         execution_pins=pins, deadline=138.)
        assert fresh
        baseline.claim('action')
        baseline.receipt('action', token='a'*32, jobs=jobs, raw=raw(jobs), phase='native_postflight')
        now[0] = 104.
        baseline._release_from_transport('action', closure(record, pins))
        return original_prepare(action_id)

    phase.prepare = prepare_with_closed_baseline
    accepted = create()
    assert accepted == journal.get('action') and accepted['state'] == 'accepted'
    assert accepted['callbackBound'] is True and accepted['httpStatus'] == 201
    capture = journal.get('capture:action')
    frame = {'schema': 'cityverse.capture-worker/v1', 'actionId': 'action',
             'token': capture['envelopeDigest'], 'type': 'pfcp_accepted',
             'sequence': 2, 'policyEffectClaimed': False}
    transport.channel.frames.append(frame)
    phase.resources.checkpoint('capture:action', expected='pfcp_accepted')
    now[0] = 105.
    accepted = journal.get('action')
    def reserve():
        text = canonical(journal.get('action'))
        return stage.reserve_intent('action', 'effect', token='b'*32, deadline=138.,
                                    admission_ref={'parentSha256': hashlib.sha256(text.encode()).hexdigest(),
                                                   'observedAt': 104.})
    for field, value in (('callbackBound', False), ('acceptedAt', 99.)):
        changed = deepcopy(accepted)
        changed[field] = value
        with journal.connect() as db:
            db.execute('UPDATE policy_actions SET record=? WHERE id=?', (canonical(changed), 'action'))
        with pytest.raises(PolicyBlocked):
            reserve()
        with journal.connect() as db:
            db.execute('UPDATE policy_actions SET record=? WHERE id=?', (canonical(accepted), 'action'))
    result = reserve()
    assert result['state'] == 'stage_intent' and result['dispatchAllowed'] is False
    assert result['effectVerified'] is False and len(calls) == 1
