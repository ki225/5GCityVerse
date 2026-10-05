"""Exact registered-journal ownership for a future v2 capture phase.

This is a journal guard, NOT worker liveness, fresh native evidence or permission
to POST. Caller must separately fence native identities and actual armed worker.
No parent is created here and unknown captures can never become ready here.
"""
from copy import deepcopy
import hashlib,json
from pathlib import Path
from backend.onprem.policy.policy import PolicyJournal,PolicyBlocked,canonical


class CommissioningCaptureOwnership:
    def __init__(self,journal,inventory):
        if not isinstance(journal,PolicyJournal):raise PolicyBlocked('capture.owner_journal_required')
        self.journal,self.inventory=journal,Path(inventory)
        self.inventory_bytes=self.inventory.read_bytes()

    def check(self,parent,*,capture_id=None):
        """Return actual exact owned records under ALL inventory locks.

        Before arm: capture_id absent and only real create_inflight parent may
        own resources. Before POST: only that parent and its exact capture_ready
        may own resources. All other nonterminal rows (even same round) refuse.
        The inventory is pinned for this guard instance and rechecked on commit.
        """
        def need(ok):
            if not ok:raise PolicyBlocked('capture.registered_ownership_changed')
        need(isinstance(parent,dict) and isinstance(parent.get('id'),str)
             and parent.get('state')=='create_inflight' and isinstance(parent.get('roundId'),str))
        need(capture_id is None or capture_id=='capture:'+parent['id'])
        need(self.inventory.read_bytes()==self.inventory_bytes)
        with self.journal._capture_transaction(self.inventory) as (owner,databases):
            need(self.inventory.read_bytes()==self.inventory_bytes)
            row=owner.execute('SELECT record FROM policy_actions WHERE id=?',(parent['id'],)).fetchone()
            need(row is not None);actual=json.loads(row[0]);need(canonical(actual)==canonical(parent))
            capture=None
            if capture_id is not None:
                capture=self.journal._capture_read(owner,capture_id)
                need(capture.get('state')=='capture_ready' and capture.get('policyActionId')==parent['id']
                     and capture.get('roundId')==parent['roundId'])
                expected=self.journal._capture_parent_fence(actual,capture['intent'])
                need(canonical(expected)==canonical(capture.get('parentFence')))
                immutable={k:capture[k] for k in ('intent','envelopeDigest','workerImage')}
                need(hashlib.sha256(canonical(immutable).encode()).hexdigest()==capture.get('fingerprint'))
                fence=capture.get('executionFence',{});process=capture.get('process',{})
                need(fence.get('podUid')==capture['intent']['upfPodUid'] and fence.get('image')==capture['workerImage']
                     and isinstance(fence.get('containerID'),str) and bool(fence['containerID']))
                need(type(process.get('pid')) is int and process['pid']>0 and type(process.get('startTicks')) is int
                     and process['startTicks']>0 and isinstance(process.get('bootId'),str) and bool(process['bootId']))
                checkpoints=capture.get('checkpoints');need(isinstance(checkpoints,list) and len(checkpoints)==1)
                frame=checkpoints[0]['frame']
                need(frame.get('type')=='ready' and frame.get('actionId')==parent['id']
                     and frame.get('token')==capture['envelopeDigest'] and canonical(frame.get('process'))==canonical(process))
            for db in databases:
                for identifier,raw in db.execute('SELECT id,record FROM policy_actions'):
                    record=json.loads(raw);need(isinstance(record,dict) and record.get('id')==identifier)
                    state=record.get('state');need(isinstance(state,str))
                    if record.get('kind')=='capture_ownership':
                        terminal=state=='released'
                    else:terminal=state in {'released','rejected','guard_rejected'}
                    if terminal:continue
                    allowed=db is owner and identifier in ({parent['id'],capture_id} if capture_id else {parent['id']})
                    need(allowed)
            need(self.inventory.read_bytes()==self.inventory_bytes)
        return {'parent':deepcopy(actual),'capture':deepcopy(capture),'source':'registered-journal-ownership',
                'workerLivenessVerified':False,'postAuthorized':False}
