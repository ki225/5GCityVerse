"""Default-OFF stage intent durability; NOT a traffic or evidence producer.

Stored references prove byte consistency, not PFCP installation, GET404,
measurement quality or physical closure. There is deliberately no launch,
claim, release or public route until those trusted producers are reviewed.
"""
from contextlib import contextmanager
from copy import deepcopy
import hashlib
import json
import re
import time
from pathlib import Path
from urllib.parse import urlsplit

from backend.onprem.policy.policy import PolicyJournal, PolicyBlocked, canonical
from backend.onprem.scenarios.commissioning_traffic_journal import (
    CommissioningTrafficJournal, FENCE, digest, finite,
)

TABLE = 'policy_stage_traffic_raw'
IMMUTABLE = ('parentId', 'phase', 'parentBytes', 'baselineBytes', 'captureBytes',
             'admissionRef', 'token', 'createdAt', 'deadline')
REASONS = frozenset(('producer_missing','observation_unavailable','transport_unknown'))


def need(ok):
    if not ok:
        raise PolicyBlocked('policy.stage_traffic_durability')


def decoded(text):
    need(type(text) is str and len(text.encode()) <= 4*1024*1024)
    value = json.loads(text)
    need(type(value) is dict and canonical(value) == text)
    return value


def validate_record(row):
    """Stored-time semantic custody only; never authenticates a caller's data."""
    keys = {'id','kind','version',*IMMUTABLE,'fingerprint','state','rawReceipt',
            'dispatchAllowed','cleanupVerified','effectVerified','restorationVerified'}
    need(type(row) is dict and type(row.get('state')) is str
         and row['state'] in ('stage_intent','stage_unknown'))
    if row['state'] == 'stage_unknown': keys.add('failure')
    need(set(row) == keys and row['kind'] == 'policy_stage_traffic'
         and type(row['version']) is int and row['version'] == 1
         and type(row['parentId']) is str and re.fullmatch('[A-Za-z0-9_-]{1,100}',row['parentId'])
         and type(row['phase']) is str and row['phase'] in ('effect','restoration')
         and row['id'] == 'policy-traffic:'+row['parentId']+':'+row['phase']
         and type(row['token']) is str and re.fullmatch('[a-f0-9]{32}',row['token'])
         and finite(row['createdAt']) and finite(row['deadline'])
         and row['createdAt'] < row['deadline'] <= row['createdAt']+38
         and row['fingerprint'] == digest({k:row[k] for k in IMMUTABLE})
         and all(row[k] is False for k in ('dispatchAllowed','cleanupVerified','effectVerified','restorationVerified')))
    parent, baseline = decoded(row['parentBytes']), decoded(row['baselineBytes'])
    need(set(parent) <= {'id','roundId','fingerprint','state','createdAt','binding','snapshot',
         'profile','baseline','uri','httpStatus','callbackBound','request','updatedAt','reason',
         'commissioningOnly','callbackUri','callbackRegistration','acceptedAt',
         'deleteRequestedAt','deletedAt'}
         and set(baseline) == {'id','kind','roundId','binding','parentId','parentFence','token','jobs',
         'executionPins','createdAt','deadline','fingerprint','state','rawReceipt','checkpoints',
         'cleanupVerified','claimedAt','closure','releasedAt','baselineVerified','effectVerified'})
    need(parent.get('id') == row['parentId'] and parent.get('kind') is None
         and type(parent.get('roundId')) is str and bool(parent['roundId'])
         and type(parent.get('fingerprint')) is str and re.fullmatch('[a-f0-9]{64}',parent['fingerprint'])
         and type(parent.get('uri')) is str and bool(parent['uri']) and parent.get('callbackBound') is True
         and parent.get('commissioningOnly') is True
         and parent.get('state') in (('accepted',) if row['phase']=='effect' else ('delete_accepted','delete_unknown')))
    registration=parent.get('callbackRegistration')
    need(type(registration) is dict and set(registration)=={'source','actionId','fingerprint','uri','registeredAt'}
         and registration['source']=='owned-af-callback-registrar'
         and registration['actionId']==row['parentId'] and registration['fingerprint']==parent['fingerprint']
         and type(registration['uri']) is str and finite(parent.get('createdAt'))
         and finite(registration['registeredAt']) and finite(parent.get('acceptedAt'))
         and parent['createdAt']<=registration['registeredAt']<=parent['acceptedAt']<=row['createdAt'])
    callback=urlsplit(registration['uri'])
    need(callback.scheme in ('http','https') and bool(callback.netloc)
         and not callback.username and not callback.password and not callback.query and not callback.fragment
         and re.fullmatch('/notifications/'+re.escape(row['parentId'])+'/[a-f0-9]{64}',callback.path))
    if type(parent.get('request')) is dict:
        need(parent['request'].get('ascReqData',{}).get('notifUri')==registration['uri'])
    need(type(parent.get('snapshot')) is dict and all(type(parent['snapshot'].get(k)) is int
         and parent['snapshot'][k]>=0 for k in ('generation','sequence','policyRevision')))
    if row['phase']=='effect': need(type(parent.get('httpStatus')) is int and parent['httpStatus']==201)
    CommissioningTrafficJournal.validate_released(baseline,parent)
    need(baseline.get('rawReceipt') is not None and 'closure' in baseline
         and baseline['id']=='traffic:'+row['parentId'] and baseline['releasedAt']<=row['createdAt'])
    ref=row['admissionRef']
    need(type(ref) is dict and set(ref)=={'parentSha256','observedAt'}
         and ref['parentSha256']==hashlib.sha256(row['parentBytes'].encode()).hexdigest()
         and finite(ref['observedAt']) and 0<=row['createdAt']-ref['observedAt']<15)
    if row['phase']=='restoration': need(row['captureBytes'] is None)
    else:
        capture=decoded(row['captureBytes'])
        need(set(capture) == {'id','kind','policyActionId','roundId','binding','fingerprint','intent',
             'envelopeDigest','workerImage','parentFence','state','createdAt','checkpoints',
             'executionFence','claimedAt','process'})
        need(capture.get('id')=='capture:'+row['parentId'] and capture.get('kind')=='capture_ownership'
             and capture.get('policyActionId')==row['parentId'] and capture.get('state')=='capture_pfcp_accepted'
             and capture.get('roundId')==parent['roundId']
             and canonical(capture.get('binding'))==canonical(parent.get('binding'))
             and canonical(capture.get('parentFence'))==canonical({k:parent.get(k) for k in FENCE})
             and type(capture.get('intent')) is dict and finite(capture['intent'].get('expiresAt'))
             and row['createdAt']<capture['intent']['expiresAt'])
        intent=capture['intent']; fence=capture['executionFence']; process=capture['process']
        need(intent.get('actionId')==row['parentId'] and intent.get('roundId')==parent['roundId']
             and finite(intent.get('issuedAt')) and finite(capture['createdAt'])
             and intent['issuedAt']<=capture['createdAt']<=row['createdAt']
             and type(capture.get('envelopeDigest')) is str
             and re.fullmatch('[a-f0-9]{64}',capture['envelopeDigest'])
             and type(capture.get('workerImage')) is str and bool(capture['workerImage'])
             and capture.get('fingerprint')==digest({k:capture[k] for k in
                  ('intent','envelopeDigest','workerImage')}))
        need(type(fence) is dict and set(fence)=={'podUid','containerID','image','observedAt'}
             and fence['podUid']==intent.get('upfPodUid')
             and fence['image']==capture['workerImage']
             and type(fence['containerID']) is str and bool(fence['containerID'])
             and finite(fence['observedAt']) and finite(capture['claimedAt'])
             and capture['createdAt']<=fence['observedAt']<=capture['claimedAt']<=row['createdAt'])
        need(type(process) is dict and set(process)=={'pid','startTicks','bootId'}
             and type(process['pid']) is int and process['pid']>0
             and type(process['startTicks']) is int and process['startTicks']>0
             and type(process['bootId']) is str and 1<=len(process['bootId'])<=128)
        checkpoints=capture['checkpoints']
        need(type(checkpoints) is list and len(checkpoints)==2)
        for index, kind in enumerate(('ready','pfcp_accepted'),start=1):
            item=checkpoints[index-1]
            need(type(item) is dict and set(item)=={'receivedAt','frame'}
                 and finite(item['receivedAt']) and type(item['frame']) is dict)
            frame=item['frame']
            need(frame.get('schema')=='cityverse.capture-worker/v1'
                 and frame.get('type')==kind and type(frame.get('sequence')) is int
                 and frame['sequence']==index and frame.get('actionId')==row['parentId']
                 and frame.get('token')==capture['envelopeDigest']
                 and frame.get('policyEffectClaimed') is False)
        need(capture['claimedAt']<=checkpoints[0]['receivedAt']<=checkpoints[1]['receivedAt']
             <=row['createdAt'] and checkpoints[1]['receivedAt']<=intent['expiresAt']
             and canonical(checkpoints[0]['frame'].get('process'))==canonical(process))
    if row['rawReceipt'] is not None:
        ref=row['rawReceipt']
        need(type(ref) is dict and set(ref)=={'bindingSha256','sha256'}
             and ref['bindingSha256']==row['fingerprint'] and type(ref['sha256']) is str
             and re.fullmatch('[a-f0-9]{64}',ref['sha256']))
    if row['state']=='stage_unknown':
        failure=row['failure']
        need(type(failure) is dict and set(failure)=={'reason','observedAt'}
             and type(failure['reason']) is str and failure['reason'] in REASONS
             and finite(failure['observedAt']) and failure['observedAt']>=row['createdAt'])


class PolicyStageTrafficJournal:
    def __init__(self, journal, inventory, *, enabled=False, clock=time.time):
        need(type(journal) is PolicyJournal)
        self.journal, self.inventory = journal, Path(inventory)
        self.enabled, self.clock = enabled is True, clock
        self.inventory_bytes = self.inventory.read_bytes()

    @contextmanager
    def _transaction(self):
        need(self.enabled and self.inventory.read_bytes() == self.inventory_bytes)
        with self.journal._capture_transaction(self.inventory) as (db, others):
            need(self.inventory.read_bytes() == self.inventory_bytes)
            yield db, others
            need(self.inventory.read_bytes() == self.inventory_bytes)

    @staticmethod
    def _text(db, identifier):
        row = db.execute('SELECT record FROM policy_actions WHERE id=?', (identifier,)).fetchone()
        need(row is not None)
        value = json.loads(row[0])
        need(type(value) is dict and value.get('id') == identifier
             and canonical(value) == row[0])
        return row[0], value

    @staticmethod
    def _raw_integrity(db):
        has_stage = any(json.loads(text).get('kind') == 'policy_stage_traffic'
                        for _, text in db.execute('SELECT id,record FROM policy_actions'))
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (TABLE,)).fetchone():
            need(not has_stage)
            return
        columns = [(column[1], column[2], column[3], column[5])
                   for column in db.execute('PRAGMA table_info('+TABLE+')')]
        need(columns == [('stage_id','TEXT',0,1),('binding_sha','TEXT',1,0),
                         ('raw_sha','TEXT',1,0),('raw_json','TEXT',1,0)])
        for ident, binding, sha, raw in db.execute('SELECT stage_id,binding_sha,raw_sha,raw_json FROM '+TABLE):
            _, record = PolicyStageTrafficJournal._text(db, ident)
            validate_record(record)
            payload=decoded(raw)
            need(set(payload)=={'observedAt','raw'} and type(payload['raw']) is dict
                 and finite(payload['observedAt']) and record['createdAt']<=payload['observedAt']<record['deadline'])
            need(record.get('kind') == 'policy_stage_traffic'
                 and binding == record.get('fingerprint')
                 and hashlib.sha256(raw.encode()).hexdigest() == sha
                 and canonical(record.get('rawReceipt')) == canonical({'bindingSha256':binding,'sha256':sha}))
        for ident, text in db.execute('SELECT id,record FROM policy_actions'):
            record = json.loads(text)
            if record.get('kind') == 'policy_stage_traffic' and record.get('rawReceipt') is not None:
                need(db.execute('SELECT 1 FROM '+TABLE+' WHERE stage_id=?', (ident,)).fetchone() is not None)

    @staticmethod
    def _inventory(db, others, allowed):
        # No released-label bypass: prior kinds need explicit historical
        # validators in a future schema integration, otherwise remain blocked.
        for connection in others:
            PolicyStageTrafficJournal._raw_integrity(connection)
            for ident, text in connection.execute('SELECT id,record FROM policy_actions'):
                value = json.loads(text)
                need(value.get('id') == ident and connection is db and ident in allowed)

    def _read(self, db, identifier):
        _, row = self._text(db, identifier)
        validate_record(row)
        baseline=CommissioningTrafficJournal._read(db,row['parentId'])
        need(canonical(baseline)==row['baselineBytes'])
        self._raw_integrity(db)
        return row

    def reserve_intent(self, action_id, phase, *, token, deadline, admission_ref):
        """Durable planning only. Never permission to dispatch, even if fresh."""
        need(type(action_id) is str and re.fullmatch('[A-Za-z0-9_-]{1,100}', action_id)
             and type(phase) is str and phase in ('effect','restoration')
             and type(token) is str and re.fullmatch('[a-f0-9]{32}', token))
        now = self.clock()
        need(finite(now) and finite(deadline) and now < deadline <= now+38)
        need(type(admission_ref) is dict and set(admission_ref) == {'parentSha256','observedAt'}
             and type(admission_ref['parentSha256']) is str
             and re.fullmatch('[a-f0-9]{64}', admission_ref['parentSha256'])
             and finite(admission_ref['observedAt']) and 0 <= now-admission_ref['observedAt'] < 15)
        ident = 'policy-traffic:'+action_id+':'+phase
        with self._transaction() as (db, others):
            parent_text, parent = self._text(db, action_id)
            need(parent.get('state') in (('accepted',) if phase == 'effect' else ('delete_accepted','delete_unknown'))
                 and type(parent.get('uri')) is str and bool(parent['uri'])
                 and parent.get('callbackBound') is True
                 and parent.get('commissioningOnly') is True)
            if phase == 'effect': need(type(parent.get('httpStatus')) is int and parent['httpStatus'] == 201)
            need(hashlib.sha256(parent_text.encode()).hexdigest() == admission_ref['parentSha256'])
            baseline = CommissioningTrafficJournal._read(db, action_id)
            CommissioningTrafficJournal.validate_released(baseline, parent)
            need(baseline.get('rawReceipt') is not None and 'closure' in baseline)
            baseline_text, _ = self._text(db, 'traffic:'+action_id)
            capture_text = None
            allowed = {action_id, 'traffic:'+action_id, ident}
            if phase == 'effect':
                capture_text, capture = self._text(db, 'capture:'+action_id)
                need(capture.get('kind') == 'capture_ownership'
                     and capture.get('state') == 'capture_pfcp_accepted'
                     and capture.get('policyActionId') == action_id
                     and canonical(capture.get('parentFence')) == canonical({k:parent.get(k) for k in FENCE})
                     and finite(capture.get('intent',{}).get('expiresAt')) and now < capture['intent']['expiresAt'])
                allowed.add('capture:'+action_id)
            self._inventory(db, others, allowed)
            # No replay, including exact matching requests; no second launch API.
            need(db.execute('SELECT 1 FROM policy_actions WHERE id=?', (ident,)).fetchone() is None)
            for _, text in db.execute('SELECT id,record FROM policy_actions'):
                need(json.loads(text).get('token') != token)
            frozen = {'parentId':action_id,'phase':phase,'parentBytes':parent_text,
                      'baselineBytes':baseline_text,'captureBytes':capture_text,
                      'admissionRef':deepcopy(admission_ref),'token':token,'createdAt':now,'deadline':deadline}
            row = {'id':ident,'kind':'policy_stage_traffic','version':1,**frozen,
                   'fingerprint':digest(frozen),'state':'stage_intent','rawReceipt':None,
                   'dispatchAllowed':False,'cleanupVerified':False,'effectVerified':False,'restorationVerified':False}
            validate_record(row)
            db.execute('CREATE TABLE IF NOT EXISTS '+TABLE+' (stage_id TEXT PRIMARY KEY,binding_sha TEXT NOT NULL,raw_sha TEXT NOT NULL,raw_json TEXT NOT NULL)')
            db.execute('INSERT INTO policy_actions VALUES (?,?)', (ident,canonical(row)))
            return deepcopy(row)

    def read(self, identifier):
        with self._transaction() as (db, _):
            return deepcopy(self._read(db, identifier))

    def append_unverified_raw(self, identifier, *, token, raw, observed_at):
        """Append once for custody, NOT acceptance or a producer-authentication API."""
        now = self.clock()
        need(finite(now) and finite(observed_at) and 0 <= now-observed_at < 15 and type(raw) is dict)
        text = canonical({'observedAt':observed_at,'raw':raw})
        need(len(text.encode()) <= 2*1024*1024)
        with self._transaction() as (db, _):
            row = self._read(db, identifier)
            need(row['state'] in ('stage_intent','stage_unknown') and row['token'] == token
                 and row['createdAt'] <= observed_at <= now < row['deadline'] and row['rawReceipt'] is None)
            ref = {'bindingSha256':row['fingerprint'],'sha256':hashlib.sha256(text.encode()).hexdigest()}
            db.execute('INSERT INTO '+TABLE+' VALUES (?,?,?,?)', (identifier,row['fingerprint'],ref['sha256'],text))
            row['rawReceipt'] = ref
            validate_record(row)
            self.journal._capture_save(db,row)
            return deepcopy(ref)

    def mark_unknown(self, identifier, reason):
        need(type(reason) is str and reason in ('producer_missing','observation_unavailable','transport_unknown'))
        with self._transaction() as (db, _):
            row = self._read(db,identifier)
            need(row['state'] == 'stage_intent')
            now=self.clock();need(finite(now) and now>=row['createdAt'])
            row.update(state='stage_unknown',failure={'reason':reason,'observedAt':now})
            validate_record(row)
            self.journal._capture_save(db,row)
            return deepcopy(row)
