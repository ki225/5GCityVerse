"""Official PCF N5 AF actions. No SMF callbacks, policy DB writes or rate PATCH.

The journal is a safety reservation, not evidence of kernel installation/effect.
Transport errors are deliberately not retried: N5 has no proven idempotency key.
"""
from __future__ import annotations

import hashlib
import ipaddress
import json
import re
import sqlite3
import time
import math
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit, urljoin
from urllib.request import Request, build_opener, HTTPRedirectHandler


class PolicyBlocked(RuntimeError):
    pass


BIDIRECTIONAL_PROFILE = {"profileId": "audio-1mbps-embb-bidir10s-v2", "mediaType": "AUDIO",
                         "uplinkMbps": 1, "downlinkMbps": 1,
                         "receiverIp": "172.22.61.20", "receiverPorts": {"ul": 5201, "dl": 5203}}

# Exact reviewed148 recovery only. Not a general legacy released-row validator.
OPERATOR_OWNER = Path('D:/projects/5GCityVerse/.cache/kubeadm-lab/policy-native-gate-reassociated/policy-actions.sqlite')
OPERATOR_FOREIGN = {
    (OPERATOR_OWNER,'native-capability-g12-test'):'51f6d5f86e7012cb36a4940f5cf660df0152332ecde4902fa033d99daca90e11',
    (OPERATOR_OWNER,'maintenance-baseline-arm146'):'fc29824e58ed45cdaa8f5df066f884cff7e32c2841017861956a27103472dad3',
    (OPERATOR_OWNER.parent.parent/'policy-native-gate-lost-post/actions.sqlite','lost-post-g14-test'):'5889e09dbba26561c6290acf510fc48d899b84a8475cc9442a976a56a91cbffb',
    (OPERATOR_OWNER.parent.parent/'policy-native-gate-lost-post-h2c/actions.sqlite','lost-post-g16-test'):'5b29927f98e86398b598a7a549271bc2c20fad362d7977262dea0ff81dba4131',
}
OPERATOR_ORIGINAL_SHA = (
    '7bdb6b761a29e1a867f49e0beb9ad237f1810ff534e0404be812e07c61c1de8a',
    '99188049ee2e7197edfb760550cb6d40a92e906c14b840f33e96dd3260ecb69e')


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


class PolicyJournal:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("CREATE TABLE IF NOT EXISTS policy_actions (id TEXT PRIMARY KEY, record TEXT NOT NULL)")

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def get(self, action_id):
        with self.connect() as db:
            row = db.execute("SELECT record FROM policy_actions WHERE id=?", (action_id,)).fetchone()
        if not row:
            raise PolicyBlocked("Unknown owned action")
        return json.loads(row[0])

    def unresolved(self):
        with self.connect() as db:
            records = [json.loads(row[0]) for row in db.execute("SELECT record FROM policy_actions")]
        return [r for r in records if r["state"] not in {"rejected", "released", "guard_rejected"}]

    def public(self, action_id):
        record = self.get(action_id)
        return {key: record[key] for key in ("id", "roundId", "binding", "profile", "fingerprint", "state", "createdAt", "uri", "httpStatus", "callbackBound", "reason", "recovery", "releasedAt", "callbackRecoveryPassed", "originalFaultOutcome", "operatorReleased") if key in record}

    @staticmethod
    def _operator_decode(text):
        from backend.onprem.policy.operator_physical import need
        need(type(text) is str and len(text.encode('utf-8'))<=4*1024*1024)
        def pairs(rows):
            value={}
            for key,item in rows:need(key not in value);value[key]=item
            return value
        return json.loads(text,object_pairs_hook=pairs,parse_constant=lambda _:need(False))

    @staticmethod
    def _operator_schema(db,*,owner):
        from backend.onprem.policy.operator_physical import need,exact
        wanted={'policy_actions':[('id','TEXT',0,None,1),('record','TEXT',1,None,0)]}
        if owner:wanted['commissioning_traffic_raw']=[('traffic_id','TEXT',0,None,1),
            ('binding_sha','TEXT',1,None,0),('raw_sha','TEXT',1,None,0),('raw_json','TEXT',1,None,0)]
        objects=db.execute('SELECT type,name,tbl_name,sql FROM sqlite_master').fetchall()
        allowed={('table',k,k) for k in wanted}|{('index','sqlite_autoindex_'+k+'_1',k) for k in wanted}
        need(len(objects)==len(allowed) and {(r[0],r[1],r[2]) for r in objects}==allowed)
        for name,columns in wanted.items():
            rows=db.execute('PRAGMA table_xinfo('+name+')').fetchall()
            exact([(r[1],r[2],r[3],r[4],r[5]) for r in rows],columns)
            need(all(r[0]==i and r[6]==0 for i,r in enumerate(rows)))
            index='sqlite_autoindex_'+name+'_1'
            exact(db.execute('PRAGMA index_list('+name+')').fetchall(),[(0,index,1,'pk',0)])
            exact(db.execute('PRAGMA index_info('+index+')').fetchall(),[(0,0,columns[0][0])])
            sql=next(r[3] for r in objects if r[0]=='table' and r[1]==name)
            expected='CREATE TABLE '+name+' ('+','.join(k+' TEXT'+(' PRIMARY KEY' if pk else '')+
                (' NOT NULL' if required else '') for k,_,required,_,pk in columns)+')'
            need(''.join(sql.split()).lower()==''.join(expected.split()).lower())
        if owner:need(db.execute('SELECT 1 FROM commissioning_traffic_raw LIMIT 1').fetchone() is None)

    @staticmethod
    def _operator_inventory(db,databases):
        from backend.onprem.policy.operator_physical import ACTION,need
        expected={(str(path.resolve()),ident):sha for (path,ident),sha in OPERATOR_FOREIGN.items()}
        paths={p for p,_ in expected};paths.add(str(OPERATOR_OWNER.resolve()))
        seen=set();foreign=set();owned={}
        for connection in databases:
            path=str(Path(connection.execute('PRAGMA database_list').fetchone()[2]).resolve())
            need(path in paths and path not in seen);seen.add(path)
            is_owner=path==str(OPERATOR_OWNER.resolve());need((connection is db)==is_owner)
            PolicyJournal._operator_schema(connection,owner=is_owner)
            for ident,text in connection.execute('SELECT id,record FROM policy_actions'):
                row=PolicyJournal._operator_decode(text);need(type(row) is dict and row.get('id')==ident)
                if is_owner and ident in (ACTION,'traffic:'+ACTION):owned[ident]=text;continue
                key=(path,ident);need(key in expected and key not in foreign);foreign.add(key)
                need(hashlib.sha256(text.encode()).hexdigest()==expected[key]
                     and row.get('kind') is None and row.get('state')=='released')
        need(seen==paths and foreign==set(expected) and set(owned)=={ACTION,'traffic:'+ACTION})
        return owned[ACTION],owned['traffic:'+ACTION]

    @staticmethod
    def _operator_originals(parent_text,traffic_text):
        from backend.onprem.policy.operator_physical import ACTION,ROUND,TOKEN,PARENT,TRAFFIC,need,exact,digest
        from backend.onprem.scenarios.commissioning_traffic_journal import IMMUTABLE,FENCE
        texts=(parent_text,traffic_text)
        need(tuple(hashlib.sha256(t.encode()).hexdigest() for t in texts)==OPERATOR_ORIGINAL_SHA)
        parent,traffic=map(PolicyJournal._operator_decode,texts)
        need(set(parent)=={'baseline','binding','commissioningOnly','createdAt','fingerprint','id',
            'maintenanceArm','maintenanceBaselineArm','profile','reason','request','roundId','snapshot','state','updatedAt','uri'})
        need(set(traffic)=={'binding','checkpoints','claimedAt','cleanupVerified','createdAt','deadline',
            'executionPins','fingerprint','id','jobs','kind','parentFence','parentId','rawReceipt','reason','roundId',
            'state','token','unknownAt'})
        exact([parent['id'],parent['roundId'],parent['binding']['generation'],parent['state'],parent['uri'],
               parent['commissioningOnly'],parent['maintenanceBaselineArm'],parent['fingerprint']],
              [ACTION,ROUND,174,'guard_rejected',None,True,True,PARENT])
        exact(parent['profile'],BIDIRECTIONAL_PROFILE)
        exact(parent['maintenanceArm'],dict.fromkeys(('armed','captureClosed','effectVerified','completeCapabilityPassed'),False))
        exact(parent['reason'],'Maintenance baseline/arm only; N5 never dispatched')
        exact(parent['fingerprint'],digest({k:parent[k] for k in ('roundId','binding','profile','baseline','snapshot','request')}))
        exact([traffic['id'],traffic['parentId'],traffic['roundId'],traffic['kind'],traffic['state'],traffic['token'],
               traffic['fingerprint'],traffic['rawReceipt'],traffic['checkpoints'],traffic['cleanupVerified'],traffic['reason']],
              ['traffic:'+ACTION,ACTION,ROUND,'commissioning_traffic','traffic_unknown',TOKEN,TRAFFIC,None,[],False,'worker_unknown'])
        exact(traffic['fingerprint'],digest({k:traffic[k] for k in IMMUTABLE}))
        exact(traffic['parentFence'],{k:parent[k] for k in FENCE})
        return parent,traffic

    @staticmethod
    def validate_operator_pair(parent,traffic):
        """Stored-time exact pair validation; no OS fence or current absence claim."""
        from backend.onprem.policy.operator_physical import need,exact,finite,validate_historical_physical,digest
        from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal
        closure=parent.get('operatorClosure');need(type(closure) is dict)
        exact(closure,traffic.get('operatorClosure'))
        need(set(closure)=={'source','operationId','planSha256','originalParent','originalTraffic',
            'originalParentSha256','originalTrafficSha256','releasedAt','physical',
            'historicalDispatch','workersJoinedClaimed','measurementAccepted','baselineVerified',
            'effectVerified','policyRestorationClaimed','capabilityEnabled'})
        exact(closure['source'],'operator-parent-traffic-aborted/v1')
        exact(closure['operationId'],'operator-abort-maintenance-baseline-arm148')
        for key in ('workersJoinedClaimed','measurementAccepted','baselineVerified','effectVerified','policyRestorationClaimed','capabilityEnabled'):
            need(closure[key] is False)
        exact(closure['historicalDispatch'],'unknown')
        old_parent,old_traffic=PolicyJournal._operator_originals(closure['originalParent'],closure['originalTraffic'])
        exact([closure['originalParentSha256'],closure['originalTrafficSha256']],list(OPERATOR_ORIGINAL_SHA))
        released=closure['releasedAt'];need(finite(released))
        exact(parent,{**old_parent,'state':'released','releasedAt':released,'operatorReleased':True,'operatorClosure':closure})
        exact(traffic,{**old_traffic,'state':'released','releasedAt':released,'cleanupVerified':True,
                       'operatorReleased':True,'operatorClosure':closure})
        CommissioningTrafficJournal._released_binding(traffic,parent)
        scope,data=validate_historical_physical(closure['physical'],released_at=released)
        exact(closure['planSha256'],scope.plan_sha256)
        exact(scope.jobs_sha256,digest(traffic['jobs']))
        need(old_traffic['unknownAt']<=data['handoff']['exit']['reapedAt']<=released)
        for recorded in traffic['executionPins']:
            pin=data['pins'][recorded['pod']]
            exact([recorded['podUid'],recorded['container'],recorded['containerID'],recorded['restartCount']],
                  [pin['podUid'],pin['container'],pin['containerId'],pin['restartCount']])
            need(recorded['imageID'].split('@')[-1]==pin['image'].split('@')[-1])
        return {'historicalOnly':True,'planSha256':scope.plan_sha256,'releasedAt':released}

    @staticmethod
    def _validate_current_no_dispatch(traffic, proof):
        """Ownership observation only; never remote process/socket absence."""
        from backend.onprem.scenarios.commissioning_traffic_journal import need, digest, finite
        need(type(proof) is dict and set(proof)=={'source','actionId','token','trafficFingerprint',
            'lifecycleSha256','closureSha256','observedAt','remoteAbsenceClaimed',
            'workersJoinedClaimed','measurementAccepted'})
        need(proof['source']=='same-owner-current-no-dispatch/v1'
            and proof['actionId']==traffic['parentId'] and proof['token']==traffic['token']
            and proof['trafficFingerprint']==traffic['fingerprint']
            and proof['lifecycleSha256']==digest(traffic['operationLifecycle'])
            and proof['closureSha256']==digest(traffic['noDispatchClosure'])
            and finite(proof['observedAt']) and traffic['releasedAt']<=proof['observedAt'])
        need(all(proof[k] is False for k in ('remoteAbsenceClaimed','workersJoinedClaimed','measurementAccepted')))

    @staticmethod
    def validate_failed_no_dispatch_pair(parent, traffic):
        """Pure stored-time validation. Caller must also fence ALL child rows."""
        from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal as J, need, digest, finite
        J._no_dispatch_parent(parent)
        need(parent['state']=='released' and finite(parent.get('releasedAt')))
        need(parent['fingerprint']==digest({k:parent[k] for k in ('roundId','binding','profile','baseline','snapshot','request')}))
        arm=dict.fromkeys(('armed','captureClosed','effectVerified','completeCapabilityPassed'),False)
        need(canonical(parent.get('maintenanceArm'))==canonical(arm))
        failure=parent.get('maintenanceFailure')
        need(type(failure) is dict and set(failure)=={'source','actionId','roundId','generation',
            'parentFingerprint','endedAt','errorType','outcome','n5Dispatched','childReservations'})
        need(failure['source']=='maintenance-operation-ended/v1' and failure['actionId']==parent['id']
            and failure['roundId']==parent['roundId'] and type(failure['generation']) is int
            and canonical(failure['generation'])==canonical(parent['binding']['generation'])
            and failure['parentFingerprint']==parent['fingerprint'] and finite(failure['endedAt'])
            and failure['outcome']=='failed' and failure['n5Dispatched'] is False
            and type(failure['errorType']) is str and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,79}',failure['errorType']) is not None
            and canonical(failure['childReservations'])==canonical({'traffic':traffic['fingerprint'],'capture':None}))
        J.validate_released(traffic,parent)
        need(finite(parent['createdAt']) and parent['createdAt']<=traffic['noDispatchClosure']['returnedAt']
             <=failure['endedAt']<=traffic['releasedAt']<=parent['releasedAt'])
        closure=parent.get('maintenanceClosure')
        need(type(closure) is dict and set(closure)=={'source','originalState','originalReason','outcome',
            'n5Dispatched','baselineVerified','effectVerified','policyRestorationClaimed','originalMaintenanceArm',
            'failureSha256','trafficNotReserved','captureNotReserved','currentTrafficNoDispatch','currentCaptureAbsence'})
        need(closure['source']=='maintenance-failed-no-n5-closed/v1' and closure['originalState']=='guard_rejected'
             and closure['originalReason']==parent['reason'] and closure['outcome']=='failed'
             and canonical(closure['originalMaintenanceArm'])==canonical(arm)
             and closure['failureSha256']==digest(failure) and closure['trafficNotReserved'] is False
             and closure['captureNotReserved'] is True and closure['currentCaptureAbsence'] is None)
        need(all(closure[k] is False for k in ('n5Dispatched','baselineVerified','effectVerified','policyRestorationClaimed')))
        PolicyJournal._validate_current_no_dispatch(traffic,closure['currentTrafficNoDispatch'])
        need(0<=parent['releasedAt']-closure['currentTrafficNoDispatch']['observedAt']<15)
        return {'historicalOnly':True,'releasedAt':parent['releasedAt']}

    def reserve(self, record):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT record FROM policy_actions WHERE id=?", (record["id"],)).fetchone()
            if row:
                previous = json.loads(row[0])
                if previous["fingerprint"] != record["fingerprint"]:
                    raise PolicyBlocked("Action ID reused with different intent")
                return previous, False
            existing = [json.loads(row[0]) for row in db.execute("SELECT record FROM policy_actions")]
            if any(r.get("kind") == "capture_ownership" and r["state"] != "released" for r in existing):
                raise PolicyBlocked("Capture ownership blocks new creates")
            if any(r["state"] in {"create_inflight", "outcome_unknown", "delete_inflight", "delete_unknown", "termination_correlated"} for r in existing):
                raise PolicyBlocked("Uncertain or in-flight policy blocks all new creates")
            if any(r["state"] not in {"rejected", "released", "guard_rejected"} and
                   (r["roundId"] != record["roundId"] or r["binding"]["supi"] == record["binding"]["supi"])
                   for r in existing):
                raise PolicyBlocked("Prior round or overlapping UE policy remains owned")
            db.execute("INSERT INTO policy_actions VALUES (?,?)", (record["id"], canonical(record)))
        return record, True

    def transition(self, action_id, expected, state, **fields):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT record FROM policy_actions WHERE id=?", (action_id,)).fetchone()
            if not row:
                raise PolicyBlocked("Unknown owned action")
            record = json.loads(row[0])
            if record.get("kind") == "capture_ownership":
                raise PolicyBlocked("Capture requires typed ownership transitions")
            if record["state"] not in expected:
                raise PolicyBlocked("Policy action state changed")
            record.update(fields, state=state, updatedAt=time.time())
            db.execute("UPDATE policy_actions SET record=? WHERE id=?", (canonical(record), action_id))
        return record

    @contextmanager
    def _capture_transaction(self, inventory, timeout=2):
        """Serialize reservations, NOT legacy writers' later remote operations."""
        connections = []
        try:
            if type(timeout) not in (int, float) or not 0 < timeout <= 5:
                raise PolicyBlocked("Invalid capture lock bound")
            manifest = Path(inventory)
            original = manifest.read_bytes()
            data = json.loads(original)
            names = data.get("journals")
            if data.get("version") != 1 or not isinstance(names, list) or not names:
                raise PolicyBlocked("Mandatory capture inventory missing")
            if any(not isinstance(p, str) or not Path(p).is_absolute() for p in names):
                raise PolicyBlocked("Invalid capture inventory path")
            paths = sorted((Path(p).resolve() for p in names), key=lambda p: str(p).casefold())
            if len(set(paths)) != len(paths) or self.path.resolve() not in paths:
                raise PolicyBlocked("Capture journal not uniquely registered")
            deadline = time.monotonic() + timeout
            owner = None
            for path in paths:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise PolicyBlocked("Capture inventory lock timed out")
                db = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=remaining)
                connections.append(db)
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
                db.execute("SELECT id,record FROM policy_actions LIMIT 1")
                if path == self.path.resolve():
                    owner = db
            if manifest.read_bytes() != original:
                raise PolicyBlocked("Capture inventory changed")
            yield owner, connections
            if manifest.read_bytes() != original:
                raise PolicyBlocked("Capture inventory changed")
            owner.commit()  # Only this database is written; all others are locks.
        except (OSError, ValueError, TypeError, sqlite3.Error) as error:
            raise PolicyBlocked("Capture inventory transaction unavailable") from error
        finally:
            for db in reversed(connections):
                db.rollback()
                db.close()

    @staticmethod
    def _capture_read(db, capture_id):
        row = db.execute("SELECT record FROM policy_actions WHERE id=?", (capture_id,)).fetchone()
        if not row:
            raise PolicyBlocked("Unknown capture ownership")
        value = json.loads(row[0])
        if value.get("kind") != "capture_ownership":
            raise PolicyBlocked("Not capture ownership")
        return value

    @staticmethod
    def _capture_save(db, value):
        db.execute("UPDATE policy_actions SET record=? WHERE id=?", (canonical(value), value["id"]))

    @staticmethod
    def _capture_parent_fence(parent, intent):
        """Bind capture to the reserved policy decision, not just its round."""
        binding, snapshot = parent.get("binding", {}), parent.get("snapshot", {})
        target = intent.get("target", {})
        if (not all(isinstance(item, dict) for item in (binding, snapshot, target))
                or parent.get("id") != intent["actionId"] or parent.get("state") != "create_inflight"
                or parent.get("roundId") != intent["roundId"]
                or type(binding.get("generation")) is not int or binding["generation"] != intent["generation"]
                or any(binding.get(k) != target.get(v) or binding.get(k) is None for k, v in
                       (("supi", "supi"), ("ip", "ip"), ("podUid", "uePodUid"),
                        ("tun", "tun"), ("smContextRef", "smContextRef")))
                or any(type(snapshot.get(k)) is not int or snapshot[k] != intent[v] for k, v in
                       (("generation", "generation"), ("policyRevision", "sourcePolicyRevision"),
                        ("sequence", "sourceSequence")))
                or not isinstance(parent.get("fingerprint"), str)):
            raise PolicyBlocked("Capture parent identity or decision changed")
        # Full baseline/profile are frozen too; full native target/control/PFCP
        # provenance is validated by the trusted producer before reservation.
        return deepcopy({k: parent.get(k) for k in
                         ("fingerprint", "roundId", "binding", "snapshot", "baseline", "profile")})

    def reserve_capture(self, inventory, action_id, intent, envelope_digest, worker_image, *, now, timeout=2):
        """Trusted producer supplies validated signed intent; this is not authentication."""
        required = {"actionId", "roundId", "generation", "sourcePolicyRevision", "targetPolicyRevision",
                    "sourceSequence", "target", "upfPodUid", "upfEpoch", "expiresAt", "profileId"}
        if (not isinstance(intent, dict) or not required <= intent.keys() or intent["actionId"] != action_id
                or not re.fullmatch(r"[0-9a-f]{64}", envelope_digest or "")
                or not isinstance(worker_image, str) or not re.fullmatch(r"[^\s]+@sha256:[0-9a-f]{64}", worker_image)
                or type(now) not in (int, float) or not math.isfinite(now)
                or type(intent["expiresAt"]) not in (int, float) or not math.isfinite(intent["expiresAt"])
                or not now < intent["expiresAt"] <= now + 60):
            raise PolicyBlocked("Invalid capture reservation")
        for key in ("generation", "sourcePolicyRevision", "targetPolicyRevision", "sourceSequence"):
            if type(intent[key]) is not int or intent[key] < 0:
                raise PolicyBlocked("Invalid capture revision")
        if intent["targetPolicyRevision"] != intent["sourcePolicyRevision"] + 1:
            raise PolicyBlocked("Invalid capture revision step")
        capture_id = "capture:" + action_id
        immutable = deepcopy({"intent": intent, "envelopeDigest": envelope_digest, "workerImage": worker_image})
        intent = immutable["intent"]
        fingerprint = hashlib.sha256(canonical(immutable).encode()).hexdigest()
        with self._capture_transaction(inventory, timeout) as (db, all_dbs):
            row = db.execute("SELECT record FROM policy_actions WHERE id=?", (capture_id,)).fetchone()
            if row:
                prior = json.loads(row[0])
                if prior.get("kind") != "capture_ownership" or prior.get("fingerprint") != fingerprint:
                    raise PolicyBlocked("Conflicting capture intent")
                return prior, False
            parent = db.execute("SELECT record FROM policy_actions WHERE id=?", (action_id,)).fetchone()
            parent = json.loads(parent[0]) if parent else {}
            parent_fence = self._capture_parent_fence(parent, intent)
            for other in all_dbs:
                for identifier, raw in other.execute("SELECT id,record FROM policy_actions"):
                    record = json.loads(raw)
                    if record.get("id") != identifier:
                        raise PolicyBlocked("Malformed capture inventory record")
                    if record.get("state") not in {"released", "rejected", "guard_rejected"}:
                        if other is not db or identifier != action_id:
                            raise PolicyBlocked("Foreign ownership blocks capture")
            value = {"id": capture_id, "kind": "capture_ownership", "policyActionId": action_id,
                     "roundId": intent["roundId"], "binding": parent["binding"], "fingerprint": fingerprint,
                     **immutable, "parentFence": parent_fence,
                     "state": "capture_reserved", "createdAt": now, "checkpoints": []}
            db.execute("INSERT INTO policy_actions VALUES (?,?)", (capture_id, canonical(value)))
        return value, True

    def claim_capture(self, inventory, capture_id, *, now):
        if type(now) not in (int, float) or not math.isfinite(now):
            raise PolicyBlocked("Invalid capture clock")
        with self._capture_transaction(inventory) as (db, all_dbs):
            value = self._capture_read(db, capture_id)
            launch = value["state"] == "capture_reserved" and value["createdAt"] <= now < value["intent"]["expiresAt"]
            if value["state"] == "capture_reserved":
                parent = db.execute("SELECT record FROM policy_actions WHERE id=?", (value["policyActionId"],)).fetchone()
                try:
                    current_fence = self._capture_parent_fence(json.loads(parent[0]) if parent else {}, value["intent"])
                    launch = launch and canonical(current_fence) == canonical(value.get("parentFence"))
                except (PolicyBlocked, ValueError, KeyError, TypeError):
                    launch = False
                # Legacy writers can reserve another database after our first
                # reservation. Recheck under all inventory locks at launch.
                for other in all_dbs:
                    for identifier, raw in other.execute('SELECT id,record FROM policy_actions'):
                        try:
                            record = json.loads(raw)
                            valid = isinstance(record, dict) and record.get('id') == identifier
                            allowed = other is db and identifier in {capture_id, value['policyActionId']}
                            if not valid or (record.get('state') not in {'released', 'rejected', 'guard_rejected'} and not allowed):
                                launch = False
                        except (ValueError, TypeError):
                            launch = False
                value.update(state="capture_claimed" if launch else "capture_unknown", claimedAt=now)
                if not launch:
                    value["uncertaintyAt"] = max(now, value["createdAt"])
                self._capture_save(db, value)
        return value, launch

    def checkpoint_capture(self, inventory, capture_id, frame, *, now):
        if type(now) not in (int, float) or not math.isfinite(now) or len(canonical(frame)) > 8 * 1024 * 1024:
            raise PolicyBlocked("Invalid capture checkpoint bound")
        transitions = {"ready": ("capture_claimed", "capture_ready"),
                       "pfcp_accepted": ("capture_ready", "capture_pfcp_accepted"),
                       "sealed": ("capture_pfcp_accepted", "capture_sealed")}
        conflict = False
        with self._capture_transaction(inventory) as (db, _):
            value = self._capture_read(db, capture_id)
            if (not isinstance(frame, dict) or frame.get("schema") != "cityverse.capture-worker/v1"
                    or frame.get("actionId") != value["policyActionId"]
                    or frame.get("token") != value["envelopeDigest"] or frame.get("policyEffectClaimed") is not False
                    or type(frame.get("sequence")) is not int or frame["sequence"] < 1):
                raise PolicyBlocked("Capture frame ownership mismatch")
            previous = value["checkpoints"]
            if frame["sequence"] <= len(previous):
                if previous[frame["sequence"] - 1]["frame"] != frame:
                    latest = max([value['createdAt'], value.get('claimedAt', value['createdAt']),
                                  value.get('uncertaintyAt', value['createdAt'])]
                                 + [p['receivedAt'] for p in previous])
                    value.update(state='capture_unknown', uncertaintyAt=max(now, latest),
                                 uncertaintyCode='capture.checkpoint_conflict')
                    self._capture_save(db, value)
                    conflict = True
                else:
                    return value
            if conflict:
                # Exit the transaction normally to durably quarantine first.
                # The bounded error is raised only after its commit below.
                pass
            else:
                self._checkpoint_capture_new(db, value, frame, now, transitions)
        if conflict:
            raise PolicyBlocked("Conflicting capture frame replay")
        return value

    def _checkpoint_capture_new(self, db, value, frame, now, transitions):
        previous = value['checkpoints']
        expected, next_state = transitions.get(frame.get("type"), (None, None))
        if frame.get("type") == "failed" and value["state"] in {
                "capture_claimed", "capture_ready", "capture_pfcp_accepted", "capture_sealed"}:
            expected, next_state = value["state"], "capture_unknown"
        if (frame["sequence"] != len(previous) + 1 or value["state"] != expected
                or now > value["intent"]["expiresAt"]
                or now < (previous[-1]["receivedAt"] if previous else value.get("claimedAt", now))):
            raise PolicyBlocked("Capture checkpoint order or expiry")
        if frame["type"] == "ready":
            process = frame.get("process", {})
            if (type(process.get("pid")) is not int or process["pid"] <= 0
                    or type(process.get("startTicks")) is not int or process["startTicks"] <= 0
                    or not isinstance(process.get("bootId"), str) or not process["bootId"]):
                raise PolicyBlocked("Capture process identity missing")
            value["process"] = process
        previous.append({"receivedAt": now, "frame": frame})
        value["state"] = next_state
        if next_state == "capture_unknown":
            value["uncertaintyAt"] = now
        self._capture_save(db, value)

    def mark_capture_unknown(self, inventory, capture_id, *, now):
        if type(now) not in (int, float) or not math.isfinite(now):
            raise PolicyBlocked("Invalid capture clock")
        with self._capture_transaction(inventory) as (db, _):
            value = self._capture_read(db, capture_id)
            if value["state"] != "released":
                latest = max([value["createdAt"], value.get("claimedAt", value["createdAt"]),
                              value.get("uncertaintyAt", value["createdAt"])]
                             + [p["receivedAt"] for p in value["checkpoints"]])
                if now < latest:
                    raise PolicyBlocked("Capture uncertainty clock regressed")
                value.update(state="capture_unknown", disconnectedAt=now, uncertaintyAt=now)
                self._capture_save(db, value)
        return value

    def bind_capture_execution(self, inventory, capture_id, fence, *, now):
        """Trusted Kubernetes fence, durable BEFORE claim/exec. Never replace it."""
        if (not isinstance(fence, dict) or set(fence) != {'podUid', 'containerID', 'image', 'observedAt'}
                or not isinstance(fence['containerID'], str) or not fence['containerID']
                or type(now) not in (int, float) or not math.isfinite(now)
                or type(fence['observedAt']) not in (int, float)
                or not 0 <= now - fence['observedAt'] <= 15):
            raise PolicyBlocked('Invalid capture execution fence')
        with self._capture_transaction(inventory) as (db, _):
            value = self._capture_read(db, capture_id)
            if fence['podUid'] != value['intent']['upfPodUid'] or fence['image'] != value['workerImage']:
                raise PolicyBlocked('Capture execution identity mismatch')
            previous = value.get('executionFence')
            if previous:
                if any(previous[k] != fence[k] for k in ('podUid', 'containerID', 'image')):
                    raise PolicyBlocked('Capture execution fence changed')
                return value
            if value['state'] != 'capture_reserved' or not value['createdAt'] <= now < value['intent']['expiresAt']:
                raise PolicyBlocked('Capture fence must precede claim')
            value['executionFence'] = deepcopy(fence)
            self._capture_save(db, value)
        return value

    def attest_capture_process(self, inventory, capture_id, status, fence, *, now):
        """Trusted fixed status reader; NOT a worker ready frame or effect proof."""
        if type(now) not in (int, float) or not math.isfinite(now):
            raise PolicyBlocked('Invalid capture attestation time')
        with self._capture_transaction(inventory) as (db, _):
            value = self._capture_read(db, capture_id)
            expected = value.get('executionFence')
            process = status.get('process', {}) if isinstance(status, dict) else {}
            if (not expected or not isinstance(fence, dict)
                    or any(fence.get(k) != expected[k] for k in ('podUid', 'containerID', 'image'))
                    or type(fence.get('observedAt')) not in (int, float) or not 0 <= now-fence['observedAt'] <= 15
                    or not isinstance(status, dict) or set(status) != {'schema', 'actionId', 'roundId', 'token',
                        'intentSha256', 'process', 'state', 'observedAt', 'policyEffectClaimed'}
                    or status['schema'] != 'cityverse.capture-status/v1'
                    or status['actionId'] != value['policyActionId'] or status['roundId'] != value['roundId']
                    or status['token'] != value['envelopeDigest']
                    or status['intentSha256'] != hashlib.sha256(canonical(value['intent']).encode()).hexdigest()
                    or status['policyEffectClaimed'] is not False or status['state'] not in {'claimed', 'sealed', 'unknown'}
                    or type(status['observedAt']) not in (int, float) or not 0 <= now-status['observedAt'] <= 15
                    or status['observedAt'] < value.get('claimedAt', now)
                    or not isinstance(process, dict) or set(process) != {'pid', 'startTicks', 'bootId'}
                    or type(process['pid']) is not int or process['pid'] <= 0
                    or type(process['startTicks']) is not int or process['startTicks'] <= 0
                    or not isinstance(process['bootId'], str) or not value['intent']['upfEpoch'].startswith(process['bootId'] + ':')
                    or value['state'] in {'capture_reserved', 'released'}
                    or (value.get('process') is not None and value['process'] != process)):
                raise PolicyBlocked('Capture status ownership or process mismatch')
            originals = value.setdefault('processStatuses', [])
            identity = {k: v for k, v in status.items() if k != 'observedAt'}
            if not any({k: v for k, v in previous.items() if k != 'observedAt'} == identity for previous in originals):
                if len(originals) >= 16:
                    raise PolicyBlocked('Capture status audit bound exceeded')
                originals.append(deepcopy(status))
            value['process'] = deepcopy(process)
            self._capture_save(db, value)
        return value

    def close_capture(self, inventory, capture_id, proof, *, now):
        """Trusted exact-process observer proof, never a worker ACK or timeout alone."""
        if type(now) not in (int, float) or not math.isfinite(now):
            raise PolicyBlocked("Invalid capture clock")
        with self._capture_transaction(inventory) as (db, _):
            value = self._capture_read(db, capture_id)
            if value["state"] == "released":
                if value.get("closureProof") != proof:
                    raise PolicyBlocked("Capture closure proof changed")
                return value
            intent = value["intent"]
            if value.get('executionFence'):
                latest_uncertainty = max(value.get('uncertaintyAt', value['createdAt']),
                                         value.get('disconnectedAt', value['createdAt']))
                if (not isinstance(proof, dict) or proof.get('executionFence') != value['executionFence']
                        or type(proof.get('observedAt')) not in (int, float)
                        or not proof['observedAt'] > latest_uncertainty
                        or type(proof.get('evidenceValidity')) is not bool
                        or proof.get('evidenceReason') not in {'clean_complete_capture', 'capture_protocol_unknown',
                                                             'capture_cancelled', 'capture_restart_unknown'}
                        or (proof['evidenceValidity'] is True and
                            (value['state'] != 'capture_sealed' or proof['evidenceReason'] != 'clean_complete_capture'))
                        or (proof['evidenceValidity'] is False and proof['evidenceReason'] == 'clean_complete_capture')):
                    raise PolicyBlocked('Capture physical closure lacks separate evidence classification')
            if (not isinstance(proof, dict) or proof.get("token") != value["envelopeDigest"]
                    or proof.get("actionId") != value["policyActionId"]
                    or proof.get("upfPodUid") != intent["upfPodUid"] or proof.get("epoch") != intent["upfEpoch"]
                    or not value.get("process") or proof.get("process") != value["process"]
                    or proof.get("processAbsent") is not True or proof.get("socketsClosed") is not True
                    or type(proof.get("observedAt")) not in (int, float)
                    or not 0 <= now - proof["observedAt"] <= 15
                    or proof["observedAt"] < max([value.get("claimedAt", value["createdAt"]),
                                                  value.get("uncertaintyAt", value["createdAt"]),
                                                  value.get("disconnectedAt", value["createdAt"])]
                                                 + [p["receivedAt"] for p in value["checkpoints"]])):
                raise PolicyBlocked("Capture closure identity or freshness missing")
            value.update(state="released", closureProof=proof, releasedAt=now)
            if 'evidenceValidity' in proof:
                value.update(evidenceValidity=proof['evidenceValidity'], evidenceReason=proof['evidenceReason'])
            self._capture_save(db, value)
        return value


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def http_request(method, url, body, token):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    request = Request(url, data=None if body is None else canonical(body).encode(), headers=headers, method=method)
    try:
        with build_opener(_NoRedirect()).open(request, timeout=10) as response:
            return response.status, dict(response.headers), response.read(1024 * 1024)
    except HTTPError as error:
        return error.code, dict(error.headers), error.read(65536)  # Caller never persists remote errors.


class OfficialN5Adapter:
    def __init__(self, journal, pcf_base, callback_url, *, token="", oauth_required=False,
                 transport=http_request, capability_enabled=False, clock=time.time, trusted_receivers=None,
                 callback_registrar=None, resource_base=None, commissioning_enabled=False):
        self.journal, self.transport, self.clock = journal, transport, clock
        self.base = pcf_base.rstrip("/")
        self.resource_base = (resource_base or pcf_base).rstrip("/")
        self.callback = callback_url
        for value in (self.base, self.resource_base, self.callback):
            parsed = urlsplit(value)
            if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
                raise PolicyBlocked("Trusted fixed service URLs required")
        if not all(v.endswith("/npcf-policyauthorization/v1") for v in (self.base, self.resource_base)):
            raise PolicyBlocked("Only official N5 base path is supported")
        if oauth_required and not token:
            raise PolicyBlocked("Deployment requires OAuth bearer token")
        if "\n" in token or "\r" in token:
            raise PolicyBlocked("Invalid token")
        self.token = token
        self.enabled = capability_enabled
        # Separate explicit maintenance commissioning opt-in, never a public
        # static/AI capability. Legacy v1 create semantics stay unchanged.
        self.commissioning_enabled = commissioning_enabled is True
        self.callback_registrar = callback_registrar
        self.receivers = trusted_receivers or {1: "172.22.61.20", 2: "172.22.62.20", 3: "172.22.63.20", 4: "172.22.64.20"}

    def _uri(self, location):
        uri = urljoin(self.resource_base + "/", location)
        parsed, base = urlsplit(uri), urlsplit(self.resource_base)
        prefix = base.path + "/app-sessions/"
        if (parsed.scheme, parsed.netloc) != (base.scheme, base.netloc) or parsed.query or parsed.fragment or not parsed.path.startswith(prefix):
            raise PolicyBlocked("Untrusted returned policy URI")
        if not re.fullmatch(r"[A-Za-z0-9_.:-]+", parsed.path[len(prefix):]):
            raise PolicyBlocked("Invalid app-session resource ID")
        return uri

    def build_bidirectional_request(self, binding, profile, snapshot, native, *, round_id):
        """Build only the allowlisted v2 N5 body; NO reserve, callback or POST.

        Input must come from the trusted commissioning snapshot producer, not
        HTTP/AI JSON. This is preparation, not capture readiness or effect proof.
        Legacy create intentionally still refuses this profile until the real
        durable armed-capture/final-global-guard phase is integrated.
        """
        from backend.onprem.evidence.capture_contract import target_flow_descriptions
        try:
            if not isinstance(round_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", round_id):
                raise PolicyBlocked("Trusted expected round ID required")
            if canonical(profile) != canonical(BIDIRECTIONAL_PROFILE):
                raise PolicyBlocked("Exact bidirectional commissioning profile required")
            legacy = {k: profile[k] for k in ("mediaType", "uplinkMbps", "downlinkMbps", "receiverIp")}
            self._validate(binding, {**legacy, "receiverPort": 5201}, snapshot)
            if (snapshot["totalUes"] != 2 or binding["sst"] != 1 or binding["sd"] != "000001"
                    or native.get("available") is not True
                    or native.get("source") != "native-two-ue-commissioning-preflight"
                    or native["round"].get("roundId") != round_id
                    or any(canonical(native["round"][k]) != canonical(snapshot[k]) for k in ("generation", "policyRevision", "sequence"))):
                raise PolicyBlocked("Exact two-UE native commissioning observation required")
            amf_pods = [pod for pod in native["podIncarnations"].values()
                        if pod.get("labels", {}).get("app.kubernetes.io/name") == "free5gc-amf"
                        and pod.get("labels", {}).get("nf") == "amf"]
            if len(amf_pods) != 1:
                raise PolicyBlocked("Exact retained AMF incarnation required")
            amf_containers = [c for c in amf_pods[0]["containers"] if c.get("name") == "amf"]
            if len(amf_containers) != 1:
                raise PolicyBlocked("Exact retained AMF container required")
            target, control = native["target"]["binding"], native["control"]["binding"]
            for role, row in (("target", target), ("control", control)):
                if row["slice"] != "embb" or row["upf"] != "upf-embb":
                    raise PolicyBlocked("Only owned eMBB commissioning supported")
                if role == "target":
                    for key, field in (("supi", "supi"), ("ip", "ueIp"), ("podUid", "podUid"),
                                       ("tun", "tun"), ("smContextRef", "smContextRef"),
                                       ("dnn", "dnn"), ("sst", "sst"), ("sd", "sd")):
                        if canonical(binding[key]) != canonical(row[field]):
                            raise PolicyBlocked("Target binding changed")
                amf = native[role]["amf"]
                expected_scope = {"roundId": round_id, **{k: native["round"][k]
                                  for k in ("generation", "policyRevision", "stage")}}
                if (amf.get("bindingTrust") != "same-amf-authority-distinct-observations-with-owned-pdu-and-gnb-checks"
                        or amf.get("strongBinding") is False
                        or not all(isinstance(amf.get(key),str) and re.fullmatch(r"0|[1-9][0-9]{0,12}",amf[key])
                                   for key in ("amfUeNgapId","ranUeNgapId"))
                        or amf.get("supi") != row["supi"] or amf.get("accessType") != "3GPP_ACCESS"
                        or amf.get("source") != "amf-active-ue-context"
                        or canonical(amf.get("bindingScope")) != canonical(expected_scope)
                        or amf.get("podUid") != amf_pods[0]["uid"]
                        or amf.get("containerId") != amf_containers[0]["containerID"]):
                    raise PolicyBlocked("Role AMF binding scope or incarnation changed")
                if amf.get("available") is not True or any(type(amf["ueAmbrMbps"][d]) not in (int, float)
                        or not math.isfinite(amf["ueAmbrMbps"][d]) or amf["ueAmbrMbps"][d] <= 4 for d in ("ul", "dl")):
                    raise PolicyBlocked("Actual UE-AMBR headroom unavailable")
            if any(target[k] == control[k] for k in ("supi", "ueIp", "smContextRef", "pfcpSeid")) or (
                    target["podUid"], target["tun"]) == (control["podUid"], control["tun"]):
                raise PolicyBlocked("Target/control are not disjoint")
            upf = native["upf"];qos = upf["qosObservation"]
            if (upf.get("available") is not True or upf.get("moduleVersion") != "0.10.1"
                    or upf.get("errors") != [] or upf.get("residuals") != []
                    or qos.get("available") is not True or qos.get("enabled") is not True
                    or qos.get("source") != "/proc/gtp5g/qos" or qos.get("scope") != "kernel-module"
                    or qos.get("readback") != "QoS Enable: 1"
                    or qos.get("errors") != [] or qos.get("epoch") != upf["epoch"]
                    or any(row["upfEpoch"] != upf["epoch"] for row in (target, control))):
                raise PolicyBlocked("Actual same-epoch QoS observation required")
            stamps = [native["observedAt"], upf["observedAt"], qos["observedAt"]]
            stamps += [native[r]["amf"][k] for r in ("target", "control")
                       for k in ("observedAt", "bindingObservedAt", "nativeBindingObservedAt")]
            for stamp in stamps:
                parsed = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
                if parsed.tzinfo is None or not 0 <= self.clock() - parsed.timestamp() <= 15:
                    raise PolicyBlocked("Original commissioning observation expired")
            flows = target_flow_descriptions(binding["ip"])
            return {"ascReqData": {"suppFeat": "0", "notifUri": self.callback,
                "supi": binding["supi"], "ueIpv4": binding["ip"], "dnn": binding["dnn"],
                "sliceInfo": {"sst": binding["sst"], "sd": binding["sd"]},
                "medComponents": {"1": {"medCompN": 1, "medType": "AUDIO", "marBwUl": "1 Mbps", "marBwDl": "1 Mbps",
                    "medSubComps": {"1": {"fNum": 1, "fStatus": "ENABLED", "fDescs": [flows["ul"], flows["dl"]]}}}}}}
        except (KeyError, TypeError, ValueError, AttributeError):
            raise PolicyBlocked("Bidirectional preparation evidence invalid") from None

    def validate_bidirectional_request(self, body, binding, profile, snapshot, native, *, round_id):
        expected = self.build_bidirectional_request(binding, profile, snapshot, native, round_id=round_id)
        if canonical(body) != canonical(expected):
            raise PolicyBlocked("Bidirectional request differs from exact owned classifiers")
        return deepcopy(expected)

    def _validate(self, binding, profile, snapshot):
        required = {"supi", "ip", "dnn", "sst", "sd", "smContextRef", "podUid", "tun", "generation"}
        if set(binding) != required or not re.fullmatch(r"imsi-[0-9]{15}", binding["supi"]):
            raise PolicyBlocked("Exact native UE binding required")
        ipaddress.IPv4Address(binding["ip"])
        if (binding["dnn"] != "internet" or type(binding["sst"]) is not int or binding["sst"] not in (1, 2, 3, 4)
                or not re.fullmatch(r"[0-9a-fA-F]{6}", binding["sd"])
                or not re.fullmatch(r"urn:uuid:[0-9a-fA-F-]{36}", binding["smContextRef"])
                or not re.fullmatch(r"[0-9a-fA-F-]{36}", binding["podUid"])
                or not re.fullmatch(r"(?:uesimtun|ueTun)[0-9]+", binding["tun"])
                or type(binding["generation"]) is not int or binding["generation"] < 1):
            raise PolicyBlocked("Invalid native UE binding")
        if set(profile) != {"mediaType", "uplinkMbps", "downlinkMbps", "receiverIp", "receiverPort"}:
            raise PolicyBlocked("Unsupported policy fields, no generic PATCH/5QI/gate action")
        ipaddress.IPv4Address(profile["receiverIp"])
        if profile["receiverIp"] != self.receivers.get(binding["sst"]):
            raise PolicyBlocked("Receiver is not the trusted slice endpoint")
        if profile["mediaType"] not in {"AUDIO", "VIDEO"} or any(type(profile[k]) is not int or not 1 <= profile[k] <= 20 for k in ("uplinkMbps", "downlinkMbps")):
            raise PolicyBlocked("Only bounded capability-test media/rates are supported")
        if type(profile["receiverPort"]) is not int or not 1024 <= profile["receiverPort"] <= 65535:
            raise PolicyBlocked("Invalid receiver port")
        observed = snapshot.get("observedAt")
        if isinstance(observed, str):
            try:
                parsed = datetime.fromisoformat(observed.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    raise ValueError()
                observed = parsed.timestamp()
            except ValueError:
                raise PolicyBlocked("Invalid observation timestamp") from None
        if (set(snapshot) != {"sequence", "policyRevision", "generation", "observedAt", "totalUes"}
                or any(type(snapshot[k]) is not int or snapshot[k] < 0 for k in ("sequence", "policyRevision", "generation", "totalUes"))
                or not 1 <= snapshot["totalUes"] <= 50 or snapshot["generation"] != binding["generation"]
                or type(observed) not in (int, float)
                or not 0 <= self.clock() - observed <= 15):
            raise PolicyBlocked("Fresh identified snapshot within 50 UE budget required")

    def create(self, action_id, round_id, binding, profile, baseline, snapshot, guard):
        if not self.enabled:
            raise PolicyBlocked("Official policy capability is disabled")
        if not all(isinstance(v, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,100}", v) for v in (action_id, round_id)):
            raise PolicyBlocked("Invalid action/round ID")
        self._validate(binding, profile, snapshot)
        body = {"ascReqData": {"suppFeat": "0", "notifUri": self.callback, "supi": binding["supi"],
                "ueIpv4": binding["ip"], "dnn": binding["dnn"], "sliceInfo": {"sst": binding["sst"], "sd": binding["sd"]},
                "medComponents": {"1": {"medCompN": 1, "medType": profile["mediaType"],
                    "marBwUl": f"{profile['uplinkMbps']} Mbps", "marBwDl": f"{profile['downlinkMbps']} Mbps",
                    "medSubComps": {"1": {"fNum": 1, "fStatus": "ENABLED", "fDescs": [
                        f"permit out 17 from {profile['receiverIp']} {profile['receiverPort']} to {binding['ip']}",
                        f"permit in 17 from {binding['ip']} to {profile['receiverIp']} {profile['receiverPort']}"]}}}}}}
        intent = {"roundId": round_id, "binding": binding, "profile": profile, "baseline": baseline, "snapshot": snapshot, "request": body}
        fingerprint = hashlib.sha256(canonical(intent).encode()).hexdigest()
        record, fresh = self.journal.reserve({"id": action_id, **intent, "fingerprint": fingerprint,
                                            "state": "create_inflight", "createdAt": self.clock(), "uri": None})
        if not fresh:
            return record  # Idempotent local lookup, NEVER a second remote POST.
        try:
            if guard(record) is not True:
                raise PolicyBlocked("Native ownership/revision guard rejected")
            if self.callback_registrar is None:
                raise PolicyBlocked("Real owned AF callback registration is required")
            callback_path = self.callback_registrar(action_id, fingerprint, None)
            callback_uri = urljoin(self.callback.rstrip("/") + "/", callback_path)
            parsed, fixed = urlsplit(callback_uri), urlsplit(self.callback)
            if ((parsed.scheme, parsed.netloc) != (fixed.scheme, fixed.netloc)
                    or not re.fullmatch(r"/notifications/" + re.escape(action_id) + r"/[a-f0-9]{64}", parsed.path)
                    or parsed.query or parsed.fragment):
                raise PolicyBlocked("Untrusted callback registration")
            body["ascReqData"]["notifUri"] = callback_uri
            record = self.journal.transition(action_id, {"create_inflight"}, "create_inflight", request=body)
            self._validate(binding, profile, snapshot)
            if guard(record) is not True:
                raise PolicyBlocked("Final pre-POST ownership guard rejected")
            self._validate(binding, profile, snapshot)
        except Exception:
            self.journal.transition(action_id, {"create_inflight"}, "guard_rejected")
            raise PolicyBlocked("Native ownership/revision guard rejected") from None
        try:
            code, headers, _ = self.transport("POST", self.base + "/app-sessions", body, self.token)
            if code == 201:
                location = next((v for k, v in headers.items() if k.lower() == "location"), "")
                uri = self._uri(location)
                accepted = self.journal.transition(action_id, {"create_inflight"}, "accepted", uri=uri, httpStatus=code, acceptedAt=self.clock())
                try:
                    self.callback_registrar(action_id, fingerprint, uri)
                    accepted = self.journal.transition(action_id, {"accepted"}, "accepted", callbackBound=True)
                except Exception:
                    accepted = self.journal.transition(action_id, {"accepted"}, "accepted", callbackBound=False)
                return accepted
            # PCF mutates context before some errors; even 4xx is NOT proof of no side effects.
            return self.journal.transition(action_id, {"create_inflight"}, "outcome_unknown", httpStatus=code)
        except Exception:
            return self.journal.transition(action_id, {"create_inflight"}, "outcome_unknown", reason="Create outcome requires reconciliation")

    def close_baseline_capture(self, action_id, phase, baseline):
        """Release only the NO-N5 maintenance parent after both real closures.

        No caller proof dictionaries, URI deletion, native restoration claim or
        generic guard_rejected promotion. Restart/replay cannot run this twice.
        """
        from backend.onprem.evidence.commissioning_capture import CommissioningCapturePhase
        from backend.onprem.scenarios.commissioning_traffic_adapter import FixedCommissioningBaseline
        from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal,need,digest,finite,FENCE
        from backend.onprem.scenarios.batch_traffic import BatchJob,worker_command
        from backend.onprem.scenarios.commissioning_traffic import reduce_baseline
        need(type(phase) is CommissioningCapturePhase and phase.adapter is self
             and self.commissioning_enabled and phase.enabled and phase.resources.enabled
             and type(baseline) is FixedCommissioningBaseline and baseline.snapshot is phase.snapshot
             and baseline.journal.journal.path.resolve()==self.journal.path.resolve()
             and baseline.journal.inventory.resolve()==phase.resources.inventory.resolve())
        current_capture=phase.current_capture_absence(action_id)
        current_traffic=baseline.current_absence(action_id)
        need(phase.resources.inventory.read_bytes()==phase.ownership.inventory_bytes)
        with self.journal._capture_transaction(phase.resources.inventory) as (db,databases):
            parent=CommissioningTrafficJournal._parent(db,action_id)
            need(parent.get('maintenanceBaselineArm') is True and parent.get('commissioningOnly') is True
                 and parent['state']=='guard_rejected' and parent.get('uri') is None
                 and parent.get('maintenanceArm')=={'armed':True,'captureClosed':True,
                    'effectVerified':False,'completeCapabilityPassed':False})
            allowed={'id','roundId','binding','profile','baseline','snapshot','request','fingerprint','state',
                'createdAt','updatedAt','uri','commissioningOnly','maintenanceBaselineArm','armPreparation','reason','maintenanceArm'}
            need(set(parent)<=allowed and parent.get('reason')=='Maintenance baseline/arm only; N5 never dispatched')
            original={k:parent[k] for k in ('roundId','binding','profile','baseline','snapshot','request')}
            need(digest(original)==parent['fingerprint'])
            CommissioningTrafficJournal._all(db,databases,action_id)
            traffic=CommissioningTrafficJournal._read(db,action_id)
            fence={k:parent[k] for k in FENCE};now=self.clock()
            need(finite(now) and traffic['state']=='released' and traffic.get('cleanupVerified') is True
                 and not traffic.get('failure') and canonical(traffic['parentFence'])==canonical(fence)
                 and any(c['phase']=='final_freshness' for c in traffic['checkpoints']))
            raw=json.loads(db.execute('SELECT raw_json FROM commissioning_traffic_raw WHERE traffic_id=?',
                (traffic['id'],)).fetchone()[0]);jobs=tuple(BatchJob(**j) for j in traffic['jobs'])
            for job in jobs:raw[job.key]['job']=job
            capture=self.journal._capture_read(db,'capture:'+action_id)
            frames=capture['checkpoints'];need(len(frames)==1)
            preparation=parent['armPreparation'];receipt=preparation['baselineReceipt']
            acceptance=preparation['baselineAcceptance'];accepted_at=acceptance['validatedAt']
            ready_at=frames[0]['receivedAt']
            need(set(acceptance)=={'source','validatedAt','parentFingerprint','receiptSha256'}
                and acceptance['source']=='baseline-validation/v1'
                and acceptance['parentFingerprint']==parent['fingerprint']
                and acceptance['receiptSha256']==digest(receipt)
                and preparation['acceptanceSha256']==digest(acceptance))
            need(finite(accepted_at) and finite(ready_at) and parent['createdAt']<=accepted_at<=ready_at<=now
                and any(c['phase']=='final_freshness' and c['observedAt']<=accepted_at for c in traffic['checkpoints']))
            # Immutable raw evaluated at the persisted ACTUAL validation time.
            # This is historical validation, never a new live traffic timestamp.
            windows=reduce_baseline(jobs,raw,now=accepted_at)
            expected_windows=[{'job':w['job'].key,'startedAt':w['startedAt'],'finishedAt':w['finishedAt'],
                'receiverFinishedAt':w['receiverFinishedAt']} for w in windows]
            need(preparation['source']=='durable-baseline-native-prearm/v1'
                and preparation['parentFingerprint']==parent['fingerprint']
                and receipt['source']=='durable-fixed-baseline/v1' and receipt['trafficId']==traffic['id']
                and receipt['parentFingerprint']==parent['fingerprint']
                and receipt['baselineVerified'] is True and receipt['effectVerified'] is False
                and receipt['completeCapabilityPassed'] is False
                and receipt['rawSha256']==traffic['rawReceipt']['sha256']
                and receipt['bindingSha256']==traffic['fingerprint']
                and canonical(receipt['windows'])==canonical(expected_windows)
                and accepted_at<=capture['intent']['issuedAt']<=ready_at
                and all(0<=ready_at-w[k]<15 for w in windows for k in ('finishedAt','receiverFinishedAt')))
            closure=traffic['closure'];sweeps=closure['sweeps'];pins=traffic['executionPins'];joined=closure['workersJoinedAt']
            need(closure.get('source')=='fixed-kubectl-batch-closure/v1' and closure.get('token')==traffic['token']
                 and closure.get('bindingSha256')==traffic['fingerprint'] and finite(joined) and len(sweeps)==2)
            bounds=[]
            for sweep in sweeps:
                need(len(sweep)==len(pins) and {canonical(r['before']) for r in sweep}=={canonical(p) for p in pins})
                for row in sweep:
                    need(canonical(row['before'])==canonical(row['after'])
                        and row['commandSha256']==digest(worker_command('cancel',traffic['token']))
                        and type(row['exitCode']) is int and row['exitCode']==0 and row['stdout']==''
                        and finite(row['startedAt']) and finite(row['finishedAt'])
                        and traffic['createdAt']<=row['startedAt']<=row['finishedAt']<=accepted_at)
                bounds.append((min(r['startedAt'] for r in sweep),max(r['finishedAt'] for r in sweep)))
            need(bounds[0][1]<=joined<=bounds[1][0])
            need(capture['state']=='released' and capture['policyActionId']==action_id
                 and capture['roundId']==parent['roundId'] and canonical(capture['parentFence'])==canonical(fence)
                 and digest({k:capture[k] for k in ('intent','envelopeDigest','workerImage')})==capture['fingerprint'])
            proof=capture['closureProof'];intent=capture['intent']
            need(canonical(self.journal._capture_parent_fence({**parent,'state':'create_inflight'},intent))==canonical(fence))
            ready=frames[0]['frame']
            need(ready.get('type')=='ready' and ready.get('actionId')==action_id
                 and ready.get('token')==capture['envelopeDigest'] and ready.get('process')==capture['process'])
            statuses=capture.get('processStatuses',[])
            need(isinstance(statuses,list) and 1<=len(statuses)<=16)
            need(any(s.get('schema')=='cityverse.capture-status/v1' and s.get('actionId')==action_id
                and s.get('roundId')==parent['roundId'] and s.get('token')==capture['envelopeDigest']
                and s.get('intentSha256')==digest(intent) and s.get('process')==capture['process']
                and s.get('policyEffectClaimed') is False and s.get('state') in ('claimed','sealed','unknown')
                and finite(s.get('observedAt')) and capture['claimedAt']<=s['observedAt']<=proof['observedAt'] for s in statuses))
            need(proof.get('actionId')==action_id and proof.get('token')==capture['envelopeDigest']
                 and proof.get('upfPodUid')==intent['upfPodUid'] and proof.get('epoch')==intent['upfEpoch']
                 and proof.get('process')==capture['process'] and proof.get('executionFence')==capture['executionFence']
                 and proof.get('processAbsent') is True and proof.get('socketsClosed') is True
                 and proof.get('evidenceValidity') is False
                 and proof.get('evidenceReason') in ('capture_protocol_unknown','capture_cancelled','capture_restart_unknown')
                 and finite(proof.get('observedAt')) and proof['observedAt']<=now
                 and proof['observedAt']>max(capture.get('uncertaintyAt',capture['createdAt']),
                     capture.get('disconnectedAt',capture['createdAt']))
                 and all(c['receivedAt']<=proof['observedAt'] for c in capture['checkpoints']))
            committed=self.clock()
            need(current_capture['fingerprint']==capture['fingerprint']
                 and current_capture['executionFence']==capture['executionFence']
                 and current_capture['process']==capture['process']
                 and current_traffic['trafficFingerprint']==traffic['fingerprint']
                 and current_traffic['token']==traffic['token'])
            stamps=[current_capture['observedAt'],current_traffic['observedAt']]
            need(finite(committed) and committed>=now and all(0<=committed-stamp<15 for stamp in stamps))
            need(phase.resources.inventory.read_bytes()==phase.ownership.inventory_bytes)
            parent.update(state='released',releasedAt=committed,maintenanceClosure={
                'source':'maintenance-no-n5-owned-children-closed/v1','originalState':'guard_rejected',
                'originalReason':parent['reason'],'n5Dispatched':False,'policyRestorationClaimed':False,
                'trafficFingerprint':traffic['fingerprint'],'rawSha256':traffic['rawReceipt']['sha256'],
                'captureFingerprint':capture['fingerprint'],'captureClosureSha256':digest(proof),
                'historicalBaselineAcceptedAt':accepted_at,'historicalCaptureReadyAt':ready_at,
                'currentTrafficAbsence':current_traffic,
                'currentCaptureAbsence':current_capture})
            self.journal._capture_save(db,parent)
            return deepcopy(parent)

    def close_failed_baseline_capture(self, action_id, phase, baseline):
        """Release a failed NOPOST parent only after real owned closure.

        Separate from successful commissioning: no baseline reduction or verdict
        promotion, no caller proof dictionaries and no synthetic restoration.
        """
        from backend.onprem.evidence.commissioning_capture import CommissioningCapturePhase
        from backend.onprem.scenarios.commissioning_traffic_adapter import FixedCommissioningBaseline
        from backend.onprem.scenarios.commissioning_traffic_journal import CommissioningTrafficJournal,need,digest,finite,FENCE
        need(type(phase) is CommissioningCapturePhase and phase.adapter is self
             and self.commissioning_enabled and phase.enabled and phase.resources.enabled
             and type(baseline) is FixedCommissioningBaseline and baseline.snapshot is phase.snapshot
             and baseline.journal.journal.path.resolve()==self.journal.path.resolve()
             and baseline.journal.inventory.resolve()==phase.resources.inventory.resolve())

        def locked_records(db,databases):
            need(phase.resources.inventory.read_bytes()==phase.ownership.inventory_bytes)
            parent=CommissioningTrafficJournal._parent(db,action_id)
            allowed={'id','roundId','binding','profile','baseline','snapshot','request','fingerprint','state',
                'createdAt','updatedAt','uri','commissioningOnly','maintenanceBaselineArm','armPreparation',
                'reason','maintenanceArm','maintenanceFailure'}
            need(set(parent)<=allowed and parent['state']=='guard_rejected' and parent.get('uri') is None
                and parent.get('maintenanceBaselineArm') is True and parent.get('commissioningOnly') is True
                and parent.get('reason')=='Maintenance baseline/arm only; N5 never dispatched'
                and digest({k:parent[k] for k in ('roundId','binding','profile','baseline','snapshot','request')})==parent['fingerprint'])
            arm=parent['maintenanceArm'];failure=parent['maintenanceFailure']
            need(set(arm)=={'armed','captureClosed','effectVerified','completeCapabilityPassed'}
                and type(arm['armed']) is bool and type(arm['captureClosed']) is bool
                and arm['effectVerified'] is False and arm['completeCapabilityPassed'] is False)
            need(set(failure)=={'source','parentFingerprint','actionId','roundId','generation','endedAt','errorType','outcome','n5Dispatched','childReservations'}
                and failure['source']=='maintenance-operation-ended/v1' and failure['outcome']=='failed'
                and failure['actionId']==action_id and failure['roundId']==parent['roundId']
                and type(failure['generation']) is int and failure['generation']==parent['binding']['generation']
                and failure['parentFingerprint']==parent['fingerprint'] and failure['n5Dispatched'] is False
                and finite(failure['endedAt']) and parent['createdAt']<=failure['endedAt']<=self.clock()
                and re.fullmatch('[A-Za-z_][A-Za-z0-9_]{0,79}',failure['errorType']))
            ids={'traffic:'+action_id,'capture:'+action_id};children={}
            for other in databases:
                for identifier,raw in other.execute('SELECT id,record FROM policy_actions'):
                    value=json.loads(raw)
                    need(isinstance(value,dict) and value.get('id')==identifier)
                    if identifier==action_id:
                        need(other is db and canonical(value)==canonical(parent));continue
                    need(value.get('state')=='released')
                    if identifier in ids:
                        need(other is db);children[identifier]=value
            traffic=children.get('traffic:'+action_id)
            capture=children.get('capture:'+action_id)
            need(canonical(failure['childReservations'])==canonical({
                'traffic':traffic['fingerprint'] if traffic is not None else None,
                'capture':capture['fingerprint'] if capture is not None else None})
                and (capture is not None or (arm['armed'] is False and arm['captureClosed'] is False))
                and (capture is None or traffic is not None))
            fence={k:parent[k] for k in FENCE}
            if traffic is not None:
                need(CommissioningTrafficJournal._read(db,action_id)==traffic)
                # Owned traffic producer validates old two-sweep or recovered
                # closure. Missing validator is unavailable, never compatibility.
                CommissioningTrafficJournal.validate_released(traffic,parent)
            else:
                table=db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='commissioning_traffic_raw'").fetchone()
                need(not table or db.execute('SELECT traffic_id FROM commissioning_traffic_raw WHERE traffic_id=?',('traffic:'+action_id,)).fetchone() is None)
            if capture is not None:
                need(capture.get('kind')=='capture_ownership' and capture.get('policyActionId')==action_id
                    and capture.get('roundId')==parent['roundId'] and canonical(capture.get('parentFence'))==canonical(fence)
                    and digest({k:capture[k] for k in ('intent','envelopeDigest','workerImage')})==capture.get('fingerprint'))
                intent=capture['intent'];process=capture['process'];proof=capture['closureProof'];execution=capture['executionFence']
                need(canonical(self.journal._capture_parent_fence({**parent,'state':'create_inflight'},intent))==canonical(fence)
                    and type(process['pid']) is int and process['pid']>0
                    and type(process['startTicks']) is int and process['startTicks']>0
                    and isinstance(process['bootId'],str) and bool(process['bootId'])
                    and intent['upfEpoch'].startswith(process['bootId']+':')
                    and execution['podUid']==intent['upfPodUid'] and execution['image']==capture['workerImage']
                    and isinstance(execution['containerID'],str) and bool(execution['containerID']))
                need(proof['actionId']==action_id and proof['token']==capture['envelopeDigest']
                    and proof['upfPodUid']==intent['upfPodUid'] and proof['epoch']==intent['upfEpoch']
                    and canonical(proof['process'])==canonical(process) and canonical(proof['executionFence'])==canonical(execution)
                    and proof['processAbsent'] is True and proof['socketsClosed'] is True
                    and proof['evidenceValidity'] is False
                    and proof['evidenceReason'] in ('capture_protocol_unknown','capture_cancelled','capture_restart_unknown'))
                ended=capture['releasedAt'];observed=proof['observedAt']
                need(finite(ended) and finite(observed) and ended<=self.clock() and 0<=ended-observed<=15
                    and observed>max(capture.get('uncertaintyAt',capture['createdAt']),capture.get('disconnectedAt',capture['createdAt'])))
                statuses=capture.get('processStatuses',[])
                need(isinstance(statuses,list) and 1<=len(statuses)<=16)
                for status in statuses:
                    need(status.get('schema')=='cityverse.capture-status/v1' and status.get('actionId')==action_id
                        and status.get('roundId')==parent['roundId'] and status.get('token')==capture['envelopeDigest']
                        and status.get('intentSha256')==digest(intent) and canonical(status.get('process'))==canonical(process)
                        and status.get('state') in ('claimed','sealed','unknown') and status.get('policyEffectClaimed') is False
                        and finite(status.get('observedAt')) and capture['claimedAt']<=status['observedAt']<=observed)
                for index,checkpoint in enumerate(capture['checkpoints']):
                    frame=checkpoint['frame']
                    need(finite(checkpoint['receivedAt']) and capture['claimedAt']<=checkpoint['receivedAt']<=observed
                        and frame.get('schema')=='cityverse.capture-worker/v1' and frame.get('actionId')==action_id
                        and frame.get('token')==capture['envelopeDigest'] and frame.get('policyEffectClaimed') is False
                        and type(frame.get('sequence')) is int and frame['sequence']==index+1)
            need(phase.resources.inventory.read_bytes()==phase.ownership.inventory_bytes)
            return parent,traffic,capture

        with self.journal._capture_transaction(phase.resources.inventory) as (db,databases):
            original=locked_records(db,databases)
        parent,traffic,capture=original
        no_dispatch=traffic is not None and 'noDispatchClosure' in traffic
        # First-guard failure cannot have armed a capture; an unexpected child
        # is a contradiction, not an excuse to skip its ownership.
        if no_dispatch:need(capture is None)
        current_capture=phase.current_capture_absence(action_id) if capture is not None else None
        current_traffic=(baseline.current_no_dispatch(action_id) if no_dispatch else
                         baseline.current_absence(action_id) if traffic is not None else None)
        with self.journal._capture_transaction(phase.resources.inventory) as (db,databases):
            actual=locked_records(db,databases)
            need(canonical(actual)==canonical(original))
            stamps=[]
            if capture is not None:
                need(current_capture['source']=='fixed-capture-current-absence/v1'
                    and current_capture['actionId']==action_id and current_capture['captureId']==capture['id']
                    and current_capture['fingerprint']==capture['fingerprint']
                    and canonical(current_capture['executionFence'])==canonical(capture['executionFence'])
                    and canonical(current_capture['process'])==canonical(capture['process'])
                    and current_capture['processAbsent'] is True and current_capture['commandsReadOnly'] is True)
                stamps.append(current_capture['observedAt'])
            if traffic is not None:
                if no_dispatch:
                    self.journal._validate_current_no_dispatch(traffic,current_traffic)
                else:
                    need(current_traffic['source']=='fixed-kubectl-token-absence/v1' and current_traffic['actionId']==action_id
                        and current_traffic['trafficFingerprint']==traffic['fingerprint'] and current_traffic['token']==traffic['token']
                        and current_traffic['commandsReadOnly'] is True and current_traffic['workersRelaunched'] is False)
                stamps.append(current_traffic['observedAt'])
            committed=self.clock()
            need(finite(committed) and all(finite(stamp) and 0<=committed-stamp<15 for stamp in stamps))
            parent.update(state='released',releasedAt=committed,maintenanceClosure={
                'source':'maintenance-failed-no-n5-closed/v1','originalState':'guard_rejected',
                'originalReason':parent['reason'],'outcome':'failed','n5Dispatched':False,
                'baselineVerified':False,'effectVerified':False,'policyRestorationClaimed':False,
                'originalMaintenanceArm':deepcopy(parent['maintenanceArm']),
                'failureSha256':digest(parent['maintenanceFailure']),
                'trafficNotReserved':traffic is None,'captureNotReserved':capture is None,
                **({'currentTrafficNoDispatch':current_traffic} if no_dispatch else {'currentTrafficAbsence':current_traffic}),
                'currentCaptureAbsence':current_capture})
            if no_dispatch:self.journal.validate_failed_no_dispatch_pair(parent,traffic)
            self.journal._capture_save(db,parent)
            finished=self.clock()
            need(finite(finished) and finished>=committed and all(0<=finished-stamp<15 for stamp in stamps)
                 and phase.resources.inventory.read_bytes()==phase.ownership.inventory_bytes)
            return deepcopy(parent)

    def reserve_baseline_capture(self, action_id, round_id, binding, profile, snapshot, phase):
        """Maintenance reservation only; never registers a callback or dispatches N5."""
        from backend.onprem.evidence.commissioning_capture import CommissioningCapturePhase
        if (not self.commissioning_enabled or type(phase) is not CommissioningCapturePhase
                or phase.adapter is not self or not phase.enabled or not phase.resources.enabled):
            raise PolicyBlocked('commissioning.baseline_arm_disabled')
        if not all(isinstance(v,str) and re.fullmatch(r'[A-Za-z0-9_-]{1,100}',v) for v in (action_id,round_id)):
            raise PolicyBlocked('commissioning.action_identity')
        expected={'roundId':round_id,'binding':binding,'profile':profile,'snapshot':snapshot}
        with self.journal.connect() as db:
            prior=db.execute('SELECT record FROM policy_actions WHERE id=?',(action_id,)).fetchone()
        if prior:
            record=json.loads(prior[0])
            if (record.get('maintenanceBaselineArm') is not True
                    or canonical({k:record.get(k) for k in expected})!=canonical(expected)):
                raise PolicyBlocked('commissioning.action_intent_collision')
            return record,False
        native=phase.snapshot.observe(binding['supi'])
        body=self.build_bidirectional_request(binding,profile,snapshot,native,round_id=round_id)
        intent={**deepcopy(expected),'baseline':{'native':deepcopy(native),
            'profileId':BIDIRECTIONAL_PROFILE['profileId'],'effectVerified':False,'completeCapabilityPassed':False},
            'request':deepcopy(body)}
        fingerprint=hashlib.sha256(canonical(intent).encode()).hexdigest()
        return self.journal.reserve({'id':action_id,**intent,'fingerprint':fingerprint,
            'state':'create_inflight','createdAt':self.clock(),'uri':None,
            'commissioningOnly':True,'maintenanceBaselineArm':True})

    def create_bidirectional(self, action_id, round_id, binding, profile, snapshot, phase):
        """Official maintenance v2 only: reserve -> arm -> register -> guard -> N5.

        No browser/AI caller wiring. The phase is the actual trusted native and
        registered-journal capture producer, not a boolean guard callback.
        Success201 means accepted only; no installation/effect/capability claim.
        """
        from backend.onprem.evidence.commissioning_capture import CommissioningCapturePhase
        if not self.commissioning_enabled or not isinstance(phase,CommissioningCapturePhase) or phase.adapter is not self:
            raise PolicyBlocked('commissioning.v2_disabled_or_untrusted_phase')
        if not phase.enabled or not phase.resources.enabled:
            raise PolicyBlocked('commissioning.capture_disabled')
        if not all(isinstance(v,str) and re.fullmatch(r'[A-Za-z0-9_-]{1,100}',v) for v in (action_id,round_id)):
            raise PolicyBlocked('commissioning.action_identity')
        # A replay is a durable status lookup, not a new measurement/dispatch.
        # Compare the complete original caller intent, excluding subsequently
        # collected native observations and the registered callback URI.
        with self.journal.connect() as db:
            prior=db.execute('SELECT record FROM policy_actions WHERE id=?',(action_id,)).fetchone()
        if prior:
            record=json.loads(prior[0])
            expected={'roundId':round_id,'binding':binding,'profile':profile,'snapshot':snapshot}
            if (record.get('commissioningOnly') is not True or record.get('kind')=='capture_ownership'
                    or canonical({k:record.get(k) for k in expected})!=canonical(expected)):
                raise PolicyBlocked('commissioning.action_intent_collision')
            return record
        native=phase.snapshot.observe(binding['supi'])
        body=self.build_bidirectional_request(binding,profile,snapshot,native,round_id=round_id)
        intent={'roundId':round_id,'binding':deepcopy(binding),'profile':deepcopy(profile),
                'baseline':{'native':deepcopy(native),'profileId':BIDIRECTIONAL_PROFILE['profileId'],
                            'effectVerified':False,'completeCapabilityPassed':False},
                'snapshot':deepcopy(snapshot),'request':deepcopy(body)}
        fingerprint=hashlib.sha256(canonical(intent).encode()).hexdigest()
        record,fresh=self.journal.reserve({'id':action_id,**intent,'fingerprint':fingerprint,
            'state':'create_inflight','createdAt':self.clock(),'uri':None,'commissioningOnly':True})
        if not fresh:return record  # A prior unknown result NEVER rearms/posts.
        try:
            phase.prepare(action_id)
            if self.callback_registrar is None:raise PolicyBlocked('commissioning.callback_unavailable')
            callback_path=self.callback_registrar(action_id,fingerprint,None)
            callback_uri=urljoin(self.callback.rstrip('/')+'/',callback_path)
            parsed,fixed=urlsplit(callback_uri),urlsplit(self.callback)
            if ((parsed.scheme,parsed.netloc)!=(fixed.scheme,fixed.netloc) or parsed.username or parsed.password
                    or parsed.query or parsed.fragment
                    or not re.fullmatch('/notifications/'+re.escape(action_id)+'/[a-f0-9]{64}',parsed.path)):
                raise PolicyBlocked('commissioning.callback_identity')
            body['ascReqData']['notifUri']=callback_uri
            registration={'source':'owned-af-callback-registrar','actionId':action_id,
                'fingerprint':fingerprint,'uri':callback_uri,'registeredAt':self.clock()}
            self.journal.transition(action_id,{'create_inflight'},'create_inflight',request=deepcopy(body),
                                    callbackRegistration=registration)
            # Independent fresh second observation + actual worker/process and
            # ALL registered journals. A ready ACK alone can never pass this.
            ready=phase.validate_ready(action_id,'capture:'+action_id)
            record=self.journal.get(action_id)
            if (record['state']!='create_inflight' or record.get('fingerprint')!=fingerprint
                    or canonical(record.get('request'))!=canonical(body)
                    or canonical(record.get('callbackRegistration'))!=canonical(registration)):
                raise PolicyBlocked('commissioning.final_parent_changed')
            phase.ownership.check(record,capture_id='capture:'+action_id)
            # Final wall-clock checks after durable callback/ownership reads.
            legacy={k:profile[k] for k in ('mediaType','uplinkMbps','downlinkMbps','receiverIp')}
            self._validate(binding,{**legacy,'receiverPort':5201},snapshot)
            stamp=datetime.fromisoformat(ready['observedAt'].replace('Z','+00:00'))
            if stamp.tzinfo is None or not 0<=self.clock()-stamp.timestamp()<=15 or self.clock()>=ready['freshnessDeadline']:
                raise PolicyBlocked('commissioning.final_native_stale')
        except Exception:
            self.journal.transition(action_id,{'create_inflight'},'guard_rejected',
                                    reason='Commissioning capture/native/callback guard rejected; no N5 dispatch')
            # Exact cleanup can finish now only if actual owned process/sockets
            # already closed. Otherwise capture ownership remains quarantined.
            try:phase.reconcile(action_id,cancel=True)
            except Exception:pass
            raise PolicyBlocked('commissioning.prepost_guard_rejected') from None
        try:
            code,headers,_=self.transport('POST',self.base+'/app-sessions',deepcopy(body),self.token)
            if code==201:
                uri=self._uri(next((v for k,v in headers.items() if k.lower()=='location'),''))
                accepted=self.journal.transition(action_id,{'create_inflight'},'accepted',uri=uri,httpStatus=code,acceptedAt=self.clock())
                try:
                    self.callback_registrar(action_id,fingerprint,uri)
                    accepted=self.journal.transition(action_id,{'accepted'},'accepted',callbackBound=True)
                except Exception:accepted=self.journal.transition(action_id,{'accepted'},'accepted',callbackBound=False)
                return accepted
            return self.journal.transition(action_id,{'create_inflight'},'outcome_unknown',httpStatus=code)
        except Exception:
            return self.journal.transition(action_id,{'create_inflight'},'outcome_unknown',reason='Commissioning N5 outcome requires exact reconciliation')

    def get(self, action_id):
        record = self.journal.get(action_id)
        if not record["uri"]:
            raise PolicyBlocked("No known official resource URI")
        return self.transport("GET", self._transport_uri(record["uri"]), None, self.token)

    def _transport_uri(self, uri):
        return self.base + self._uri(uri)[len(self.resource_base):]

    def delete(self, action_id, guard):
        record = self.journal.get(action_id)
        if record["state"] == "delete_accepted":
            return record
        if not record["uri"] or record["state"] not in {"accepted", "installed", "effect_verified"}:
            raise PolicyBlocked("No safely deletable owned policy")
        uri = self._uri(record["uri"])
        if guard(record) is not True:
            raise PolicyBlocked("Delete ownership guard rejected")
        self.journal.transition(action_id, {record["state"]}, "delete_inflight", deleteRequestedAt=self.clock())
        try:
            code, _, _ = self.transport("POST", self._transport_uri(uri) + "/delete", {}, self.token)
            return self.journal.transition(action_id, {"delete_inflight"}, "delete_accepted" if code == 204 else "delete_unknown", httpStatus=code)
        except Exception:
            return self.journal.transition(action_id, {"delete_inflight"}, "delete_unknown", reason="Delete outcome requires native release verification")

    def verify_deleted(self, action_id, native_baseline_guard):
        """Finalize only official resource absence plus fresh native restoration.

        The trusted internal guard must collect after the supplied timestamp and
        prove the owned PDU/rules match baseline (or prove owned PDU release).
        Neither HTTP204 nor caller-supplied public JSON is sufficient.
        """
        record = self.journal.get(action_id)
        if record["state"] == "released":
            return record
        if record["state"] == "delete_inflight":
            record = self.journal.transition(action_id, {"delete_inflight"}, "delete_unknown",
                reason="Uncertain durable delete; reconcile with GET and native proof without POST retry")
        if record["state"] not in {"delete_accepted", "delete_unknown"} or not record.get("uri"):
            raise PolicyBlocked("Owned deletion must precede release verification")
        started = self.clock()
        code, _, raw = self.transport("GET", self._transport_uri(record["uri"]), None, self.token)
        try:
            absent = json.loads(raw).get("cause") == "APPLICATION_SESSION_CONTEXT_NOT_FOUND"
        except (ValueError, AttributeError):
            absent = False
        if code != 404 or not absent or native_baseline_guard(record, started) is not True:
            raise PolicyBlocked("Official absence and fresh native baseline restoration required")
        return self.journal.transition(action_id, {record["state"]}, "released", releasedAt=self.clock(),
                                       recovery="official-get-absence-and-native-baseline")

    def reconcile_termination(self, action_id, callback_reader, native_release_guard):
        """Only a trusted internal callback reader may supply authenticated receipts.

        No POST retry or guessed identifier. Normal PDU termination can expose a
        lost create URI; official GET absence plus post-notification native owned
        release proof is mandatory before freeing the reservation.
        """
        record = self.journal.get(action_id)
        if record["state"] == "released":
            return record
        callback = callback_reader(action_id)
        if not isinstance(callback, dict) or callback.get("actionId") != action_id or callback.get("fingerprint") != record["fingerprint"]:
            raise PolicyBlocked("Authenticated callback ownership mismatch")
        uri = self._uri(callback.get("uri") or "")
        if record["uri"] and record["uri"] != uri:
            raise PolicyBlocked("Termination URI differs from owned resource")
        receipts = [r for r in callback.get("receipts", []) if r.get("body", {}).get("termCause") == "PDU_SESSION_TERMINATION"
                    and r["body"].get("resUri") == uri and type(r.get("observedAt")) in (int, float)
                    and record["createdAt"] <= r["observedAt"] <= self.clock()]
        if not receipts:
            raise PolicyBlocked("No authenticated official PDU termination receipt")
        observed = max(r["observedAt"] for r in receipts)
        record = self.journal.transition(action_id, {record["state"]}, "termination_correlated", uri=uri, terminationObservedAt=observed)
        code, _, raw = self.transport("GET", self._transport_uri(uri), None, self.token)
        try:
            missing = json.loads(raw).get("cause") == "APPLICATION_SESSION_CONTEXT_NOT_FOUND"
        except (ValueError, AttributeError):
            missing = False
        if code != 404 or not missing or native_release_guard(record, observed) is not True:
            raise PolicyBlocked("Official absence and post-termination native release proof required")
        return self.journal.transition(action_id, {"termination_correlated"}, "released", releasedAt=self.clock(), recovery="official-pdu-termination-callback-and-owned-native-release")
