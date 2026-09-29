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
        return {key: record[key] for key in ("id", "roundId", "binding", "profile", "fingerprint", "state", "createdAt", "uri", "httpStatus", "callbackBound", "reason", "recovery", "releasedAt", "callbackRecoveryPassed", "originalFaultOutcome") if key in record}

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
                 callback_registrar=None, resource_base=None):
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

    def _validate(self, binding, profile, snapshot):
        required = {"supi", "ip", "dnn", "sst", "sd", "smContextRef", "podUid", "tun", "generation"}
        if set(binding) != required or not re.fullmatch(r"imsi-[0-9]{15}", binding["supi"]):
            raise PolicyBlocked("Exact native UE binding required")
        ipaddress.IPv4Address(binding["ip"])
        if (binding["dnn"] != "internet" or type(binding["sst"]) is not int or binding["sst"] not in (1, 2, 3, 4)
                or not re.fullmatch(r"[0-9a-fA-F]{6}", binding["sd"])
                or not re.fullmatch(r"urn:uuid:[0-9a-fA-F-]{36}", binding["smContextRef"])
                or not re.fullmatch(r"[0-9a-fA-F-]{36}", binding["podUid"])
                or not re.fullmatch(r"uesimtun[0-9]+", binding["tun"])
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
