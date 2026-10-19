"""Transactional scenario round repository and durable publication/maintenance state."""
from __future__ import annotations
from contextlib import closing, contextmanager
from copy import deepcopy
from backend.onprem.evidence import batch_receipts as batch_receipts
import hashlib
import json
import math
import re
from pathlib import Path
import sqlite3
from uuid import UUID, uuid4
from backend.onprem.scenarios.contracts import RoundConflict, RequestIdConflict, validate_round, slice_counts, idle_snapshot, STAGES

def maintenance_pending(snapshot):
    """Unknown/malformed maintenance is quarantined, never automatically expired."""
    marker = snapshot.get("gen17PartialRelease", ...)
    gen17_pending = (marker is not ...
                     and (not isinstance(marker, dict) or marker.get("state") != "acknowledged"))
    gen34_marker = snapshot.get("gen34PartialRecovery", ...)
    gen34_pending = (gen34_marker is not ...
                     and (not isinstance(gen34_marker, dict)
                          or gen34_marker.get("state") != "acknowledged"))
    return (gen17_pending or gen34_pending
            or any("maintenance" in action and
               (not isinstance(action["maintenance"], dict) or
                action["maintenance"].get("state") != "acknowledged")
               for action in snapshot.get("actions", [])))

def maintenance_digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()

def _maintenance_time(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise RoundConflict("Invalid maintenance timestamp")
    return value

def _maintenance_uuid(value):
    try:
        return type(value) is str and str(UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False

class RoundLedger:
    def __init__(self, path: Path, *, qos_objectives=None):
        from backend.onprem.scenarios.objectives import configured_objectives, validate_objectives
        self.qos_objectives = validate_objectives(qos_objectives) if qos_objectives is not None else configured_objectives()
        self.path = Path(path)
        self._exclusive_connections = set()
        self._exclusive_precommit_guards = {}
        self._batch_control_projection = batch_receipts.BatchControlProjection()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connection() as db:
            db.execute("CREATE TABLE IF NOT EXISTS rounds (ordinal INTEGER PRIMARY KEY AUTOINCREMENT, "
                       "round_id TEXT UNIQUE NOT NULL, request_id TEXT UNIQUE NOT NULL, "
                       "fingerprint TEXT NOT NULL, snapshot TEXT NOT NULL, released INTEGER NOT NULL DEFAULT 0)")
            db.execute(batch_receipts.TABLE)
            db.execute("CREATE TABLE IF NOT EXISTS rtt_observations (round_id TEXT NOT NULL, generation INTEGER NOT NULL, "
                       "traffic_action_id TEXT NOT NULL, observation TEXT NOT NULL, PRIMARY KEY(round_id,generation,traffic_action_id))")

    @classmethod
    def open_existing(cls, path: Path):
        """Bind an existing ledger for offline recovery without schema writes."""
        source = Path(path)
        if source.is_symlink():
            raise RoundConflict("Existing RoundLedger authority is unavailable")
        path = source.resolve(strict=True)
        if not path.is_file():
            raise RoundConflict("Existing RoundLedger authority is unavailable")
        ledger = cls.__new__(cls)
        ledger.path = path
        ledger._exclusive_connections = set()
        ledger._exclusive_precommit_guards = {}
        ledger._batch_control_projection = batch_receipts.BatchControlProjection()
        with sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True, timeout=10) as db:
            db.execute("PRAGMA query_only=ON")
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"rounds", "batch_raw_receipts"} <= tables:
            raise RoundConflict("Existing RoundLedger schema is incomplete")
        return ledger

    @contextmanager
    def connection(self):
        db = sqlite3.connect(self.path, timeout=10)
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @contextmanager
    def _read_connection(self):
        """Read DELETE snapshots; preserve the writer fence in other modes."""
        # as_uri quotes spaces, '?' and '#'; mode=ro must never create a ledger.
        db = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)
        try:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            # BEGIN alone is deferred. Take a real read lock before inspecting
            # the mode, so it cannot change between this choice and projection.
            db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
            if db.execute("PRAGMA journal_mode").fetchone()[0] == "delete":
                yield db
                db.commit()
                return
            db.rollback()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
        # In WAL even EXCLUSIVE permits readers. Retain the original writer
        # reservation for every non-DELETE mode; never change the journal mode.
        with self.connection() as db:
            db.execute("PRAGMA query_only=ON")
            yield db

    @contextmanager
    def exclusive_connection(self):
        """Hold the ledger writer fence across an operator physical mutation.

        Exceptional offline recovery transitions, including zero-resident
        retirement and missing-Pod shard cleanup, require this held connection.
        It keeps the SQLite fence across physical action, readback and CAS.
        """
        db = sqlite3.connect(self.path, timeout=10)
        marker = id(db)
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN EXCLUSIVE")
            self._exclusive_connections.add(marker)
            yield db
            guard = self._exclusive_precommit_guards.get(marker)
            if guard is not None:
                guard()
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            self._exclusive_precommit_guards.pop(marker, None)
            self._exclusive_connections.discard(marker)
            db.close()

    def register_exclusive_precommit(self, db, guard):
        """Run a one-transaction guard immediately before the durable commit."""
        marker = id(db)
        if (not isinstance(db, sqlite3.Connection)
                or marker not in self._exclusive_connections
                or not db.in_transaction or not callable(guard)
                or marker in self._exclusive_precommit_guards):
            raise RoundConflict("Exclusive precommit guard authority changed")
        self._exclusive_precommit_guards[marker] = guard


    def current(self):
        with self.connection() as db:
            row = db.execute("SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            return batch_receipts.hydrate(db, json.loads(row[0])) if row else idle_snapshot()

    def summary_snapshot(self):
        """Fresh committed display input, never hydrated/native acceptance proof.

        Validate immutable reference bindings in the same read transaction, but
        do not load or validate raw bytes. Full current() remains authoritative.
        """
        with self._read_connection() as db:
            row = db.execute("SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            snapshot = json.loads(row[0]) if row else idle_snapshot()
            batch_receipts.control_projection(db, snapshot)
            return snapshot

    def has_pending_maintenance(self):
        """Fresh maintenance metadata under the existing read/exclusive fence.

        Checking quarantine never needs to reserve a writer or reconstruct
        native traffic reports. Unknown maintenance markers still block.
        """
        return maintenance_pending(self.summary_snapshot())

    def observation_snapshot(self, round_id, *, hydrate=True):
        """Exact historical display evidence; never reserve a writer or hydrate a live probe."""
        with closing(sqlite3.connect(self.path.resolve(strict=True).as_uri() + "?mode=ro",
                             uri=True, timeout=10)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            row = db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (round_id,)).fetchone()
            if row is None:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            if hydrate:
                snapshot = batch_receipts.hydrate(db, snapshot)
                if db.execute("SELECT 1 FROM sqlite_master WHERE name='rtt_observations'").fetchone():
                    snapshot["rttObservations"] = {r[0]: json.loads(r[1]) for r in db.execute(
                        "SELECT traffic_action_id,observation FROM rtt_observations WHERE round_id=? AND generation=?",
                        (round_id, snapshot.get("generation")))}
            return snapshot

    def observation_display_snapshot(self, round_id):
        """Fresh display reports with raw binding/hash checks, without raw materialization.

        Public full snapshots and independent acceptance still hydrate every
        raw worker record. A display poll never grants mutation authority.
        """
        with self._read_connection() as db:
            row = db.execute('SELECT snapshot FROM rounds WHERE round_id=?',(round_id,)).fetchone()
            if row is None:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            batch_receipts.control_projection(db, snapshot)
            for action in snapshot.get('actions',[]):
                diagnostics = action.get('workerDiagnostics')
                if isinstance(diagnostics,dict) and 'rawRecordsRef' in diagnostics:
                    batch_receipts.receipt(db,snapshot,action)
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='rtt_observations'").fetchone():
                snapshot['rttObservations']={r[0]:json.loads(r[1]) for r in db.execute(
                    'SELECT traffic_action_id,observation FROM rtt_observations WHERE round_id=? AND generation=?',
                    (round_id,snapshot.get('generation')))}
            return snapshot

    def save_rtt_observation(self, round_id, generation, traffic_action_id, observation):
        """Sidecar diagnostics never advance the authoritative publication fence."""
        if not isinstance(observation, dict) or observation.get("roundId") != round_id or observation.get("generation") != generation:
            raise RoundConflict("RTT observation belongs to another round")
        with self.connection() as db:
            row = db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (round_id,)).fetchone()
            snapshot = json.loads(row[0]) if row else {}
            from backend.onprem.evidence.rtt import cohort_fingerprint
            if (snapshot.get("generation") != generation or snapshot.get("stage") not in {"measuring_baseline", "measuring_result"}
                    or observation.get("cohortSha256") != cohort_fingerprint(snapshot)
                    or not any(a.get("id") == traffic_action_id and a.get("kind") in {"traffic_window", "traffic_aggregate"}
                               and a.get("accepted") is True for a in snapshot.get("actions", []))):
                raise RoundConflict("RTT observation does not own a traffic window")
            encoded = json.dumps(observation, sort_keys=True, allow_nan=False)
            prior = db.execute("SELECT observation FROM rtt_observations WHERE round_id=? AND generation=? AND traffic_action_id=?",
                (round_id, generation, traffic_action_id)).fetchone()
            if prior and prior[0] != encoded:
                raise RoundConflict("RTT observation is immutable")
            db.execute("INSERT OR IGNORE INTO rtt_observations VALUES(?,?,?,?)", (round_id, generation, traffic_action_id, encoded))

    def released_snapshot_matches(self, snapshot):
        """Read-only proof that this exact snapshot is the latest released round."""
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("roundId"), str):
            return False
        with sqlite3.connect(self.path.resolve(strict=True).as_uri() + "?mode=ro",
                             uri=True, timeout=10) as db:
            db.execute("PRAGMA query_only=ON")
            row = db.execute(
                "SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1"
            ).fetchone()
            return bool(row and row[0] == snapshot["roundId"] and row[2] == 1
                        and batch_receipts.hydrate(db, json.loads(row[1])) == snapshot)

    def completed_snapshot(self, round_id):
        """Read one released, successful round from this ledger without mutation."""
        if not isinstance(round_id, str) or not round_id:
            raise RoundConflict("Completed round identity is invalid")
        with sqlite3.connect(self.path, timeout=10) as db:
            db.execute("PRAGMA query_only=ON")
            row = db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?",
                             (round_id,)).fetchone()
            if row is None or row[1] != 1:
                raise RoundConflict("Completed calibration round is unavailable")
            snapshot = batch_receipts.hydrate(db, json.loads(row[0]))
        if (snapshot.get("roundId") != round_id or snapshot.get("stage") != "completed"
                or snapshot.get("executionOutcome") != "passed"
                or snapshot.get("cleanupStatus") != "verified"):
            raise RoundConflict("Calibration round is not a passed completed round")
        return snapshot

    def batch_control(self):
        """Fresh compact ownership read, never a measurement/acceptance snapshot."""
        return self._read_control(ownership_only=False)

    def ownership_control(self):
        """Same fresh immutable reference checks; omit unused action copies."""
        return self._read_control(ownership_only=True)

    def _read_control(self, *, ownership_only):
        with self._read_connection() as db:
            row = db.execute("SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            return (self._batch_control_projection.read(db, row[0], ownership_only=ownership_only) if row else
                    batch_receipts.control_projection(db, idle_snapshot()))

    def replay_request(self, body):
        """Resolve retries before native reads, even after another round started."""
        fingerprint = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        with self.connection() as db:
            duplicate = db.execute("SELECT fingerprint,snapshot FROM rounds WHERE request_id=?",
                                   (body["requestId"],)).fetchone()
            if duplicate is None:
                return None
            if duplicate[0] != fingerprint:
                raise RequestIdConflict("requestId was already used for different input")
            return batch_receipts.hydrate(db, json.loads(duplicate[1]))

    def reserve(self, body, *, baseline_verified: bool, capabilities, fleet_lease=None):
        body = validate_round(body)
        fingerprint = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        with self.connection() as db:
            for existing in db.execute("SELECT snapshot FROM rounds"):
                if maintenance_pending(json.loads(existing[0])):
                    raise RoundConflict("Maintenance reservation is unresolved")
            duplicate = db.execute("SELECT fingerprint,snapshot FROM rounds WHERE request_id=?",
                                   (body["requestId"],)).fetchone()
            if duplicate:
                if duplicate[0] != fingerprint:
                    raise RequestIdConflict("requestId was already used for different input")
                return batch_receipts.hydrate(db, json.loads(duplicate[1]))
            if db.execute("SELECT 1 FROM rounds WHERE released=0").fetchone():
                raise RoundConflict("Previous round still owns reserved resources")
            if not baseline_verified or capabilities.get("start") is not True:
                raise RoundConflict("Fresh, verified clean resource baseline is required")
            if body["strategy"] != "none" and capabilities.get(body["strategy"] + "Policy") is not True:
                raise RoundConflict("Requested policy capability has not been verified")
            snapshot = idle_snapshot()
            previous = db.execute("SELECT snapshot FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            sequence = json.loads(previous[0])["sequence"] + 1 if previous else 1
            snapshot.update({"roundId": str(uuid4()), "stage": "preflight", "sequence": sequence,
                             "strategy": body["strategy"], "capabilities": deepcopy(capabilities),
                             "requestId": body["requestId"], "fleetLease": deepcopy(fleet_lease)})
            snapshot["allocation"] = {"baselineUes": body["baselineUes"], "events": body["events"],
                                      "total": body["baselineUes"] + sum(body["events"].values())}
            snapshot["requestedSliceUes"] = slice_counts(snapshot["allocation"])
            if "trafficMode" in body:
                snapshot["trafficMode"] = body["trafficMode"]
            if "serviceRequirements" in body:
                from backend.onprem.scenarios.service_requirements import ServiceRequirementCompiler
                snapshot["serviceRequirements"] = deepcopy(body["serviceRequirements"])
                snapshot["resolvedRequirements"] = ServiceRequirementCompiler.compile(
                    body["serviceRequirements"], snapshot["allocation"], traffic_mode=body.get("trafficMode"))
            from backend.onprem.scenarios.objectives import freeze_objectives
            frozen = freeze_objectives(getattr(self, "qos_objectives", None), snapshot["allocation"])
            if frozen is not None:
                snapshot["qosObjectives"] = frozen
            db.execute("INSERT INTO rounds(round_id,request_id,fingerprint,snapshot) VALUES(?,?,?,?)",
                       (snapshot["roundId"], body["requestId"], fingerprint, json.dumps(snapshot)))
            return snapshot

    def update(self, round_id, expected_sequence, patch):
        allowed = {"generation", "policyRevision", "observedAt", "stage", "executionOutcome",
                   "cleanupStatus", "counts", "perUe", "actions", "measurements", "errors",
                   "connectivityEvidence"}
        if set(patch) - allowed:
            raise ValueError("Patch attempts to change immutable allocation or ownership")
        with self.connection() as db:
            row = db.execute("SELECT snapshot,released FROM rounds WHERE round_id=?", (round_id,)).fetchone()
            if not row:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            if maintenance_pending(snapshot):
                raise RoundConflict("Maintenance reservation is unresolved")
            if "actions" in patch:
                before = {a["id"]: a["maintenance"] for a in snapshot["actions"] if "maintenance" in a}
                after = {a["id"]: a["maintenance"] for a in patch["actions"] if "maintenance" in a}
                if before != after:
                    raise RoundConflict("Maintenance requires a typed ledger transition")
            if row[1] or snapshot["sequence"] != expected_sequence:
                raise RoundConflict("Round snapshot was superseded or already released")
            target = patch.get("stage", snapshot["stage"])
            if target not in STAGES or target == "completed":
                raise ValueError("Completion requires independently verified release")
            if STAGES.index(target) < STAGES.index(snapshot["stage"]):
                raise ValueError("Round stage cannot move backwards")
            outcome = patch.get("executionOutcome", snapshot["executionOutcome"])
            if outcome not in (None, "passed", "failed", "cancelled"):
                raise ValueError("Unknown execution outcome")
            if snapshot["executionOutcome"] is not None and outcome != snapshot["executionOutcome"]:
                raise ValueError("Cleanup must preserve execution outcome")
            snapshot.update(deepcopy(patch))
            snapshot = batch_receipts.compact(db, snapshot)
            snapshot["sequence"] += 1
            db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(snapshot), round_id))
            return batch_receipts.hydrate(db, snapshot)

    def batch_checkpoint(self, round_id, generation, token, jobs, phase, diagnostics, *, raw=None, raw_sha=None):
        """Typed diagnostic CAS; raw is inserted once, never loaded for appends.

        BEGIN IMMEDIATE serializes current-sequence read and compact update.
        No accepted measurement/current-freshness claim is made by this receipt.
        """
        if (not batch_receipts.BatchCheckpoint.valid(phase, diagnostics)
                or not isinstance(token,str) or re.fullmatch(r'[a-f0-9]{32}',token) is None):
            raise ValueError('Invalid batch checkpoint')
        with self.connection() as db:
            row = db.execute('SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
            if not row or row[0] != round_id or row[2]:
                raise RoundConflict('Batch checkpoint owner changed')
            snapshot = json.loads(row[1])
            if snapshot['generation'] != generation or maintenance_pending(snapshot) or snapshot['stage']=='completed':
                raise RoundConflict('Batch checkpoint generation/maintenance changed')
            matches = [a for a in snapshot['actions'] if a.get('kind')=='traffic_window' and a.get('token')==token]
            if len(matches)!=1 or batch_receipts.encoded(matches[0].get('jobs')) != batch_receipts.encoded(jobs):
                raise RoundConflict('Batch checkpoint manifest changed')
            action = matches[0]
            bind = batch_receipts.binding(snapshot,action)
            stored = db.execute('SELECT binding_sha,raw_sha FROM batch_raw_receipts WHERE round_id=? AND action_id=?',
                                (round_id,action['id'])).fetchone()
            if stored is None:
                if not isinstance(raw,dict) or action.get('workerDiagnostics') is not None:
                    raise ValueError('Missing original immutable raw receipt')
                text = batch_receipts.encoded(raw)
                if len(text.encode()) > 8*1024*1024 or set(raw) - {j['key'] for j in jobs}:
                    raise ValueError('Invalid raw receipt size/identity')
                raw_sha = batch_receipts.digest(text)
                db.execute('INSERT INTO batch_raw_receipts VALUES(?,?,?,?,?)',
                           (round_id,action['id'],bind,raw_sha,text))
                points=[]
            else:
                if raw is not None or stored != (bind,raw_sha):
                    raise ValueError('Immutable raw receipt binding/hash changed')
                current=action.get('workerDiagnostics',{})
                if current.get('rawRecordsRef') != {'schema':'cityverse.batch-raw/v1','sha256':raw_sha}:
                    raise ValueError('Missing immutable raw receipt reference')
                points=current['checkpoints']
            point={'phase':phase,**diagnostics}
            if not points or points[-1]!=point: points.append(point)
            if len(points)>8: raise ValueError('Too many batch checkpoints')
            action['workerDiagnostics']={'schemaVersion':'cityverse.batch-unvalidated/v1',
                'validated':False,'effectVerified':False,'rawRecordsRef':{'schema':'cityverse.batch-raw/v1','sha256':raw_sha},
                'checkpoints':points}
            expected_sequence=snapshot['sequence']
            snapshot['sequence']+=1
            changed=db.execute('UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0',
                               (json.dumps(snapshot,allow_nan=False),round_id,row[1])).rowcount
            if changed!=1: raise RoundConflict('Batch checkpoint sequence superseded')
            return {'sequence':expected_sequence+1,'rawSha256':raw_sha}

    def _publication_owner(self, db, round_id, generation):
        """Private transition input, never an API/evidence projection.

        Compact validates the actual immutable raw hashes without parsing or
        copying raw reports into the action tree. Public hydration is unchanged.
        """
        row = db.execute('SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
        if not row or row[0] != round_id or row[2]:
            raise RoundConflict('Publication owner changed')
        snapshot = json.loads(row[1])
        if (type(generation) is not int or snapshot['generation'] != generation
                or maintenance_pending(snapshot) or snapshot['executionOutcome'] is not None):
            raise RoundConflict('Publication generation/maintenance/outcome changed')
        return row[1], batch_receipts.compact(db, snapshot)

    @staticmethod
    def _publication_commit(db, original, snapshot):
        snapshot['sequence'] += 1
        changed = db.execute('UPDATE rounds SET snapshot=? WHERE round_id=? AND snapshot=? AND released=0',
            (json.dumps(snapshot, allow_nan=False), snapshot['roundId'], original)).rowcount
        if changed != 1:
            raise RoundConflict('Publication snapshot superseded')
        return {'controlOnly': True, **{k:snapshot[k] for k in ('roundId','generation','sequence','stage')}}

    def reserve_batch_action(self, round_id, generation, journal):
        """Append a launch intent without hydrating earlier immutable raw reports.

        This is ownership metadata only: it cannot accept a measurement or alter
        prior evidence. Existing raw hashes are verified by _publication_owner.
        """
        return self.reserve_batch_actions(round_id, generation, [journal])

    def reserve_batch_actions(self, round_id, generation, journals):
        """Commit all cohort launch intents atomically before any worker starts."""
        if not isinstance(journals, list) or not 1 <= len(journals) <= 10:
            raise RoundConflict('Invalid batch intent cohort')
        if len(journals) > 1 and any(j.get('shardIndex') != i or j.get('shardCount') != len(journals)
                                     for i, j in enumerate(journals) if isinstance(j, dict)):
            raise RoundConflict('Batch intent cohort is incomplete')
        with self.connection() as db:
            original, snapshot = self._publication_owner(db, round_id, generation)
            for journal in journals:
                if (not isinstance(journal, dict) or journal.get('kind') != 'traffic_window'
                    or journal.get('mode') != 'batch' or journal.get('stage') != snapshot['stage']
                    or snapshot['stage'] not in ('measuring_baseline', 'measuring_result')
                    or journal.get('requested') is not True
                    or any(journal.get(k) is not False for k in
                           ('accepted', 'installed', 'effectVerified', 'cleanupVerified'))
                    or not isinstance(journal.get('id'), str) or not journal['id']
                    or not isinstance(journal.get('token'), str)
                    or re.fullmatch(r'[0-9a-f]{32}', journal['token']) is None
                    or not isinstance(journal.get('jobs'), list) or not journal['jobs']
                    or any(k in journal for k in ('workerDiagnostics', 'reports', 'maintenance'))
                    or any(a.get('id') == journal['id'] or a.get('token') == journal['token']
                           for a in snapshot['actions'])):
                    raise RoundConflict('Invalid or duplicate batch launch intent')
                snapshot['actions'].append(deepcopy(journal))
            # Also fence malformed references/reservations in the new intent.
            batch_receipts.control_projection(db, snapshot)
            return self._publication_commit(db, original, snapshot)

    def finish_batch_action(self, round_id, generation, identifier, *, token, jobs,
                            stage, reports, measurements, observed_at, finished_at):
        """Persist already-validated batch result; does NOT validate measurements.

        Caller must retain all original reducers/native/cleanup gates. This
        typed transition cannot replace immutable diagnostic raw or identity.
        """
        if stage not in ('measuring_baseline','measuring_result'):
            raise RoundConflict('Invalid batch publication stage')
        with self.connection() as db:
            original, snapshot = self._publication_owner(db, round_id, generation)
            matches = [a for a in snapshot['actions'] if a.get('id') == identifier]
            if (snapshot['stage'] != stage or len(matches) != 1
                    or matches[0].get('kind') != 'traffic_window' or matches[0].get('mode') != 'batch'
                    or matches[0].get('stage') != stage or matches[0].get('token') != token
                    or not batch_receipts.same_json(matches[0].get('jobs'), jobs)
                    or not isinstance(matches[0].get('workerDiagnostics'), dict)
                    or 'rawRecordsRef' not in matches[0]['workerDiagnostics']
                    or matches[0].get('accepted') is True):
                raise RoundConflict('Batch publication identity/stage changed')
            matches[0].update(accepted=True, installed=True, effectVerified=True,
                cleanupVerified=True, finishedAt=finished_at, reports=deepcopy(reports))
            snapshot.update(measurements=deepcopy(measurements), observedAt=observed_at)
            return self._publication_commit(db, original, snapshot)

    def finish_batch_shards(self, round_id, generation, identifiers, *, stage, jobs, reports,
                            shard_receipts, aggregate, measurements, observed_at, finished_at):
        """Atomically publish one exact, independently reduced multi-shard window."""
        if stage not in ('measuring_baseline', 'measuring_result'):
            raise RoundConflict('Invalid shard publication stage')
        with self.connection() as db:
            original, snapshot = self._publication_owner(db, round_id, generation)
            prior_ids = {identifier for a in snapshot['actions']
                         if a.get('kind') == 'traffic_aggregate' and a.get('stage') == stage
                         for identifier in a.get('shardActionIds', [])}
            windows = [a for a in snapshot['actions'] if a.get('kind') == 'traffic_window'
                       and a.get('stage') == stage and a.get('id') not in prior_ids]
            if (snapshot['stage'] != stage or not isinstance(identifiers, list)
                    or len(windows) != len(identifiers) or not 2 <= len(windows) <= 10
                    or [a.get('id') for a in windows] != identifiers
                    or [a.get('shardIndex') for a in windows] != list(range(len(windows)))
                    or not isinstance(shard_receipts, list) or len(shard_receipts) != len(windows)
                    or any(a.get('shardCount') != len(windows) or a.get('mode') != 'batch'
                           or a.get('cleanupVerified') is not False or a.get('accepted') is True
                           or not isinstance(a.get('workerDiagnostics'), dict)
                           or 'rawRecordsRef' not in a['workerDiagnostics'] for a in windows)
                    or any(receipt != {'actionId': a['id'], 'token': a['token'],
                                         'shardIndex': index, 'cleanupVerified': True}
                           for index, (a, receipt) in enumerate(zip(windows, shard_receipts)))
                    or not batch_receipts.same_json([j for a in windows for j in a['jobs']], jobs)
                    or not isinstance(reports, list) or len(reports) != len(jobs)
                    or len(jobs) != 2 * len(snapshot.get('perUe', []))
                    or {(j.get('supi'), j.get('direction')) for j in jobs}
                       != {(r['supi'], direction) for r in snapshot['perUe'] for direction in ('ul', 'dl')}
                    or any(not isinstance(report, dict) or report.get('direction') != job.get('direction')
                           or not isinstance(report.get('binding'), dict)
                           or report['binding'].get('supi') != job.get('supi')
                           or report.get('source') != 'native-iperf3-receiver'
                           or any(type(report.get(k)) not in (int, float) or not math.isfinite(report[k])
                                  for k in ('effectiveStartedAt', 'effectiveFinishedAt'))
                           for job, report in zip(jobs, reports))
                    or not isinstance(aggregate, dict)
                    or set(aggregate) not in ({'effectiveStartedAt', 'effectiveFinishedAt', 'flowCount', 'source'},
                                             {'effectiveStartedAt', 'effectiveFinishedAt', 'flowCount', 'source', 'accountingObservation'})
                    or aggregate['flowCount'] != len(jobs)
                    or aggregate['source'] != 'native-iperf3-receiver'
                    or any(type(aggregate[k]) not in (int, float) or not math.isfinite(aggregate[k])
                           for k in ('effectiveStartedAt', 'effectiveFinishedAt'))
                    or aggregate['effectiveStartedAt'] != max(r['effectiveStartedAt'] for r in reports)
                    or aggregate['effectiveFinishedAt'] != min(r['effectiveFinishedAt'] for r in reports)
                    or aggregate['effectiveFinishedAt'] - aggregate['effectiveStartedAt'] < 8):
                raise RoundConflict('Incomplete or altered shard publication')
            from backend.onprem.traffic.protocol import AccountingObservation
            clocked = any('accounting_timestamp' in report.get(side, {}).get('start', {})
                          for report in reports for side in ('client', 'server'))
            observation = aggregate.get('accountingObservation')
            boot_ids = {a.get('detachedReservation', {}).get('clockBootId') for a in windows}
            if ((clocked and (len(boot_ids) != 1 or None in boot_ids or not AccountingObservation.valid(
                    observation, boot_id=next(iter(boot_ids)))))
                    or (not clocked and 'accountingObservation' in aggregate)):
                raise RoundConflict('Shard accounting observation is missing or belongs to another boot')
            offset = 0
            for window in windows:
                count = len(window['jobs'])
                window.update(accepted=True, installed=True, effectVerified=True,
                              cleanupVerified=True, finishedAt=finished_at,
                              reports=deepcopy(reports[offset:offset+count]))
                offset += count
            snapshot['actions'].append({'id': str(uuid4()), 'kind': 'traffic_aggregate',
                'stage': stage, 'shardActionIds': deepcopy(identifiers),
                **deepcopy(aggregate), 'accepted': True, 'cleanupVerified': True,
                'requested': False, 'installed': False,
                'effectVerified': True, 'finishedAt': finished_at})
            snapshot.update(measurements=deepcopy(measurements), observedAt=observed_at)
            return self._publication_commit(db, original, snapshot)

    def publish_batch_results(self, cursor):
        """Exact successor of validated result publication, original clock kept."""
        if not isinstance(cursor, dict) or cursor.get('controlOnly') is not True:
            raise RoundConflict('Publication cursor required')
        with self.connection() as db:
            original, snapshot = self._publication_owner(db, cursor.get('roundId'), cursor.get('generation'))
            if (type(cursor.get('sequence')) is not int or snapshot['sequence'] != cursor['sequence']
                    or snapshot['stage'] != 'measuring_result' or cursor.get('stage') != 'measuring_result'):
                raise RoundConflict('Result publication sequence/stage changed')
            aggregates = [a for a in snapshot['actions'] if a.get('kind') == 'traffic_aggregate'
                          and a.get('stage') == 'measuring_result']
            latest_ids = aggregates[-1].get('shardActionIds', []) if aggregates else []
            windows = [a for a in snapshot['actions'] if a.get('kind') == 'traffic_window'
                       and a.get('stage') == 'measuring_result'
                       and (not aggregates or a.get('id') in latest_ids)]
            single = len(windows) == 1 and not aggregates
            sharded = (bool(aggregates) and 2 <= len(windows) <= 10
                       and latest_ids == [a.get('id') for a in windows]
                       and aggregates[-1].get('flowCount') == 2 * len(snapshot.get('perUe', []))
                       and all(aggregates[-1].get(k) is True for k in
                               ('accepted', 'cleanupVerified', 'effectVerified')))
            if (not (single or sharded) or any(a.get(k) is not True for a in windows
                    for k in ('accepted','installed','effectVerified','cleanupVerified'))):
                raise RoundConflict('Verified batch result required')
            snapshot.update(stage='results_ready', executionOutcome='passed')
            return self._publication_commit(db, original, snapshot)

    def complete(self, round_id, expected_sequence, release_proof):
        common = {"trafficStopped", "policiesAbsent", "rulesRestored"}
        legacy_release = release_proof.get("uesReleased") is True and release_proof.get("podsAbsent") is True
        persistent_release = (release_proof.get("ueLeaseReleased") is True
                              and release_proof.get("fleetPreserved") is True
                              and release_proof.get("uesReleased") is False
                              and release_proof.get("podsAbsent") is False)
        if any(release_proof.get(key) is not True for key in common) or not (legacy_release or persistent_release):
            raise RoundConflict("Incomplete release proof; reservation remains active")
        with self.connection() as db:
            row = db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (round_id,)).fetchone()
            if not row:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            if maintenance_pending(snapshot):
                raise RoundConflict("Maintenance reservation is unresolved")
            if snapshot["sequence"] != expected_sequence or snapshot["stage"] != "cleaning":
                raise RoundConflict("Completion requires current cleaning snapshot")
            if snapshot["executionOutcome"] is None:
                raise RoundConflict("Execution outcome must be recorded before completion")
            # This exact pending observation is resolved by the verified release;
            # preserve execution failures and all other cleanup diagnostics.
            snapshot["errors"] = [error for error in snapshot["errors"]
                                  if error != "Cleanup probe: release.known_resources_remain"]
            snapshot.update(stage="completed", cleanupStatus="verified", sequence=expected_sequence + 1,
                            releaseProof=deepcopy(release_proof))
            db.execute("UPDATE rounds SET snapshot=?,released=1 WHERE round_id=?", (json.dumps(snapshot), round_id))
            return batch_receipts.hydrate(db, snapshot)


    def reserve_maintenance(self, plan, *, plan_sha256, drain, now):
        """Startup-only admission after OS fencing; neither dispatch nor network proof.

        The caller must independently establish graceful old-helper drain. The
        immutable operator plan contains ONLY the old epoch, never a guessed new ID.
        """
        required = {"schema", "id", "roundId", "generation", "actionId", "token", "jobsDigest",
                    "issuedAt", "expiresAt", "oldIdentity", "drainDigest"}
        if (not isinstance(plan, dict) or set(plan) != required or
                plan["schema"] != "cityverse.retired-epoch-plan/v1" or
                maintenance_digest(plan) != plan_sha256):
            raise RoundConflict("Invalid immutable maintenance plan")
        if not _maintenance_uuid(plan["id"]):
            raise RoundConflict("Invalid maintenance identity")
        old_fields = {"context", "namespace", "node", "nodeBootId", "pod", "podUid", "containerName",
                      "image", "oldContainerId", "oldPidNamespace", "oldPid", "oldStartTicks", "oldPid1",
                      "otherIdentitiesDigest", "bindingsDigest", "archiveDigest"}
        if not isinstance(plan["oldIdentity"], dict) or set(plan["oldIdentity"]) != old_fields:
            raise RoundConflict("Old container epoch is required")
        old = plan["oldIdentity"]
        from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
        if (old["containerName"] != "traffic" or old["image"] != TRAFFIC_IMAGE or
                not re.fullmatch(r"containerd://[0-9a-f]{64}", str(old["oldContainerId"])) or
                not re.fullmatch(r"pid:\[[1-9][0-9]*\]", str(old["oldPidNamespace"])) or
                any(type(old[k]) is not int or old[k] <= 0 for k in ("oldPid", "oldStartTicks")) or
                any(not re.fullmatch(r"[0-9a-f]{64}", str(old[k])) for k in
                    ("otherIdentitiesDigest", "bindingsDigest", "archiveDigest")) or
                not isinstance(old["oldPid1"], dict) or set(old["oldPid1"]) != {"pid", "comm", "startTicks"} or
                type(old["oldPid1"].get("pid")) is not int or old["oldPid1"]["pid"] != 1 or
                type(old["oldPid1"].get("startTicks")) is not int or old["oldPid1"]["startTicks"] <= 0 or
                type(old["oldPid1"].get("comm")) is not str or
                not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", old["oldPid1"]["comm"]) or
                not _maintenance_uuid(old["nodeBootId"]) or not _maintenance_uuid(old["podUid"]) or
                any(not isinstance(old[k], str) or not old[k] or len(old[k]) > 256 for k in
                    ("context", "namespace", "node", "nodeBootId", "pod", "podUid"))):
            raise RoundConflict("Invalid original container identity")
        if (not isinstance(drain, dict) or maintenance_digest(drain) != plan["drainDigest"] or
                drain.get("schema") != "cityverse.native-helper-drain/v1" or
                any(drain.get(k) is not True for k in
                    ("graceful", "controllerDrained", "roundTaskDrained", "transportsDrained", "processExited")) or
                drain.get("roundId") != plan["roundId"] or
                drain.get("generation") != plan["generation"]):
            raise RoundConflict("Explicit graceful helper drain is required")
        now = _maintenance_time(now)
        issued, expires = _maintenance_time(plan["issuedAt"]), _maintenance_time(plan["expiresAt"])
        if not issued <= now < expires <= issued + 900 or not issued <= _maintenance_time(drain.get("observedAt")) <= now:
            raise RoundConflict("Maintenance authorization expired or future dated")
        def transition(snapshot, action):
            existing = action.get("maintenance")
            if existing:
                if existing.get("id") == plan["id"] and existing.get("planSha256") == plan_sha256:
                    return False
                raise RoundConflict("Existing maintenance cannot be replaced")
            if any("maintenance" in a and a is not action for a in snapshot["actions"]):
                raise RoundConflict("Another maintenance action exists")
            if maintenance_digest(action.get("jobs")) != plan["jobsDigest"]:
                raise RoundConflict("Maintenance jobs changed")
            if maintenance_digest(action.get("bindings")) != old["bindingsDigest"]:
                raise RoundConflict("Maintenance bindings changed")
            jobs = action.get("jobs")
            if not isinstance(jobs, list) or not 1 <= len(jobs) <= 100 or any(
                    j.get("receiver_pod") != old["pod"] or j.get("receiver_uid") != old["podUid"] for j in jobs):
                raise RoundConflict("Maintenance receiver identity changed")
            action["maintenance"] = {"id": plan["id"], "state": "reserved",
                "planSha256": plan_sha256, "plan": deepcopy(plan), "drain": deepcopy(drain),
                "actionId": action["id"], "token": action["token"], "reservedAt": now}
            return True
        return self._maintenance_transition(plan["roundId"], plan["generation"], plan["actionId"], plan["token"], transition)

    def _maintenance_transition(self, round_id, generation, action_id, token, transition):
        if (type(generation) is not int or not 0 < generation < 2**63 or
                not _maintenance_uuid(round_id) or not _maintenance_uuid(action_id) or
                type(token) is not str or not re.fullmatch(r"[0-9a-f]{32}", token)):
            raise RoundConflict("Invalid maintenance owner identity")
        with self.connection() as db:
            row = db.execute("SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            if not row or row[0] != round_id or row[2]:
                raise RoundConflict("Maintenance does not own current round")
            snapshot = json.loads(row[1])
            if (snapshot["generation"] != generation or snapshot["stage"] != "cleaning" or
                    snapshot["executionOutcome"] not in ("failed", "cancelled")):
                raise RoundConflict("Maintenance requires failed owned cleanup")
            matches = [a for a in snapshot["actions"] if a.get("id") == action_id]
            if (len(matches) != 1 or matches[0].get("kind") != "traffic_window" or
                    matches[0].get("mode") != "batch" or matches[0].get("token") != token or
                    matches[0].get("cleanupVerified") is not False):
                raise RoundConflict("Maintenance traffic ownership changed")
            if transition(snapshot, matches[0]):
                snapshot["sequence"] += 1
                db.execute("UPDATE rounds SET snapshot=? WHERE round_id=?", (json.dumps(snapshot, allow_nan=False), round_id))
            return batch_receipts.hydrate(db, snapshot)

    def claim_maintenance(self, approval, *, authorization_sha256, original_receipt, now):
        """One-shot claim only; replay cannot grant dispatch after lost acknowledgement."""
        now = _maintenance_time(now)
        if (maintenance_digest(approval) != authorization_sha256 or
                not _maintenance_time(approval["issuedAt"]) <= now < _maintenance_time(approval["expiresAt"]) <= approval["issuedAt"] + 900):
            raise RoundConflict("Invalid closure authorization")
        receipt_fields = {"schema", "approvalDigest", "approvalId", "reservationId",
                          "roundId", "generation", "actionId", "token", "oldContainerId", "newContainerId",
                          "proofDigest", "evidenceValidity"}
        expected_receipt = {key: approval[key] for key in ("approvalId", "reservationId", "roundId",
                            "generation", "actionId", "token", "oldContainerId", "newContainerId")}
        expected_receipt.update(schema="cityverse.retired-container-closure/v1", approvalDigest=authorization_sha256,
                                evidenceValidity=False)
        if (not isinstance(original_receipt, dict) or set(original_receipt) != receipt_fields or
                any(original_receipt.get(k) != v for k, v in expected_receipt.items()) or
                original_receipt.get("evidenceValidity") is not False or
                not re.fullmatch(r"[0-9a-f]{64}", str(original_receipt.get("proofDigest")))):
            raise RoundConflict("Original validated closure receipt required at claim")
        def transition(snapshot, action):
            record = action.get("maintenance", {})
            if (record.get("state") != "reserved" or record.get("id") != approval["reservationId"] or
                    record.get("planSha256") != approval["planDigest"]):
                raise RoundConflict("Closure claim is unavailable; do not replay")
            old = record["plan"]["oldIdentity"]
            if any(approval.get(key) != value for key, value in old.items()):
                raise RoundConflict("Closure authorization changed old epoch")
            record.update(state="closure_claimed", authorizationSha256=authorization_sha256,
                          approvalId=approval["approvalId"], authorization=deepcopy(approval),
                          originalReceipt=deepcopy(original_receipt), claimedAt=now)
            return True
        return self._maintenance_transition(approval["roundId"], approval["generation"], approval["actionId"], approval["token"], transition)

    def acknowledge_maintenance(self, round_id, generation, action_id, token, *, receipt, now):
        """Called only after trusted physical collector + fixed-worker readback.

        No startup or HTTP path calls this method in this implementation batch.
        """
        now = _maintenance_time(now)
        def transition(snapshot, action):
            record = action.get("maintenance", {})
            if record.get("state") not in ("closure_claimed", "unknown"):
                raise RoundConflict("No matching closure claim")
            expected = {"reservationId": record["id"], "planDigest": record["planSha256"],
                        "approvalDigest": record["authorizationSha256"], "actionId": action_id,
                        "token": token, "evidenceValidity": False}
            if (not isinstance(receipt, dict) or any(receipt.get(k) != v for k, v in expected.items()) or
                    receipt.get("originalReceipt") != record.get("originalReceipt") or
                    receipt.get("evidenceValidity") is not False or
                    receipt.get("closedReadbackVerified") is not True or
                    not record["claimedAt"] <= _maintenance_time(receipt.get("observedAt")) <= now or
                    receipt["observedAt"] < record.get("unknownAt", record["claimedAt"]) or
                    now - receipt["observedAt"] > 15):
                raise RoundConflict("Fresh independent closure acknowledgement required")
            record.update(state="acknowledged", acknowledgement=deepcopy(receipt), acknowledgedAt=now)
            return True
        return self._maintenance_transition(round_id, generation, action_id, token, transition)

    def mark_maintenance_unknown(self, round_id, generation, action_id, token, *, now):
        """Persist uncertain dispatch; expiry and restart never reset launch permission."""
        now = _maintenance_time(now)
        def transition(snapshot, action):
            record = action.get("maintenance", {})
            if record.get("state") not in ("closure_claimed", "unknown"):
                raise RoundConflict("No dispatched maintenance claim")
            record.update(state="unknown", unknownAt=now)
            return True
        return self._maintenance_transition(round_id, generation, action_id, token, transition)
