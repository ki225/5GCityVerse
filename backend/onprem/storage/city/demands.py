"""Persist owner-scoped city demand revisions and their intent admission journal."""
from copy import deepcopy
from datetime import datetime, timedelta
import hashlib
import json
import time
from backend.onprem.domain.evidence.measurements import received, receiving_at, receiver_time, receiver_matches
from backend.onprem.core.time_codec import COMMISSION_WINDOW
from uuid import uuid4

from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.intents.city_resolution import PUBLIC_SOURCE_FIELDS
from backend.onprem.storage.core.connection import Journal
from backend.onprem.storage.core.codec import dumps
from backend.onprem.storage.scenario import events


OFFER_LIFETIME = timedelta(minutes=10)


def _read_source(raw):
    # Project older revisions without carrying retired metadata into new drafts.
    return {k: v for k, v in json.loads(raw).items() if k in PUBLIC_SOURCE_FIELDS}


def _instant(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def encoded(value):
    return dumps(value, ascii=False)


def fail(status, code, detail):
    raise ApplicationError(status, code, detail)


class CityDemandRepository(Journal):
    def __init__(self, path):
        super().__init__(path, timeout=5, row=True)

    def initialize(self):
        with self.write(mode='create', row=False, begin=None) as db:
            events.initialize(db)
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_runs ("
                       "run_id TEXT PRIMARY KEY, city_id TEXT NOT NULL, "
                       "head_revision INTEGER NOT NULL, state TEXT NOT NULL, created_at TEXT NOT NULL, "
                       "updated_at TEXT NOT NULL, frozen_at TEXT, request_id TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_versions ("
                       "run_id TEXT NOT NULL, revision TEXT NOT NULL, source_json TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(run_id,revision))")
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_startup_inputs ("
                       "run_id TEXT PRIMARY KEY, revision TEXT NOT NULL, bundle_json TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_offers ("
                       "offer_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, revision TEXT NOT NULL, terms_json TEXT NOT NULL, "
                       "status TEXT NOT NULL, choice INTEGER, result_revision TEXT, created_at TEXT NOT NULL, settled_at TEXT)")

            db.execute("CREATE TABLE IF NOT EXISTS city_demand_origins (run_id TEXT PRIMARY KEY, origin_json TEXT NOT NULL)")

    @staticmethod
    def _origin(db, run_id):
        origin = db.execute("SELECT origin_json FROM city_demand_origins WHERE run_id=?", (run_id,)).fetchone()
        return json.loads(origin[0]) if origin else None

    @staticmethod
    def _run(db, city_id, run_id):
        row = db.execute("SELECT * FROM city_demand_runs WHERE run_id=? AND city_id=?",
                         (run_id, city_id)).fetchone()
        if row is None:
            fail(404, "draft.not_found", "Scenario demand not found")
        return row

    @staticmethod
    def _source(db, row, revision):
        stored = db.execute("SELECT source_json FROM city_demand_versions WHERE run_id=? AND revision=?",
                            (row["run_id"], revision)).fetchone()
        if stored is None:
            fail(404, "draft.revision_not_found", "Exact demand revision not found")
        return _read_source(stored[0])

    @staticmethod
    def _native_started(db, run_id):
        return db.execute("SELECT 1 FROM scenario_submissions WHERE round_id=? "
                          "UNION ALL SELECT 1 FROM rounds WHERE round_id=? LIMIT 1",
                          (run_id, run_id)).fetchone() is not None

    def _view(self, db, row, revision=None):
        revision = revision or str(row["head_revision"])
        source = self._source(db, row, revision)
        native = self._native_started(db, row["run_id"])
        frozen = row["state"] == "frozen" or native
        historical = revision != str(row["head_revision"])
        reasons = (["scenario_demands_frozen"] if frozen else []) + (["historical_revision"] if historical else [])
        result = {
            "schemaVersion": "cityverse.scenario-demands/v1", "scenarioRunId": row["run_id"],
            "cityDefinitionRef": source["cityDefinitionRef"], "scenarioDemandRef": source["scenarioDemandRef"],
            "revision": revision, "status": "frozen" if frozen else "draft", "editable": not frozen and not historical,
            "serviceDemands": source["serviceDemands"],
            "catalogRef": {"version": source["catalog"]["version"], "digest": source["catalog"]["digest"]},
            "createdAt": row["created_at"], "updatedAt": row["updated_at"], "frozenAt": row["frozen_at"],
            "frozenRevision": str(row["head_revision"]) if frozen else None,
            "reasonCodes": reasons,
            "nativeExecution": self._native_execution(db, row, revision),
        }
        if "managementGoals" in source:
            result["managementGoals"] = source["managementGoals"]
        origin = self._origin(db, row["run_id"])
        if origin:
            result["intentOrigin"] = origin
        result['orchestration'] = self._discussion_view(db, row, source['scenarioDemandRef']['revision'])
        if "managementGoals" in source:
            report = self._management_report(db, row["run_id"], revision, result["nativeExecution"],
                                             source["managementGoals"])
            if report:
                result["managementReport"] = report
        return result

    @staticmethod
    def _management_report(db, run_id, revision, execution, goals):
        from backend.onprem.domain.scenarios.management_report import new_report, project
        saved = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run_id,)).fetchone()
        if saved:
            snapshot = json.loads(saved[0])
            if snapshot['startupReceipt']['scenarioRevision'] != revision:
                return None
        elif execution['submission']:
            stage = 'queued' if execution['status'] == 'queued' else 'unavailable'
            queue = execution['submission']['queueId']
            body = db.execute('SELECT body FROM scenario_submissions WHERE queue_id=?', (queue,)).fetchone()
            intent_id = json.loads(body[0]).get('intentId')
            snapshot = dict(stage=stage, managementReport=new_report(run_id, revision, intent_id, goals))
        else:
            return None
        return project(snapshot).get('managementReport')

    def intent_source(self, city_id, run_id, revision):
        with self.read() as db:
            row = db.execute('SELECT v.source_json FROM city_demand_versions v JOIN city_demand_runs r '
                             'ON r.run_id=v.run_id WHERE r.city_id=? AND v.run_id=? AND v.revision=?',
                             (city_id, run_id, revision)).fetchone()
        if row is None:
            fail(404, 'draft.not_found', 'Scenario demand revision was not found')
        return _read_source(row[0])

    def discussion_view(self, city_id, run_id, revision, *, targets=None):
        with self.read() as db:
            row = db.execute('SELECT * FROM city_demand_runs WHERE city_id=? AND run_id=?',
                             (city_id, run_id)).fetchone()
            if row is None:
                fail(404, 'draft.not_found', 'Scenario demand was not found')
            return self._discussion_view(db, row, revision, targets=targets)

    def discussion_for_run(self, run_id):
        with self.read() as db:
            row = db.execute('SELECT * FROM city_demand_runs WHERE run_id=?', (run_id,)).fetchone()
            if row is None:
                fail(404, 'draft.not_found', 'Scenario demand was not found')
            return self._discussion_view(db, row, str(row['head_revision']))

    def _discussion_view(self, db, row, revision, *, targets=None):
        from backend.onprem.domain.intents.discussion_readmodel import empty_discussion
        from backend.onprem.domain.scenarios.decision_results import discussion
        run = row['run_id']
        empty = empty_discussion(run)
        saved = db.execute('SELECT snapshot FROM rounds WHERE round_id=?', (run,)).fetchone()
        if saved:
            snapshot = json.loads(saved[0])
            if snapshot['startupReceipt']['scenarioRevision'] == revision:
                view = discussion(snapshot)
                if targets is not None:
                    from backend.onprem.domain.intents.intent_report import project
                    from backend.onprem.domain.scenarios.round_verdict import round_verdict
                    view.update(project(snapshot.get("stage"), round_verdict(snapshot, targets),
                                        contract=snapshot.get("intentContract"), observed_at=snapshot.get("observedAt"),
                                        quality_targets=targets, handoff=snapshot.get("humanHandoff"),
                                        recovery=snapshot.get("intentRecovery"), control=snapshot.get("iterationControl")))
                return view
        return empty

    @staticmethod
    def _startup(db, run_id, revision):
        row = db.execute("SELECT bundle_json FROM city_demand_startup_inputs WHERE run_id=? AND revision=?",
                         (run_id, revision)).fetchone()
        return json.loads(row[0]) if row else None

    def startup(self, city_id, run_id, revision):
        with self.read() as db:
            row = self._run(db, city_id, run_id)
            if row["state"] != "frozen" or str(row["head_revision"]) != revision:
                fail(409, "draft.not_frozen", "Exact final demand revision must be frozen")
            bundle = self._startup(db, run_id, revision)
            if bundle is None:
                fail(409, "draft.source_manifest_unavailable", "Frozen scenario has no startup inputs")
            return bundle

    def _native_execution(self, db, row, revision):
        result = {"status": "not_started", "operationRef": None, "submission": None,
                  "demands": [], "qualityVerified": False}
        if revision != str(row["head_revision"]):
            return result
        bundle = self._startup(db, row["run_id"], revision)
        if bundle is None:
            if self._native_started(db, row["run_id"]):
                result["status"] = "unknown"
            return result
        request_id = bundle["payload"]["requestId"]
        submission = db.execute("SELECT queue_id,request_id,state,round_id,error_code FROM scenario_submissions "
                                "WHERE request_id=? AND round_id=? ORDER BY ordinal DESC LIMIT 1", (request_id, row["run_id"])).fetchone()
        if submission is None:
            return result
        result["operationRef"] = {"kind": "scenario_startup", "operationId": request_id}
        result["submission"] = dict(zip(("queueId", "requestId", "status", "roundId", "errorCode"), submission))
        result["submission"]["schemaVersion"] = "cityverse.scenario-submission/v1"
        result["status"] = {"active": "running", "dispatching": "unknown"}.get(submission[2], submission[2])
        if result["status"] not in {"running", "queued", "blocked", "failed", "cancelled", "completed"}:
            result["status"] = "unknown"
        stored = db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (row["run_id"],)).fetchone()
        if stored is not None:
            snapshot = json.loads(stored[0])
            receipt = snapshot.get("startupReceipt") or {}
            now = time.time()
            result["demands"] = [{k: d[k] for k in (
                "demandId", "ueId", "state", "step", "reason", "position", "positionSource",
                "expectedGnbId", "actualGnbId", "previousGnbId", "reattachStarted", "pduSessionId", "applicationReady", "trafficRunIds", "subIntentTasks",
                "receiverMeasurement", "measurementError", "cleanupStatus", "cleanupError") if d.get(k) is not None}
                | {**({"registrationObserved": True} if d.get("registered") else {}),
                   "receiverTrafficObserved": receiving_at(d, now) is not None}
                for d in receipt["demands"]]
            from backend.onprem.domain.scenarios.lifecycle import round_released
            if not round_released(snapshot):
                for item, row in zip(result["demands"], receipt.get("demands", ())):
                    sample = item.get("receiverMeasurement") or {}
                    closed = receiver_time(sample)
                    if closed is None or not COMMISSION_WINDOW.contains_age(now - closed) or not receiver_matches(row, sample):
                        item.pop("receiverMeasurement", None)
                result["manualEndAvailable"] = True
            else:
                for item in result["demands"]:
                    item["receiverTrafficObserved"] = received(item.get("receiverMeasurement"))
            result["status"] = {"starting": "running", "cleaning": "running"}.get(snapshot["stage"], snapshot["stage"])
        return result

    @staticmethod
    def _write_version(db, run_id, revision, source, now):
        text = encoded(source)
        db.execute("INSERT INTO city_demand_versions VALUES(?,?,?,?)",
                   (run_id, revision, text, now))
        events.emit(db, run_id, 'user', 'draft_saved', revision=revision)

    def create(self, request, source, now, *, origin=None):
        city_id = request["cityDefinitionRef"]["cityId"]
        with self.write() as db:
            run_id = "sc08-" + str(uuid4())
            source = deepcopy(source)
            source["scenarioDemandRef"] = {"scenarioRunId": run_id, "revision": "1"}
            db.execute("INSERT INTO city_demand_runs VALUES(?,?,?,?,?,?,?,?)",
                       (run_id, city_id, 1, "draft", now, now, None, request["requestId"]))
            self._write_version(db, run_id, "1", source, now)
            if origin:
                db.execute("INSERT INTO city_demand_origins VALUES(?,?)", (run_id, encoded(origin)))
            return self._view(db, self._run(db, city_id, run_id))

    def get(self, city_id, run_id, revision=None):
        with self.read() as db:
            return self._view(db, self._run(db, city_id, run_id), revision)

    def latest_editable(self, city_id):
        """The draft the operator continues after a refresh, or None.

        The newest draft that can still be edited (not frozen, never started) wins; when several coexist the most
        recently updated one is chosen, ties going to the later run id. A newer frozen draft that never produced a
        round (a freeze whose start failed or was interrupted) is returned with editable=False so the UI copies it.
        """
        with self.read() as db:
            rows = db.execute("SELECT run_id, head_revision, state FROM city_demand_runs WHERE city_id=? "
                              "ORDER BY updated_at DESC, run_id DESC", (city_id,)).fetchall()
            for row in rows:
                run = row["run_id"]
                if row["state"] == "draft" and not self._native_started(db, run):
                    return dict(runId=run, revision=str(row["head_revision"]), editable=True)
                if row["state"] == "frozen" and db.execute("SELECT 1 FROM rounds WHERE round_id=?", (run,)).fetchone() is None:
                    return dict(runId=run, revision=str(row["head_revision"]), editable=False)
                if row["state"] == "draft":
                    continue
                break  # a frozen draft that ran: older drafts are history, not work in progress
        return None

    def source(self, city_id, run_id, revision=None, *, require_frozen=False, with_origin=False):
        with self.read() as db:
            row = self._run(db, city_id, run_id)
            selected = revision or str(row["head_revision"])
            if require_frozen:
                if row["state"] != "frozen":
                    fail(409, "draft.not_frozen", "Exact scenario demands must be frozen before admission")
                if selected != str(row["head_revision"]):
                    fail(409, "draft.version_conflict", "Only the frozen final revision can be admitted")
            self._view(db, row, selected)
            source = self._source(db, row, selected)
            return (source, self._origin(db, run_id)) if with_origin else source

    def update(self, city_id, run_id, expected_revision, demands, now, validate):
        with self.write() as db:
            row = self._editable(db, city_id, run_id, expected_revision)
            self._revise(db, row, demands, now, validate)
            return self._view(db, self._run(db, city_id, run_id))

    def _editable(self, db, city_id, run_id, expected_revision):
        row = self._run(db, city_id, run_id)
        if row["state"] != "draft" or self._native_started(db, run_id):
            fail(409, "draft.frozen", "Started or frozen scenario demands cannot be edited")
        if expected_revision != str(row["head_revision"]):
            fail(409, "draft.version_conflict", "Scenario demand revision changed")
        return row

    def _revise(self, db, row, demands, now, validate):
        run_id = row["run_id"]
        source = self._source(db, row, str(row["head_revision"]))
        source["serviceDemands"] = deepcopy(demands)
        revision = str(row["head_revision"] + 1)
        source["scenarioDemandRef"]["revision"] = revision
        validate(source)
        self._write_version(db, run_id, revision, source, now)
        db.execute("UPDATE city_demand_runs SET head_revision=?,updated_at=? WHERE run_id=?",
                   (int(revision), now, run_id))
        self._supersede(db, run_id, now)
        return revision

    @staticmethod
    def _supersede(db, run_id, now):
        db.execute("UPDATE city_demand_offers SET status='superseded',settled_at=? "
                   "WHERE run_id=? AND status='pending'", (now, run_id))

    @staticmethod
    def _offer_view(row):
        terms = json.loads(row["terms_json"])
        return {"offerId": row["offer_id"], "revision": row["revision"], "terms": terms,
                "status": row["status"], "choice": row["choice"], "resultRevision": row["result_revision"],
                "createdAt": row["created_at"], "settledAt": row["settled_at"], "expiresAt": terms.get("expiresAt")}

    def offer(self, city_id, run_id, revision, terms, now):
        offer_id = "offer-" + str(uuid4())
        expires = _instant(now) + OFFER_LIFETIME
        terms = dict(terms, expiresAt=expires.isoformat().replace("+00:00", "Z"))
        with self.write() as db:
            self._editable(db, city_id, run_id, revision)
            self._supersede(db, run_id, now)
            db.execute("INSERT INTO city_demand_offers VALUES(?,?,?,?,?,?,?,?,?)",
                       (offer_id, run_id, revision, encoded(terms), "pending", None, None, now, None))
            return self._offer_view(db.execute("SELECT * FROM city_demand_offers WHERE offer_id=?",
                                               (offer_id,)).fetchone())

    def history(self, city_id, run_id, now=None):
        with self.read() as db:
            self._run(db, city_id, run_id)
            rows = db.execute("SELECT * FROM city_demand_offers WHERE run_id=? ORDER BY rowid DESC LIMIT 50",
                              (run_id,)).fetchall()
            offers = [self._offer_view(row) for row in rows]
            for offer in offers:
                if now and offer["status"] == "pending" and offer["expiresAt"] and _instant(now) >= _instant(offer["expiresAt"]):
                    offer.update(status="expired", settledAt=offer["expiresAt"])
            return offers

    def settle(self, city_id, run_id, revision, offer_id, index, now, validate):
        with self.write() as db:
            row = self._editable(db, city_id, run_id, revision)
            offer = db.execute("SELECT * FROM city_demand_offers WHERE offer_id=? AND run_id=?",
                               (offer_id, run_id)).fetchone()
            if offer is None:
                fail(404, "negotiation.not_found", "Offer not found")
            if offer["status"] != "pending" or offer["revision"] != revision:
                fail(409, "negotiation.not_pending", "Offer is no longer pending")
            terms = json.loads(offer["terms_json"])
            expired = "expiresAt" in terms and _instant(now) >= _instant(terms["expiresAt"])
            status, result_revision = "expired" if expired else "rejected", None
            if index is not None and not expired:
                alternatives = terms["alternatives"]
                if type(index) is not int or not 0 <= index < len(alternatives):
                    fail(422, "negotiation.invalid_choice", "Offer alternative does not exist")
                status = "accepted"
            db.execute("UPDATE city_demand_offers SET status=?,choice=?,settled_at=? WHERE offer_id=?",
                       (status, index if status == "accepted" else None, now, offer_id))
            if status == "accepted":
                chosen = alternatives[index]

                def apply(source):
                    if "managementGoals" in chosen:
                        source["managementGoals"] = deepcopy(chosen["managementGoals"])
                    validate(source)

                result_revision = self._revise(db, row, chosen["serviceDemands"], now, apply)
                db.execute("UPDATE city_demand_offers SET result_revision=? WHERE offer_id=?",
                           (result_revision, offer_id))
            view = self._view(db, self._run(db, city_id, run_id))
        # Raised after commit so the expired offer no longer blocks freeze.
        if expired and index is not None:
            fail(409, "negotiation.expired", "Offer expired; request a new one")
        return view

    def freeze(self, city_id, run_id, expected_revision, now, startup_bundle):
        with self.write() as db:
            row = self._run(db, city_id, run_id)
            if expected_revision != str(row["head_revision"]):
                fail(409, "draft.version_conflict", "Scenario demand revision changed")
            if row["state"] != "frozen":
                db.execute("UPDATE city_demand_offers SET status='expired',settled_at=? WHERE run_id=? AND status='pending' "
                           "AND julianday(json_extract(terms_json,'$.expiresAt'))<=julianday(?)", (now, run_id, now))
                if db.execute("SELECT 1 FROM city_demand_offers WHERE run_id=? AND status='pending'",
                              (run_id,)).fetchone():
                    fail(409, "negotiation.pending", "Pending offer must be settled before freeze")
                text = encoded(startup_bundle)
                db.execute("INSERT INTO city_demand_startup_inputs VALUES(?,?,?)",
                           (run_id, expected_revision, text))
                db.execute("UPDATE city_demand_runs SET state='frozen',frozen_at=?,updated_at=? WHERE run_id=?",
                           (now, now, run_id))
                events.emit(db, run_id, 'user', 'draft_frozen', revision=expected_revision)
            return self._view(db, self._run(db, city_id, run_id))

from backend.onprem.core.errors import IntentNotFound


class CityIntentRepository(Journal):
    def __init__(self, path):
        super().__init__(path, timeout=5)

    def initialize(self):
        with self.write(mode='create') as db:
            db.execute('CREATE TABLE IF NOT EXISTS city_intents (intent_id TEXT PRIMARY KEY, '
                       'operation_id TEXT UNIQUE NOT NULL, value TEXT NOT NULL)')

    def submit(self, request, canonical, created_at):
        intent_id, operation_id = 'cdi-' + str(uuid4()), 'cdo-' + str(uuid4())
        canonical = dict(canonical, intentId=intent_id, revision=1)
        canonical['resolutionDigest'] = canonical.pop('canonicalDigest', None)
        canonical['canonicalDigest'] = hashlib.sha256(encoded(canonical).encode()).hexdigest()
        incomplete = canonical['resolutionStatus'] == 'needs_definition'
        result = dict(schemaVersion='cityverse.intent-admission/v1', intent_id=intent_id, operation_id=operation_id,
                      revision=1, requestId=request['requestId'], status='needs_definition' if incomplete else 'accepted',
                      createdAt=created_at, canonicalIntent=canonical, decision='unknown' if incomplete else 'awaiting_observation',
                      execution=dict(status='not_started', actionReceipts=[]), fulfilment='not_evaluated',
                      attentionRequired=True, reasonCodes=canonical['reasonCodes'])
        with self.write() as db:
            if 'managementGoals' in canonical:
                previous = self._managed_owner(db, request['requestId'], canonical)
                if previous:
                    return previous
            db.execute('INSERT INTO city_intents VALUES(?,?,?)', (intent_id, operation_id, encoded(result)))
        return result

    @staticmethod
    def _managed_owner(db, request_id, canonical):
        """One unreleased managed intent per exact demand revision; a retry of its request gets it back."""
        rows = db.execute("SELECT value FROM city_intents WHERE "
                          "json_extract(value,'$.canonicalIntent.scenarioDemandRef.scenarioRunId')=?",
                          (canonical['scenarioDemandRef']['scenarioRunId'],)).fetchall()
        owners = [value for value in (json.loads(row[0]) for row in rows)
                  if value['status'] != 'released' and 'managementGoals' in value['canonicalIntent']
                  and all(value['canonicalIntent'][key] == canonical[key]
                          for key in ('cityDefinitionRef', 'scenarioDemandRef'))]
        for value in owners:
            if value['requestId'] == request_id:
                return value
        if owners:
            fail(409, 'intent.already_admitted',
                 f"此實驗版本已受理意圖 {owners[0]['intent_id']}，請沿用原要求，或先解除該意圖")
        return None

    def release(self, intent_id):
        with self.write() as db:
            row = db.execute('SELECT value FROM city_intents WHERE intent_id=?', (intent_id,)).fetchone()
            if row is None:
                raise IntentNotFound('Intent not found')
            value = json.loads(row[0])
            value.update(status='released', attentionRequired=False)
            db.execute('UPDATE city_intents SET value=? WHERE intent_id=?', (encoded(value), intent_id))
            return value

    def get(self, intent_id):
        return self._read('intent_id', intent_id)

    def operation(self, operation_id):
        return self._read('operation_id', operation_id)

    def _read(self, column, identity):
        with self.read() as db:
            row = db.execute('SELECT value FROM city_intents WHERE '+column+'=?', (identity,)).fetchone()
        if row is None:
            raise IntentNotFound('Intent or operation not found')
        return json.loads(row[0])

    def list(self, offset=0, limit=50):
        with self.read() as db:
            rows = db.execute('SELECT value FROM city_intents ORDER BY rowid DESC LIMIT ? OFFSET ?',
                              (limit, offset)).fetchall()
        return [json.loads(row[0]) for row in rows]
