"""Persist owner-scoped city demand revisions and their intent admission journal."""
from copy import deepcopy
import hashlib
import json
from uuid import uuid4

from backend.onprem.core.errors import ApplicationError
from backend.onprem.storage.core.connection import Journal
from backend.onprem.storage.core.codec import dumps


def encoded(value):
    return dumps(value, ascii=False)


def fail(status, code, detail):
    raise ApplicationError(status, code, detail)


class CityDemandRepository(Journal):
    def __init__(self, path, *, observers_detached=None):
        super().__init__(path, timeout=5, row=True, fenced=False)
        self.observers_detached = observers_detached

    def initialize(self):
        with self.write(mode='create', row=False, begin=None) as db:
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_runs ("
                       "run_id TEXT PRIMARY KEY, owner TEXT NOT NULL, city_id TEXT NOT NULL, "
                       "head_revision INTEGER NOT NULL, state TEXT NOT NULL, created_at TEXT NOT NULL, "
                       "updated_at TEXT NOT NULL, frozen_at TEXT, request_id TEXT NOT NULL, "
                       "request_json TEXT NOT NULL, UNIQUE(owner,request_id))")
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_versions ("
                       "run_id TEXT NOT NULL, revision TEXT NOT NULL, source_json TEXT NOT NULL, "
                       "source_digest TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(run_id,revision))")
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_catalog_pins ("
                       "city_id TEXT NOT NULL, version TEXT NOT NULL, digest TEXT NOT NULL, "
                       "PRIMARY KEY(city_id,version))")
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_system_profile_pins ("
                       "city_id TEXT NOT NULL, profile_scope TEXT NOT NULL, version TEXT NOT NULL, "
                       "content_digest TEXT NOT NULL, PRIMARY KEY(city_id,profile_scope,version))")
            db.execute("CREATE TABLE IF NOT EXISTS city_demand_startup_inputs ("
                       "run_id TEXT PRIMARY KEY, revision TEXT NOT NULL, bundle_json TEXT NOT NULL, "
                       "bundle_digest TEXT NOT NULL)")

    @staticmethod
    def _run(db, city_id, run_id, owner):
        row = db.execute("SELECT * FROM city_demand_runs WHERE run_id=? AND city_id=? AND owner=?",
                         (run_id, city_id, owner)).fetchone()
        if row is None:
            fail(404, "draft.not_found", "Scenario demand not found")
        return row

    @staticmethod
    def _source(db, row, revision):
        stored = db.execute("SELECT source_json,source_digest FROM city_demand_versions WHERE run_id=? AND revision=?",
                            (row["run_id"], revision)).fetchone()
        if stored is None:
            fail(404, "draft.revision_not_found", "Exact demand revision not found")
        if hashlib.sha256(stored[0].encode("utf-8")).hexdigest() != stored[1]:
            fail(503, "draft.stored_definition_invalid", "Stored definition integrity could not be verified")
        source = json.loads(stored[0])
        if (source.get("owner") != row["owner"] or source.get("scenarioDemandRef") !=
                {"scenarioRunId": row["run_id"], "revision": revision}
                or source.get("cityDefinitionRef", {}).get("cityId") != row["city_id"]):
            fail(503, "draft.stored_definition_invalid", "Stored definition identity could not be verified")
        return source

    @staticmethod
    def _native_started(db, run_id):
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for name in ("scenario_submissions", "rounds"):
            if name in tables and db.execute("SELECT 1 FROM " + name + " WHERE round_id=? LIMIT 1", (run_id,)).fetchone():
                return True
        return False

    def _view(self, db, row, revision=None):
        revision = revision or str(row["head_revision"])
        source = self._source(db, row, revision)
        # Re-validate every persisted public field. A valid storage hash alone is
        # not permission to expose arbitrary internal or credential metadata.
        from backend.onprem.domain.intents.city_resolution import resolve_city_intent
        request = {"schemaVersion": "cityverse.city-demand/v1", "requestId": row["request_id"],
                   "cityDefinitionRef": source["cityDefinitionRef"], "scenarioDemandRef": source["scenarioDemandRef"]}
        resolve_city_intent(request, principal=row["owner"], source=source)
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
        result['orchestration'] = self._discussion_view(db, row, source)
        return result

    def discussion_view(self, city_id, run_id, owner, revision):
        """Owner-scoped join of a pinned demand and its existing control journal."""
        with self.write(begin=None) as db:
            db.execute('BEGIN')
            row = self._run(db, city_id, run_id, owner)
            source = self._source(db, row, revision)
            return self._discussion_view(db, row, source)

    def discussion_for_run(self, run_id, owner):
        """Resolve server-owned run metadata, never infer ownership from a ref."""
        with self.write(begin=None) as db:
            db.execute('BEGIN')
            record = db.execute('SELECT city_id FROM city_demand_runs WHERE run_id=? AND owner=?',
                                (run_id, owner)).fetchone()
            if record is None:
                fail(404, 'draft.not_found', 'Demand was not found')
            row = self._run(db, record[0], run_id, owner)
            source = self._source(db, row, str(row['head_revision']))
            return self._discussion_view(db, row, source)

    def _discussion_view(self, db, row, source):
        from backend.onprem.domain.intents.discussion_readmodel import project_discussion, validate_discussion_binding
        empty = project_discussion({'scenarioRunId': row['run_id']})
        revision = source['scenarioDemandRef']['revision']
        if row['state'] != 'frozen' or revision != str(row['head_revision']):
            return empty
        bundle = self._startup(db, row['run_id'], revision)
        if bundle is None:
            return empty
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        receipt = None
        if 'scenario_authority' in tables:
            saved = db.execute('SELECT value FROM scenario_authority WHERE singleton=1').fetchone()
            authority = json.loads(saved[0]) if saved else {}
            if authority.get('roundId') == row['run_id']:
                if (authority.get('principalId') != row['owner']
                        or authority.get('requestId') != bundle['payload']['requestId']):
                    fail(503, 'draft.startup_identity_conflict', 'Discussion owner or startup identity differs')
                receipt = authority.get('controlReceipt')
        if receipt is None and 'scenario_control_events' in tables:
            saved = db.execute('SELECT value FROM scenario_control_events WHERE round_id=? '
                               'ORDER BY revision DESC LIMIT 1', (row['run_id'],)).fetchone()
            receipt = json.loads(saved[0]) if saved else None
        if receipt is None:
            return empty
        rounds = receipt.get('rounds') or []
        if rounds:
            context = rounds[-1].get('executionContext') or {}
            canonical = context.get('canonicalIntent') or {}
            identity = (context.get('cityDecisionContext') or {}).get('identityAndVersion') or {}
            if (receipt.get('scenarioRunId') != row['run_id']
                    or canonical.get('cityDefinitionRef') != source['cityDefinitionRef']
                    or canonical.get('scenarioDemandRef') != source['scenarioDemandRef']
                    or canonical.get('requestRef') != bundle['payload']['requestId']
                    or identity.get('scenarioRunId') != row['run_id']
                    or identity.get('scenarioRevision') != revision
                    or identity.get('cityId') != row['city_id']
                    or identity.get('configRevision') != source['cityDefinitionRef']['revision']):
                fail(503, 'draft.startup_identity_conflict', 'Discussion is not bound to this frozen demand')
            try:
                validate_discussion_binding(receipt)
            except (ValueError, TypeError, KeyError):
                fail(503, 'discussion.binding_mismatch', 'Discussion result does not match its persisted input')
        return project_discussion(receipt)

    @staticmethod
    def _startup(db, run_id, revision):
        row = db.execute("SELECT revision,bundle_json,bundle_digest FROM city_demand_startup_inputs WHERE run_id=?",
                         (run_id,)).fetchone()
        if row is None:
            return None
        if row[0] != revision or hashlib.sha256(row[1].encode("utf-8")).hexdigest() != row[2]:
            fail(503, "draft.stored_definition_invalid", "Frozen startup input integrity differs")
        return json.loads(row[1])

    def startup(self, city_id, run_id, owner, revision):
        with self.write(begin=None) as db:
            db.execute("BEGIN")
            row = self._run(db, city_id, run_id, owner)
            if row["state"] != "frozen" or str(row["head_revision"]) != revision:
                fail(409, "draft.not_frozen", "Exact final demand revision must be frozen")
            bundle = self._startup(db, run_id, revision)
            if bundle is None:
                fail(409, "draft.source_manifest_unavailable", "Historical freeze has no startup inputs; create a new draft")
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
        tables = {record[0] for record in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "scenario_submissions" not in tables:
            return result
        submission = db.execute("SELECT queue_id,request_id,state,round_id,error_code FROM scenario_submissions "
                                "WHERE request_id=? AND round_id=?", (request_id, row["run_id"])).fetchone()
        if submission is None:
            return result
        result["operationRef"] = {"kind": "scenario_startup", "operationId": request_id}
        result["submission"] = dict(zip(("queueId", "requestId", "status", "roundId", "errorCode"), submission))
        result["submission"]["schemaVersion"] = "cityverse.scenario-submission/v1"
        result["status"] = {"active": "running", "dispatching": "unknown"}.get(submission[2], submission[2])
        if result["status"] not in {"running", "queued", "blocked", "failed", "cancelled", "completed"}:
            result["status"] = "unknown"
        if submission[2] == "cancelled":
            from backend.onprem.storage.scenario.withdrawal import claimed_release_receipt
            release = claimed_release_receipt(db, submission[0])
            if release and submission[4] == 'scenario.startup_candidate_unqualified':
                result["status"] = "blocked"
                result["demands"] = release.get("blockers") or []
        if "rounds" in tables:
            stored = db.execute("SELECT snapshot FROM rounds WHERE round_id=?", (row["run_id"],)).fetchone()
            if stored is not None:
                snapshot = json.loads(stored[0])
                if snapshot.get("requestId") != request_id:
                    fail(503, "draft.startup_identity_conflict", "Runtime receipt belongs to another request")
                receipt = snapshot.get("startupReceipt") or {}
                state = receipt.get("status")
                if state in {"partial", "failed", "blocked", "unknown"}:
                    result["status"] = state
                if snapshot.get("stage") == "completed":
                    result["status"] = "completed"
                receiver_readbacks = {}
                for entry in snapshot.get("startupReconciliations", []):
                    for demand in entry.get("result", {}).get("demands", []):
                        if demand.get("receiverReadbacks"):
                            receiver_readbacks[demand["demandId"], demand["ueId"]] = demand["receiverReadbacks"]
                for item in receipt.get("demands", []):
                    if type(item) is not dict:
                        continue
                    demand = {key: item[key] for key in ("demandId","ueId","state","reason") if type(item.get(key)) is str}
                    session = item.get("sessionKey") or {}
                    if session.get("ueId") == item.get("ueId") and type(session.get("pduSessionId")) is int:
                        demand["pduSessionId"] = session["pduSessionId"]
                    else:
                        plan = item.get("plan")
                        if (isinstance(plan, dict) and plan.get("status") == "planned"
                                and plan.get("ueId") == item.get("ueId")
                                and plan.get("demandId") == item.get("demandId")):
                            demand["registrationObserved"] = True
                    if type(item.get("applicationReady")) is bool:
                        demand["applicationReady"] = item["applicationReady"]
                    if item.get("probe", {}) and "city_native_dispatch" in tables:
                        from backend.onprem.storage.scenario.recovery import candidate
                        original = candidate(db,snapshot)
                        if original and not db.execute('SELECT 1 FROM scenario_start_work WHERE queue_id=?',
                                (submission[0],)).fetchone():
                            demand["probeRetryAvailable"] = True
                            demand["retryableProbeCommandId"] = original
                    if item.get("trafficRunIds"):
                        demand["trafficRunIds"] = list(item["trafficRunIds"])
                        demand["receiverTrafficObserved"] = any(
                            report.get("nativeJobId") in demand["trafficRunIds"]
                            and type(report.get("receivedMbps")) in (int, float) and report["receivedMbps"] > 0
                            for report in (item.get("workloadReports") or []) if isinstance(report, dict))
                    for window in receiver_readbacks.get((item.get("demandId"), item.get("ueId")), []):
                        if window["nativeJobId"] in demand.get("trafficRunIds", []) and window["pduSessionId"] == demand.get("pduSessionId"):
                            demand["receiverTrafficObserved"] = True
                            demand["receiverMeasurement"] = {key:window[key] for key in
                                ("nativeJobId","receivedBytes","receivedMbps","packets","lostPackets","seconds")}
                            if demand["state"] != "traffic-active":
                                demand["state"] = "receiver-observed"
                                demand.pop("reason", None)
                            break
                    result["demands"].append(demand)
                if snapshot.get('stage') == 'starting' and {'scenario_authority','city_native_dispatch','scenario_start_work'} <= tables:
                    from backend.onprem.storage.rounds.authority import ScenarioAuthority
                    owner_row = db.execute('SELECT value FROM scenario_authority WHERE singleton=1').fetchone()
                    authority = json.loads(owner_row[0]) if owner_row else {}
                    if (authority.get('state') in ('starting_traffic','recovery_required')
                            and (authority.get('principalId'),authority.get('roundId'),authority.get('requestId'),authority.get('queueId'))
                            == (row['owner'],row['run_id'],request_id,submission[0])
                            and not db.execute('SELECT 1 FROM scenario_start_work WHERE queue_id=?',(submission[0],)).fetchone()
                            and ScenarioAuthority._settled_receiver_startup(db,snapshot,row['run_id'],request_id,ready_only=True)):
                        result['preRouteRecoveryAvailable'] = True
                if (snapshot.get("startupReconciliations") or snapshot.get("stage") in ("running","starting")) and {"scenario_authority","city_native_dispatch"} <= tables:
                    from backend.onprem.storage.scenario.recovery import recoverable
                    owner = db.execute("SELECT value FROM scenario_authority WHERE singleton=1").fetchone()
                    if owner:
                        from backend.onprem.storage.scenario.recovery import failed_discussion_read, paused_discussion, pre_ai_manual_end
                        authority=json.loads(owner[0])
                        if row['owner']==authority.get('principalId') and pre_ai_manual_end(db,snapshot,authority):
                            result['manualEndAvailable']=True
                        from backend.onprem.storage.scenario.control import resumable_handoff
                        key = resumable_handoff(authority, snapshot, row['owner'])
                        if key and snapshot['applicationHandoff']['identity'].get('nextScenarioRunId') is None:
                            result['resumeEndCommandKey'] = key
                        if authority.get('roundId')==snapshot.get('roundId') and failed_discussion_read(db,authority):
                            result['manualEndAvailable']=True
                        if authority.get('state')=='steady' and authority.get('roundId')==snapshot.get('roundId') and paused_discussion(authority):
                            result['manualEndAvailable']=True
                            if authority['controlReceipt']['rounds'][0].get('attempt')==1:
                                result['discussionRetryAvailable']=True
                    detached = self.observers_detached(snapshot) if self.observers_detached else False
                    if owner and recoverable(db,snapshot,json.loads(owner[0]),detached_baseline=detached):
                        result["workloadRecoveryAvailable"] = True
        if result["demands"]:
            import msgspec
            from backend.onprem.domain.city.scenario import ScenarioDefinition
            definition = msgspec.convert(bundle["payload"]["cityScenarioDefinition"], type=ScenarioDefinition)
            positions = {p.ue_id: p.public_position() for p in definition.participants}
            owners = {d.demand_id: d.ue_id for d in definition.demands}
            for item in result["demands"]:
                ue_id = owners.get(item.get("demandId"))
                if ue_id is not None and item.get("ueId", ue_id) == ue_id:
                    item.update(positions[ue_id])
        return result

    def has_cancelled_attempt(self, queue_id, request_id):
        from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
        with self.write(begin=None) as db:
            receipt = ScenarioScheduleRepository.cancelled_attempt(db, queue_id)
            return bool(receipt and receipt["requestId"] == request_id)

    @staticmethod
    def _pin_catalog(db, city_id, catalog):
        previous = db.execute("SELECT digest FROM city_demand_catalog_pins WHERE city_id=? AND version=?",
                              (city_id, catalog["version"])).fetchone()
        if previous and previous[0] != catalog["digest"]:
            fail(409, "draft.catalog_version_conflict", "Catalog version is already pinned to different content")
        db.execute("INSERT OR IGNORE INTO city_demand_catalog_pins VALUES(?,?,?)", (city_id, catalog["version"], catalog["digest"]))

    @staticmethod
    def _pin_profiles(db, city_id, source):
        profiles = [(name, source.get(name)) for name in ("continuityProfile", "operationProfile")]
        for service_id, service in source["catalog"]["services"].items():
            profiles.extend((encoded(["quality", service_id, level]), profile)
                            for level, profile in (service.get("qualityProfiles") or {}).items())
        for scope, profile in profiles:
            if type(profile) is not dict or type(profile.get("version")) is not str or not profile["version"].strip():
                continue  # Missing definitions remain needs_definition, never guessed.
            content_digest = hashlib.sha256(encoded(profile).encode("utf-8")).hexdigest()
            old = db.execute("SELECT content_digest FROM city_demand_system_profile_pins "
                             "WHERE city_id=? AND profile_scope=? AND version=?", (city_id, scope, profile["version"])).fetchone()
            if old and old[0] != content_digest:
                fail(409, "draft.profile_version_conflict", "System profile version is bound to different content")
            db.execute("INSERT OR IGNORE INTO city_demand_system_profile_pins VALUES(?,?,?,?)",
                       (city_id, scope, profile["version"], content_digest))

    @staticmethod
    def _write_version(db, run_id, revision, source, now):
        text = encoded(source)
        db.execute("INSERT INTO city_demand_versions VALUES(?,?,?,?,?)",
                   (run_id, revision, text, hashlib.sha256(text.encode("utf-8")).hexdigest(), now))

    def create(self, owner, request, source, now):
        city_id = request["cityDefinitionRef"]["cityId"]
        with self.write() as db:
            old = db.execute("SELECT * FROM city_demand_runs WHERE owner=? AND request_id=?",
                             (owner, request["requestId"])).fetchone()
            if old:
                if old["request_json"] != encoded(request):
                    fail(409, "draft.request_conflict", "Request ID is bound to another demand declaration")
                return self._view(db, old)
            self._pin_catalog(db, city_id, source["catalog"])
            self._pin_profiles(db, city_id, source)
            run_id = "sc08-" + str(uuid4())
            source = deepcopy(source)
            source["scenarioDemandRef"] = {"scenarioRunId": run_id, "revision": "1"}
            db.execute("INSERT INTO city_demand_runs VALUES(?,?,?,?,?,?,?,?,?,?)",
                       (run_id, owner, city_id, 1, "draft", now, now, None, request["requestId"], encoded(request)))
            self._write_version(db, run_id, "1", source, now)
            return self._view(db, self._run(db, city_id, run_id, owner))

    def replay(self, owner, request):
        with self.write(begin=None) as db:
            db.execute("BEGIN")
            old = db.execute("SELECT * FROM city_demand_runs WHERE owner=? AND request_id=?",
                             (owner, request["requestId"])).fetchone()
            if old is None:
                return None
            if old["request_json"] != encoded(request):
                fail(409, "draft.request_conflict", "Request ID is bound to another demand declaration")
            return self._view(db, old)

    def get(self, city_id, run_id, owner, revision=None):
        with self.write(begin=None) as db:
            db.execute("BEGIN")
            return self._view(db, self._run(db, city_id, run_id, owner), revision)

    def source(self, city_id, run_id, owner, revision=None, *, require_frozen=False):
        with self.write(begin=None) as db:
            db.execute("BEGIN")
            row = self._run(db, city_id, run_id, owner)
            selected = revision or str(row["head_revision"])
            if require_frozen:
                if row["state"] != "frozen":
                    fail(409, "draft.not_frozen", "Exact scenario demands must be frozen before admission")
                if selected != str(row["head_revision"]):
                    fail(409, "draft.version_conflict", "Only the frozen final revision can be admitted")
            self._view(db, row, selected)
            return self._source(db, row, selected)

    def update(self, city_id, run_id, owner, expected_revision, demands, now, validate):
        with self.write() as db:
            row = self._run(db, city_id, run_id, owner)
            if row["state"] != "draft" or self._native_started(db, run_id):
                fail(409, "draft.frozen", "Started or frozen scenario demands cannot be edited")
            if expected_revision != str(row["head_revision"]):
                fail(409, "draft.version_conflict", "Scenario demand revision changed")
            source = self._source(db, row, expected_revision)
            source["serviceDemands"] = deepcopy(demands)
            revision = str(row["head_revision"] + 1)
            source["scenarioDemandRef"]["revision"] = revision
            validate(source)
            self._write_version(db, run_id, revision, source, now)
            db.execute("UPDATE city_demand_runs SET head_revision=?,updated_at=? WHERE run_id=?",
                       (int(revision), now, run_id))
            return self._view(db, self._run(db, city_id, run_id, owner))

    def freeze(self, city_id, run_id, owner, expected_revision, now, startup_bundle):
        with self.write() as db:
            row = self._run(db, city_id, run_id, owner)
            if expected_revision != str(row["head_revision"]):
                fail(409, "draft.version_conflict", "Scenario demand revision changed")
            self._view(db, row)  # Validate pinned source before the irreversible gate.
            if row["state"] != "frozen":
                text = encoded(startup_bundle)
                db.execute("INSERT INTO city_demand_startup_inputs VALUES(?,?,?,?)",
                           (run_id, expected_revision, text, hashlib.sha256(text.encode("utf-8")).hexdigest()))
                db.execute("UPDATE city_demand_runs SET state='frozen',frozen_at=?,updated_at=? WHERE run_id=?",
                           (now, now, run_id))
            elif self._startup(db, run_id, expected_revision) != startup_bundle:
                fail(409, "draft.startup_source_conflict", "Frozen startup inputs cannot be replaced")
            return self._view(db, self._run(db, city_id, run_id, owner))

from backend.onprem.domain.intents.contracts import IntentConflict
from backend.onprem.core.errors import IntentNotFound


class CityIntentRepository(Journal):
    def __init__(self, path):
        super().__init__(path, timeout=5, fenced=False)

    def initialize(self):
        # Called by composition/startup, never by a read-only HTTP request.
        with self.write(mode='create', begin=None) as db:
            db.execute('CREATE TABLE IF NOT EXISTS city_intent_admissions ('
                       'intent_id TEXT PRIMARY KEY, operation_id TEXT UNIQUE NOT NULL, '
                       'owner TEXT NOT NULL, request_id TEXT NOT NULL, request_json TEXT NOT NULL, '
                       'value TEXT NOT NULL, UNIQUE(owner, request_id))')
            db.execute('CREATE TABLE IF NOT EXISTS city_intent_request_keys ('
                       'owner TEXT NOT NULL, request_key TEXT NOT NULL, intent_id TEXT NOT NULL, '
                       'PRIMARY KEY(owner, request_key))')

    @staticmethod
    def _encoded(value):
        return dumps(value, ascii=False)

    def _replay(self, db, request, owner, key):
        rows = db.execute(
            'SELECT a.request_json,a.value FROM city_intent_admissions a '
            'WHERE a.owner=? AND (a.request_id=? OR a.intent_id IN '
            '(SELECT intent_id FROM city_intent_request_keys WHERE owner=? AND request_key=?))',
            (owner, request['requestId'], owner, key)).fetchall()
        if not rows:
            return None
        encoded = self._encoded(request)
        if len(rows) != 1 or rows[0][0] != encoded:
            raise IntentConflict('Request ID or idempotency key is bound to different content')
        return json.loads(rows[0][1])

    def replay(self, request, owner, key):
        # An alternative key on the same request becomes bound atomically too.
        with self.write() as db:
            result = self._replay(db, request, owner, key)
            if result is not None:
                db.execute('INSERT OR IGNORE INTO city_intent_request_keys VALUES(?,?,?)',
                           (owner, key, result['intent_id']))
            return result

    def admit(self, request, owner, key, canonical, created_at):
        with self.write() as db:
            result = self._replay(db, request, owner, key)
            if result is None:
                intent_id, operation_id = 'cdi-' + str(uuid4()), 'cdo-' + str(uuid4())
                canonical = json.loads(self._encoded(canonical))
                # Resolution identity precedes server-assigned lifecycle IDs.
                # The stored canonical digest must cover the final document.
                if 'canonicalDigest' in canonical:
                    canonical['resolutionDigest'] = canonical.pop('canonicalDigest')
                canonical.update(intentId=intent_id, revision=1)
                canonical['canonicalDigest'] = hashlib.sha256(
                    self._encoded(canonical).encode('utf-8')).hexdigest()
                needs_definition = canonical['resolutionStatus'] == 'needs_definition'
                result = {
                    'schemaVersion': 'cityverse.intent-admission/v1',
                    'intent_id': intent_id, 'operation_id': operation_id,
                    'revision': 1, 'requestId': request['requestId'],
                    'status': 'needs_definition' if needs_definition else 'accepted',
                    'createdAt': created_at, 'canonicalIntent': canonical,
                    'decision': 'unknown' if needs_definition else 'awaiting_observation',
                    'execution': {'status': 'not_started', 'actionReceipts': []},
                    'fulfilment': 'not_evaluated', 'attentionRequired': True,
                    'reasonCodes': canonical['reasonCodes'],
                }
                db.execute('INSERT INTO city_intent_admissions VALUES(?,?,?,?,?,?)',
                           (intent_id, operation_id, owner, request['requestId'],
                            self._encoded(request), self._encoded(result)))
            db.execute('INSERT OR IGNORE INTO city_intent_request_keys VALUES(?,?,?)',
                       (owner, key, result['intent_id']))
            return result

    def get(self, intent_id, owner):
        return self._read('intent_id', intent_id, owner)

    def operation(self, operation_id, owner):
        return self._read('operation_id', operation_id, owner)

    def _read(self, column, identity, owner):
        # column is supplied only by the two fixed methods above, never HTTP.
        with self.write(begin=None) as db:
            row = db.execute('SELECT value FROM city_intent_admissions WHERE '
                             + column + '=? AND owner=?', (identity, owner)).fetchone()
        if row is None:
            raise IntentNotFound('Intent or operation not found')
        return json.loads(row[0])

    def list(self, owner, offset=0, limit=50):
        if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError('Invalid pagination')
        with self.write(begin=None) as db:
            rows = db.execute('SELECT value FROM city_intent_admissions WHERE owner=? '
                              'ORDER BY rowid DESC LIMIT ? OFFSET ?', (owner, limit, offset)).fetchall()
        return [json.loads(row[0]) for row in rows]
