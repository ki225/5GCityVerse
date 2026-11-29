"""Narrow read-only adapter to the existing ScenarioControlReceipts authority."""
from copy import deepcopy
from backend.onprem.storage.core.connection import open_db
from datetime import datetime, timezone
import json
from backend.onprem.storage.core.connection import DatabaseError

from backend.onprem.core.errors import RoundConflict
from backend.onprem.storage.scenario.control import ScenarioControlReceipts
from backend.onprem.storage.scenario.withdrawal import shutdown_follows_unprepared_admission


class ScenarioLifecycleReader:
    def __init__(self, authority: ScenarioControlReceipts):
        if not isinstance(authority, ScenarioControlReceipts):
            raise TypeError("existing ScenarioControlReceipts authority required")
        self._authority = authority

    @classmethod
    def open_existing(cls, path):
        # This path checks an existing DB read-only; it never creates/migrates it.
        from backend.onprem.storage.rounds.commands import RoundServices
        try:
            return cls(RoundServices.open_existing(path).authority)
        except (OSError, DatabaseError, RoundConflict):
            raise ValueError("existing scenario authority unavailable; no database created or migrated") from None

    def read(self, scenario_run_id, *, revision, receipt_ref):
        return deepcopy(self._authority.read_control(scenario_run_id,
            authority_revision=revision, receipt_ref=receipt_ref))

    @staticmethod
    def _historical_cancellation(db, pending, run, latest):
        """Read original frozen identity and committed transitions, never forge an audit.

        withdrawnSubmission is a singleton latest-transition receipt. Older
        cancellations retain their immutable submission, workspace and events;
        these are evidence of that historical transition, not a current permit.
        """
        from hashlib import sha256
        fields = {'queue_id','request_id','principal_id','pending_round_id','expected_authority_revision'}
        identity = latest.get('identity') if type(latest) is dict else None
        if (type(identity) is not dict or set(identity) != fields
                or any(type(identity[k]) is not str or not identity[k] for k in fields-{'expected_authority_revision'})
                or type(identity['expected_authority_revision']) is not int
                or identity['expected_authority_revision'] <= 0):
            raise RoundConflict('Historical cancellation latest audit unavailable')
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {'city_demand_runs','city_demand_versions','city_demand_startup_inputs'} <= tables:
            raise RoundConflict('Historical cancellation frozen workspace unavailable')
        workspace = db.execute('SELECT owner,city_id,head_revision,state FROM city_demand_runs WHERE run_id=?',
            (run,)).fetchone()
        if (workspace is None or type(workspace[0]) is not str or not workspace[0]
                or type(workspace[2]) is not int or workspace[2] <= 0 or workspace[3] != 'frozen'):
            raise RoundConflict('Historical cancellation frozen workspace unavailable')
        revision = str(workspace[2])
        source = db.execute('SELECT source_json,source_digest FROM city_demand_versions WHERE run_id=? AND revision=?',
            (run,revision)).fetchone()
        startup = db.execute('SELECT revision,bundle_json,bundle_digest FROM city_demand_startup_inputs WHERE run_id=?',
            (run,)).fetchone()
        if (source is None or sha256(source[0].encode()).hexdigest() != source[1]
                or startup is None or startup[0] != revision
                or sha256(startup[1].encode()).hexdigest() != startup[2]):
            raise RoundConflict('Historical cancellation frozen input integrity differs')
        source_value, bundle = json.loads(source[0]), json.loads(startup[1])
        if (type(source_value) is not dict or source_value.get('owner') != workspace[0]
                or source_value.get('scenarioDemandRef') != {'scenarioRunId':run,'revision':revision}
                or source_value.get('cityDefinitionRef',{}).get('cityId') != workspace[1]
                or type(bundle) is not dict or bundle.get('payload') != json.loads(pending[4])):
            raise RoundConflict('Historical cancellation frozen identity differs')
        admissions = db.execute('SELECT revision FROM scenario_authority_events WHERE prior_state=? '
            'AND state=? AND command_key=? AND evidence_ref=?',
            ('idle','preparing_scenario',pending[2],pending[1])).fetchall()
        if len(admissions) != 1:
            raise RoundConflict('Historical cancellation admission event unavailable')
        admitted_revision = admissions[0][0]
        following = db.execute('SELECT revision,prior_state,state,command_key,evidence_ref '
            'FROM scenario_authority_events WHERE revision>? ORDER BY revision LIMIT 3',
            (admitted_revision,)).fetchall()
        prior, prior_revision = 'preparing_scenario', admitted_revision
        if following and following[0][1:] == ('preparing_scenario','shutting_down',pending[2],'process-shutdown'):
            prior, prior_revision = 'shutting_down', following.pop(0)[0]
            if following and following[0][1:] == ('shutting_down','recovery_required','startup-reconciliation',
                                                  'interrupted-scenario-ownership'):
                prior, prior_revision = 'recovery_required', following.pop(0)[0]
        if (not following or following[0][1:] != (prior,'idle',pending[2],'unprepared-submission-cancelled')
                or following[0][0] >= identity['expected_authority_revision']):
            raise RoundConflict('Historical cancellation terminal event unavailable')
        # Bind the singleton audit to a genuinely newer original admission,
        # rather than accepting a missing audit or arbitrary terminal string.
        newer = db.execute('SELECT prior_state,state,command_key,evidence_ref FROM scenario_authority_events '
            'WHERE revision=?',(identity['expected_authority_revision'],)).fetchone()
        if newer != ('idle','preparing_scenario',identity['request_id'],identity['queue_id']):
            raise RoundConflict('Historical cancellation newer audit differs')
        return dict(evidence_basis='frozen-workspace-and-withdrawal-events',
            identity=dict(queue_id=pending[1],request_id=pending[2],principal_id=workspace[0],
                pending_round_id=run,expected_authority_revision=admitted_revision),
            prior_state=prior,prior_revision=prior_revision,
            frozen_source_digest=source[1],frozen_startup_digest=startup[2])

    def verify_cancelled_unprepared(self, db, authority, pending, run, control, producer):
        """Verify an actual no-effects withdrawal, not a terminal-status alias."""
        from hashlib import sha256
        from backend.onprem.storage.intents.repository import IntentRepository
        from backend.onprem.storage.scenario.withdrawal import _no_city_effects, claimed_release_receipt
        claimed = claimed_release_receipt(db, pending[1])
        if claimed:
            event = db.execute('SELECT state,command_key,evidence_ref FROM scenario_authority_events WHERE revision=?',
                               (claimed['revision'],)).fetchone()
            if (event != ('idle',pending[2],'pre-dispatch-claim-released') or control or producer
                    or claimed['roundId'] != run or claimed['requestId'] != pending[2]
                    or claimed['fingerprint'] != pending[3] or claimed['reason'] != pending[8]
                    or authority.get('queueId') == pending[1] or pending[5] != 'cancelled'
                    or any(db.execute('SELECT 1 FROM '+table+' WHERE round_id=?',(run,)).fetchone()
                           for table in ('rounds','city_native_dispatch','scenario_lifecycle'))):
                raise RoundConflict('Pre-dispatch release receipt differs from round history')
            repo = getattr(self._authority, '_native_intent_repository', None)
            if type(repo) is not IntentRepository:
                raise RoundConflict('Released city claim evidence unavailable')
            with open_db(repo.path.resolve(strict=True), mode='ro', snapshot=True) as city:
                if (city.execute('SELECT 1 FROM city_demands WHERE round_id=?',(run,)).fetchone()
                        or city.execute('SELECT 1 FROM city_allocations WHERE active_demand_id=?',
                                        (claimed['demandId'],)).fetchone()
                        or city.execute('SELECT 1 FROM city_allocation_requests WHERE result_id=?',
                                        (claimed['demandId'],)).fetchone()):
                    raise RoundConflict('Released demand still owns city resources')
            return pending, dict(identity=dict(principal_id=claimed['principalId']), release=claimed), event
        audit = authority.get('withdrawnSubmission')
        identity = audit.get('identity') if type(audit) is dict else None
        if type(identity) is dict and identity.get('pending_round_id') != run:
            audit = self._historical_cancellation(db, pending, run, audit)
            identity = audit['identity']
        fields = {'queue_id','request_id','principal_id','pending_round_id','expected_authority_revision'}
        if (type(identity) is not dict or set(identity) != fields
                or any(type(identity[k]) is not str or not identity[k] for k in fields-{'expected_authority_revision'})
                or type(identity['expected_authority_revision']) is not int or identity['expected_authority_revision'] <= 0
                or identity['queue_id'] != pending[1] or identity['request_id'] != pending[2]
                or identity['pending_round_id'] != run or pending[5] != 'cancelled' or pending[6] != run
                or json.loads(pending[4]).get('requestId') != pending[2]
                or control is not None or producer is not None
                or authority.get('roundId') == run or authority.get('pendingRoundId') == run
                or authority.get('requestId') == pending[2] or authority.get('queueId') == pending[1]):
            raise RoundConflict('Cancelled unprepared scenario identity unavailable')
        admitted = db.execute('SELECT prior_state,state,command_key,evidence_ref FROM scenario_authority_events '
            'WHERE revision=?', (identity['expected_authority_revision'],)).fetchone()
        prior, prior_revision = audit.get('prior_state'), audit.get('prior_revision')
        if (admitted != ('idle','preparing_scenario',pending[2],pending[1])
                or prior not in {'preparing_scenario','shutting_down','recovery_required'}
                or type(prior_revision) is not int or prior_revision < identity['expected_authority_revision']):
            raise RoundConflict('Cancelled unprepared admission audit unavailable')
        middle = db.execute('SELECT revision,prior_state,state,command_key,evidence_ref FROM scenario_authority_events '
            'WHERE revision>? AND revision<=? ORDER BY revision',
            (identity['expected_authority_revision'], prior_revision)).fetchall()
        valid_middle = (not middle and prior_revision == identity['expected_authority_revision']
                        if prior == 'preparing_scenario' else shutdown_follows_unprepared_admission(
                            middle, {'state': prior, 'revision': prior_revision}, pending[2]))
        cancelled = db.execute('SELECT revision,prior_state,state,command_key,evidence_ref FROM scenario_authority_events '
            'WHERE revision>? ORDER BY revision LIMIT 1', (prior_revision,)).fetchone()
        if (not valid_middle
                or cancelled is None or cancelled[1:] != (prior,'idle',pending[2],'unprepared-submission-cancelled')
                or type(authority.get('revision')) is not int or authority['revision'] < cancelled[0]
                or db.execute("SELECT 1 FROM rounds WHERE round_id=? OR request_id=?", (run,pending[2])).fetchone()
                or db.execute('SELECT 1 FROM city_native_dispatch WHERE round_id=?', (run,)).fetchone()
                or db.execute('SELECT 1 FROM scenario_lifecycle WHERE round_id=?', (run,)).fetchone()
                or db.execute('SELECT 1 FROM scenario_submission_waits WHERE queue_id=?', (pending[1],)).fetchone()):
            raise RoundConflict('Cancelled unprepared scenario has unresolved lifecycle effects')
        # The committed withdrawal audit itself retains the original owner. A
        # formal workspace, when present, supplies an additional exact owner
        # link; no new signature or invented historical witness is required.
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='city_demand_runs'").fetchone():
            owner = db.execute('SELECT owner FROM city_demand_runs WHERE run_id=?', (run,)).fetchone()
            if owner is not None and owner[0] != identity['principal_id']:
                raise RoundConflict('Cancelled unprepared workspace owner differs')
        repository = getattr(self._authority, '_native_intent_repository', None)
        if type(repository) is not IntentRepository:
            raise RoundConflict('Cancelled unprepared city source unavailable')
        original = dict(admissionRefs=audit.get('admission_refs'))
        # The exact idle cancellation can re-use the original strict no-effects
        # verifier. Later legitimate runs may share its allocation; recheck the
        # cancelled request/run links instead of attributing the new run to it.
        if authority['revision'] == cancelled[0]:
            if (authority.get('state') != 'idle' or authority.get('cityScope') is not None
                    or authority.get('preparationRef') is not None
                    or authority.get('evidenceRef') != 'unprepared-submission-cancelled'):
                raise RoundConflict('Cancelled unprepared idle authority differs')
            _no_city_effects(repository.path, original, pending[2], identity['principal_id'], run)
        city_path = repository.path.resolve(strict=True)
        with open_db(city_path, mode='ro', timeout=5, snapshot=True) as city_db:
            if (city_db.execute('SELECT 1 FROM city_demands WHERE round_id=?', (run,)).fetchone()
                    or city_db.execute('SELECT 1 FROM city_allocation_requests WHERE principal_id=? AND idempotency_key=?',
                        (identity['principal_id'],'scenario-'+sha256(pending[2].encode()).hexdigest())).fetchone()
                    or city_db.execute("SELECT 1 FROM operations WHERE json_extract(value,'$.scenario_binding.roundId')=? "
                        "OR json_extract(value,'$.scenario_binding.requestId')=?", (run,pending[2])).fetchone()):
                raise RoundConflict('Cancelled unprepared scenario has city effects')
        return (pending, audit, admitted, cancelled)

    def capture_cut(self, city, *, deadline_at):
        """One read-only transaction across submissions, producers and receipts.

        The collector observes the newest archived receipt explicitly. Queries
        subsequently use only its exact revision/ref, never this capture path.
        No initial/current receipt is synthesized when the archive is missing.
        """
        from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository
        from backend.onprem.core.struct_digest import digest
        def remaining():
            left = (deadline_at - datetime.now(timezone.utc)).total_seconds()
            if deadline_at.tzinfo is None or left <= 0:
                raise RoundConflict('Scenario capture deadline expired')
            return left
        path = self._authority.rounds.database.path.resolve(strict=True)
        with open_db(path, mode='ro', timeout=min(10, remaining()), snapshot=True) as db:
            db.set_progress_handler(lambda: int(datetime.now(timezone.utc) >= deadline_at), 100)
            definitions = ScenarioScheduleRepository._city_definitions(db, city.config_revision)
            authority = self._authority._current(db)
            receipts, producers, dispatch, startup_producers, workload_producers = [], [], [], [], []
            pending_submissions = []
            for scenario in definitions:
                remaining()
                run = scenario.scenario_run_id
                row = db.execute('SELECT command_key,revision,value FROM scenario_control_events '
                                 'WHERE round_id=? ORDER BY revision DESC LIMIT 1', (run,)).fetchone()
                producer = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (run,)).fetchone()
                terminal = db.execute('SELECT ordinal,queue_id,request_id,fingerprint,body,state,round_id,'
                    'submitted_at,error_code FROM scenario_submissions WHERE round_id=?', (run,)).fetchall()
                if len(terminal) == 1 and terminal[0][5] == 'cancelled':
                    pending_submissions.append(self.verify_cancelled_unprepared(
                        db, authority, terminal[0], run, row, producer))
                    continue
                if producer is None:
                    # A queued next run has no producer until the current run's
                    # application-only handoff completes. Prove that narrow
                    # state, rather than treating arbitrary missing rows as idle.
                    queued = db.execute('SELECT ordinal,queue_id,request_id,fingerprint,body,state,round_id,'
                        'submitted_at,error_code FROM scenario_submissions WHERE round_id=?', (run,)).fetchall()
                    current_run = authority.get('roundId')
                    current_definitions = [s for s in definitions if s.scenario_run_id == current_run]
                    current = db.execute('SELECT snapshot,released,request_id FROM rounds WHERE round_id=?',
                        (current_run,)).fetchone()
                    original = db.execute('SELECT request_id,body FROM scenario_submissions WHERE round_id=?',
                        (current_run,)).fetchall()
                    if authority.get('state') == 'preparing_scenario' and current_run == run:
                        # Startup captures current city facts BEFORE creating its
                        # producer. Observe the exact already admitted run;
                        # this supplies no runtime fact or execution permission.
                        from backend.onprem.domain.intents.allocations import AllocationScope
                        unclaimed = authority.get('cityScope') is None
                        scope = None
                        if unclaimed:
                            # Baseline observation precedes city claim creation.
                            # Queue admission is observable, never a claim or an
                            # execution grant. Keep its original admission event.
                            if (not authority.get('principalId') or authority.get('preparationRef') is not None
                                    or authority.get('evidenceRef') != authority.get('queueId')):
                                raise RoundConflict('Initial unclaimed scenario admission unavailable')
                        else:
                            try:
                                scope = AllocationScope.from_record(authority.get('cityScope'))
                            except (TypeError, ValueError) as error:
                                raise RoundConflict('Initial scenario city claim unavailable') from error
                        if (len(queued) != 1 or row is not None
                                or authority.get('schemaVersion') != 'cityverse.scenario-authority/v1'
                                or authority.get('pendingRoundId') != run
                                or (not unclaimed and (authority.get('principalId') != scope.principal_id or not scope.demand_id))
                                or db.execute('SELECT 1 FROM rounds WHERE released=0').fetchone()
                                or db.execute('SELECT 1 FROM city_native_dispatch WHERE round_id=?', (run,)).fetchone()):
                            raise RoundConflict('Initial scenario authority unavailable')
                        pending = queued[0]
                        pending_body = json.loads(pending[4])
                        if (pending[5] != 'queued' or pending[6] != run or pending[8] is not None
                                or pending[1] != authority.get('queueId')
                                or not pending[2] or pending[2] != authority.get('requestId')
                                or pending_body.get('requestId') != pending[2]
                                or authority.get('commandKey') != pending[2]
                                or not (unclaimed or authority.get('evidenceRef') == scope.demand_id
                                    or authority.get('preparationRef')
                                    and authority.get('evidenceRef') == authority['preparationRef'])):
                            raise RoundConflict('Initial scenario admission identity differs')
                        pending_submissions.append(pending)
                        continue
                    if (len(queued) != 1 or authority.get('state') != 'releasing_current'
                            or authority.get('pendingRoundId') != run or current_run == run
                            or len(current_definitions) != 1 or current is None or current[1]
                            or len(original) != 1 or row is not None
                            or db.execute('SELECT 1 FROM city_native_dispatch WHERE round_id=?', (run,)).fetchone()):
                        raise RoundConflict('Queued next scenario authority unavailable')
                    pending = queued[0]
                    pending_body, current_body = json.loads(pending[4]), json.loads(original[0][1])
                    current_snapshot = json.loads(current[0])
                    handoff = current_snapshot.get('applicationHandoff') or {}
                    identity = handoff.get('identity') or {}
                    if (pending[5] != 'queued' or pending[6] != run or pending[8] is not None
                            or pending[1] != authority.get('queueId')
                            or not pending[2] or pending[2] != authority.get('requestId')
                            or pending_body.get('requestId') != pending[2]
                            or current_snapshot.get('roundId') != current_run
                            or current_snapshot.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                            or type(current_snapshot.get('generation')) is not int
                            or current_snapshot['generation'] < 1
                            or current_snapshot.get('cityScenarioDefinitionDigest') != digest(current_definitions[0])
                            or current_snapshot.get('requestId') != current[2]
                            or current[2] != original[0][0] or current_body.get('requestId') != current[2]
                            or identity.get('roundId') != current_run
                            or identity.get('nextScenarioRunId') != run
                            or identity.get('principalId') != authority.get('principalId')
                            or identity.get('commandKey') != 'next:' + pending[2]):
                        raise RoundConflict('Queued next scenario identity differs')
                    # Fence the entire immutable queue record, including its
                    # status and fingerprint; it supplies no runtime facts.
                    pending_submissions.append(pending)
                    continue
                if json.loads(producer[0]).get('roundId') != run:
                    raise RoundConflict('Scenario producer identity unavailable')
                producers.append((run, producer))
                parsed = json.loads(producer[0])
                # Narrow collector-only view; never expose native credentials or
                # arbitrary diagnostic fields from the round journal.
                if (not producer[1] and parsed.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                        and parsed.get('cityScenarioDefinitionDigest') == digest(scenario)):
                    startup = parsed.get('startupReceipt') or {}
                    # Private, same-transaction input to native application fact
                    # projection. Never copy these reports into public receipts.
                    workload_producers.append({k: parsed.get(k) for k in (
                        'roundId', 'generation', 'sequence', 'cityScenarioDefinitionDigest',
                        'startupReceipt', 'workloadObservations')})
                    submission = db.execute('SELECT body FROM scenario_submissions WHERE round_id=?', (run,)).fetchone()
                    if submission is None:
                        raise RoundConflict('Workload submission authority unavailable')
                    workload_producers[-1]['trafficProfileRefs'] = json.loads(submission[0]).get('trafficProfileRefs')
                    fields = ('demandId','ueId','state','stage','reason','trafficRunIds',
                              'applicationInstanceId','observedAt','validUntil','evidenceRefs')
                    reconciliations = []
                    for entry in parsed.get('startupReconciliations', []):
                        result = entry.get('result') if type(entry) is dict else None
                        if (type(result) is not dict or result.get('scenarioRunId') != run
                                or result.get('executionResumed') is not False):
                            raise RoundConflict('Startup reconciliation scope differs')
                        # Readback is observation, never renewed startup authority.
                        # Native payloads, actor details and arbitrary diagnostics
                        # remain in the protected journal, not the collector cut.
                        reconciliations.append({
                            **{k:entry[k] for k in ('commandKey','baseSequence')},
                            'result':{**{k:result.get(k) for k in
                                ('scenarioRunId','snapshotRevision','status','observedAt',
                                 'validUntil','evidenceRefs','executionResumed')},
                                'demands':[{k:r[k] for k in fields if k in r}
                                    for r in result.get('demands', []) if type(r) is dict]}})
                    startup_producers.append(dict(schemaVersion=parsed['schemaVersion'],roundId=run,
                        cityScenarioDefinitionDigest=parsed['cityScenarioDefinitionDigest'],
                        startupReconciliations=reconciliations,
                        startupReceipt={**{k:startup.get(k) for k in
                            ('scenarioRunId','configRevision','scenarioRevision')},
                            'demands':[{k:r[k] for k in fields if k in r}
                                for r in startup.get('demands',[]) if type(r) is dict]}))
                dispatch.extend(db.execute('SELECT command_id,round_id,value,status,terminal_readback_ref '
                    'FROM city_native_dispatch WHERE round_id=? ORDER BY command_id', (run,)).fetchall())
                if row is None:
                    continue
                ref, revision, encoded = row
                receipt = json.loads(encoded)
                if (receipt.get('scenarioRunId') != run or type(revision) is not int
                        or type(receipt.get('authorityRevision')) is not int
                        or receipt['authorityRevision'] != revision
                        or receipt.get('schemaVersion') != 'cityverse.scenario-control/v1'):
                    raise RoundConflict('Archived scenario receipt identity differs')
                if authority.get('roundId') == run and authority.get('controlReceipt') != receipt:
                    raise RoundConflict('Current scenario receipt is not exactly archived')
                receipts.append((run, revision, ref, digest(receipt)))
            remaining()
        return dict(definitions=definitions, receipts=tuple(receipts), startup_producers=tuple(startup_producers),
                    workload_producers=tuple(workload_producers),
                    producer_revision=digest((authority, producers, dispatch, definitions, receipts, pending_submissions)))
