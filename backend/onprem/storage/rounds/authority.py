"""Persist scenario control authority and city dispatch ownership."""
from __future__ import annotations
import json
from backend.onprem.core.errors import RoundConflict
from backend.onprem.storage.core.codec import dumps
from backend.onprem.storage.rounds.round_workload_authority import _id


class _CityDispatchAuthorityMixin:
    def record_city_preparation(self, request_id, prepared, expected_revision):
        from backend.onprem.domain.intents.infrastructure import PreparedCityDemand
        from backend.onprem.core.time_codec import fresh
        from backend.onprem.core.time_codec import instant
        from datetime import datetime, timezone
        if type(prepared) is not PreparedCityDemand:
            raise RoundConflict('Typed demand preparation required')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            if (current['state'] != 'preparing_scenario' or current['requestId'] != request_id
                    or prepared.request_id != request_id or current['principalId'] != prepared.principal_id
                    or current['pendingRoundId'] != prepared.round_id):
                raise RoundConflict('Prepared demand no longer owns pending round')
            scope = prepared.scope.to_record()
            if current.get('preparationRef') == prepared.preparation_ref and current.get('cityScope') == scope:
                return current
            old = current.get('cityScope')
            if current['revision'] != expected_revision or not isinstance(old, dict) or any(
                    old.get(k) != scope[k] for k in ('principal_id', 'allocation_id', 'demand_id', 'infrastructure_intent_id')):
                raise RoundConflict('Prepared demand claim revision or identity changed')
            now = datetime.now(timezone.utc)
            try:
                fresh(prepared.observed_at, now=now, deadline_at=instant(current['admissionDeadlineAt']) if current.get('admissionDeadlineAt') else None)
            except (ValueError, KeyError) as exc:
                raise RoundConflict('Prepared demand deadline or source time invalid') from exc
            if prepared.scope.valid_until is None or prepared.scope.valid_until <= now:
                raise RoundConflict('Prepared demand lease expired')
            return self._move(db, current, current['state'], command_key=request_id,
                evidence_ref=prepared.preparation_ref, city_scope=scope, preparation_ref=prepared.preparation_ref, refresh=True)

    def claim_city_native_dispatch(self, round_id, allocation_id, demand_id, generation,
                                   command_id, kind, expected_sequence, *, traffic_members=None,
                                   observed_selector_version=None):
        if any(not _id(v) for v in (round_id, allocation_id, demand_id, command_id, kind)):
            raise RoundConflict('Native dispatch identity required')
        if type(generation) is not int or generation < 1 or type(expected_sequence) is not int or expected_sequence < 1:
            raise RoundConflict('Native dispatch sequence and generation required')
        identity = dict(round_id=round_id, allocation_id=allocation_id, demand_id=demand_id,
                        generation=generation, command_id=command_id, kind=kind, expected_sequence=expected_sequence)
        if traffic_members is not None:
            fields = {'podUid', 'containerId', 'container', 'restartCount', 'startedAt'}
            if (type(traffic_members) is not list or not traffic_members
                    or any(type(m) is not dict or set(m) != fields
                        or any(type(m[k]) is not str or not m[k] for k in fields - {'restartCount'})
                        or m['container'] != 'traffic' or type(m['restartCount']) is not int
                        or m['restartCount'] < 0 for m in traffic_members)
                    or len({m['podUid'] for m in traffic_members}) != len(traffic_members)):
                raise RoundConflict('Exact native traffic member incarnation required')
            identity['traffic_members'] = sorted(traffic_members, key=lambda m:m['podUid'])
        with self.rounds.database.connection() as db:
            old = db.execute('SELECT value,status FROM city_native_dispatch WHERE command_id=?', (command_id,)).fetchone()
            retry_cancel = observed_selector_version is not None
            if retry_cancel and (kind != 'session-admission-cancel' or not old or old[1] != 'in_flight'
                                 or not _id(observed_selector_version)):
                raise RoundConflict('Only the original pending selector cancellation can be retried')
            if old:
                previous = json.loads(old[0])
                original = dict(previous)
                retry_local_route = kind == 'route_bind' and old[1] == 'in_flight'
                if retry_local_route or retry_cancel:
                    previous['expected_sequence'] = expected_sequence
                if previous != identity:
                    raise RoundConflict('Native dispatch command identity changed')
                if not retry_local_route and not retry_cancel:
                    return dict(identity, dispatch_permitted=False, status=old[1])
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            latest = db.execute('SELECT round_id FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
            snapshot = json.loads(row[0]) if row else {}
            if (row is None or row[1] or latest[0] != round_id or snapshot.get('allocationMode') != 'continuous'
                    or snapshot.get('allocationId') != allocation_id or snapshot.get('demandId') != demand_id
                    or snapshot.get('generation') != generation or snapshot.get('sequence') != expected_sequence
                    or snapshot.get('stage') == 'completed'
                    or any(a.get('kind') == 'demand_traffic_drain_requested' for a in snapshot.get('actions', []))):
                raise RoundConflict('Native dispatch authority changed or drain fenced')
            if old is not None:
                if retry_cancel:
                    from backend.onprem.storage.scenario.withdrawal import unsent_selector_commands
                    rows = [r for r in (snapshot.get('startupReceipt') or {}).get('demands', ())
                            if r.get('admission', {}).get('cancelCommandId') == command_id]
                    current = self._current(db)
                    if (snapshot.get('stage') != 'starting' or current.get('roundId') != round_id
                            or current.get('state') != 'starting_traffic' or len(rows) != 1
                            or rows[0]['admission'].get('cancelExpectedVersion') != observed_selector_version
                            or (unsent_selector_commands(rows[0], cancelled=False) or {}).get(command_id)
                                != ('session-admission-cancel', None)):
                        raise RoundConflict('Unchanged and unselected native admission required')
                    return dict(original, dispatch_permitted=True, status=old[1])
                # Route bind is a local SQLite transaction keyed by operation ID.
                # Re-entering it either returns the committed result or completes
                # the original transaction after a rollback.
                return dict(identity, dispatch_permitted=True, status=old[1])
            if (snapshot.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                    and kind in {'traffic_launch', 'user-plane-probe'}):
                roster = snapshot.get('ownedTrafficMembers')
                if type(roster) is not list or traffic_members is None:
                    raise RoundConflict('Typed traffic dispatch requires durable native denominator')
                by_uid = {m['podUid']:m for m in roster}
                for member in traffic_members:
                    if member['podUid'] in by_uid and by_uid[member['podUid']] != member:
                        raise RoundConflict('Owned native traffic incarnation changed')
                    by_uid[member['podUid']] = member
                # Append in the same transaction as the in-flight dispatch.
                # Keep members after timeout/terminal readback. This monotonic
                # dispatch journal projection is not a startup receipt refresh.
                snapshot['ownedTrafficMembers'] = [by_uid[k] for k in sorted(by_uid)]
                db.execute('UPDATE rounds SET snapshot=? WHERE round_id=?',
                           (dumps(snapshot, sort=False, compact=False), round_id))
            db.execute('INSERT INTO city_native_dispatch VALUES (?,?,?,?,NULL)',
                       (command_id, round_id, dumps(identity, sort=False, compact=False, strict=False), 'in_flight'))
            return dict(identity, dispatch_permitted=True, status='in_flight')

    def record_city_observation(self, request_id, scope, observation_ref, *, expected_revision,
                                expected_round_id, expected_round_sequence, expected_generation):
        from backend.onprem.domain.intents.allocations import AllocationScope
        if type(scope) is not AllocationScope or not _id(observation_ref):
            raise RoundConflict('Typed observed city scope required')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            old = current.get('cityScope')
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (expected_round_id,)).fetchone()
            snapshot = json.loads(row[0]) if row else {}
            value = scope.to_record()
            if (row is None or row[1] or current['revision'] != expected_revision
                    or current.get('requestId') != request_id or current.get('roundId') != expected_round_id
                    or current.get('state') not in {'starting_traffic','baseline_measuring','planning','applying',
                                                  'measuring','optimizing','settling','steady'}
                    or snapshot.get('requestId') != request_id or snapshot.get('sequence') != expected_round_sequence
                    or snapshot.get('generation') != expected_generation
                    or any(a.get('kind') == 'demand_traffic_drain_requested' for a in snapshot.get('actions',[]))
                    or snapshot.get('allocationId') != scope.allocation_id or snapshot.get('demandId') != scope.demand_id
                    or not isinstance(old, dict) or any(old[k] != value[k] for k in value
                        if k not in {'allocation_revision','demand_revision'})
                    or scope.allocation_revision < old['allocation_revision'] or scope.demand_revision < old['demand_revision']):
                raise RoundConflict('Observed city scope changed owner, native fence or authority')
            return self._move(db, current, current['state'], command_key=request_id,
                              evidence_ref=observation_ref, city_scope=value, refresh=True)

    def finish_city_native_dispatch(self, command_id, terminal_readback_ref):
        if not _id(command_id) or not _id(terminal_readback_ref):
            raise RoundConflict('Exact terminal native readback required')
        with self.rounds.database.connection() as db:
            old = db.execute('SELECT value,status,terminal_readback_ref FROM city_native_dispatch WHERE command_id=?',
                             (command_id,)).fetchone()
            if old is None or (old[1] == 'terminal' and old[2] != terminal_readback_ref):
                raise RoundConflict('Native dispatch terminal authority changed')
            db.execute("UPDATE city_native_dispatch SET status='terminal',terminal_readback_ref=? WHERE command_id=?",
                       (terminal_readback_ref, command_id))
            return dict(json.loads(old[0]), status='terminal', terminal_readback_ref=terminal_readback_ref)

    def outstanding_city_native_dispatch(self, round_id):
        with self.rounds.database.readonly_connection(snapshot=False) as db:
            return [dict(json.loads(row[0]), status='in_flight') for row in db.execute(
                "SELECT value FROM city_native_dispatch WHERE round_id=? AND status='in_flight' ORDER BY command_id", (round_id,))]

    def native_dispatch_census(self, *, deadline_at):
        """Complete read-only history, not just outstanding native sends."""
        from backend.onprem.storage.city.allocation_base import capacity_journal_census
        return capacity_journal_census(self.rounds.database.path, source='round-native-dispatch',
            required_tables={'city_native_dispatch': ('command_id', 'round_id', 'value', 'status',
                'terminal_readback_ref'), 'rounds': ('round_id', 'snapshot', 'released'),
                'scenario_authority': ('revision', 'value')}, deadline_at=deadline_at)

import time
from uuid import uuid4
from backend.onprem.storage.rounds import managed_handoff
from backend.onprem.domain.scenarios.lifecycle import require_transition
from backend.onprem.domain.scenarios.demand import RequestIdConflict
from backend.onprem.domain.scenarios.lifecycle import public_continuity_policy
from backend.onprem.storage.core.connection import DatabaseError
from backend.onprem.storage.scenario.control import ScenarioControlReceipts
from backend.onprem.storage.rounds.round_workload_authority import _DIGEST, _record, settled_partial_plan
from backend.onprem.storage.rounds.round_workload_authority import _RoundStartupRecoveryMixin
from backend.onprem.storage.rounds.round_workload_authority import _RoundWorkloadAuthorityMixin


class ScenarioAuthority(
    _CityDispatchAuthorityMixin,
    _RoundStartupRecoveryMixin,
    _RoundWorkloadAuthorityMixin,
    managed_handoff.ManagedHandoffAuthority,
    ScenarioControlReceipts,
):
    def __init__(self, rounds):
        self.rounds = rounds

    def configure_native_intent_repository(self, repository):
        """Composition-owned read source; never reconstructed from a receipt."""
        from backend.onprem.storage.intents.repository import IntentRepository
        if type(repository) is not IntentRepository:
            raise RoundConflict('scenario.native_intent_repository_required')
        self._native_intent_repository = repository

    def _native_intent_readback(self, binding, intent, principal_id):
        from backend.onprem.storage.intents.repository import IntentRepository
        from backend.onprem.domain.intents.contracts import ServiceIntent, compact_json_digest
        repository = getattr(self, '_native_intent_repository', None)
        if type(repository) is not IntentRepository:
            raise RoundConflict('scenario.native_intent_repository_not_configured')
        operation, payload = repository.scenario_native_binding_readback(principal_id,
            binding['decisionRoundId'], binding['submissionFingerprint'], intent.intent_id)
        native = ServiceIntent.from_dict({k: payload[k] for k in ServiceIntent.__dataclass_fields__ if k in payload})
        if (operation is None or operation.get('operation_id') != binding['operationId']
                or operation.get('intent_id') != intent.intent_id or operation.get('revision') != intent.revision
                or operation.get('kind') != 'reconcile' or payload.get('status') != 'active'
                or native.to_dict() != intent.to_dict()
                or any(compact_json_digest(operation.get(k)) != compact_json_digest(v)
                       for k, v in binding['submissionMetadata'].items())):
            raise RoundConflict('scenario.native_intent_repository_receipt_changed')
        return operation, payload

    @staticmethod
    def _current(db):
        return _record(db.execute('SELECT revision,value FROM scenario_authority WHERE singleton=1').fetchone())

    def read(self):
        with self.rounds.database.readonly_connection(snapshot=False) as db:
            return self._current(db)

    def begin_shutdown(self):
        with self.rounds.database.connection() as db:
            current = self._current(db)
            if current['state'] == 'shutting_down' or current.get('principalId') is None:
                return current
            return self._move(db, current, 'shutting_down',
                              command_key=current['requestId'] or current['roundId'],
                              evidence_ref='process-shutdown')

    @staticmethod
    def _move(db, current, state, *, command_key, evidence_ref, round_id=...,
              request_id=..., queue_id=..., pending_round_id=..., principal_id=...,
              city_scope=..., continuity_policy=...,
              interruption_deadline_at=..., admission_refs=..., admission_deadline_at=...,
              preparation_ref=..., refresh=False, resume_pdu=False, resume_predecision=False):
        if not _id(command_key) or not _id(evidence_ref):
            raise RoundConflict('Scenario transition requires exact command and evidence references')
        if (not refresh or current['state'] != state) and not (
                resume_pdu and current['state'] == 'recovery_required' and state == 'starting_traffic'
                or resume_predecision and current['state']=='recovery_required' and state in ('optimizing','steady')):
            require_transition(current['state'], state)
        next_value = dict(current, state=state,
                          revision=max(current['revision'] + 1, time.time_ns() // 1000),
                          commandKey=command_key, evidenceRef=evidence_ref)
        for field, value in (('roundId', round_id), ('requestId', request_id),
                             ('queueId', queue_id), ('pendingRoundId', pending_round_id),
                             ('principalId', principal_id), ('cityScope', city_scope),
                             ('continuityPolicy', continuity_policy),
                             ('interruptionDeadlineAt', interruption_deadline_at),
                             ('admissionRefs', admission_refs), ('admissionDeadlineAt', admission_deadline_at),
                             ('preparationRef', preparation_ref)):
            if value is not ...:
                next_value[field] = value
        changed = db.execute('UPDATE scenario_authority SET revision=?,value=? '
                             'WHERE singleton=1 AND revision=?',
                             (next_value['revision'], dumps(next_value, sort=False, compact=False),
                              current['revision'])).rowcount
        if changed != 1:
            raise RoundConflict('Scenario authority revision changed')
        db.execute('INSERT INTO scenario_authority_events VALUES(?,?,?,?,?,?)',
                   (next_value['revision'], current['state'], state, command_key,
                    evidence_ref, time.time()))
        return next_value

    def transition(self, expected_revision, state, *, command_key, evidence_ref):
        if type(expected_revision) is not int or expected_revision < 0:
            raise RoundConflict('Scenario authority revision is invalid')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            if current.get('controlReceipt') is not None:
                raise RoundConflict('Scenario phases require the scoped control receipt API')
            if (current['revision'] > expected_revision and current['state'] == state
                    and current['commandKey'] == command_key and current['evidenceRef'] == evidence_ref):
                return current
            if current['revision'] != expected_revision:
                raise RoundConflict('Scenario authority revision changed')
            return self._move(db, current, state, command_key=command_key,
                              evidence_ref=evidence_ref)

    def admit(self, body, schedule, *, principal_id=None, admission_refs=None, admission_deadline_at=None,
              retry_cancelled_queue_id=None, defer_workspace_start=False):
        """Queue and authority admission commit atomically in their shared round DB."""
        if principal_id is not None and not _id(principal_id):
            raise RoundConflict('Authenticated city principal is required')
        encoded, fingerprint = schedule._encoded(body)
        with self.rounds.database.connection() as db:
            previous = db.execute('SELECT * FROM scenario_submissions WHERE request_id=?',
                                  (body['requestId'],)).fetchone()
            if previous:
                if previous[3] != fingerprint:
                    raise RequestIdConflict('Request ID is already bound to a different scenario')
                current = self._current(db)
                if current['requestId'] == body['requestId'] and current.get('principalId') != principal_id:
                    raise RequestIdConflict('Request ID is owned by another principal')
                if retry_cancelled_queue_id is None:
                    return schedule._receipt(db, previous)
                if previous[1] != retry_cancelled_queue_id:
                    archived = schedule.cancelled_attempt(db, retry_cancelled_queue_id)
                    if archived and archived['requestId'] == body['requestId']:
                        return schedule._receipt(db, previous)
                    raise RoundConflict('Cancelled submission identity differs')
                from backend.onprem.storage.scenario.lifecycle_reader import ScenarioLifecycleReader
                run = previous[6]
                if current['state'] != 'idle' or previous[5] != 'cancelled' or not run or not principal_id:
                    raise RoundConflict('Retry requires an idle city and a cancelled typed submission')
                control = db.execute('SELECT 1 FROM scenario_control_events WHERE round_id=?', (run,)).fetchone()
                proof = ScenarioLifecycleReader(self).verify_cancelled_unprepared(
                    db, current, previous, run, control, None)
                if proof[1]['identity']['principal_id'] != principal_id:
                    raise RoundConflict('Cancelled submission owner differs')
                schedule.archive_withdrawn(db, previous)
            elif retry_cancelled_queue_id is not None:
                raise RoundConflict('Original cancelled submission is missing')
            current = self._current(db)
            if current['state'] not in {'idle', 'steady'}:
                raise RoundConflict('Scenario control is not accepting a new scenario')
            if current['state'] == 'steady':
                self.require_normal_control_gate(current)
                if current.get('principalId') != principal_id:
                    raise RoundConflict('Next scenario principal differs from current owner')
            if db.execute("SELECT 1 FROM scenario_submissions WHERE state IN ('queued','dispatching') LIMIT 1").fetchone():
                raise RoundConflict('A scenario submission already owns admission')
            latest = db.execute('SELECT round_id,snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1').fetchone()
            if current['state'] == 'idle' and latest and latest[2] == 0:
                raise RoundConflict('Unreleased round blocks idle admission')
            if current['state'] == 'steady' and (latest is None or latest[2] != 0
                    or latest[0] != current['roundId']):
                raise RoundConflict('Steady scenario owner changed')
            queue_id = str(uuid4())
            reserved_round_id = str(uuid4())
            definition = body.get('cityScenarioDefinition')
            if definition is not None:
                import msgspec
                from backend.onprem.domain.city.scenario import ScenarioDefinition
                from backend.onprem.core.struct_digest import digest
                try:
                    typed = msgspec.convert(definition, type=ScenarioDefinition, strict=True)
                except (TypeError, ValueError) as exc:
                    raise RoundConflict('Exact typed scenario definition required') from exc
                if body.get('cityScenarioDefinitionDigest') != digest(typed):
                    raise RoundConflict('Scenario definition digest differs')
                reserved_round_id = typed.scenario_run_id
                if db.execute('SELECT 1 FROM scenario_submissions WHERE round_id=?', (reserved_round_id,)).fetchone():
                    raise RoundConflict('Scenario run identity already admitted')
            deadline = None
            if principal_id is not None:
                from backend.onprem.domain.intents.infrastructure import ref, wire
                from backend.onprem.core.time_codec import instant
                from datetime import datetime, timezone
                if not isinstance(admission_refs, dict) or set(admission_refs) != {'catalog_ref', 'budget_ref', 'commissioning_ref'}:
                    raise RoundConflict('Pinned admission references required')
                admission_refs = {key: dict(ref(value)) for key, value in admission_refs.items()}
                if admission_deadline_at is not None:
                    validity = instant(admission_deadline_at)
                    if validity <= datetime.now(timezone.utc):
                        raise RoundConflict('Scenario admission deadline expired')
                    deadline = wire(validity)
            db.execute('INSERT INTO scenario_submissions(queue_id,request_id,fingerprint,body,state,submitted_at,round_id) '
                       'VALUES(?,?,?,?,?,?,?)',
                       (queue_id, body['requestId'], fingerprint, encoded, 'queued', time.time(),
                        reserved_round_id if definition is not None else None))
            if defer_workspace_start:
                db.execute('INSERT INTO scenario_start_work(queue_id,principal) VALUES(?,?)', (queue_id, principal_id))
            self._move(db, current, 'preparing_scenario' if current['state'] == 'idle' else 'releasing_current',
                       command_key=body['requestId'], evidence_ref=queue_id,
                       round_id=reserved_round_id if current['state'] == 'idle' else current['roundId'],
                       request_id=body['requestId'], queue_id=queue_id,
                       pending_round_id=reserved_round_id, principal_id=principal_id,
                       city_scope=None, admission_refs=admission_refs, admission_deadline_at=deadline,
                       preparation_ref=None,
                       continuity_policy=public_continuity_policy() if principal_id else None)
            return schedule._receipt(db, db.execute('SELECT * FROM scenario_submissions WHERE queue_id=?',
                                                   (queue_id,)).fetchone())

    def release_startup_claim(self, queue_id, round_id, principal_id, reason, *, failure_type=None, blockers=()):
        from backend.onprem.storage.scenario.withdrawal import release_predispatch_claim
        repo = getattr(self, '_native_intent_repository', None)
        if repo is None:
            raise RoundConflict('Startup release city evidence unavailable')
        try:
            return release_predispatch_claim(self.rounds,repo.path,queue_id=queue_id,round_id=round_id,
                                             principal_id=principal_id,reason=reason,
                                             failure_type=failure_type,blockers=blockers)
        except (DatabaseError, KeyError, TypeError, ValueError, OSError) as exc:
            raise RoundConflict('Startup release could not verify or commit both ledgers') from exc

    def round_completed(self, db, snapshot):
        current = self._current(db)
        if current['roundId'] != snapshot['roundId'] or current['state'] != 'releasing_current':
            raise RoundConflict('Round completion lacks release authority')
        has_schedule = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                  "AND name='scenario_submissions'").fetchone()
        if not has_schedule and current['pendingRoundId'] is not None:
            raise RoundConflict('Pending scenario submission ledger is unavailable')
        queued = (db.execute("SELECT queue_id,request_id FROM scenario_submissions WHERE state='queued' "
                             'ORDER BY ordinal LIMIT 1').fetchone() if has_schedule else None)
        self._move(db, current, 'preparing_scenario' if queued else 'idle',
                   command_key=snapshot['requestId'], evidence_ref=snapshot['roundId'],
                   round_id=current['pendingRoundId'] if queued else None,
                   request_id=queued[1] if queued else None,
                   queue_id=queued[0] if queued else None,
                   pending_round_id=current['pendingRoundId'] if queued else None,
                   principal_id=current['principalId'] if queued else None,
                   city_scope=current['cityScope'] if queued else None,
                   continuity_policy=current['continuityPolicy'] if queued else None)

    def manual_stop(self, round_id):
        current = self.read()
        self.require_normal_control_gate(current)
        return self.begin_application_handoff(round_id, principal_id=current['principalId'],
                                              command_key='manual-end:' + round_id)

    def iteration_context(self, round_id, principal_id):
        """Exact live typed producer; only the current typed round grants AI authority."""
        with self.rounds.database.readonly_connection(snapshot=False) as db:
            current = self._current(db)
            row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (round_id,)).fetchone()
            producer = json.loads(row[0]) if row else {}
            if (current.get('roundId') != round_id or current.get('principalId') != principal_id
                    or current['state'] in {'releasing_current','shutting_down','idle'}
                    or row is None or row[1] or producer.get('stage') == 'completed'
                    or producer.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                    or not producer.get('cityScenarioDefinitionDigest')):
                raise RoundConflict('scenario.ai_exact_live_producer_required')
            return current, producer

    def record_control_event(self, round_id, *, expected_revision, command_key, principal_id, event, payload):
        if event == 'native-intent-submitted':
            raise RoundConflict('scenario.native_intent_repository_readback_required')
        if event in {'decision-assessment','begin-decision','decision-input-observation','decision-discussion-retry',
                'system-authorization','managed-plan-prepared','managed-plan-rejected','managed-plan-hold',
                'execution-started','action-dispatched','execution-result',
                'execution-not-dispatched','plan-settled','verification'}:
            current, _ = self.iteration_context(round_id, principal_id)
            binding = (current.get('controlReceipt') or {}).get('nativeIntentBinding')
            if binding is not None:
                from backend.onprem.domain.intents.contracts import ServiceIntent
                reader=(self.read_reserved_native_intent_binding if binding['state']=='pending'
                    and event!='decision-assessment' else self.read_native_intent_binding)
                intent = ServiceIntent.from_dict(binding['nativeIntent'])
                reader(round_id, principal_id,intent=intent)
                if event == 'managed-plan-prepared':
                    from backend.onprem.domain.intents.contracts import compact_json_digest
                    operation, _ = self._native_intent_readback(binding,intent,principal_id)
                    validation = operation.get('validated_execution') or {}
                    plan = operation.get('plan') or {}
                    if (operation.get('status') != 'running' or operation.get('stage') != 'validating'
                            or compact_json_digest(plan) != payload.get('proposalDigest')
                            or validation.get('plan_sha256') != payload.get('proposalDigest')
                            or validation.get('operation_id') != payload.get('formalOperationId')
                            or validation.get('decisionRoundIndex') != current['controlReceipt']['rounds'][-1]['index']
                            or validation.get('actions_sha256') != {
                                a['action_id']:compact_json_digest(a) for a in plan.get('actions', ())}):
                        raise RoundConflict('scenario.managed_plan_repository_changed')
                if current['revision'] != expected_revision:
                    raise RoundConflict('scenario.native_intent_current_changed')
        return super().record_control_event(round_id, expected_revision=expected_revision,
            command_key=command_key, principal_id=principal_id, event=event, payload=payload)

    def record_iteration_event(self, round_id, *, principal_id, expected_revision, command_key, event, payload):
        if event == 'native-intent-submitted':
            raise RoundConflict('scenario.native_intent_repository_readback_required')
        self.iteration_context(round_id, principal_id)
        return self.record_control_event(round_id, principal_id=principal_id,
            expected_revision=expected_revision, command_key=command_key, event=event, payload=payload)

    def record_native_intent_submitted(self, round_id, principal_id, *, expected_revision,
                                      command_key, binding, repository):
        """Confirm only a real, exact native journal insert; never dispatch it."""
        from backend.onprem.storage.intents.repository import IntentRepository
        from backend.onprem.domain.intents.contracts import (
            scenario_native_intent_binding,
        )
        if (type(repository) is not IntentRepository
                or repository is not getattr(self, '_native_intent_repository', None)):
            raise RoundConflict('scenario.native_intent_repository_required')
        intent = scenario_native_intent_binding(binding)
        current, producer = self.iteration_context(round_id, principal_id)
        if (binding['state'] != 'bound' or current['revision'] != expected_revision
                or binding['principalId'] != principal_id or binding['scenarioRunId'] != round_id):
            raise RoundConflict('scenario.native_intent_submission_changed')
        self.read_reserved_native_intent_binding(round_id, principal_id, intent=intent)

        def readback():
            result = self._native_intent_readback(binding, intent, principal_id)
            if result[0].get('status') not in {'queued', 'running'}:
                raise RoundConflict('scenario.native_intent_repository_receipt_changed')
            return result

        opening = readback()
        if self.iteration_context(round_id, principal_id) != (current, producer) or readback() != opening:
            raise RoundConflict('scenario.native_intent_current_changed')
        return super().record_control_event(round_id, principal_id=principal_id,
            expected_revision=expected_revision, command_key=command_key,
            event='native-intent-submitted', payload=dict(binding=binding))

    def read_reserved_native_intent_binding(self, round_id, principal_id, *, intent):
        """Read exact pending run/source identity, never an executable native ID."""
        from backend.onprem.domain.intents.contracts import validate_reserved_native_intent_binding
        current, producer = self.iteration_context(round_id, principal_id)
        binding = (current.get('controlReceipt') or {}).get('nativeIntentBinding')
        checked = validate_reserved_native_intent_binding(intent, owner=principal_id,
            authority=current, producer=producer, binding=binding)
        opening = self._managed_frozen_source(intent)
        if (self._managed_frozen_source(intent) != opening
                or self.iteration_context(round_id, principal_id) != (current, producer)):
            raise RoundConflict('scenario.native_intent_current_changed')
        return checked

    def _managed_frozen_source(self, intent):
        from backend.onprem.storage.city.demands import CityDemandRepository
        from backend.onprem.domain.intents.city_resolution import resolve_city_intent
        run = intent.managed_run
        source = CityDemandRepository(self.rounds.path).source(run.city_id, run.scenario_run_id,
            run.owner, run.scenario_revision, require_frozen=True)
        canonical = resolve_city_intent(dict(schemaVersion='cityverse.city-demand/v1',
            requestId=run.traffic_request_id, cityDefinitionRef=source['cityDefinitionRef'],
            scenarioDemandRef=source['scenarioDemandRef']), principal=run.owner, source=source)
        if canonical.get('canonicalDigest') != run.canonical_digest:
            raise RoundConflict('scenario.native_intent_canonical_changed')
        return source

    def read_native_intent_binding(self, round_id, principal_id, *, intent, proposal_canonical=None):
        """Read a live server-owned binding, never restore authority from JSON."""
        from backend.onprem.domain.intents.contracts import validate_managed_intent_binding
        from backend.onprem.domain.intents.city_resolution import resolve_city_intent
        from backend.onprem.storage.city.demands import CityDemandRepository
        current, producer = self.iteration_context(round_id, principal_id)
        binding = (current.get('controlReceipt') or {}).get('nativeIntentBinding')
        checked = validate_managed_intent_binding(intent, owner=principal_id,
            authority=current, producer=producer, binding=binding)
        native_opening = self._native_intent_readback(binding, intent, principal_id)
        operation = native_opening[0]
        if operation.get('status') not in {'queued', 'running'}:
            control = current['controlReceipt']
            # Every managed round of this native intent shares its formal operation;
            # the operation record mirrors the latest of them.
            first = next((row for row in reversed(control.get('rounds', []))
                if row.get('decisionRoundId') == binding['decisionRoundId']
                or (row.get('decision') or {}).get('formalOperationId') == binding['operationId']), {})
            assessment = first.get('assessment') or {}
            authorization = first.get('authorization') or {}
            terminal = operation.get('stage') == 'discussion_proposal_only'
            from backend.onprem.domain.scenarios.managed_plan import prepared_operation
            if first.get('managedPlan'):
                terminal = (operation.get('managed_plan_preparation') == first['managedPlan']
                    and operation.get('stage') == 'completed' and prepared_operation(first)
                    and first.get('verification') is not None and (all(row.get('state') == 'succeeded'
                        for row in first['operations'].values()) or settled_partial_plan(first,binding['operationId'])))
            for field, mirror in (('managedPlanHold','managed_plan_hold'), ('managedPlanRejection','managed_plan_rejection')):
                if first.get(field):
                    stage = 'managed_plan_hold' if field == 'managedPlanHold' else 'managed_plan_rejected'
                    terminal = operation.get('stage') == stage and operation.get(mirror) == first[field]
            if (authorization and operation.get('system_authorization') == authorization):
                terminal = terminal or (operation.get('stage') == 'authorization_denied'
                    and authorization.get('state') == 'denied')
                terminal = terminal or (operation.get('stage') == 'completed'
                    and authorization.get('state') == 'allowed'
                    and bool(first.get('operations')) and first.get('verification') is not None
                    and (all(row.get('state') == 'succeeded' for row in first['operations'].values())
                         or settled_partial_plan(first, binding['operationId'])))
            if (operation.get('status') != 'completed' or not terminal
                    or (first.get('decision') or {}).get('formalOperationId') != binding['operationId']
                    or assessment.get('executionAllowed') is not False
                    or assessment.get('authorization') != 'deny-mutation'
                    or operation.get('discussion') != assessment):
                raise RoundConflict('scenario.native_intent_repository_state_changed')
        run = intent.managed_run
        repository = CityDemandRepository(self.rounds.path)
        source = repository.source(run.city_id, round_id,
            principal_id, run.scenario_revision, require_frozen=True)
        canonical = resolve_city_intent(dict(schemaVersion='cityverse.city-demand/v1',
            requestId=run.traffic_request_id, cityDefinitionRef=source['cityDefinitionRef'],
            scenarioDemandRef=source['scenarioDemandRef']), principal=principal_id, source=source)
        if canonical.get('canonicalDigest') != run.canonical_digest:
            raise RoundConflict('scenario.native_intent_canonical_changed')
        if proposal_canonical is not None:
            from backend.onprem.domain.intents.contracts import compact_json_digest
            projected={k:v for k,v in proposal_canonical.items() if k not in {'nativeIntentRef','nativeObservationId'}}
            if (proposal_canonical.get('nativeIntentRef')!=dict(id=intent.intent_id,revision=intent.revision)
                    or not proposal_canonical.get('nativeObservationId')
                    or compact_json_digest(projected)!=compact_json_digest(canonical)):
                raise RoundConflict('scenario.native_intent_canonical_changed')
        if (self._native_intent_readback(binding, intent, principal_id) != native_opening
                or repository.source(run.city_id, round_id, principal_id,
                run.scenario_revision, require_frozen=True) != source
                or self.iteration_context(round_id, principal_id) != (current, producer)):
            raise RoundConflict('scenario.native_intent_current_changed')
        return checked

    def record_formal_started(self, binding, owner, operation_id, *, baseline_ref, operation_reader):
        operation = self._formal_operation(binding, owner, operation_id, baseline_ref, operation_reader)
        if operation.get('status') not in {'queued', 'running'}:
            raise RoundConflict('Formal operation did not start')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            self._binding(db, current, binding)
            control = current.get('controlReceipt')
            if isinstance(control, dict) and (control.get('abort') is not None
                    or control.get('phase') in {'paused', 'integration-blocked', 'waiting-user'}):
                raise RoundConflict('Scenario control does not authorize a new AI operation')
            if (current['state'] == 'planning' and current['commandKey'] == operation_id
                    and current['evidenceRef'] == baseline_ref):
                return current
            if current['state'] != 'baseline_measuring':
                raise RoundConflict('Formal planning requires verified baseline stage')
            return self._move(db, current, 'planning', command_key=operation_id,
                              evidence_ref=baseline_ref)

    def record_formal_outcome(self, binding, owner, operation_id, *, outcome, baseline_ref,
                              operation_reader):
        operation = self._formal_operation(binding, owner, operation_id, baseline_ref, operation_reader)
        if outcome == 'completed':
            if operation.get('status') != 'completed' or operation.get('stage') != 'completed':
                raise RoundConflict('Formal operation completion is not durable')
            before, after = operation.get('before'), operation.get('after')
            effect, verdict = operation.get('effect'), operation.get('effect_verdict')
            protocol = operation.get('measurement_protocol')
            if (not isinstance(before, dict) or not isinstance(after, dict)
                    or type(before.get('observed_at')) not in (int, float)
                    or type(after.get('observed_at')) not in (int, float)
                    or not before['observed_at'] < after['observed_at']
                    or not isinstance(effect, dict) or effect.get('source') != 'current-native-receiver'
                    or effect.get('same_membership') is not True
                    or not isinstance(verdict, dict)
                    or any(verdict.get(key) != 'passed' for key in
                           ('installation', 'routing', 'sla', 'protected_services'))
                    or operation.get('service_effect_verified') is not True
                    or operation.get('evaluation_protocol_verified') is not True
                    or operation.get('steady_state_verified') is not True
                    or not isinstance(protocol, dict) or not isinstance(protocol.get('native_trace'), dict)):
                raise RoundConflict('Formal completion lacks durable post-action effect evidence')
        elif outcome == 'failed':
            if operation.get('status') not in {'failed', 'recovery_required'}:
                raise RoundConflict('Formal operation failure is not durable')
        else:
            raise RoundConflict('Formal outcome is invalid')
        with self.rounds.database.connection() as db:
            current = self._current(db)
            self._binding(db, current, binding)
            if (current['state'] in {'steady', 'recovery_required'} and
                    current['commandKey'] == operation_id and current['evidenceRef'] == baseline_ref):
                return current
            if current['state'] not in {'planning', 'applying', 'measuring', 'optimizing', 'settling'}:
                raise RoundConflict('Formal outcome is outside scenario evaluation')
            if outcome == 'failed':
                return self._move(db, current, 'recovery_required', command_key=operation_id,
                                  evidence_ref=baseline_ref)
            # The bounded production runner owns completion through immutable
            # per-decision events. An aggregate operation cannot replace
            # that receipt, synthesize a gate, or reset it to integration-blocked.
            receipt = current.get('controlReceipt') or {}
            matching = [r for r in receipt.get('rounds', ())
                        if (r.get('decision') or {}).get('formalOperationId') == operation_id]
            if len(matching) != 1 or matching[0].get('state') != 'completed':
                raise RoundConflict('scenario.formal_outcome_requires_iteration_receipt')
            return current

    @staticmethod
    def _formal_operation(binding, owner, operation_id, baseline_ref, reader):
        if (type(binding) is not dict or set(binding) != {'roundId', 'generation', 'requestId', 'scenarioId'}
                or binding['scenarioId'] != binding['roundId']
                or not all(_id(binding.get(k)) for k in ('roundId', 'requestId'))
                or type(binding.get('generation')) is not int
                or not _id(owner) or not _id(operation_id)
                or type(baseline_ref) is not str or _DIGEST.fullmatch(baseline_ref) is None
                or not callable(reader)):
            raise RoundConflict('Exact formal operation binding and baseline seal required')
        operation = reader(operation_id, owner)
        if (type(operation) is not dict or operation.get('operation_id') != operation_id
                or operation.get('scenario_binding') != binding
                or operation.get('baseline_ref') != baseline_ref):
            raise RoundConflict('Formal operation record differs from trusted binding')
        return operation

    @staticmethod
    def _binding(db, current, binding):
        if (current['roundId'] != binding['roundId'] or current['requestId'] != binding['requestId']):
            raise RoundConflict('Formal operation does not own current scenario')
        row = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?',
                         (binding['roundId'],)).fetchone()
        if (row is None or row[1] != 0 or json.loads(row[0]).get('generation') != binding['generation']):
            raise RoundConflict('Formal operation round generation changed')
