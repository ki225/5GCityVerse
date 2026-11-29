import json
import math
import re
from backend.onprem.domain.city.population import PopulationError, canonical


class _ResidentBootstrapDecisionsMixin:
    @staticmethod
    def _bootstrap_decisions(value):
        """Decode diagnostic records only; never restore a live current proof."""
        from backend.onprem.domain.evidence.bootstrap import HistoricalBootstrapDecision
        if type(value) is dict and value.get('schemaVersion') == 'cityverse.bootstrap-decisions/v1':
            fields = {'schemaVersion','version','currentBasis','currentAction','lastObservation','historicalDecisions'}
            if (set(value) != fields or type(value['version']) is not int or value['version'] < 0
                    or type(value['historicalDecisions']) is not list
                    or value['currentBasis'] is not None and type(value['currentBasis']) is not dict
                    or type(value['currentAction']) is not dict):
                raise PopulationError('POPULATION_BOOTSTRAP_DECISION_RECORD_INVALID')
            for item in value['historicalDecisions']:
                HistoricalBootstrapDecision.from_record(item)
            return json.loads(canonical(value))
        if value is not None:
            raise PopulationError('POPULATION_BOOTSTRAP_DECISION_RECORD_INVALID')
        return dict(schemaVersion='cityverse.bootstrap-decisions/v1',version=0,currentBasis=None,
            currentAction={},lastObservation=None,historicalDecisions=[])

    @staticmethod
    def _archive_bootstrap_current(value, *, outcome, summary=None, reason=''):
        from backend.onprem.domain.evidence.bootstrap import HistoricalBootstrapDecision
        basis = value['currentBasis']
        if basis is not None:
            value['historicalDecisions'].append(HistoricalBootstrapDecision.create(outcome=outcome,
                action=value['currentAction'],basis_record=basis,observed_at=basis['observedAt'],
                summary=value['lastObservation'] if summary is None else summary,reason=reason).to_record())
        value.update(currentBasis=None,currentAction={})

    def bootstrap_observe(self, binding_digest, summary, *, current_basis=None, expected_version=None,
                          action=None):
        """Atomically replace diagnostic decisions; records grant no native IO."""
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis, HistoricalBootstrapDecision
        if type(summary) is not dict or current_basis is not None and type(current_basis) is not BootstrapCurrentBasis:
            raise PopulationError('POPULATION_BOOTSTRAP_TYPED_DECISION_REQUIRED')
        basis_record = current_basis.to_record() if current_basis is not None else None
        if basis_record is not None and basis_record['commissionDigest'] != binding_digest:
            raise PopulationError('POPULATION_BOOTSTRAP_DECISION_BINDING_CONFLICT')
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT bootstrap_binding,bootstrap_observation FROM city_population_seed WHERE singleton=1').fetchone()
            if not row or not row[0] or json.loads(row[0])['digest'] != binding_digest:
                raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
            value = self._bootstrap_decisions(json.loads(row[1]) if row[1] else None)
            if expected_version is not None and (type(expected_version) is not int or expected_version < 0
                    or value['version'] != expected_version):
                raise PopulationError('POPULATION_BOOTSTRAP_DECISION_VERSION_CONFLICT')
            if value['currentBasis'] is None and basis_record is None and value['lastObservation'] == summary:
                return value['version']
            self._archive_bootstrap_current(value,outcome='unknown',reason='decision-replaced')
            value.update(version=value['version']+1,currentBasis=basis_record,
                currentAction=action or {'kind':'observation'},lastObservation=summary)
            if basis_record is None:
                observed = summary.get('observedAt')
                if type(observed) not in (int,float) or not math.isfinite(observed):
                    observed = None
                value['historicalDecisions'].append(HistoricalBootstrapDecision.create(outcome='observed',
                    action=value['currentAction'],basis_record=None,observed_at=observed,summary=summary).to_record())
            db.execute('UPDATE city_population_seed SET bootstrap_observation=? WHERE singleton=1', (canonical(value),))
            return value['version']

    @staticmethod
    def _check_bootstrap_current(value, *, operation_id, expected_version, basis_record):
        current = value['currentBasis']
        if (type(expected_version) is not int or expected_version < 0
                or value['version'] != expected_version or current is None
                or current.get('operationId') != operation_id or current != basis_record):
            raise PopulationError('POPULATION_BOOTSTRAP_DECISION_VERSION_CONFLICT')

    def check_bootstrap_current_basis(self, binding_digest, *, operation_id, expected_version, basis_record):
        """Read-only current-version fence; a JSON record is not a live proof."""
        def check(db):
            row = db.execute('SELECT bootstrap_binding,bootstrap_observation FROM city_population_seed WHERE singleton=1').fetchone()
            if not row or not row[0] or json.loads(row[0])['digest'] != binding_digest:
                raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
            value = self._bootstrap_decisions(json.loads(row[1]) if row[1] else None)
            self._check_bootstrap_current(value,operation_id=operation_id,
                expected_version=expected_version,basis_record=basis_record)

        owning_transaction = self._adoption_basis_connection.get()
        if owning_transaction is not None:
            check(owning_transaction)
            return
        with self._connection() as db:
            db.execute('BEGIN')
            check(db)

    def bootstrap_finish_decision(self, binding_digest, *, operation_id, expected_version, basis_record,
                                  outcome, summary=None, reason=''):
        """Archive outcome and clear current in one CAS transaction, not a send.

        An uncertain dispatch's command/hold/schedule is deliberately untouched.
        A late old worker cannot terminate a replacement of the same operation.
        """
        if outcome not in {'completed','unknown','cancelled','blocked','failed','not-sent'}:
            raise PopulationError('POPULATION_BOOTSTRAP_DECISION_OUTCOME_INVALID')
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT bootstrap_binding,bootstrap_observation FROM city_population_seed WHERE singleton=1').fetchone()
            if not row or not row[0] or json.loads(row[0])['digest'] != binding_digest:
                raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
            value = self._bootstrap_decisions(json.loads(row[1]) if row[1] else None)
            self._check_bootstrap_current(value,operation_id=operation_id,
                expected_version=expected_version,basis_record=basis_record)
            self._archive_bootstrap_current(value,outcome=outcome,summary=summary,reason=reason)
            value['version'] += 1
            if summary is not None:
                value['lastObservation'] = summary
            db.execute('UPDATE city_population_seed SET bootstrap_observation=? WHERE singleton=1',(canonical(value),))
            return value['version']

    @staticmethod
    def bootstrap_pacing_delay(schedule, *, now):
        """Persisted wall-clock pacing; a clock rollback cannot grant a send."""
        if type(now) not in (int, float) or not math.isfinite(now):
            raise PopulationError('POPULATION_BOOTSTRAP_CLOCK_INVALID')
        if not schedule:
            return 0.0
        if (not isinstance(schedule, dict) or set(schedule) != {'lastSendAt', 'nextSendAt', 'batchCount', 'activeTarget'}
                or any(type(schedule[k]) not in (int, float) or not math.isfinite(schedule[k])
                       for k in ('lastSendAt', 'nextSendAt'))
                or type(schedule['batchCount']) is not int or schedule['batchCount'] < 0
                or (schedule['activeTarget'] is not None and not isinstance(schedule['activeTarget'], str))
                or schedule['nextSendAt'] < schedule['lastSendAt'] or now < schedule['lastSendAt']):
            raise PopulationError('POPULATION_BOOTSTRAP_CLOCK_OR_SCHEDULE_INVALID')
        if schedule['activeTarget'] is not None:
            raise PopulationError('POPULATION_BOOTSTRAP_DISPATCH_UNSETTLED')
        return max(0.0, schedule['nextSendAt'] - now)

    def bootstrap_checkpoint(self, binding_digest, target, *, expected_revision, expected_commands, value,
                             pacing=None, now=None):
        """Durable dispatch-before-send CAS in the existing resident seed journal."""
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            self._check_revision(db, expected_revision)
            if db.execute("SELECT 1 FROM city_population_owners WHERE status!='released' LIMIT 1").fetchone():
                raise PopulationError('POPULATION_HAS_ACTIVE_ALLOCATIONS')
            row = db.execute('SELECT bootstrap_binding,bootstrap_commands,bootstrap_schedule,bootstrap_phase FROM city_population_seed WHERE singleton=1').fetchone()
            if not row or not row[0] or json.loads(row[0])['digest'] != binding_digest:
                raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
            if row['bootstrap_phase'] == 'infrastructure' and not target.startswith('core:'):
                raise PopulationError('POPULATION_NATIVE_ADOPTION_REQUIRED')
            commands = json.loads(row[1])
            if commands != expected_commands:
                raise PopulationError('POPULATION_BOOTSTRAP_COMMAND_CONFLICT')
            if pacing is not None:
                if (not target.startswith('ue:') or value.get('state') not in {'dispatch-unknown', 'prepared'}
                        or (value.get('state') == 'prepared' and
                            re.fullmatch(r'[0-9a-f]{64}', str(value.get('nativeRequestSha256', ''))) is None)
                        or type(pacing) is not dict or set(pacing) != {'burst', 'tempo', 'interval'}
                        or type(pacing['burst']) is not int or pacing['burst'] <= 0
                        or any(type(pacing[k]) not in (int, float) or not math.isfinite(pacing[k])
                               or pacing[k] <= 0 for k in ('tempo', 'interval'))):
                    raise PopulationError('POPULATION_BOOTSTRAP_PACING_INVALID')
                schedule = json.loads(row[2])
                if self.bootstrap_pacing_delay(schedule, now=now) > 0:
                    raise PopulationError('POPULATION_BOOTSTRAP_PACING_NOT_DUE')
                sent = schedule.get('batchCount', 0) + 1
                if sent > pacing['burst']:
                    raise PopulationError('POPULATION_BOOTSTRAP_PACING_POLICY_CONFLICT')
                boundary = sent == pacing['burst']
                schedule = dict(lastSendAt=now,
                    nextSendAt=now + max(pacing['tempo'], pacing['interval'] if boundary else 0),
                    batchCount=0 if boundary else sent, activeTarget=target)
                db.execute('UPDATE city_population_seed SET bootstrap_schedule=? WHERE singleton=1',
                           (canonical(schedule),))
            commands[target] = value
            db.execute('UPDATE city_population_seed SET bootstrap_commands=? WHERE singleton=1', (canonical(commands),))
            return commands

    def bootstrap_settle_dispatch(self, binding_digest, target, *, operation_id, now, tempo, interval):
        """Close the send slot only after return or fresh correlated registration.

        Space later sends from completion, not the earlier capacity/preflight
        checkpoint. An unknown transport retains the slot across processes.
        """
        if (type(now) not in (int, float) or not math.isfinite(now)
                or any(type(value) not in (int, float) or not math.isfinite(value) or value <= 0
                       for value in (tempo, interval))):
            raise PopulationError('POPULATION_BOOTSTRAP_PACING_INVALID')
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT bootstrap_binding,bootstrap_commands,bootstrap_schedule '
                             'FROM city_population_seed WHERE singleton=1').fetchone()
            if not row or not row[0] or json.loads(row[0])['digest'] != binding_digest:
                raise PopulationError('POPULATION_COMPILED_BINDING_CONFLICT')
            commands, schedule = json.loads(row[1]), json.loads(row[2])
            if commands.get(target, {}).get('operationId') != operation_id:
                raise PopulationError('POPULATION_BOOTSTRAP_COMMAND_CONFLICT')
            if schedule.get('activeTarget') is None:
                return  # another observer may have settled the same known operation
            if schedule.get('activeTarget') != target or now < schedule['lastSendAt']:
                raise PopulationError('POPULATION_BOOTSTRAP_DISPATCH_UNSETTLED')
            schedule.update(lastSendAt=now, nextSendAt=now + max(tempo, interval if schedule['batchCount'] == 0 else 0),
                            activeTarget=None)
            db.execute('UPDATE city_population_seed SET bootstrap_schedule=? WHERE singleton=1',
                       (canonical(schedule),))
