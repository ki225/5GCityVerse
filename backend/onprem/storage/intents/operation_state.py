"""Persist activation, lease and recovery state in the intent repository."""
from backend.onprem.core.time_codec import TICK_WINDOW, age_fresh
import json
import time
from backend.onprem.domain.intents.contracts import IntentConflict
from backend.onprem.core.errors import IntentNotFound
from backend.onprem.storage.core.codec import dumps


class _IntentRecoveryMixin:
    def operation(self, operation_id, owner):
        with self.connect() as db:
            row = db.execute("SELECT o.*,json_extract(i.value,'$.purpose') AS intent_purpose FROM operations o "
                             "JOIN intents i ON i.id=o.intent_id WHERE o.id=? AND o.owner=?",(operation_id,owner)).fetchone()
        if row is None:
            raise IntentNotFound('Operation not found')
        return self._operation(row)

    def recover_failed_preparation(self,operation_id,owner,expected_fingerprint,proof_summary,*,expected_traffic_fingerprint):
        """CAS one no-dispatch operation after a trusted typed native readback.

        This private port cannot clear leases, infer external absence, recover an
        unknown native write, or change the intent/current successful traffic.
        """
        import math, re
        from backend.onprem.domain.intents.contracts import compact_json_digest as preparation_recovery_fingerprint
        expected_fields={'source','observed_at','external_effects_absent','dispatch_started','proof_sha256'}
        if (not isinstance(proof_summary,dict) or set(proof_summary)!=expected_fields
                or proof_summary.get('source')!='fixed-reservation-only-no-dispatch/v1'
                or proof_summary.get('external_effects_absent') is not True
                or proof_summary.get('dispatch_started') is not False
                or type(proof_summary.get('observed_at')) not in (int,float)
                or not math.isfinite(proof_summary['observed_at']) or proof_summary['observed_at']<=0
                or not isinstance(proof_summary.get('proof_sha256'),str)
                or re.fullmatch(r'[0-9a-f]{64}',proof_summary['proof_sha256']) is None
                or not isinstance(expected_fingerprint,str)
                or re.fullmatch(r'[0-9a-f]{64}',expected_fingerprint) is None
                or not isinstance(expected_traffic_fingerprint,str)
                or re.fullmatch(r'[0-9a-f]{64}',expected_traffic_fingerprint) is None):
            raise IntentConflict('Bounded validated preparation recovery summary required')
        with self.write() as db:
            row=db.execute('SELECT * FROM operations WHERE id=? AND owner=?',(operation_id,owner)).fetchone()
            if row is None: raise IntentNotFound('Operation not found')
            actual=self._operation(row);value=json.loads(row['value'])
            traffic=db.execute('SELECT value FROM intent_traffic_resources WHERE intent_id=? AND owner=?',
                (row['intent_id'],owner)).fetchone()
            if not traffic or preparation_recovery_fingerprint(json.loads(traffic[0]))!=expected_traffic_fingerprint:
                raise IntentConflict('Current successful traffic changed before preparation recovery')
            if (preparation_recovery_fingerprint(actual)!=expected_fingerprint
                    or row['kind']!='reconcile' or row['status']!='recovery_required'
                    or value.get('pending_session_preparation') is not True
                    or any(value.get(k) for k in ('receipts','pending_action','pending_traffic_start','traffic_started',
                        'traffic_admission_receipt','prepared_session_admissions','pending_restoration',
                        'pending_release','pending_traffic_release','native_restoration_complete'))):
                raise IntentConflict('Original preparation changed or has external effects')
            if (db.execute('SELECT 1 FROM leases WHERE operation_id=? LIMIT 1',(operation_id,)).fetchone()
                    or db.execute('SELECT 1 FROM session_admission_resources WHERE operation_id=? LIMIT 1',(operation_id,)).fetchone()
                    or db.execute('SELECT 1 FROM intent_traffic_resources WHERE operation_id=? LIMIT 1',(operation_id,)).fetchone()):
                raise IntentConflict('Preparation still owns native resources or leases')
            value.update(pending_session_preparation=None,traffic_admission_failed=True,traffic_admission_state='failed',
                preparation_recovery_proof=dict(proof_summary))
            db.execute('UPDATE operations SET status=?,stage=?,value=?,updated=? WHERE id=? AND owner=?',
                ('traffic_admission_failed','preparation_no_dispatch_verified',dumps(value, sort=False, compact=False),time.time(),operation_id,owner))
            return self._operation(db.execute('SELECT * FROM operations WHERE id=?',(operation_id,)).fetchone())

    def recover_baseline_no_hold(self,operation_id,owner,expected_fingerprint,proof_summary):
        """CAS only the original no-dispatch pending operation; no foreign state changes."""
        from backend.onprem.domain.evidence.batch import SOURCE, validate_operation
        from backend.onprem.domain.intents.contracts import compact_json_digest as fingerprint
        import math, re
        fields={'source','observed_at','generation','reservation_fingerprint','native_evidence_sha256',
            'proof_sha256','dispatch_started','external_effects_absent'}
        if (type(proof_summary) is not dict or set(proof_summary)!=fields
                or proof_summary.get('source')!=SOURCE or proof_summary.get('dispatch_started') is not False
                or proof_summary.get('external_effects_absent') is not True
                or type(proof_summary.get('observed_at')) not in (int,float)
                or not math.isfinite(proof_summary['observed_at'])
                or not age_fresh(time.time()-proof_summary['observed_at'], TICK_WINDOW)
                or type(proof_summary.get('generation')) is not int or proof_summary['generation']<0
                or any(not isinstance(v,str) or re.fullmatch('[0-9a-f]{64}',v) is None for v in
                    (expected_fingerprint,proof_summary.get('reservation_fingerprint'),
                     proof_summary.get('native_evidence_sha256'),proof_summary.get('proof_sha256')))):
            raise IntentConflict('Fresh bounded baseline recovery proof required')
        with self.write() as db:
            row=db.execute('SELECT * FROM operations WHERE id=? AND owner=?',(operation_id,owner)).fetchone()
            if row is None:raise IntentNotFound('Operation not found')
            actual=self._operation(row)
            if fingerprint(actual)!=expected_fingerprint:
                raise IntentConflict('Original baseline preparation changed')
            validate_operation(actual)
            current=db.execute('SELECT revision FROM intents WHERE id=? AND owner=?',(row['intent_id'],owner)).fetchone()
            if current is None or current[0]!=row['revision']:
                raise IntentConflict('Intent revision changed before baseline recovery')
            if (db.execute('SELECT 1 FROM intent_traffic_resources WHERE intent_id=? AND owner=? LIMIT 1',
                    (row['intent_id'],owner)).fetchone()
                    or db.execute('SELECT 1 FROM leases WHERE operation_id=? LIMIT 1',(operation_id,)).fetchone()
                    or db.execute('SELECT 1 FROM session_admission_resources WHERE operation_id=? LIMIT 1',(operation_id,)).fetchone()):
                raise IntentConflict('Baseline preparation still owns resources or traffic')
            value=json.loads(row['value'])
            value.update(pending_session_preparation=None,traffic_admission_failed=True,
                traffic_admission_state='failed',baseline_preparation_recovery_proof=dict(proof_summary))
            db.execute('UPDATE operations SET status=?,stage=?,value=?,updated=? WHERE id=? AND owner=?',
                ('traffic_admission_failed','baseline_preparation_no_dispatch_verified',
                 dumps(value, sort=False, compact=False),time.time(),operation_id,owner))
            return self._operation(db.execute('SELECT * FROM operations WHERE id=?',(operation_id,)).fetchone())

    def recover_observation_dependency(self,operation_id,owner,revision,expected_fingerprint,proof):
        """CAS a pre-plan observation flag; preserve the failure journal.

        The service supplies an exact released-ledger proof. This transaction
        independently rejects all execution evidence and owned resources.
        """
        import math, re
        from backend.onprem.domain.intents.contracts import compact_json_digest as fingerprint
        if (type(proof) is not dict or set(proof)!={'source','observed_at','binding','snapshot_sha256'}
                or proof.get('source')!='released-part1-preplan-observation/v1'
                or type(proof.get('observed_at')) not in (int,float)
                or not math.isfinite(proof['observed_at'])
                or not isinstance(proof.get('binding'),dict)
                or not isinstance(proof.get('snapshot_sha256'),str)
                or re.fullmatch('[0-9a-f]{64}',proof['snapshot_sha256']) is None):
            raise IntentConflict('Exact observation recovery proof required')
        with self.write() as db:
            row=db.execute('SELECT * FROM operations WHERE id=? AND owner=?',(operation_id,owner)).fetchone()
            if row is None:raise IntentNotFound('Operation not found')
            actual=self._operation(row);value=json.loads(row['value'])
            current=db.execute('SELECT revision FROM intents WHERE id=? AND owner=?',(row['intent_id'],owner)).fetchone()
            latest=db.execute('SELECT id FROM operations WHERE intent_id=? AND owner=? ORDER BY created DESC,rowid DESC LIMIT 1',
                (row['intent_id'],owner)).fetchone()
            forbidden=('plan','candidates','evaluated_candidates','validated_execution','execution_cursor',
                'pending_action','pending_native_write','pending_session_preparation','prepared_session_admissions',
                'pending_traffic_start','traffic_started','traffic_admission_receipt','pending_restoration',
                'pending_release','pending_traffic_release','pending_qos_removal','qos_removals',
                'receipts','compensation','released','ambiguous_native_outcome','native_dispatch_started',
                'recovery_required','native_restoration_complete','policy_restoration_complete')
            if (fingerprint(actual)!=expected_fingerprint or current is None or current[0]!=revision
                    or row['revision']!=revision or latest is None or latest[0]!=operation_id
                    or row['kind']!='reconcile' or row['status']!='needs_definition'
                    or value.get('error',{}).get('code')!='continuous_receiver_measurement_not_configured'
                    or value.get('pending') is not True or value.get('dependency_status')!='unconfirmed'
                    or value.get('scenario_detached') is not True
                    or value.get('scenario_binding')!=proof['binding']
                    or not row['updated']<=proof['observed_at']<=time.time()+.001
                    or not isinstance(value.get('before'),dict) or not value['before'].get('observation_id')
                    or not isinstance(value.get('membership'),dict)
                    or not isinstance(value.get('graph_state'),dict)
                    or value['before'].get('traffic_request_id')!=proof['binding'].get('requestId')
                    or value.get('expected_traffic_request_id')!=proof['binding'].get('requestId')
                    or any(value.get('graph_state',{}).get(k)!=v for k,v in {
                        'intent_id':row['intent_id'],'intent_revision':revision,'operation_id':operation_id,
                        'validation_phase':'restore_check','route':'end'}.items())
                    or any(value.get(k) for k in forbidden)
                    or any(k in value for k in ('plan','validated_execution','execution_cursor'))):
                raise IntentConflict('Observation failure changed or execution is unresolved')
            # Excluding this one flag must expose a completely clear
            # journal, including every other operation and all ownership tables.
            self._assert_detached_release_clear(db,row['intent_id'],owner,exclude=operation_id)
            if db.execute('SELECT 1 FROM qos_policy_definitions WHERE intent_id=?',(row['intent_id'],)).fetchone():
                raise IntentConflict('Observation failure still owns policy state')
            value.update(pending=False,observation_pending=True,observation_dependency_recovery_proof=dict(proof))
            db.execute('UPDATE operations SET value=?,updated=? WHERE id=? AND owner=?',
                (dumps(value, sort=False, compact=False),time.time(),operation_id,owner))
            return self._operation(db.execute('SELECT * FROM operations WHERE id=?',(operation_id,)).fetchone())

    def blocking_release(self,intent_id,owner,revision):
        """Resolve the exact owned intent fence, never scan or steal old leases."""
        with self.connect() as db:
            row=db.execute('SELECT o.* FROM leases l JOIN operations o ON o.id=l.operation_id '
                'WHERE l.scope=? AND o.intent_id=? AND o.owner=? AND o.revision=? AND o.kind=?',
                ('intent:'+intent_id,intent_id,owner,revision,'release')).fetchone()
        if row is None:
            return None
        operation=self._operation(row)
        if (operation['status'] not in {'needs_definition','recovery_required','degraded','stale','blocked'}
                or operation.get('policy_restoration_complete') is not True
                or operation.get('release_phase') not in {'policy_restored','draining_traffic','restoring_infrastructure'}):
            return None
        return operation

    def other_current_policy_sessions(self,intent_id):
        with self.connect() as db:
            return [r[0] for r in db.execute('SELECT DISTINCT session_key FROM qos_claims WHERE intent_id!=?',(intent_id,))]

    def pending(self):
        with self.connect() as db:
            rows = db.execute("SELECT o.*,json_extract(i.value,'$.purpose') AS intent_purpose FROM operations o "
                              "JOIN intents i ON i.id=o.intent_id WHERE o.status IN ('queued','running') ORDER BY o.created").fetchall()
        return [(r['owner'],self._operation(r)) for r in rows]

class _IntentInfrastructureActivationMixin:
    def begin_infrastructure_activation(self, definition, owner, key, fingerprint, operation_id, deadline_at):
        """Private pending anchor. No external I/O and never an initial active row."""
        from backend.onprem.domain.intents.infrastructure import InfrastructureIntentDefinition, wire, digest
        from backend.onprem.core.time_codec import utc, instant
        from backend.onprem.domain.intents.allocations import require_id, require_digest
        if type(definition) is not InfrastructureIntentDefinition or definition.principal_id != owner:
            raise IntentConflict('Infrastructure definition owner mismatch')
        require_id(operation_id)
        require_digest(fingerprint)
        if fingerprint != digest(definition):
            raise IntentConflict('Infrastructure definition fingerprint mismatch')
        if not isinstance(key, str) or not 1 <= len(key) <= 256:
            raise ValueError('Infrastructure idempotency key required')
        utc(deadline_at)
        now = time.time()
        with self.write() as db:
            previous = db.execute('SELECT * FROM operations WHERE owner=? AND key=?', (owner, key)).fetchone()
            if previous:
                if (previous['fingerprint'] != fingerprint or previous['intent_id'] != definition.intent_id
                        or previous['id'] != operation_id):
                    raise IntentConflict('Infrastructure activation key reused')
                return self._operation(previous)
            if now >= deadline_at.timestamp():
                raise IntentConflict('Infrastructure activation deadline expired')
            if db.execute('SELECT 1 FROM fleet_closing').fetchone():
                raise IntentConflict('Native fleet is closing')
            changed_policy = db.execute("SELECT 1 FROM intents WHERE json_extract(value,'$.purpose')='city_infrastructure' "
                "AND json_extract(value,'$.commissioning_ref.id')=? AND json_extract(value,'$.commissioning_ref.revision')=? "
                "AND json_extract(value,'$.commissioning_ref.digest')!=? LIMIT 1", tuple(definition.commissioning_ref[k]
                    for k in ('id', 'revision', 'digest'))).fetchone()
            if changed_policy:
                raise IntentConflict('Commissioning policy changed at the same revision')
            current = db.execute('SELECT * FROM intents WHERE id=?', (definition.intent_id,)).fetchone()
            if current:
                if (current['owner'] != owner or json.loads(current['value']) != definition.to_dict()
                        or current['state'] != 'pending' or current['revision'] != definition.revision):
                    raise IntentConflict('Infrastructure definition or owner changed')
                # A new request may supersede only an expired, provably read-only
                # adoption attempt. Its old key/deadline remain immutable and a
                # late old read cannot activate after this transaction commits.
                if (json.loads(current['membership']).get('infrastructure_activation') is not None
                        or db.execute('SELECT 1 FROM infrastructure_evidence e JOIN operations o '
                                      'ON o.id=e.operation_id WHERE o.intent_id=? LIMIT 1',
                                      (definition.intent_id,)).fetchone()):
                    raise IntentConflict('Infrastructure activation already has durable evidence')
                attempts = db.execute('SELECT * FROM operations WHERE intent_id=?',
                                      (definition.intent_id,)).fetchall()
                for attempt in attempts:
                    metadata = json.loads(attempt['value'])
                    if (attempt['owner'] != owner or attempt['kind'] != 'reconcile'
                            or attempt['revision'] != definition.revision or attempt['fingerprint'] != fingerprint
                            or attempt['status'] not in {'queued','running','recovery_required','failed'}
                            or not isinstance(metadata, dict) or metadata.get('activation_mode') != 'adoption'
                            or metadata.get('native_dispatched') is not False
                            or metadata.get('definition_digest') != fingerprint
                            or metadata.get('activation') is not None
                            or metadata.get('evidence_ref') is not None):
                        raise IntentConflict('Infrastructure prior attempt has unresolved authority')
                    try:
                        expired = instant(metadata['deadline_at']).timestamp() <= now
                    except (ValueError, KeyError, TypeError):
                        expired = False
                    if not expired:
                        raise IntentConflict('Infrastructure activation is already pending')
                    if attempt['status'] != 'failed':
                        metadata.update(superseded_by=operation_id, expired_at=now,
                                        failure_code='infrastructure.read_attempt_expired')
                        changed = db.execute("UPDATE operations SET status='failed',stage='infrastructure_read_expired',"
                            'value=?,updated=? WHERE id=? AND owner=? AND status=? AND value=?',
                            (dumps(metadata, sort=False, compact=False, strict=False), now, attempt['id'], owner, attempt['status'], attempt['value'])).rowcount
                        if changed != 1:
                            raise IntentConflict('Infrastructure prior attempt changed')
            else:
                db.execute('INSERT INTO intents(id,owner,revision,value,state,issues,membership,updated) VALUES (?,?,?,?,?,?,?,?)',
                    (definition.intent_id, owner, definition.revision, dumps(definition.to_dict(), sort=False, compact=False, strict=False), 'pending', '[]', '{}', now))
            metadata = {'deadline_at': wire(deadline_at), 'definition_digest': fingerprint,
                        'activation_mode': 'adoption', 'native_dispatched': False}
            db.execute('INSERT INTO operations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                (operation_id, definition.intent_id, owner, 'reconcile', definition.revision, key,
                 fingerprint, 'queued', 'infrastructure_pending', dumps(metadata, sort=False, compact=False, strict=False), now, now))
            self._advance_dependency_epoch(db)
            return self._operation(db.execute('SELECT * FROM operations WHERE id=?', (operation_id,)).fetchone())

    def activate_infrastructure(self, operation_id, owner, expected_intent_revision, proof, *, observation_deadline=None):
        from datetime import datetime, timezone
        from backend.onprem.domain.intents.infrastructure import (
            InfrastructureIntentDefinition,
            CityBaselineObservation,
            wire,
            digest,
        )
        from backend.onprem.core.errors import NativeEvidenceUnavailable
        from backend.onprem.core.time_codec import instant
        if type(proof) is not CityBaselineObservation:
            raise IntentConflict('Typed native infrastructure evidence required')
        with self.write() as db:
            operation = db.execute('SELECT * FROM operations WHERE id=? AND owner=?', (operation_id, owner)).fetchone()
            current = db.execute('SELECT * FROM intents WHERE id=? AND owner=?',
                                 (operation['intent_id'], owner)).fetchone() if operation else None
            if (current is None or current['revision'] != expected_intent_revision
                    or current['state'] not in {'pending', 'active'}):
                raise IntentConflict('Infrastructure activation authority changed')
            definition = InfrastructureIntentDefinition.from_dict(json.loads(current['value']))
            metadata = json.loads(operation['value'])
            if operation['status'] not in {'queued', 'running', 'completed'}:
                raise IntentConflict('Infrastructure activation requires readback recovery')
            now = datetime.now(timezone.utc)
            deadline = instant(metadata['deadline_at'])
            if observation_deadline is not None:
                if current['state'] != 'active' or operation['status'] != 'completed':
                    raise IntentConflict('Observation cannot extend pending activation deadline')
                deadline = observation_deadline
            try:
                proof.validate_for(definition, operation_id, now=now, deadline_at=deadline)
            except NativeEvidenceUnavailable:
                raise
            except ValueError as exc:
                raise IntentConflict(str(exc)) from exc
            encoded, fingerprint = dumps(wire(proof), compact=False, strict=False), digest(proof)
            previous = db.execute('SELECT * FROM infrastructure_evidence WHERE evidence_ref=?', (proof.evidence_ref,)).fetchone()
            if previous and (previous['owner'] != owner or previous['operation_id'] != operation_id or previous['digest'] != fingerprint):
                raise IntentConflict('Infrastructure evidence identity reused')
            if not previous:
                db.execute('INSERT INTO infrastructure_evidence VALUES (?,?,?,?,?)',
                           (proof.evidence_ref, operation_id, owner, fingerprint, encoded))
            activation = {'operation_id': operation_id, 'evidence_ref': proof.evidence_ref,
                          'observed_at': wire(proof.observed_at), 'manifest_digest': proof.manifest_digest,
                          'intent_revision': expected_intent_revision}
            membership = {'infrastructure_activation': activation}
            db.execute("UPDATE intents SET state='active',membership=?,issues='[]',updated=? WHERE id=? AND owner=? AND revision=?",
                       (dumps(membership, sort=False, compact=False, strict=False), now.timestamp(), definition.intent_id, owner, expected_intent_revision))
            metadata['activation'] = activation
            db.execute("UPDATE operations SET status='completed',stage='infrastructure_active',value=?,updated=? WHERE id=?",
                       (dumps(metadata, sort=False, compact=False, strict=False), now.timestamp(), operation_id))
            self._advance_dependency_epoch(db)
            return self._intent(db.execute('SELECT * FROM intents WHERE id=?', (definition.intent_id,)).fetchone())

    def infrastructure_evidence(self, evidence_ref, owner):
        with self.connect() as db:
            row = db.execute('SELECT value FROM infrastructure_evidence WHERE evidence_ref=? AND owner=?',
                             (evidence_ref, owner)).fetchone()
        if row is None:
            raise IntentNotFound('Infrastructure evidence not found')
        return json.loads(row[0])

from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent
from backend.onprem.domain.intents.policy import semantic_hash, encoded


def persist(db,intent_id,operation_id,definition):
    if definition is None:
        return
    row=db.execute('SELECT revision,value,state FROM intents WHERE id=?',(intent_id,)).fetchone()
    if row is None or row['state'] not in {'active','satisfied','degraded'}:
        raise ContractError('active_intent_required_for_service_policy_definition')
    actual=ServiceIntent.from_dict(json.loads(row['value']))
    if (definition['intent_id']!=intent_id or definition['revision']>row['revision']
            or definition['semantic_hash']!=semantic_hash(actual)):
        raise ContractError('service_policy_definition_authority_changed')
    db.execute('INSERT OR REPLACE INTO qos_policy_definitions VALUES(?,?,?)',
        (intent_id,operation_id,encoded(definition)))

from backend.onprem.domain.intents.contracts import compact_json_digest


class _IntentPolicyLeasesMixin:
    def set_session_admissions(self,intent_id,owner,operation_id,revision,value):
        with self.write() as db:
            current=db.execute('SELECT owner,revision,state FROM intents WHERE id=?',(intent_id,)).fetchone()
            if current is None or current['owner']!=owner or current['revision']!=revision or current['state']=='expired':
                raise IntentConflict('Intent changed before admission resource commit')
            previous=db.execute('SELECT operation_id FROM session_admission_resources WHERE intent_id=?',(intent_id,)).fetchone()
            if previous and previous[0]!=operation_id:
                raise IntentConflict('Existing selection resources require release before replacement')
            db.execute('INSERT OR REPLACE INTO session_admission_resources VALUES (?,?,?,?)',
                       (intent_id,owner,operation_id,dumps(value, sort=False, compact=False)))

    def session_admissions(self,intent_id,owner):
        with self.connect() as db:
            row=db.execute('SELECT value FROM session_admission_resources WHERE intent_id=? AND owner=?',(intent_id,owner)).fetchone()
        return json.loads(row[0]) if row else None

    def clear_session_admissions(self,intent_id,operation_id):
        with self.connect() as db:
            db.execute('DELETE FROM session_admission_resources WHERE intent_id=? AND operation_id=?',(intent_id,operation_id))

    def update_intent(self, intent_id, revision, state, *, issues=(), membership=None):
        with self.write() as db:
            purpose = db.execute("SELECT json_extract(value,'$.purpose') FROM intents WHERE id=?", (intent_id,)).fetchone()
            if purpose and purpose[0] == 'city_infrastructure':
                raise IntentConflict('Infrastructure publication requires private native evidence')
            closing=db.execute('SELECT intent_id FROM fleet_closing WHERE singleton=1').fetchone()
            if closing and closing['intent_id']!=intent_id and state in {'active','satisfied','degraded'}:
                raise IntentConflict('Native city fleet is closing; dependent publication is fenced')
            current=db.execute('SELECT membership FROM intents WHERE id=? AND revision=?',(intent_id,revision)).fetchone()
            if current:
                from backend.onprem.domain.intents.policy import preserve_pending_membership
                state,membership,issues=preserve_pending_membership(json.loads(current[0]),state,membership,issues)
            if membership is None:
                db.execute("UPDATE intents SET state=?,issues=?,updated=? WHERE id=? AND revision=? AND (state!='expired' OR ?='expired')",
                           (state,dumps(issues, sort=False, compact=False, strict=False),time.time(),intent_id,revision,state))
            else:
                db.execute("UPDATE intents SET state=?,issues=?,membership=?,updated=? WHERE id=? AND revision=? AND (state!='expired' OR ?='expired')",
                           (state,dumps(issues, sort=False, compact=False, strict=False),dumps(membership, sort=False, compact=False, strict=False),time.time(),intent_id,revision,state))
            self._advance_dependency_epoch(db)

    def acquire(self, operation_id, scopes, ttl=300, *, intent_id=None, shared_scopes=()):
        now = time.time()
        scopes = sorted(set(scopes))
        with self.write() as db:
            if intent_id is not None:
                self._assert_pending_member_coverage(db,intent_id,operation_id,
                    {scope[8:] for scope in scopes if scope.startswith('session:')})
            # Expired leases remain exclusive until recovery checks external state.
            for scope in scopes:
                claim = db.execute('SELECT intent_id FROM policy_claims WHERE scope=?',(scope,)).fetchone()
                if claim and claim[0] != intent_id and not (claim[0] == 'shared:qos' and scope in shared_scopes):
                    raise IntentConflict('Overlapping effective policies require an explicit merged owner')
                row = db.execute('SELECT operation_id FROM leases WHERE scope=?',(scope,)).fetchone()
                if row and row[0] != operation_id:
                    raise IntentConflict('Resource is reserved by another operation')
            for scope in scopes:
                db.execute('INSERT OR REPLACE INTO leases VALUES (?,?,?)',(scope,operation_id,now+ttl))

    def claim_policy(self, intent_id, operation_id, scopes):
        with self.write() as db:
            for scope in sorted(set(scopes)):
                row = db.execute('SELECT operation_id FROM leases WHERE scope=?',(scope,)).fetchone()
                if row is None or row[0]!=operation_id:
                    raise IntentConflict('Resource lease lost before policy commit')
                db.execute('INSERT OR REPLACE INTO policy_claims VALUES (?,?,?)',(scope,intent_id,operation_id))

    def release_policy(self, intent_id):
        with self.connect() as db:
            db.execute('DELETE FROM policy_claims WHERE intent_id=?',(intent_id,))

    def release_leases(self, operation_id):
        with self.connect() as db:
            db.execute('DELETE FROM leases WHERE operation_id=?',(operation_id,))

    def owned_receipts(self, intent_id, owner):
        with self.connect() as db:
            rows = db.execute("SELECT * FROM operations WHERE intent_id=? AND owner=? AND kind!='release' AND status IN ('completed','degraded','recovery_required') AND created > COALESCE((SELECT MAX(created) FROM operations WHERE intent_id=? AND owner=? AND kind='release' AND status='completed'),0) ORDER BY created",
                              (intent_id,owner,intent_id,owner)).fetchall()
        def identity(receipt):
            request=receipt['request']
            return tuple(request[k] for k in ('action','target_id','owner_id','operation_id'))+(tuple(request.get('session_keys',())),)
        result=[]
        for row in rows:
            value=json.loads(row['value'])
            finished={identity(r) for r in list(value.get('compensation',()))+list(value.get('released',()))
                      if r.get('state') in {'compensated','released'}}
            for receipt in list(value.get('compensation',()))+list(value.get('released',())):
                if receipt.get('state') in {'compensated','released'}:
                    finished.update(identity(r) for r in receipt.get('evidence',{}).get('coalesced_stages',()))
            result.extend(r for r in value.get('receipts',()) if identity(r) not in finished)
            pending=value.get('pending_action')
            if pending:
                uncertain={'request':pending,'state':'recovery_required','before':value.get('pending_before',{}),
                           'installed':{},'evidence':{'uncertain_native_write':True},'started_at':row['created']}
                if identity(uncertain) not in finished and not any(identity(r)==identity(uncertain) for r in result):
                    result.append(uncertain)
        return result

    def active(self, limit=100, after_id='', *, purpose='service'):
        if purpose not in {'service', 'city_infrastructure'}:
            raise ValueError('Unknown intent purpose')
        with self.connect() as db:
            rows = db.execute("SELECT * FROM intents WHERE state IN ('active','satisfied','degraded') AND id>? "
                              "AND COALESCE(json_extract(value,'$.purpose'),'service')=? ORDER BY id LIMIT ?",
                              (after_id,purpose,limit)).fetchall()
        return [(r['owner'],self._intent(r)) for r in rows]

    def iter_active(self, page_size=100, *, purpose='service'):
        cursor = ''
        while True:
            page = self.active(page_size, cursor, purpose=purpose)
            if not page:
                return
            yield from page
            cursor = page[-1][1]['intent_id']

    def qos_state(self, session_keys=(), *, intent_id=None):
        with self.connect() as db:
            keys = set(session_keys)
            if intent_id is not None:
                keys.update(r[0] for r in db.execute('SELECT session_key FROM qos_claims WHERE intent_id=?',(intent_id,)))
            claims, effective = [], {}
            for key in sorted(keys):
                claims.extend(dict(target_id=r['target_id'],claim=json.loads(r['value'])) for r in db.execute('SELECT * FROM qos_claims WHERE session_key=?',(key,)))
                row = db.execute('SELECT * FROM qos_effective WHERE session_key=?',(key,)).fetchone()
                if row:
                    effective[key] = {name:json.loads(row[name]) for name in ('baseline','receipt','value')} | {'target_id':row['target_id']}
        return claims,effective

    def current_qos_definition(self,intent_id):
        with self.connect() as db:
            row=db.execute('SELECT value FROM qos_policy_definitions WHERE intent_id=?',(intent_id,)).fetchone()
            return json.loads(row[0]) if row else None

    def persist_observe_definition(self,intent_id,operation_id,definition):
        from backend.onprem.domain.intents.policy import observe_native, validate_observe_native
        with self.write() as db:
            self._assert_fleet_open(db,intent_id,operation_id)
            row=db.execute('SELECT * FROM operations WHERE id=? AND intent_id=?',(operation_id,intent_id)).fetchone()
            value=json.loads(row['value']) if row else {}
            effect=value.get('effect',{})
            if (not row or row['kind']=='release' or row['status'] not in {'running','completed'}
                    or value.get('plan',{}).get('actions')!=[] or effect.get('met') is not True
                    or effect.get('protected_services_met') is not True
                    or definition.get('effect_evidence_sha256')!=compact_json_digest(effect)
                    or definition.get('verified_observation_id')!=value.get('after',{}).get('observation_id')):
                raise IntentConflict('Verified unchanged whole-cohort hold required for native baseline definition')
            current=db.execute('SELECT value FROM intents WHERE id=?',(intent_id,)).fetchone()
            from backend.onprem.domain.intents.contracts import ServiceIntent
            contract=ServiceIntent.from_dict(json.loads(current[0]))
            validate_observe_native(contract,definition)
            self._assert_pending_member_coverage(db,intent_id,operation_id,effect.get('session_keys',()))
            existing=db.execute('SELECT value FROM qos_policy_definitions WHERE intent_id=?',(intent_id,)).fetchone()
            if existing and not observe_native(json.loads(existing[0])):
                return False  # A hold cannot replace an existing native QoS policy.
            if db.execute('SELECT 1 FROM qos_claims WHERE intent_id=? LIMIT 1',(intent_id,)).fetchone():
                return False
            persist(db,intent_id,operation_id,definition)
            self._advance_dependency_epoch(db)
            return True

    @staticmethod
    def _assert_pending_member_coverage(db,intent_id,operation_id,session_keys):
        operation=db.execute('SELECT kind,value FROM operations WHERE id=?',(operation_id,)).fetchone()
        if operation and operation[0]=='release': return
        if operation:
            value=json.loads(operation['value'])
            if (value.get('failure_cleanup') is True and value.get('release_purpose')=='full_release'
                    and db.execute('SELECT 1 FROM fleet_closing WHERE intent_id=? AND operation_id=?',
                        (intent_id,operation_id)).fetchone()):
                return
        row=db.execute('SELECT membership FROM intents WHERE id=?',(intent_id,)).fetchone()
        membership=json.loads(row[0]) if row else {}
        required={m['session_token'] for m in membership.get('pending_members',())}
        observed=(json.loads(operation['value']).get('membership',{}) if operation else {})
        observed_keys={m['session_token'] for m in observed.get('members',())}
        # SharedQoSRuntime scopes also contain members being RETIRED. Their
        # presence in a lock scope does not prove the observation included them.
        if membership.get('effect_invalidated') and (not required<=set(session_keys)
                or (required and not required<=observed_keys)):
            from backend.onprem.domain.intents.planning_window import ReobserveBeforeWrite
            raise ReobserveBeforeWrite('population_pending_members_require_complete_observation')

    def retire_qos_definition(self,intent_id,owner,operation_id):
        """Called only after full completed release has expired this intent."""
        with self.write() as db:
            intent=db.execute('SELECT state FROM intents WHERE id=? AND owner=?',(intent_id,owner)).fetchone()
            operation=db.execute('SELECT kind,status,value FROM operations WHERE id=? AND intent_id=? AND owner=?',
                (operation_id,intent_id,owner)).fetchone()
            if (intent is None or intent['state']!='expired' or operation is None
                    or operation['kind']!='release' or operation['status']!='completed'
                    or json.loads(operation['value']).get('release_purpose')=='membership_withdrawal'):
                raise IntentConflict('Only completed full expiry retires current service policy')
            db.execute('DELETE FROM qos_policy_definitions WHERE intent_id=?',(intent_id,))

    def commit_qos(self, intent_id, operation_id, claims, effective, scopes,*,desired_definition=None,
                   restored_predecessor=None):
        """Commit desired claims only after native installation/effect; leases fence writers."""
        with self.write() as db:
            self._assert_fleet_open(db,intent_id,operation_id)
            self._assert_pending_member_coverage(db,intent_id,operation_id,
                {r['claim']['member']['session_token'] for r in claims if r['claim']['intent_id']==intent_id})
            for scope in sorted(set(scopes)):
                row = db.execute('SELECT operation_id FROM leases WHERE scope=?',(scope,)).fetchone()
                if row is None or row[0] != operation_id:
                    raise IntentConflict('Shared policy lease lost')
            if restored_predecessor is not None:
                (key,) = effective
                (successor,) = claims
                old_claim, old_effective = restored_predecessor
                old_id = old_claim['intent_id']
                target = successor['target_id']
                before = db.execute('SELECT * FROM qos_effective WHERE session_key=?',(key,)).fetchone()
                prior = db.execute('SELECT * FROM qos_claims WHERE session_key=?',(key,)).fetchall()
                if (not all(i.startswith('operator-qer:') for i in (intent_id,old_id))
                        or old_id==intent_id or successor['claim']['intent_id']!=intent_id
                        or successor['claim']['member']['session_token']!=key
                        or set(scopes)!={'session:'+key,'resource:'+target}
                        or len(prior)!=1 or prior[0]['intent_id']!=old_id or prior[0]['target_id']!=target
                        or json.loads(prior[0]['value'])!=old_claim or not before or before['target_id']!=target
                        or any(json.loads(before[f])!=old_effective[f] for f in ('baseline','receipt','value'))
                        or db.execute('SELECT 1 FROM qos_claims WHERE intent_id=?',(intent_id,)).fetchone()):
                    raise IntentConflict('Restored predecessor claim changed')
                db.execute('DELETE FROM qos_claims WHERE intent_id=? AND session_key=?',(old_id,key))
            db.execute('DELETE FROM qos_claims WHERE intent_id=?',(intent_id,))
            for item in claims:
                claim = item['claim']
                db.execute('INSERT OR REPLACE INTO qos_claims VALUES (?,?,?,?)',
                           (claim['member']['session_token'],claim['intent_id'],item['target_id'],dumps(claim, sort=False, compact=False)))
            for key,item in effective.items():
                if item is None:
                    db.execute('DELETE FROM qos_effective WHERE session_key=?',(key,))
                else:
                    db.execute('INSERT OR REPLACE INTO qos_effective VALUES (?,?,?,?,?)',
                               (key,item['target_id'],dumps(item['baseline'], sort=False, compact=False, strict=False),dumps(item['receipt'], sort=False, compact=False, strict=False),dumps(item['value'], sort=False, compact=False, strict=False)))
            for scope in sorted(set(scopes)):
                if scope.startswith(('session:','resource:')):
                    db.execute('INSERT OR REPLACE INTO policy_claims VALUES (?,?,?)',(scope,'shared:qos',operation_id))
            # A shared marker is kept only while at least one matching active claim exists.
            for row in db.execute("SELECT scope FROM policy_claims WHERE intent_id='shared:qos'").fetchall():
                scope = row[0]
                if scope.startswith('session:'):
                    present = db.execute('SELECT 1 FROM qos_claims WHERE session_key=? LIMIT 1',(scope[8:],)).fetchone()
                else:
                    present = db.execute('SELECT 1 FROM qos_claims WHERE target_id=? LIMIT 1',(scope[9:],)).fetchone()
                if not present:
                    db.execute('DELETE FROM policy_claims WHERE scope=?',(scope,))
            persist(db,intent_id,operation_id,desired_definition)
            self._advance_dependency_epoch(db)

    def latest_operation(self, intent_id, owner):
        with self.connect() as db:
            row = db.execute("SELECT o.*,json_extract(i.value,'$.purpose') AS intent_purpose FROM operations o "
                             "JOIN intents i ON i.id=o.intent_id WHERE o.intent_id=? AND o.owner=? ORDER BY o.created DESC LIMIT 1",
                              (intent_id,owner)).fetchone()
        return self._operation(row) if row else None
