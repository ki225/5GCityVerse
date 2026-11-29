"""Persist intent state and its scenario ownership claims."""
from contextlib import contextmanager
import json
import time
from backend.onprem.domain.intents.contracts import IntentConflict, compact_json_digest
from backend.onprem.core.errors import IntentNotFound
from backend.onprem.storage.core.codec import dumps
from backend.onprem.storage.core.connection import open_db


class _IntentScenarioOwnershipMixin:
    def active_scenario_attachment(self, round_id):
        with self.connect() as db:
            row=db.execute('SELECT * FROM scenario_attachments WHERE round_id=?',(round_id,)).fetchone()
            return dict(row) if row else None

    @contextmanager
    def ownership_snapshot(self, *, write=False):
        """Expose consistent control facts while retaining the caller's fence."""
        with self.connect() as db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            tables = ('leases','policy_claims','qos_claims','session_admission_resources','intent_traffic_resources')
            facts = {'resources': {table: db.execute('SELECT 1 FROM '+table+' LIMIT 1').fetchone() is not None
                                   for table in tables},
                     'operations': [dict(row) for row in db.execute(
                         'SELECT intent_id,owner,revision,kind,status,created,updated FROM operations')]}
            yield facts

    def scenario_operations(self, round_id, request_id=None):
        """Read enrolled control metadata under the host writer fence."""
        with self.connect() as db:
            return self._scenario_operations(db, round_id, request_id)

    def display_scenario_operations(self, round_id, request_id=None):
        """Single committed read for the status page while a writer is admitting work."""
        with open_db(self.path.resolve(strict=True), mode='ro', row=True, timeout=5) as db:
            return self._scenario_operations(db, round_id, request_id)

    @staticmethod
    def _scenario_operations(db, round_id, request_id):
        fields = ('pending', 'recovery_required', 'pending_action', 'pending_release',
                  'pending_restoration', 'pending_native_write', 'pending_traffic_start',
                  'pending_traffic_release', 'pending_qos_removal', 'pending_session_preparation')
        columns = ','.join("json_extract(value,'$." + field + "') AS " + field for field in fields)
        rows=db.execute("SELECT id AS operation_id,intent_id,revision,kind,status,stage,updated AS updated_at," + columns +
            " FROM operations WHERE json_extract(value,'$.scenario_binding.roundId')=? "
            "OR (? IS NOT NULL AND json_extract(value,'$.expected_traffic_request_id')=? "
            "AND json_extract(value,'$.scenario_binding') IS NULL) "
            "ORDER BY created,rowid",(round_id,request_id,request_id)).fetchall()
        return [dict(row) for row in rows]

    def intent_scenario_attachment(self, intent_id, owner):
        with self.connect() as db:
            row=db.execute('SELECT binding FROM scenario_attachments WHERE intent_id=? AND owner=?',
                (intent_id,owner)).fetchone()
            return json.loads(row['binding']) if row else None

    def detach_scenario(self, intent_id, owner):
        with self.connect() as db:
            db.execute('DELETE FROM scenario_attachments WHERE intent_id=? AND owner=?',(intent_id,owner))

    @staticmethod
    def _assert_detached_release_clear(db,intent_id,owner,*,exclude=None):
        """A detached no-write release cannot replace restoration or recovery."""
        if db.execute('SELECT 1 FROM leases WHERE scope=? OR operation_id IN '
                '(SELECT id FROM operations WHERE intent_id=?) LIMIT 1',('intent:'+intent_id,intent_id)).fetchone():
            raise IntentConflict('Detached release still owns resources')
        for table in ('policy_claims','qos_claims','session_admission_resources',
                      'intent_traffic_resources','fleet_closing','scenario_attachments'):
            if db.execute('SELECT 1 FROM '+table+' WHERE intent_id=? LIMIT 1',(intent_id,)).fetchone():
                raise IntentConflict('Detached release still owns resources')
        definition=db.execute('SELECT operation_id,value FROM qos_policy_definitions WHERE intent_id=?',(intent_id,)).fetchone()
        if definition:
            from backend.onprem.domain.intents.policy import validate_observe_native, OBSERVE_EFFECTIVE_SOURCE
            from backend.onprem.domain.intents.contracts import ServiceIntent
            policy=json.loads(definition['value'])
            current=db.execute('SELECT value FROM intents WHERE id=? AND owner=?',(intent_id,owner)).fetchone()
            source=db.execute('SELECT status,value FROM operations WHERE id=? AND intent_id=? AND owner=?',
                (definition['operation_id'],intent_id,owner)).fetchone()
            evidence=json.loads(source['value']) if source else {}
            try:
                if (current is None or source is None or source['status']!='completed'
                        or policy.get('source')!=OBSERVE_EFFECTIVE_SOURCE or policy.get('allocating') is not False
                        or evidence.get('plan',{}).get('actions')!=[]
                        or evidence.get('effect',{}).get('met') is not True
                        or evidence.get('effect',{}).get('protected_services_met') is not True
                        or policy.get('verified_observation_id')!=evidence.get('after',{}).get('observation_id')
                        or policy.get('effect_evidence_sha256')!=compact_json_digest(evidence.get('effect',{}))):
                    raise ValueError()
                validate_observe_native(ServiceIntent.from_dict(json.loads(current['value'])),policy)
            except (ValueError,TypeError,KeyError):
                raise IntentConflict('Detached release still owns resources') from None
        for row in db.execute('SELECT id,status,value FROM operations WHERE intent_id=? AND owner=?',(intent_id,owner)):
            if row['id']==exclude:continue
            value=json.loads(row['value'])
            if (row['status'] not in {'completed','failed','blocked','cancelled','needs_definition','traffic_admission_failed','stale'}
                    or any(value.get(k) for k in ('receipts','pending','recovery_required','pending_action','pending_release',
                        'pending_restoration','pending_traffic_start','pending_traffic_release','pending_qos_removal',
                        'qos_removals','pending_session_preparation','prepared_session_admissions'))):
                raise IntentConflict('Detached release requires reconciliation of uncertain work')

    def complete_detached_release(self,operation_id,owner):
        """Complete an admitted no-native-work release under the writer fence."""
        with self.write() as db:
            row=db.execute('SELECT * FROM operations WHERE id=? AND owner=?',(operation_id,owner)).fetchone()
            if row is None:raise IntentNotFound('Operation not found')
            value=json.loads(row['value'])
            current=db.execute('SELECT revision FROM intents WHERE id=? AND owner=?',(row['intent_id'],owner)).fetchone()
            if (row['kind']!='release' or value.get('detached_scenario_release') is not True
                    or row['status'] not in {'queued','running','completed'}
                    or current is None or current['revision']!=row['revision']):
                raise IntentConflict('Detached release authority changed')
            if row['status']=='completed':return self._operation(row)
            if any(value.get(k) for k in ('receipts','pending','recovery_required','pending_action','pending_release',
                    'pending_restoration','pending_traffic_start','pending_traffic_release','pending_qos_removal',
                    'qos_removals','pending_session_preparation','prepared_session_admissions')):
                raise IntentConflict('Detached release requires reconciliation of uncertain work')
            self._assert_detached_release_clear(db,row['intent_id'],owner,exclude=operation_id)
            value.update(released=[],pending=False,recovery_required=False,scenario_detached=True,
                release_phase='completed',no_native_work=True)
            now=time.time()
            db.execute("UPDATE operations SET status='completed',stage='completed',value=?,updated=? WHERE id=?",
                (dumps(value, sort=False, compact=False),now,operation_id))
            db.execute("UPDATE intents SET state='expired',updated=? WHERE id=? AND owner=?",
                (now,row['intent_id'],owner))
            # Only the validated nonallocating observation definition can reach
            # this completed full expiry; retire it under the same writer fence.
            db.execute('DELETE FROM qos_policy_definitions WHERE intent_id=?',(row['intent_id'],))
            self._advance_dependency_epoch(db)
            return self._operation(db.execute('SELECT * FROM operations WHERE id=?',(operation_id,)).fetchone())

    @staticmethod
    def _advance_dependency_epoch(db):
        db.execute('UPDATE dependency_epoch SET revision=revision+1 WHERE singleton=1')

    @staticmethod
    def _assert_fleet_open(db,intent_id,operation_id):
        closing=db.execute('SELECT * FROM fleet_closing WHERE singleton=1').fetchone()
        if closing:
            operation=db.execute('SELECT kind,intent_id,value FROM operations WHERE id=?',(operation_id,)).fetchone()
            value=json.loads(operation['value']) if operation else {}
            failure_owner=(operation_id==closing['operation_id'] and operation is not None
                and operation['intent_id']==closing['intent_id']==intent_id
                and value.get('failure_cleanup') is True and value.get('release_purpose')=='full_release')
            if (not operation or operation['intent_id']!=intent_id
                    or value.get('release_purpose')=='membership_withdrawal'
                    or (operation['kind']!='release' and not failure_owner)):
                raise IntentConflict('Native city fleet is closing; new dependencies are not admitted')

    def assert_fleet_open(self,intent_id,operation_id):
        with self.connect() as db:self._assert_fleet_open(db,intent_id,operation_id)

    def dependency_version(self):
        with self.connect() as db:
            return db.execute('SELECT revision FROM dependency_epoch WHERE singleton=1').fetchone()[0]

    def begin_fleet_closing(self,intent_id,owner,operation_id,expected_epoch):
        with self.write() as db:
            prior=db.execute('SELECT * FROM fleet_closing WHERE singleton=1').fetchone()
            op=db.execute('SELECT * FROM operations WHERE id=? AND owner=? AND intent_id=?',
                (operation_id,owner,intent_id)).fetchone()
            value=json.loads(op['value']) if op else {}
            failure_cleanup=value.get('failure_cleanup') is True and value.get('release_purpose')=='full_release'
            if (not op or (op['kind']!='release' and not failure_cleanup)
                    or value.get('release_purpose')=='membership_withdrawal'
                    or op['status'] not in ('queued','running')):
                raise IntentConflict('Owned release operation required for fleet closing')
            if prior:
                if (prior['intent_id'],prior['owner'],prior['operation_id'])!=(intent_id,owner,operation_id):
                    raise IntentConflict('Native city fleet closing owner changed')
                return dict(prior)
            if db.execute('SELECT revision FROM dependency_epoch WHERE singleton=1').fetchone()[0]!=expected_epoch:
                raise IntentConflict('Fleet dependency epoch changed before closing')
            busy=db.execute("SELECT 1 FROM operations o JOIN intents i ON i.id=o.intent_id "
                "WHERE o.id!=? AND o.kind!='release' AND i.state!='expired' "
                "AND o.status IN ('queued','running','recovery_required') LIMIT 1",(operation_id,)).fetchone()
            if busy:raise IntentConflict('Fleet dependencies have outstanding operations')
            traffic=db.execute('SELECT value FROM intent_traffic_resources WHERE intent_id=? AND owner=?',(intent_id,owner)).fetchone()
            if not traffic:return None
            request=json.loads(traffic[0])['receipt']['requestId']
            db.execute('INSERT INTO fleet_closing VALUES (1,?,?,?,?)',(intent_id,owner,operation_id,request))
            return dict(intent_id=intent_id,owner=owner,operation_id=operation_id,request_id=request)

    def finish_fleet_closing(self,intent_id,owner,operation_id):
        with self.write() as db:
            if not db.execute('SELECT 1 FROM fleet_closing WHERE intent_id=? AND owner=? AND operation_id=?',
                    (intent_id,owner,operation_id)).fetchone():return
            op=db.execute('SELECT * FROM operations WHERE id=? AND owner=? AND intent_id=?',(operation_id,owner,intent_id)).fetchone()
            value=json.loads(op['value']) if op else {}
            cleanup=op is not None and value.get('failure_cleanup') is True and value.get('release_purpose')=='full_release'
            if (not op or (op['kind']!='release' and not cleanup)
                    or value.get('release_purpose')=='membership_withdrawal'
                    or op['status'] not in (('completed','degraded') if cleanup else ('completed',))
                    or value.get('native_ues_gone') is not True or value.get('traffic_drain_protocol')!='owned-native-ue-gone/v1'):
                raise IntentConflict('Verified completed native fleet release required')
            db.execute('DELETE FROM fleet_closing WHERE singleton=1 AND intent_id=? AND owner=? AND operation_id=?',
                (intent_id,owner,operation_id))

from backend.onprem.storage.intents.population import _PopulationTransactionsMixin
from uuid import uuid4
from backend.onprem.storage.core.connection import Journal
from backend.onprem.storage.intents.operation_state import _IntentInfrastructureActivationMixin
from backend.onprem.storage.intents.operation_state import _IntentRecoveryMixin
from backend.onprem.storage.intents.operation_state import _IntentPolicyLeasesMixin


class IntentRepository(
    _PopulationTransactionsMixin,
    _IntentInfrastructureActivationMixin,
    _IntentScenarioOwnershipMixin,
    _IntentRecoveryMixin,
    _IntentPolicyLeasesMixin,
    Journal,
):
    def capacity_census(self, *, deadline_at):
        from backend.onprem.storage.city.allocation_base import capacity_journal_census
        return capacity_journal_census(self.path, source='intent-journal',
            required_tables={'intents': ('id', 'owner', 'revision', 'value', 'state'),
                'operations': ('id', 'intent_id', 'owner', 'kind', 'revision', 'status', 'stage', 'value'),
                'leases': ('scope', 'operation_id', 'expires'),
                'session_admission_resources': ('intent_id', 'owner', 'operation_id', 'value'),
                'intent_traffic_resources': ('intent_id', 'owner', 'operation_id', 'value')}, deadline_at=deadline_at)

    def __init__(self, path):
        super().__init__(path, timeout=5, row=True, create=True, fenced=True, mkdir=True)

    @staticmethod
    def _validate_control_options(value):
        if (not isinstance(value,dict) or set(value)-{'allowed_actions','constraints'}
                or not isinstance(value.get('allowed_actions',[]),list)
                or any(not isinstance(a,str) or not a for a in value.get('allowed_actions',[]))
                or not isinstance(value.get('constraints',{}),dict)
                or set(value.get('constraints',{}))-{'max_total_instances','max_geographic_chain_m'}):
            raise IntentConflict('Invalid durable control authority')
        return json.loads(dumps(value, sort=False, compact=False))

    @classmethod
    def _control_authority(cls,db,intent_id,owner,revision,*,through=None,through_rowid=None):
        """Recover only explicit authority in this owned revision's history."""
        rows=db.execute('SELECT created,value FROM operations WHERE intent_id=? AND owner=? AND revision=? '
            'AND (? IS NULL OR created<=?) AND (? IS NULL OR rowid<=?) ORDER BY created DESC,id DESC',
            (intent_id,owner,revision,through,through,through_rowid,through_rowid)).fetchall()
        selected=None;selected_at=None
        for row in rows:
            value=json.loads(row['value']).get('control_options')
            if value is None:continue
            if selected_at is not None and row['created']!=selected_at:break
            value=cls._validate_control_options(value)
            if selected_at is not None and value!=selected:
                raise IntentConflict('Ambiguous durable control authority')
            selected,selected_at=value,row['created']
        if selected is None:
            history=db.execute('SELECT value FROM operations WHERE intent_id=? AND owner=? '
                'AND (? IS NULL OR created<=?) AND (? IS NULL OR rowid<=?)',
                (intent_id,owner,through,through,through_rowid,through_rowid)).fetchall()
            if any(json.loads(r['value']).get('control_options') is not None for r in history):
                raise IntentConflict('Control authority missing for intent revision')
        return selected

    def operation_identity(self,operation_id):
        with self.connect() as db:
            row=db.execute('SELECT owner,intent_id FROM operations WHERE id=?',(operation_id,)).fetchone()
        return None if row is None else dict(row)

    def idempotent_operation(self, owner, key, fingerprint):
        """Read an existing local operation without refreshing its authority."""
        with self.connect() as db:
            row = db.execute('SELECT * FROM operations WHERE owner=? AND key=?', (owner, key)).fetchone()
        if row is None:
            return None
        if row['fingerprint'] != fingerprint:
            raise IntentConflict('Idempotency key reused with different request')
        return self._operation(row)

    def scenario_native_binding_readback(self, owner, key, fingerprint, intent_id):
        """One read cut of the actual native intent and idempotent operation."""
        with self.connect() as db:
            db.execute('BEGIN')
            operation = db.execute('SELECT * FROM operations WHERE owner=? AND key=?', (owner, key)).fetchone()
            intent = db.execute('SELECT * FROM intents WHERE id=? AND owner=?', (intent_id, owner)).fetchone()
            if (operation is None or intent is None or operation['intent_id'] != intent_id
                    or operation['fingerprint'] != fingerprint):
                raise IntentConflict('Scenario native binding journal identity differs')
            payload = json.loads(intent['value'])
            if (payload.get('intent_id') != intent_id or payload.get('revision') != intent['revision']
                    or operation['revision'] != intent['revision']):
                raise IntentConflict('Scenario native binding journal revision differs')
            return self._operation(operation), self._intent(intent)

    def connect(self):
        return self.write(begin=None)

    def initialize(self):
        with self.connect() as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS intents (
                    id TEXT PRIMARY KEY, owner TEXT NOT NULL, revision INTEGER NOT NULL,
                    value TEXT NOT NULL, state TEXT NOT NULL, issues TEXT NOT NULL,
                    membership TEXT NOT NULL DEFAULT '{}', updated REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS operations (
                    id TEXT PRIMARY KEY, intent_id TEXT NOT NULL, owner TEXT NOT NULL,
                    kind TEXT NOT NULL, revision INTEGER NOT NULL, key TEXT NOT NULL,
                    fingerprint TEXT NOT NULL, status TEXT NOT NULL, stage TEXT NOT NULL,
                    value TEXT NOT NULL, created REAL NOT NULL, updated REAL NOT NULL,
                    UNIQUE(owner,key));
                CREATE TABLE IF NOT EXISTS leases (
                    scope TEXT PRIMARY KEY, operation_id TEXT NOT NULL, expires REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS operation_pending ON operations(status,created);
                CREATE INDEX IF NOT EXISTS operation_scenario ON operations(json_extract(value,'$.scenario_binding.roundId'),created);
                CREATE INDEX IF NOT EXISTS operation_traffic_request ON operations(json_extract(value,'$.expected_traffic_request_id'),created);
                CREATE INDEX IF NOT EXISTS operation_latest ON operations(intent_id,owner,created DESC);
                CREATE INDEX IF NOT EXISTS intent_owner ON intents(owner,updated);
                CREATE INDEX IF NOT EXISTS intent_state_id ON intents(state,id);
                CREATE TABLE IF NOT EXISTS policy_claims (
                    scope TEXT PRIMARY KEY, intent_id TEXT NOT NULL, operation_id TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS qos_claims (
                    session_key TEXT NOT NULL, intent_id TEXT NOT NULL,
                    target_id TEXT NOT NULL, value TEXT NOT NULL,
                    PRIMARY KEY(session_key,intent_id));
                CREATE TABLE IF NOT EXISTS qos_effective (
                    session_key TEXT PRIMARY KEY, target_id TEXT NOT NULL,
                    baseline TEXT NOT NULL, receipt TEXT NOT NULL, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS qos_policy_definitions (
                    intent_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS session_admission_resources (
                    intent_id TEXT PRIMARY KEY, owner TEXT NOT NULL,
                    operation_id TEXT NOT NULL, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS intent_traffic_resources (
                    intent_id TEXT PRIMARY KEY, owner TEXT NOT NULL,
                    operation_id TEXT NOT NULL, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS fleet_closing (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),intent_id TEXT NOT NULL,
                    owner TEXT NOT NULL,operation_id TEXT NOT NULL,request_id TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS dependency_epoch (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),revision INTEGER NOT NULL);
                INSERT OR IGNORE INTO dependency_epoch VALUES (1,0);
                CREATE TABLE IF NOT EXISTS infrastructure_evidence (
                    evidence_ref TEXT PRIMARY KEY, operation_id TEXT NOT NULL,
                    owner TEXT NOT NULL, digest TEXT NOT NULL, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS scenario_attachments (
                    round_id TEXT PRIMARY KEY,intent_id TEXT NOT NULL UNIQUE,owner TEXT NOT NULL,
                    binding TEXT NOT NULL);
            ''')

    @staticmethod
    def _intent(row):
        result = dict(**json.loads(row['value']), status=row['state'], issues=json.loads(row['issues']),
                      membership=json.loads(row['membership']))
        if result.get('purpose') == 'city_infrastructure':
            result['infrastructure_activation'] = result['membership'].get('infrastructure_activation')
        return result

    @staticmethod
    def _operation(row):
        value=json.loads(row['value'])
        if not isinstance(value, dict):
            raise IntentConflict('Operation metadata must be an object')
        canonical = dict(operation_id=row['id'], intent_id=row['intent_id'], revision=row['revision'],
                         kind=row['kind'], status=row['status'], stage=row['stage'],
                         created_at=row['created'], updated_at=row['updated'])
        reserved = dict(canonical, id=row['id'], owner=row['owner'],
                        created=row['created'], updated=row['updated'])
        for key, expected in reserved.items():
            if key in value and (type(value[key]) is not type(expected) or value[key] != expected):
                raise IntentConflict('Operation metadata conflicts with canonical row: ' + key)
        if 'intent_purpose' in row.keys() and row['intent_purpose'] == 'city_infrastructure':
            value['purpose'] = row['intent_purpose']
        value.update(canonical)
        return value

    def get(self, intent_id, owner):
        with self.connect() as db:
            row = db.execute('SELECT * FROM intents WHERE id=? AND owner=?', (intent_id,owner)).fetchone()
        if row is None:
            raise IntentNotFound('Intent not found')
        return self._intent(row)

    def list(self, owner, offset=0, limit=50):
        with self.connect() as db:
            rows = db.execute("SELECT * FROM intents WHERE owner=? AND COALESCE(json_extract(value,'$.purpose'),'service')='service' ORDER BY updated DESC,id LIMIT ? OFFSET ?",
                              (owner,limit,offset)).fetchall()
        return [self._intent(r) for r in rows]

    def submit(self, payload, owner, key, fingerprint, *, kind='reconcile', expected_revision=None, metadata=None,
               metadata_for_operation=None):
        if payload.get('purpose', 'service') != 'service':
            raise IntentConflict('Infrastructure requires private pending activation')
        now, op_id = time.time(), str(uuid4())
        intent_id = payload['intent_id']
        with self.write() as db:
            previous = db.execute('SELECT * FROM operations WHERE owner=? AND key=?', (owner,key)).fetchone()
            if previous:
                if previous['fingerprint'] != fingerprint:
                    raise IntentConflict('Idempotency key reused with different request')
                return self._operation(previous)
            if kind!='release' and db.execute('SELECT 1 FROM fleet_closing').fetchone():
                raise IntentConflict('Native city fleet is closing; new dependencies are not admitted')
            current = db.execute('SELECT * FROM intents WHERE id=?', (intent_id,)).fetchone()
            if current and json.loads(current['value']).get('purpose', 'service') != 'service':
                raise IntentConflict('Public service cannot replace infrastructure authority')
            if current and current['owner'] != owner:
                raise IntentNotFound('Intent not found')
            if current and not metadata:
                latest = db.execute('SELECT value FROM operations WHERE intent_id=? AND owner=? ORDER BY created DESC LIMIT 1',(intent_id,owner)).fetchone()
                inherited = json.loads(latest[0]).get('expected_traffic_request_id') if latest else None
                prior = json.loads(latest[0]) if latest else {}
                metadata = {'expected_traffic_request_id':inherited,
                            'traffic_admission_state':prior.get('traffic_admission_state','pending')} if inherited else {}
            attached=db.execute('SELECT binding FROM scenario_attachments WHERE intent_id=? AND owner=?',
                (intent_id,owner)).fetchone()
            detached_release=False
            if current:
                previous_row=db.execute('SELECT value FROM operations WHERE intent_id=? AND owner=? ORDER BY created DESC LIMIT 1',
                    (intent_id,owner)).fetchone()
                previous_value=json.loads(previous_row[0]) if previous_row else {}
                if previous_value.get('scenario_binding'):
                    if not attached:
                        if kind!='release':
                            from backend.onprem.core.errors import AttachmentConflict
                            raise AttachmentConflict('Detached intents require a new Part 2 submission')
                        self._assert_detached_release_clear(db,intent_id,owner)
                        detached_release=True
                    metadata={**{k:previous_value[k] for k in ('scenario_binding','city_traffic','policies',
                        'expected_traffic_request_id','traffic_admission_state') if k in previous_value},**(metadata or {})}
            metadata=dict(metadata or {})
            if detached_release:
                metadata['detached_scenario_release']=True
            options=metadata.get('control_options')
            if options is None:
                metadata.pop('control_options',None)
                if current:
                    options=self._control_authority(db,intent_id,owner,current['revision'])
            if options is not None:
                metadata['control_options']=self._validate_control_options(options)
            if attached:
                metadata=dict(metadata or {},scenario_binding=json.loads(attached['binding']))
            binding=(metadata or {}).get('scenario_binding')
            if binding and not detached_release:
                held=db.execute('SELECT intent_id,owner,binding FROM scenario_attachments WHERE round_id=?',
                    (binding['roundId'],)).fetchone()
                if held and (held['intent_id']!=intent_id or held['owner']!=owner or json.loads(held['binding'])!=binding):
                    from backend.onprem.core.errors import AttachmentConflict
                    raise AttachmentConflict('Scenario already has an active intent attachment')
                db.execute('INSERT OR IGNORE INTO scenario_attachments VALUES (?,?,?,?)',
                    (binding['roundId'],intent_id,owner,dumps(binding, compact=False, strict=False)))
            if expected_revision is None and current:
                if current['state'] == 'expired' and kind != 'release':
                    raise IntentConflict('Released intent requires an explicit new revision')
                if current['revision'] != payload['revision']:
                    raise IntentConflict('Intent revision changed')
            elif expected_revision is not None:
                if not current or current['revision'] != expected_revision:
                    raise IntentConflict('Intent revision changed')
            if current is None:
                db.execute('INSERT INTO intents(id,owner,revision,value,state,issues,updated) VALUES (?,?,?,?,?,?,?)',
                           (intent_id,owner,payload['revision'],dumps(payload, sort=False, compact=False),'active','[]',now))
            elif expected_revision is not None:
                db.execute('UPDATE intents SET revision=?,value=?,state=?,issues=?,updated=? WHERE id=?',
                           (payload['revision'],dumps(payload, sort=False, compact=False),'active','[]',now,intent_id))
            if metadata_for_operation is not None:
                # Pure packing of this INSERT's generated identity. A replay
                # has returned above; inherited attachment/control authority
                # cannot be replaced by the producer's extra envelope.
                extra = metadata_for_operation(op_id, json.loads(dumps(metadata, sort=False, compact=False)))
                if type(extra) is not dict or any(k in metadata and metadata[k] != v for k, v in extra.items()):
                    raise IntentConflict('Operation metadata authority changed')
                metadata.update(extra)
            db.execute('INSERT INTO operations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                       (op_id,intent_id,owner,kind,payload['revision'],key,fingerprint,'queued','queued',dumps(metadata or {}, sort=False, compact=False),now,now))
            row = db.execute('SELECT * FROM operations WHERE id=?',(op_id,)).fetchone()
            self._advance_dependency_epoch(db)
        return self._operation(row)

    def current_intent_traffic(self,intent_id,owner):
        with self.connect() as db:
            row=db.execute('SELECT * FROM intent_traffic_resources WHERE intent_id=? AND owner=?',
                           (intent_id,owner)).fetchone()
        return json.loads(row['value']) if row else None

    def mark_traffic_restored(self,intent_id,owner,release_operation_id):
        with self.write() as db:
            row=db.execute('SELECT value FROM intent_traffic_resources WHERE intent_id=? AND owner=?',
                           (intent_id,owner)).fetchone()
            if row:
                value=json.loads(row['value'])
                value.update(native_restoration_complete=True,restoration_operation_id=release_operation_id)
                db.execute('UPDATE intent_traffic_resources SET value=? WHERE intent_id=? AND owner=?',
                           (dumps(value, sort=False, compact=False),intent_id,owner))

    def renew_intent_traffic(self, lease, now):
        """Refresh an owned lease from the current contract, never from report history.

        The round ledger applies its own CAS afterwards. A crash between journals
        is safe: this method is replayable and preserves the immutable lease ID.
        """
        from dataclasses import replace
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease
        if type(lease) is not ServiceIntentTrafficLease:
            raise IntentConflict('Typed traffic lease required')
        with self.write() as db:
            intent=db.execute('SELECT * FROM intents WHERE id=? AND owner=?',
                (lease.intent_id,lease.owner_id)).fetchone()
            row=db.execute('SELECT * FROM intent_traffic_resources WHERE intent_id=? AND owner=?',
                (lease.intent_id,lease.owner_id)).fetchone()
            releasing=db.execute("SELECT 1 FROM operations WHERE intent_id=? AND owner=? "
                "AND kind='release' AND status IN ('queued','running') LIMIT 1",
                (lease.intent_id,lease.owner_id)).fetchone()
            if not intent or not row or intent['state']=='expired' or releasing:
                return None
            current=json.loads(row['value'])
            recorded=ServiceIntentTrafficLease.from_dict(current['receipt']['service_intent_traffic_lease'])
            identity=('lease_id','intent_id','owner_id','operation_id','request_id','valid_from')
            if any(getattr(recorded,k)!=getattr(lease,k) for k in identity):
                raise IntentConflict('Traffic renewal ownership changed')
            if current.get('native_restoration_complete') is True:
                return None
            contract=json.loads(intent['value'])
            from backend.onprem.domain.intents.contracts import timestamp
            valid_from=timestamp(contract['valid_from'])
            valid_until=timestamp(contract['valid_until'])
            if valid_from!=lease.valid_from or not valid_from<=now<valid_until:
                return None
            if intent['revision']<max(recorded.intent_revision,lease.intent_revision):
                raise IntentConflict('Traffic renewal revision regressed')
            renewed=replace(recorded,intent_revision=intent['revision'],valid_until=valid_until)
            current['receipt']['service_intent_traffic_lease']=renewed.to_dict()
            db.execute('UPDATE intent_traffic_resources SET value=? WHERE intent_id=? AND owner=?',
                (dumps(current, sort=False, compact=False),lease.intent_id,lease.owner_id))
            return renewed

    def clear_intent_traffic(self,intent_id,owner,start_operation_id):
        with self.connect() as db:
            db.execute('DELETE FROM intent_traffic_resources WHERE intent_id=? AND owner=? AND operation_id=?',
                       (intent_id,owner,start_operation_id))

    def update_operation(self, operation_id, *, status=None, stage=None, **data):
        with self.write() as db:
            row = db.execute('SELECT * FROM operations WHERE id=?',(operation_id,)).fetchone()
            value = json.loads(row['value'])
            value.update(data)
            db.execute('UPDATE operations SET status=?,stage=?,value=?,updated=? WHERE id=?',
                       (status or row['status'],stage or row['stage'],dumps(value, sort=False, compact=False),time.time(),operation_id))

    def abort_traffic(self, operation_id, owner):
        with self.write() as db:
            row = db.execute('SELECT * FROM operations WHERE id=? AND owner=?',(operation_id,owner)).fetchone()
            if row is None:
                raise IntentNotFound('Operation not found')
            value = json.loads(row['value'])
            if value.get('pending_action') or value.get('receipts') or value.get('qos_claims_committed'):
                raise IntentConflict('Native execution may have started; readback recovery is required')
            value['traffic_admission_failed'] = True
            value['error'] = {'code':'traffic_admission_failed'}
            db.execute("UPDATE operations SET status='traffic_admission_failed',stage='traffic_admission_failed',value=?,updated=? WHERE id=?",(dumps(value, sort=False, compact=False, strict=False),time.time(),operation_id))

    def confirm_traffic(self, operation_id, owner, receipt):
        with self.write() as db:
            row = db.execute('SELECT * FROM operations WHERE id=? AND owner=?',(operation_id,owner)).fetchone()
            if row is None:
                raise IntentNotFound('Operation not found')
            value = json.loads(row['value'])
            if value.get('traffic_admission_failed'):
                raise IntentConflict('Failed traffic admission cannot be confirmed')
            if (not isinstance(receipt,dict) or receipt.get('accepted') is not True
                    or not value.get('expected_traffic_request_id')
                    or receipt.get('requestId') != value['expected_traffic_request_id']):
                raise IntentConflict('Traffic admission receipt does not match operation')
            value.update(traffic_admission_state='accepted',traffic_admission_receipt=receipt)
            lease=receipt.get('service_intent_traffic_lease')
            if lease is not None:
                if (not isinstance(lease,dict) or lease.get('intent_id')!=row['intent_id']
                        or lease.get('intent_revision')!=row['revision'] or lease.get('owner_id')!=owner
                        or lease.get('operation_id')!=operation_id or lease.get('request_id')!=receipt['requestId']
                        or not lease.get('lease_id')):
                    raise IntentConflict('Traffic lease identity does not match operation')
                existing=db.execute('SELECT operation_id FROM intent_traffic_resources WHERE intent_id=?',(row['intent_id'],)).fetchone()
                if existing and existing[0]!=operation_id:
                    raise IntentConflict('Current intent traffic must be released before replacement')
                current={'start_operation_id':operation_id,'receipt':receipt,'native_restoration_complete':False}
                db.execute('INSERT OR REPLACE INTO intent_traffic_resources VALUES (?,?,?,?)',
                           (row['intent_id'],owner,operation_id,dumps(current, sort=False, compact=False)))
            db.execute('UPDATE operations SET value=?,updated=? WHERE id=?',(dumps(value, sort=False, compact=False),time.time(),operation_id))
