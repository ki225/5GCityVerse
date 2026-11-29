"""Native-side journals: UPF journal, OAM session references and selected policy records."""
import os
import json
import stat
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.contracts import spaced_json_digest as _hash





def selected_policy_records(db, selected):
    placeholders = ','.join('?' for _ in selected)
    return db.execute('SELECT json_group_array(json_array(id,record)) '
        'FROM policy_actions WHERE id IN ('+placeholders+')', selected)

from backend.onprem.storage.core.connection import Journal, open_db
from backend.onprem.storage.core.codec import dumps

class OamSessionReferenceRepository:
    """Remember release obligations under one configured SMF origin."""
    def __init__(self, path, smf_url, *, initialize=True):
        self.path, self.smf_url = path, smf_url
        self._references = {}
        self._initialized = path is None
        if initialize:
            self.initialize()

    def initialize(self):
        """Create the reference table only after the caller owns its writer fence."""
        if self._initialized:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open_db(self.path, mode='create', fenced=False) as database, database:
            database.execute('CREATE TABLE IF NOT EXISTS smf_refs (origin TEXT, ref TEXT, supi TEXT, session_id TEXT, PRIMARY KEY(origin, ref))')
        self._initialized = True

    def _require_initialized(self):
        if not self._initialized:
            raise RuntimeError('OAM reference store requires fenced initialization')

    def known(self):
        self._require_initialized()
        if self.path is None:
            return dict(self._references)
        with open_db(self.path, mode='create', fenced=False) as database, database:
            return {ref: (supi, session) for ref, supi, session in database.execute('SELECT ref,supi,session_id FROM smf_refs WHERE origin=?', (self.smf_url,))}

    def remember(self, ref, supi, session):
        self._require_initialized()
        if self.path is None:
            self._references[ref] = (supi, session)
        else:
            with open_db(self.path, mode='create', fenced=False) as database, database:
                database.execute('INSERT OR REPLACE INTO smf_refs VALUES (?,?,?,?)', (self.smf_url, ref, supi, session))

    def forget(self, ref):
        self._require_initialized()
        if self.path is None:
            self._references.pop(ref, None)
        else:
            with open_db(self.path, mode='create', fenced=False) as database, database:
                database.execute('DELETE FROM smf_refs WHERE origin=? AND ref=?', (self.smf_url, ref))

    def remember_many(self, rows):
        self._require_initialized()
        if self.path is None:
            self._references.update({ref: (supi, session) for ref, supi, session in rows})
        else:
            with open_db(self.path, mode='create', fenced=False) as database, database:
                database.executemany('INSERT OR REPLACE INTO smf_refs VALUES (?,?,?,?)', ((self.smf_url, ref, supi, session) for ref, supi, session in rows))


class UpfJournal(Journal):
    """Private UPF deployments, command claims and exact removal lineage."""
    def capacity_census(self, *, deadline_at):
        from backend.onprem.storage.city.allocation_base import capacity_journal_census
        from backend.onprem.domain.intents.infrastructure import digest
        result = capacity_journal_census(self.path, source='upf-journal',
            required_tables={'targets': ('id', 'value'), 'commands': ('id', 'fingerprint', 'state', 'value'),
                'deploy_queue': ('id', 'target', 'fingerprint', 'state', 'request', 'value')}, deadline_at=deadline_at,
            metadata={'targetUniverse': sorted(self.targets)})
        result['targets'] = result['tables']['targets']
        if (not {r['id'] for r in result['targets']} <= self.targets
                or not {r['target'] for r in result['tables']['deploy_queue']} <= self.targets):
            raise ValueError('capacity_journal_target_universe_mismatch')
        result['revision'] = digest({k: v for k, v in result.items() if k not in {'revision', 'observedAt'}})
        return result

    def __init__(self,path,targets,*,initialize=True):
        super().__init__(path, timeout=5, create=True, fenced=True)
        self.targets=frozenset(targets)
        if not initialize:
            if not self.path.is_absolute() or self.path.is_symlink() or not self.path.is_file():
                raise ValueError('Existing private UPF journal required')
            return
        self.path.parent.mkdir(parents=True, exist_ok=True,mode=0o700)
        try:
            descriptor=os.open(self.path,os.O_RDWR|os.O_CREAT|os.O_EXCL,0o600)
            os.close(descriptor)
        except FileExistsError:
            if self.path.is_symlink() or (os.name!='nt' and stat.S_IMODE(self.path.stat().st_mode)&0o077):
                raise ValueError('UPF journal must be a private regular file')
        with self.connect() as db:
            db.executescript('CREATE TABLE IF NOT EXISTS targets (id TEXT PRIMARY KEY,value TEXT NOT NULL);CREATE TABLE IF NOT EXISTS commands (id TEXT PRIMARY KEY,fingerprint TEXT NOT NULL,state TEXT NOT NULL,value TEXT NOT NULL);CREATE TABLE IF NOT EXISTS deploy_queue (id TEXT PRIMARY KEY,target TEXT NOT NULL,fingerprint TEXT NOT NULL,state TEXT NOT NULL,request TEXT NOT NULL,value TEXT NOT NULL);')

    def connect(self):
        return self.write(begin=None)

    def record(self, target, db=None):
        if target not in self.targets:
            raise ActuationBlocked('Target is not configured')
        if db is None:
            with self.read() as connection:
                return self.record(target, connection)
        row = db.execute('SELECT value FROM targets WHERE id=?',(target,)).fetchone()
        return json.loads(row[0]) if row else dict(revision=0, owner_id=None, operation_id=None, resources=[], busy=None)


    def save(self, target, value, db=None):
        if db is None:
            with self.connect() as connection:
                self.save(target, value, connection)
            return
        db.execute('INSERT OR REPLACE INTO targets VALUES (?,?)',(target,dumps(value, sort=False, compact=False, strict=False)))


    def recover_deployments(self):
        with self.connect() as db:
            # A crash after dispatch can conceal successful native creation.
            # Never replay it; existing UID-fenced restore is the recovery port.
            db.execute("UPDATE deploy_queue SET state='recovery_required' WHERE state='running'")
            queued=db.execute("SELECT id,target FROM deploy_queue WHERE state='queued'").fetchall()
        return queued

    def enqueue_deploy(self,target,identifier,fingerprint,request,authority):
        with self.write() as db:
            previous=db.execute('SELECT fingerprint,state,value FROM deploy_queue WHERE id=?',(identifier,)).fetchone()
            if previous:
                if previous[0]!=fingerprint:
                    raise ActuationBlocked('Deployment idempotency conflict')
                return dict(accepted=True,target_id=target,operation_id=authority['operation_id'],
                    deployment_state=previous[1],installation_pending=previous[1] in {'queued','running'},service_effect_verified=False)
            record=self.record(target,db)
            if (record['busy'] or record['owner_id'] not in (None,authority['owner_id']) or db.execute("SELECT 1 FROM deploy_queue WHERE target=? AND state IN ('queued','running','recovery_required')",(target,)).fetchone()):
                raise ActuationBlocked('Target has an unresolved owned deployment')
            db.execute('INSERT INTO deploy_queue VALUES (?,?,?,?,?,?)',
                (identifier,target,fingerprint,'queued',dumps(request, sort=False, compact=False, strict=False), '{}'))
        return None

    def claim_deploy(self,identifier):
        with self.write() as db:
            row=db.execute("SELECT request FROM deploy_queue WHERE id=? AND state='queued'",(identifier,)).fetchone()
            if row is None:
                return
            db.execute("UPDATE deploy_queue SET state='running' WHERE id=?",(identifier,))
        return json.loads(row[0])

    def complete_deploy(self,identifier,state,result):
        with self.connect() as db:
            db.execute('UPDATE deploy_queue SET state=?,value=? WHERE id=?',(state,dumps(result, sort=False, compact=False, strict=False),identifier))

    def pin_registered(self,target,record,value):
        with self.write() as db:
            current=self.record(target,db)
            if any(current.get(k)!=record.get(k) for k in ('revision','owner_id','operation_id','resources','busy','native_pin')):
                raise ActuationBlocked('UPF journal changed while pinning native incarnation')
            current['native_pin']=value
            self.save(target,current,db)

    def command(self,identifier):
        with self.read() as db:
            return db.execute('SELECT fingerprint,state,value FROM commands WHERE id=?',(identifier,)).fetchone()

    def records(self,targets):
        with self.read() as db:
            entries={target:self.record(target,db) for target in sorted(targets)}
        return entries

    def deployment_status(self,target):
        with self.read() as db:
            deployment=db.execute('SELECT state FROM deploy_queue WHERE target=? ORDER BY rowid DESC LIMIT 1',(target,)).fetchone()
        return deployment

    def command_status(self,target,action,operation,identifier):
        with self.read() as db:
            queued=db.execute("SELECT request FROM deploy_queue WHERE target=? AND state IN ('queued','running')",(target,)).fetchone()
            if queued and (action!='deploy' or json.loads(queued[0])['authority']['operation_id']!=operation):
                raise ActuationBlocked('Queued deployment owns this target')
            previous = db.execute('SELECT fingerprint,state,value FROM commands WHERE id=?',(identifier,)).fetchone()
        return previous

    def reserve(self,action,target,owner,operation,identifier,fingerprint,current):
        with self.write() as db:
            record = self.record(target,db)
            if (record['busy'] or record['owner_id'] not in (None,owner)
                    or record['revision'] != current['journal_revision']):
                raise ActuationBlocked('UPF is busy or belongs to another owner')
            record.update(busy=identifier,owner_id=owner,operation_id=operation,revision=record['revision']+1)
            if action!='remove':
                record.update(restoration_complete=False,restore_baseline=None)
            self.save(target,record,db)
            db.execute('INSERT INTO commands VALUES (?,?,?,?)',(identifier,fingerprint,'pending','{}'))
        return record

    def complete_command(self,target,record,authority,identifier):
        with self.connect() as db:
            self.save(target,record,db)
            value = dict(accepted=True,target_id=target,operation_id=authority['operation_id'],service_effect_verified=False)
            db.execute("UPDATE commands SET state='complete',value=? WHERE id=?",(dumps(value, sort=False, compact=False, strict=False),identifier))
        return value

    def finish_removal(self,target,identifier):
        with self.write() as db:
            current=self.record(target,db)
            if current['busy']!=identifier:
                raise ActuationBlocked('Removal owner changed')
            current.update(busy=None,deletion_phase=None,deleting_uid=None,
                recovery_required=False,revision=current['revision']+1)
            operation_id=current['operation_id']
            if current.get('restore_baseline'):
                baseline=current['restore_baseline']
                current.update(owner_id=baseline['owner_id'],operation_id=baseline['operation_id'],
                    node_id=None,template_id=None,restoration_complete=True,restore_baseline=None,
                    restored_by={'owner_id':current['restoration_owner_id'],
                                 'operation_id':current['restoration_operation_id']})
                db.execute("UPDATE deploy_queue SET state='restored' WHERE target=? AND state='recovery_required' AND json_extract(request,'$.authority.owner_id')=? AND json_extract(request,'$.authority.operation_id')=?",
                    (target,current['restoration_owner_id'],current['restoration_operation_id']))
            self.save(target,current,db)
            result=dict(accepted=True,target_id=target,operation_id=operation_id,
                cleanup_pending=False,service_effect_verified=False)
            db.execute("UPDATE commands SET state='complete',value=? WHERE id=?",(dumps(result, sort=False, compact=False, strict=False),identifier))

    def mark_removal_recovery(self,target,identifier,*,immediate=True):
        with self.connect() as db:
            if immediate:db.execute('BEGIN IMMEDIATE')
            current=self.record(target,db)
            if current.get('busy')==identifier:
                current['recovery_required']=True
                self.save(target,current,db)

    def removal_phase(self,target,record,phase,**changes):
        with self.write() as db:
            current=self.record(target,db)
            if current!=record:
                raise ActuationBlocked('Removal journal changed')
            current.update(removal_native_phase=phase,**changes)
            self.save(target,current,db)
        return current

    def assert_deployment_settled(self,target):
        with self.connect() as db:
            if db.execute("SELECT 1 FROM deploy_queue WHERE target=? AND state IN ('queued','running')",(target,)).fetchone():
                raise ActuationBlocked('Deployment must settle before owner-safe compensation')

    def complete_absent_restoration(self,target,record,authority,restored_by):
        with self.write() as db:
            current=self.record(target,db)
            if current!=record:
                raise ActuationBlocked('Compensation owner changed')
            current.update(owner_id=None,operation_id=None,template_id=None,node_id=None,
                revision=current['revision']+1,restored_by=restored_by,restoration_complete=True,
                restoration_owner_id=authority['owner_id'],restoration_operation_id=authority['operation_id'])
            self.save(target,current,db)

    def prepare_restoration(self,target,record,authority):
        with self.write() as db:
            current=self.record(target,db)
            if current!=record:
                raise ActuationBlocked('Restoration owner changed')
            current.update(busy=None,revision=current['revision']+1,
                restore_baseline={'exists':False,'owner_id':None,'operation_id':None},
                restoration_owner_id=authority['owner_id'],restoration_operation_id=authority['operation_id'],
                restoration_complete=False)
            self.save(target,current,db)

    def restore_admission_owner(self,target,before,record,authority):
        with self.write() as db:
            if self.record(target,db)!=record:
                raise ActuationBlocked('Admission restoration owner changed')
            record.update(owner_id=None,operation_id=None,admission_installations=[],busy=None,
                revision=record['revision']+1,existing_baseline_restored=_hash(before),
                restoration_owner_id=authority['owner_id'],restoration_operation_id=authority['operation_id'])
            self.save(target,record,db)
