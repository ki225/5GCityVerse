"""Transact native population reservations and journal transitions."""
from backend.onprem.storage.core import sql_intent as sql_records
from backend.onprem.storage.core.sql import execute as execute_statement
from copy import deepcopy
from dataclasses import asdict, dataclass
import json
import time

from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import ServiceIntent
from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
from backend.onprem.domain.intents.policy import encoded, semantic_hash




@dataclass(frozen=True)
class PopulationReservation:
    """The actual held delta, never a second whole-fleet reservation."""
    reservation_id:'str'
    version:'str'
    network_scope:'str'
    created_at:'float'
    valid_until:'float'
    launch_profile_id:'str'
    allocation:'tuple'
    devices:'tuple'
    counts:'tuple'

    to_dict = asdict

class PopulationJournal:
    def __init__(self,repository):
        self.repository=repository
        with repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_55)
            execute_statement(db, sql_records.Query.POPULATION_57)
            execute_statement(db, sql_records.Query.POPULATION_58)

    def load(self,op):
        with self.repository.connect() as db:
            row=execute_statement(db, sql_records.Query.POPULATION_63,(op,)).fetchone()
            return json.loads(row[0]) if row else None

    def initialize(self,lease,delta,op):
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_68)
            row=execute_statement(db, sql_records.Query.POPULATION_69,(op,)).fetchone()
            if row:
                state=json.loads(row[0])
                if (state['lease_id'],state['delta_id'],state['delta_version'])!=(lease.lease_id,delta.delta_id,delta.version):
                    raise ContractError('population_native_journal_identity_changed')
                return state
            state=dict(operation_id=op,lease_id=lease.lease_id,owner_intent_id=lease.intent_id,
                delta_id=delta.delta_id,delta_version=delta.version,commands={},installations=[],plans=[],
                admissions_closed=False,claims_committed=False)
            execute_statement(db, sql_records.Query.POPULATION_78,(op,lease.lease_id,lease.intent_id,encoded(state)))
            return state

    def save(self,op,**patch):
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_83)
            row=execute_statement(db, sql_records.Query.POPULATION_84,(op,)).fetchone()
            if row is None: raise ContractError('population_native_journal_missing')
            value=json.loads(row[0]); value.update(deepcopy(patch))
            if len(encoded(value).encode())>8*1024*1024:
                raise ContractError('population_native_journal_bound_exceeded')
            execute_statement(db, sql_records.Query.POPULATION_89,(encoded(value),op))
            return value

    def retain_handle(self,lease,handle,key=None):
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_94)
            row=execute_statement(db, sql_records.Query.POPULATION_95,
                (handle.admission.identity.nonce,)).fetchone()
            if row and (row[0]!=lease.lease_id or json.loads(row[1])!=handle.to_dict()):
                raise ContractError('population_admission_current_owner_changed')
            execute_statement(db, sql_records.Query.POPULATION_99,
                (handle.admission.identity.nonce,lease.lease_id,key,encoded(handle.to_dict())))

    def handles(self,lease):
        with self.repository.connect() as db:
            rows=execute_statement(db, sql_records.Query.POPULATION_104,
                (lease.lease_id,)).fetchall()
            if len(rows)>4096: raise ContractError('population_current_admission_bound_exceeded')
            return [(AdmissionInstallation.from_dict(json.loads(r[0])),r[1]) for r in rows]

    def forget_handle(self,nonce):
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_111,(nonce,))

    def drain_journal(self,lease,op):
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_115,
                (op,lease.lease_id,lease.intent_id,encoded(dict(operation_id=op,lease_id=lease.lease_id,
                    owner_intent_id=lease.intent_id,delta_id='whole-lease-drain',delta_version='current',commands={}))))
            row=execute_statement(db, sql_records.Query.POPULATION_118,(op,)).fetchone()
            if tuple(row)!=(lease.lease_id,lease.intent_id):
                raise ContractError('population_drain_journal_owner_changed')

    def _parent_delegation(self,db,op):
        row=execute_statement(db, sql_records.Query.POPULATION_123,(op,)).fetchone()
        if not row:return None,()
        value=json.loads(row['value'])
        if not value.get('population_parent_authority'):return None,()
        from backend.onprem.domain.intents.admission_contracts import PopulationParentAuthority
        authority=PopulationParentAuthority.from_dict(value['population_parent_authority'])
        parent=execute_statement(db, sql_records.Query.POPULATION_129,(authority.parent_operation_id,)).fetchone()
        if (not parent or parent['owner']!=row['owner'] or parent['intent_id']!=row['intent_id']
                or row['intent_id']!=authority.intent_id or parent['status']!='running'):
            raise ContractError('population_delegated_parent_authority_changed')
        self.repository._assert_fleet_open(db,authority.intent_id,authority.parent_operation_id)
        current=execute_statement(db, sql_records.Query.POPULATION_134,(authority.intent_id,row['owner'])).fetchone()
        if current is None or current['revision']!=authority.intent_revision:
            raise ContractError('population_delegated_intent_revision_changed')
        return authority.parent_operation_id,tuple(value.get('population_delegated_scopes',()))

    def _assert_publication_scope(self,db,op,scope,state):
        expected=state.get('borrowed_publication_scopes',{}).get(scope,op)
        held=execute_statement(db, sql_records.Query.POPULATION_141,(scope,)).fetchone()
        if held is None or held[0]!=expected:raise ContractError('population_publication_write_fence_lost')
        if expected!=op:
            parent,allowed=self._parent_delegation(db,op)
            if parent!=expected or scope not in allowed:
                raise ContractError('population_borrowed_scope_authority_changed')

    def lock(self,op,scopes):
        from backend.onprem.domain.intents.contracts import IntentConflict
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_151)
            parent,allowed=self._parent_delegation(db,op)
            borrowed={}
            for scope in sorted(set(scopes)):
                claim=execute_statement(db, sql_records.Query.POPULATION_155,(scope,)).fetchone()
                held=execute_statement(db, sql_records.Query.POPULATION_156,(scope,)).fetchone()
                own_intent_marker=scope.startswith('intent:') and claim and claim[0]==scope[7:]
                delegated=bool(held and parent and held[0]==parent and scope in allowed)
                if delegated:borrowed[scope]=parent
                if ((claim and claim[0]!='shared:qos' and not own_intent_marker) or (held and held[0]!=op and not delegated)):
                    raise IntentConflict('Population policy authority reserved by another operation')
            for scope in sorted(set(scopes)):
                if scope not in borrowed:
                    execute_statement(db, sql_records.Query.POPULATION_164,(scope,op,time.time()+300))
            row=execute_statement(db, sql_records.Query.POPULATION_165,(op,)).fetchone()
            if row is None:raise ContractError('population_native_journal_missing')
            state=json.loads(row[0])
            state['publication_scopes']=sorted(set(state.get('publication_scopes',()))|set(scopes))
            previous=state.get('borrowed_publication_scopes',{})
            if any(k in previous and previous[k]!=v for k,v in borrowed.items()):
                raise ContractError('population_borrowed_scope_parent_changed')
            state['borrowed_publication_scopes']={**previous,**borrowed}
            execute_statement(db, sql_records.Query.POPULATION_173,(encoded(state),op))

    def publication_locks(self,op,*,release=False):
        """No TTL takeover: uncertain publication keeps its native write fence."""
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_178)
            row=execute_statement(db, sql_records.Query.POPULATION_179,(op,)).fetchone()
            if row is None:raise ContractError('population_native_journal_missing')
            state=json.loads(row[0])
            if state.get('publication_confirmed'):return state
            scopes=state.get('publication_scopes',())
            if not scopes:raise ContractError('population_publication_write_fence_missing')
            for scope in scopes:
                self._assert_publication_scope(db,op,scope,state)
            if release:
                execute_statement(db, sql_records.Query.POPULATION_188,((s,op) for s in scopes))
                state['publication_confirmed']=True
                execute_statement(db, sql_records.Query.POPULATION_190,(encoded(state),op))
            return state

    def commit_claims(self,op,claims,effective,scopes,*,remove_keys=(),manifest=None,invalidate_memberships=None):
        """One current-state transaction: no per-intent wholesale replacement."""
        with self.repository.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_196)
            state_row=execute_statement(db, sql_records.Query.POPULATION_197,(op,)).fetchone()
            if state_row is None: raise ContractError('population_native_journal_missing')
            self.repository._assert_fleet_open(db,state_row[0],op)
            for scope in scopes:
                self._assert_publication_scope(db,op,scope,json.loads(state_row['value']))
            if manifest is not None:
                # Intent locks fence writers; recheck their actual current
                # semantic authority in the transaction that publishes claims.
                for intent_id,sem in manifest.items():
                    row=execute_statement(db, sql_records.Query.POPULATION_206,(intent_id,)).fetchone()
                    contract=ServiceIntent.from_dict(json.loads(row[0])) if row else None
                    if (not row or row[1] not in {'active','satisfied','degraded'}
                            or not contract.is_active(time.time()) or semantic_hash(contract)!=sem):
                        raise ContractError('population_service_policy_changed_before_commit')
            for key in remove_keys:
                execute_statement(db, sql_records.Query.POPULATION_212,(key,))
            for item in claims:
                claim=item['claim'];key=claim['member']['session_token']
                execute_statement(db, sql_records.Query.POPULATION_215,
                    (key,claim['intent_id'],item['target_id'],encoded(claim)))
            for key,item in effective.items():
                if item is None: execute_statement(db, sql_records.Query.POPULATION_218,(key,))
                else:
                    execute_statement(db, sql_records.Query.POPULATION_220,
                        (key,item['target_id'],encoded(item['baseline']),encoded(item['receipt']),encoded(item['value'])))
            for scope in scopes:
                if scope.startswith(('session:','resource:')):
                    query=('SELECT 1 FROM qos_claims WHERE session_key=? LIMIT 1' if scope.startswith('session:')
                           else 'SELECT 1 FROM qos_claims WHERE target_id=? LIMIT 1')
                    if db.execute(query,(scope.split(':',1)[1],)).fetchone():
                        execute_statement(db, sql_records.Query.POPULATION_227,(scope,'shared:qos',op))
                    else: execute_statement(db, sql_records.Query.POPULATION_228,(scope,))
            row=execute_statement(db, sql_records.Query.POPULATION_229,(op,)).fetchone()
            state=json.loads(row[0]);state['claims_committed']=True
            if invalidate_memberships and not state.get('inheritance_membership_invalidated'):
                from backend.onprem.domain.intents.policy import membership_with_pending
                for intent_id,keys in invalidate_memberships.items():
                    row=execute_statement(db, sql_records.Query.POPULATION_234,(intent_id,)).fetchone()
                    installed=[r[0] for r in execute_statement(db, sql_records.Query.POPULATION_235,(intent_id,))]
                    membership=membership_with_pending(json.loads(row['membership']),intent_id=intent_id,revision=row['revision'],
                        additions=keys,installed_keys=installed)
                    execute_statement(db, sql_records.Query.POPULATION_238,
                        (encoded(membership),encoded(['pending_members:receiver_effect_not_verified']),time.time(),intent_id))
                state['inheritance_membership_invalidated']=True
            execute_statement(db, sql_records.Query.POPULATION_241,(encoded(state),op))
            self.repository._advance_dependency_epoch(db)

from backend.onprem.domain.intents.contracts import IntentConflict
from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease, lease_renewal_follows


FORWARD_STATUSES=frozenset({'queued','running','recovery_required'})


class PopulationForwardStopped(ContractError):
    """Current durable full-release/terminal authority owns this command."""


def owned_full_release(row):
    value=json.loads(row['value']) if row else {}
    return (row is not None and row['status'] in {'queued','running'}
        and (row['kind']=='release' or value.get('failure_cleanup') is True and value.get('release_purpose')=='full_release')
        and value.get('release_purpose')!='membership_withdrawal')


class _PopulationTransactionsMixin:

    def population_operation_field(self, operation_id, owner, field):
        with self.connect() as db:
            row = execute_statement(db, sql_records.Query.POPULATION_268, (operation_id, owner)).fetchone()
        return json.loads(row['value']).get(field) if row else None

    def assert_population_dispatch_open(self, lease, operation_id):
        with self.connect() as db:
            own=execute_statement(db, sql_records.Query.POPULATION_293,(operation_id,)).fetchone()
            if own and own[0]=='quiesced_for_release':raise ContractError('population_frozen_for_owned_full_release')
            rows=execute_statement(db, sql_records.Query.POPULATION_295,
                (lease.lease_id,lease.intent_id,operation_id)).fetchall()
            if rows:raise ContractError('population_previous_publication_ack_required')

    def replacement_parent(self, operation_id, intent_id):
        with self.connect() as db:
            parent=execute_statement(db, sql_records.Query.POPULATION_359,(operation_id,intent_id)).fetchone()
        return parent


    def check_population_parent(self, journal, op, authority):
        with self.connect() as db:
            parent,allowed=journal._parent_delegation(db,op)
            if parent!=authority.parent_operation_id:raise ContractError('population_parent_delegation_missing')
            for scope in allowed:
                held=execute_statement(db, sql_records.Query.POPULATION_974,(scope,)).fetchone()
                if held is None or held[0]!=parent:raise ContractError('population_parent_lease_lost')

    def publish_population_departures(self, lease, delta, operation_id, session_keys):
        from backend.onprem.domain.intents.policy import membership_with_pending
        with self.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_1061)
            self._assert_fleet_open(db,lease.intent_id,operation_id)
            state_row=execute_statement(db, sql_records.Query.POPULATION_1063,(operation_id,)).fetchone()
            state=json.loads(state_row[0]) if state_row else None
            if not state or state['delta_id']!=delta.delta_id or state['delta_version']!=delta.version:
                raise ContractError('population_departure_journal_changed')
            if state.get('departures_finalized'): return
            # Only exact keys from this delta's durably dispatched/restored
            # withdrawal may be removed from desired state.
            commands=state['commands']
            if any('withdraw:'+key not in commands and execute_statement(db, sql_records.Query.POPULATION_1071,(key,)).fetchone()
                   for key in session_keys):
                raise ContractError('population_departure_policy_withdrawal_missing')
            current_rows=execute_statement(db, sql_records.Query.POPULATION_1074).fetchall()
            if len(current_rows)>1000: raise ContractError('active_service_policy_census_bound_exceeded')
            for row in current_rows:
                current=json.loads(row['membership'])
                if not any(m['session_token'] in set(session_keys) for m in current.get('members',())): continue
                installed=[r[0] for r in execute_statement(db, sql_records.Query.POPULATION_1079,(row['id'],))]
                membership=membership_with_pending(current,intent_id=row['id'],revision=row['revision'],
                    removals=session_keys,installed_keys=installed)
                execute_statement(db, sql_records.Query.POPULATION_1082,
                    (encoded(membership),encoded(['membership_changed:receiver_effect_not_verified'] if membership['members'] else ['waiting_members']),time.time(),row['id']))
            state['departures_finalized']=True
            execute_statement(db, sql_records.Query.POPULATION_1085,(encoded(state),operation_id))
            self._advance_dependency_epoch(db)

    def fence_population_release(self, intent, owner, release_id, pop_id, lease, delta, record, *, finish):
        with self.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_1154)
            release=execute_statement(db, sql_records.Query.POPULATION_1155,
                (release_id,intent.intent_id,owner)).fetchone()
            if not owned_full_release(release):
                raise ContractError('population_quiescence_requires_owned_full_release')
            traffic=execute_statement(db, sql_records.Query.POPULATION_1159,
                (intent.intent_id,owner)).fetchone()
            traffic=json.loads(traffic[0]) if traffic else {}
            traffic_lease=traffic.get('receipt',{}).get('service_intent_traffic_lease')
            if (traffic.get('receipt',{}).get('requestId')!=lease.request_id
                    or traffic.get('start_operation_id')!=lease.operation_id or not traffic_lease
                    or not lease_renewal_follows(ServiceIntentTrafficLease.from_dict(traffic_lease),lease)):
                raise ContractError('population_quiescence_traffic_owner_changed')
            pop=execute_statement(db, sql_records.Query.POPULATION_1167,
                (pop_id,intent.intent_id,owner)).fetchone()
            if not pop or pop['kind']!='population_change' or pop['status'] not in {'queued','running','recovery_required','quiesced_for_release'}:
                raise ContractError('population_quiescence_operation_changed')
            operation_value=json.loads(pop['value'])
            if (operation_value.get('population_request')!=record['request']
                    or operation_value.get('population_idempotency_key')!=record['idempotency_key']):
                raise ContractError('population_quiescence_operation_input_changed')
            row=execute_statement(db, sql_records.Query.POPULATION_1175,(pop_id,)).fetchone()
            state=json.loads(row[0]) if row else None
            if (not state or (state['lease_id'],state['owner_intent_id'],state['delta_id'],state['delta_version'])
                    !=(lease.lease_id,intent.intent_id,delta.delta_id,delta.version)
                    or state.get('closing_release_operation_id') not in (None,release_id)):
                raise ContractError('population_quiescence_native_journal_changed')
            expected_owner=release_id if state.get('quiesced_for_release') else pop_id
            for scope in state.get('publication_scopes',()):
                held=execute_statement(db, sql_records.Query.POPULATION_1183,(scope,)).fetchone()
                if held is None or held[0]!=expected_owner:
                    raise ContractError('population_quiescence_write_fence_lost')
            actual_scopes={r[0] for r in execute_statement(db, sql_records.Query.POPULATION_1186,(pop_id,))}
            if actual_scopes!=(set() if state.get('quiesced_for_release') else set(state.get('publication_scopes',()))):
                raise ContractError('population_quiescence_write_fence_changed')
            state['closing_release_operation_id']=release_id
            if finish:
                # Every native command was read back/restored while its original
                # exclusive lease remained held. Transfer, never TTL-steal/unlock.
                execute_statement(db, sql_records.Query.POPULATION_1193,(release_id,pop_id))
                state['quiesced_for_release']=True
                original=json.loads(pop['value'])
                original.update(population_cleanup_release_id=release_id)
                execute_statement(db, sql_records.Query.POPULATION_1197,
                    (encoded(original),pop_id))
                self._advance_dependency_epoch(db)
            execute_statement(db, sql_records.Query.POPULATION_1200,(encoded(state),pop_id))
            return state

    def record_unreserved_quiescence(self, intent, owner, release_id, pop_id, lease, record):
        with self.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_1217)
            release=execute_statement(db, sql_records.Query.POPULATION_1218,
                (release_id,intent.intent_id,owner)).fetchone()
            if not owned_full_release(release):
                raise ContractError('population_quiescence_requires_owned_full_release')
            pop=execute_statement(db, sql_records.Query.POPULATION_1222,
                (pop_id,intent.intent_id,owner)).fetchone()
            original=json.loads(pop[2]) if pop else {}
            if (not pop or pop[0]!='population_change' or pop[1] not in {'queued','running','recovery_required','quiesced_for_release'}
                    or original.get('population_request')!=record['request']
                    or original.get('population_idempotency_key')!=record['idempotency_key']
                    or original.get('population_cleanup_release_id') not in (None,release_id)):
                raise ContractError('population_quiescence_operation_input_changed')
            traffic=execute_statement(db, sql_records.Query.POPULATION_1230,
                (intent.intent_id,owner)).fetchone()
            traffic=json.loads(traffic[0]) if traffic else {}
            raw=traffic.get('receipt',{}).get('service_intent_traffic_lease')
            if (traffic.get('start_operation_id')!=lease.operation_id or not raw
                    or not lease_renewal_follows(ServiceIntentTrafficLease.from_dict(raw),lease)
                    or execute_statement(db, sql_records.Query.POPULATION_1236,(pop_id,)).fetchone()
                    or execute_statement(db, sql_records.Query.POPULATION_1237,(pop_id,)).fetchone()):
                raise ContractError('population_pre_dispatch_absence_not_proven')
            original.update(population_cleanup_release_id=release_id,
                population_quiescence_source='durable-population-no-runtime-dispatch/v1')
            execute_statement(db, sql_records.Query.POPULATION_1241,
                (encoded(original),pop_id))
            self._advance_dependency_epoch(db)

    def retained_population_ids(self, intent, lease):
        with self.connect() as db:
            return [r[0] for r in execute_statement(db, sql_records.Query.POPULATION_1261,
                (intent.intent_id,lease.lease_id))]

    def assert_population_open(self, intent_id, operation_id, owner=None):
        """Current row + fleet fence in one bounded read; no history or native I/O."""
        with self.connect() as db:
            self._assert_fleet_open(db,intent_id,operation_id)
            if operation_id is not None:
                row=execute_statement(db, sql_records.Query.POPULATION_1374,(operation_id,)).fetchone()
                if (not row or row['kind']!='population_change' or row['status'] not in FORWARD_STATUSES
                        or row['intent_id']!=intent_id or row['owner']!=owner):
                    raise PopulationForwardStopped('population_forward_authority_closed')

    def record_population(self, operation_id, owner, *, status=None, stage=None, **data):
        """CAS only current forward work; never resurrect full-release authority.

        BEGIN/SELECT/fence/update is one short transaction, with no model/native
        call. Quiescence can win before or after it; no stale worker overwrites it.
        """
        with self.connect() as db:
            execute_statement(db, sql_records.Query.POPULATION_1387)
            row=execute_statement(db, sql_records.Query.POPULATION_1388,(operation_id,owner)).fetchone()
            if not row or row['kind']!='population_change' or row['status'] not in FORWARD_STATUSES:
                return False
            try:self._assert_fleet_open(db,row['intent_id'],operation_id)
            except IntentConflict:return False
            value=json.loads(row['value']);value.update(data)
            return execute_statement(db, sql_records.Query.POPULATION_1394,
                (status or row['status'],stage or row['stage'],json.dumps(value,allow_nan=False),time.time(),
                 operation_id,owner,row['kind'],row['status'],row['stage'],row['value'],row['updated'])).rowcount==1

    def delegated_population_scopes(self, parent_authority, owner, intent_id):
        with self.connect() as db:
            parent=execute_statement(db, sql_records.Query.POPULATION_1440,(parent_authority.parent_operation_id,)).fetchone()
            if (not parent or parent['owner']!=owner or parent['intent_id']!=intent_id or parent['status']!='running'):
                raise ContractError('population_parent_authority_changed')
            self._assert_fleet_open(db,intent_id,parent_authority.parent_operation_id)
            delegated_scopes=[r[0] for r in execute_statement(db, sql_records.Query.POPULATION_1444,(parent_authority.parent_operation_id,))]
        return delegated_scopes

    def population_route_parent(self, parent_id):
        with self.connect() as db:
            parent=execute_statement(db, sql_records.Query.POPULATION_1453,(parent_id,)).fetchone()
        return parent

    def population_operation_by_key(self, owner, key):
        with self.connect() as db:
            previous=execute_statement(db, sql_records.Query.POPULATION_1469,(owner,key)).fetchone()
        return previous
