"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceError
from backend.onprem.core.time_codec import FreshnessWindow, TEARDOWN_MAX_AGE_SECONDS, TICK_SKEW_SECONDS, age_fresh
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from backend.onprem.domain.evidence.teardown import CurrentTeardownReader, OwnedTeardownTarget
    from backend.onprem.runtime.teardown.sources import StandardSbiTeardownHttp
    from backend.onprem.storage.journals.teardown import TeardownJournal
from backend.onprem.storage.core import sql_runtime as runtime_sql
from backend.onprem.storage.core.connection import open_db
from backend.onprem.storage.ue import records as state_records
from contextlib import contextmanager
from dataclasses import asdict
from typing import Callable
from typing import ContextManager
import json
import math
import time


class OwnedNativeTeardown:
    def __init__(self,reader:CurrentTeardownReader,http:StandardSbiTeardownHttp,journal:TeardownJournal,
                 *,authority_guard:Callable[[OwnedTeardownTarget],ContextManager],clock=time.time,maximum_age_seconds=TEARDOWN_MAX_AGE_SECONDS):
        if not callable(authority_guard):
            raise ValueError('A current-owner admission guard is required')
        self.reader,self.http,self.journal=reader,http,journal
        self.authority_guard,self.clock,self.maximum_age_seconds=authority_guard,clock,maximum_age_seconds

    def _current(self,target,allowed_sessions=None):
        evidence=self.reader.snapshot(target)
        return self._validate_current(target,evidence,allowed_sessions)

    def _validate_current(self,target,evidence,allowed_sessions=None,*,now=None,_pre_nas=False):
        """Validate original proof fields without IO, caching or replacing clocks."""
        from backend.onprem.core.errors import TeardownBlocked
        clock=self.clock if now is None else lambda:now
        for name in ('operation_id','lease_id','owner_id','generation','supi','pod_uid','namespace','container_id','process_epoch','configuration_seal','protected_nf_identities'):
            if getattr(evidence,name)!=getattr(target,name):
                raise TeardownBlocked('Current native owner or identity changed')
        stamps=(evidence.observed_at,evidence.amf_observed_at,evidence.quiescence_observed_at,
            evidence.smf_observed_at,evidence.pcf_observed_at,evidence.authority_observed_at,evidence.protected_nf_observed_at)
        if any(type(s) not in {int,float} or not math.isfinite(s) or not -0.000001<=clock()-s<=self.maximum_age_seconds for s in stamps):
            raise TeardownBlocked('Current native teardown evidence is stale')
        if not all(v is True for v in (evidence.authority_valid,evidence.admissions_closed,evidence.policy_restoration_complete,
                evidence.smf_complete,evidence.pcf_complete,evidence.amf_complete)) or evidence.ue_terminal is not (not _pre_nas):
            raise TeardownBlocked('Native teardown prerequisites are not proven')
        if type(evidence.amf_context_count) is not int or evidence.amf_context_count<0:
            raise TeardownBlocked('Complete native AMF census count is required')
        actual=evidence.amf_context
        if type(evidence.amf_absent) is not bool or evidence.amf_absent!=(actual is None):
            raise TeardownBlocked('AMF absence contradicts the current native context')
        if target.amf_context is not None:
            if evidence.amf_epoch!=target.amf_context.amf_epoch:
                raise TeardownBlocked('AMF process incarnation changed')
        if actual is not None:
            expected=target.amf_context
            if expected is None:
                raise TeardownBlocked('Registered AMF context is not explicitly owned')
            for name in ('supi','amf_epoch','amf_ue_ngap_id','ran_ue_ngap_id','access_type','provenance'):
                if getattr(actual,name)!=getattr(expected,name):
                    raise TeardownBlocked('Native AMF context identity changed')
            if not set(actual.sm_context_refs)<=set(expected.sm_context_refs):
                raise TeardownBlocked('AMF context acquired unowned child sessions')
        if any(s.smf_epoch!=evidence.smf_epoch for s in target.sessions):
            raise TeardownBlocked('SMF epoch changed')
        if any(a.pcf_epoch!=evidence.pcf_epoch for a in target.associations):
            raise TeardownBlocked('PCF epoch changed')
        allowed={s.session_key:s for s in (allowed_sessions if allowed_sessions is not None else target.sessions)}
        if len({s.session_key for s in evidence.sessions})!=len(evidence.sessions) or any(allowed.get(s.session_key)!=s for s in evidence.sessions):
            raise TeardownBlocked('Unowned or replaced native session is present')
        if len(set(evidence.associations))!=len(evidence.associations) or not set(evidence.associations)<={a.association_id for a in target.associations}:
            raise TeardownBlocked('Unowned policy association is present')
        if evidence.pcf_queried_supi!=target.supi or len(evidence.pcf_access_types)!=len(evidence.associations) or dict(evidence.pcf_access_types)!={a:'3GPP_ACCESS' for a in evidence.associations}:
            raise TeardownBlocked('Exact SUPI-filtered native PCF access evidence is required')
        kernels={k.upf_id:k for k in evidence.kernels}
        expected={'embb','urllc','mmtc','v2x'}
        if target.upf_topology is not None:
            from backend.onprem.domain.evidence.teardown import OwnedUpfTopology
            topology=evidence.upf_topology
            if (type(topology) is not OwnedUpfTopology or topology.identity!=target.upf_topology.identity
                    or not age_fresh(clock()-topology.observed_at, FreshnessWindow(self.maximum_age_seconds, TICK_SKEW_SECONDS))):
                raise TeardownBlocked('Current full physical topology differs from immutable pre-stop pin')
            expected={r.logical_target for r in target.upf_topology.members}
        elif evidence.upf_topology is not None:
            raise TeardownBlocked('Unpinned dynamic topology cannot replace fixed four authority')
        if len(evidence.kernels)!=len(expected) or set(kernels)!=expected:
            raise TeardownBlocked('Complete pinned independent UPF kernel views are required')
        bindings={b.logical_target:b for b in evidence.upf_bindings}
        if (len(evidence.upf_bindings)!=len(expected) or set(bindings)!=set(kernels)
                or len({b.native_upf_id for b in evidence.upf_bindings})!=len(expected)
                or len({b.node_ip for b in evidence.upf_bindings})!=len(expected)):
            raise TeardownBlocked('Complete commissioned native UPF crosswalk is required')
        if target.upf_topology is not None:
            for member in target.upf_topology.members:
                binding=bindings[member.logical_target]
                if (binding.native_upf_id,binding.node_ip,binding.upf_epoch)!=(member.native_upf_id,member.node_ip,member.kernel_epoch):
                    raise TeardownBlocked('Kernel crosswalk differs from immutable physical topology')
        for kernel in evidence.kernels:
            if kernel.available is not True or kernel.source!='gtp5g-netlink' or kernel.errors or not age_fresh(clock()-kernel.observed_at, FreshnessWindow(self.maximum_age_seconds, TICK_SKEW_SECONDS)):
                raise TeardownBlocked('Native UPF kernel evidence unavailable')
            if type(kernel.session_count) is not int or type(kernel.residual_count) is not int or min(kernel.session_count,kernel.residual_count)<0:
                raise TeardownBlocked('Invalid native kernel counters')
            binding=bindings[kernel.upf_id]
            if (kernel.native_upf_id,kernel.node_ip,kernel.epoch)!=(binding.native_upf_id,binding.node_ip,binding.upf_epoch):
                raise TeardownBlocked('Kernel UUID, node or epoch does not match commissioned UPF')
        for session in target.sessions:
            binding=bindings.get(session.upf_id)
            if binding is None or (binding.native_upf_id,binding.node_ip,binding.upf_epoch)!=(session.native_upf_id,session.upf_node_ip,session.upf_epoch):
                raise TeardownBlocked('UPF epoch changed')
        return evidence

    def validate_before_nas(self,target,evidence,allowed_sessions):
        """Validate a fresh RUNNING proof; it never authorizes terminal cleanup."""
        from backend.onprem.core.errors import TeardownBlocked
        self._validate_current(target,evidence,allowed_sessions,_pre_nas=True)
        bindings={b.logical_target:b for b in evidence.upf_bindings}
        for session in allowed_sessions:
            binding=bindings.get(session.upf_id)
            if binding is None or (binding.native_upf_id,binding.node_ip,binding.upf_epoch)!=(
                    session.native_upf_id,session.upf_node_ip,session.upf_epoch):
                raise TeardownBlocked('Pre-NAS owned cohort UPF incarnation changed')
        if not self._known_kernel_accounting(evidence):
            raise TeardownBlocked('Pre-NAS native kernel and complete SMF census differ')
        return evidence

    @staticmethod
    def _zero(evidence):
        return not evidence.sessions and all(k.session_count==0 and k.residual_count==0 for k in evidence.kernels)

    @staticmethod
    def _known_kernel_accounting(evidence):
        """No orphan/projection-only remainder while advancing other owned PDUs."""
        return all(k.residual_count==0 and k.session_count==sum(
            s.native_upf_id==k.native_upf_id and s.upf_node_ip==k.node_ip for s in evidence.sessions)
            for k in evidence.kernels)

    def _dispatch(self,target,kind,resource,evidence,call):
        if not self.journal.reserve(target,kind,resource,evidence):
            return False
        try:
            status=call()
        except Exception:
            self.journal.finish(target,kind,resource,'outcome_unknown')
            return False
        self.journal.finish(target,kind,resource,'acknowledged' if status==204 else 'outcome_unknown',status)
        return status==204

    def retire(self,target:OwnedTeardownTarget):
        return self.retire_many((target,))[0]

    def retire_many(self,targets):
        """One lease-wide authority guard; release every owned UE before PCF cleanup."""
        from backend.onprem.core.errors import TeardownBlocked
        targets=tuple(targets)
        if not targets or len({t.identity for t in targets})!=len(targets):
            raise TeardownBlocked('Distinct owned targets are required')
        first=targets[0]
        if any((t.operation_id,t.owner_id,t.lease_id,t.generation)!=(first.operation_id,first.owner_id,first.lease_id,first.generation) for t in targets):
            raise TeardownBlocked('Native retirement batch must share the release lease')
        if any(t.upf_topology!=first.upf_topology for t in targets):
            raise TeardownBlocked('Native retirement cohort must share one immutable pre-stop topology')
        sessions=tuple(s for target in targets for s in target.sessions)
        if len({s.session_key for s in sessions})!=len(sessions) or len({s.sm_context_ref for s in sessions})!=len(sessions):
            raise TeardownBlocked('Session or SMF reference is duplicated across owned UEs')
        for target in targets:
            self.journal.bind(target)
        if any(t.amf_context is not None for t in targets) and self.http.amf is None:
            raise TeardownBlocked('Standard AMF SBI capability is not configured')
        with self.authority_guard(first):
            def evidence(target):
                return self._current(target,sessions)
            def results(state):
                return tuple(self._result(target,evidence(target),state) for target in targets)
            def current_batch():
                current=tuple(evidence(target) for target in targets)
                counts={e.amf_context_count for e in current}
                if len(counts)!=1 or next(iter(counts))!=sum(e.amf_context is not None for e in current):
                    raise TeardownBlocked('Global AMF census contains unowned or inconsistent contexts')
                return current
            initial=current_batch()
            if all(self._zero(e) and not e.associations and e.amf_absent and e.amf_context_count==0 for e in initial):
                # No native mutation or await follows this complete fresh batch.
                # Resolve only its exact pinned uncertain resources, then format
                # those same original observations without rereading all NFs.
                settle=[]
                for target,current in zip(targets,initial):
                    allowed={'smf_release':{s.sm_context_ref for s in target.sessions},
                        'pcf_delete':{a.association_id for a in target.associations},
                        'amf_release':{target.supi} if target.amf_context is not None else set()}
                    for command in self.journal.commands(target):
                        if command['status'] not in {'dispatch_reserved','outcome_unknown'}:continue
                        if command['resource'] not in allowed.get(command['kind'],set()):
                            raise TeardownBlocked('Uncertain cleanup command is outside the pinned native authority')
                        settle.append((target,command))
                # A later target/SQLite read can age an earlier original proof.
                # Revalidate every source timestamp at one decision clock before
                # changing any journal marker. This performs no native read.
                decision_at=self.clock()
                for target,current in zip(targets,initial):
                    self._validate_current(target,current,sessions,now=decision_at)
                for target,command in settle:
                    self.journal.finish(target,command['kind'],command['resource'],'absence_observed')
                return tuple(self._result(target,current,'native_gone') for target,current in zip(targets,initial))
            for target in targets:
                current=evidence(target)
                uncertain=[c for c in self.journal.commands(target) if c['status'] in {'dispatch_reserved','outcome_unknown'}]
                if uncertain:
                    # Missing projections never resolve an unknown native outcome.
                    for command in uncertain:
                        if command['kind']=='smf_release' and not self._zero(current):
                            # An uncertain PDU does not own the other independently
                            # pinned contexts. Leave its command unresolved (and
                            # never replay it), while retiring those other PDUs.
                            if not self._known_kernel_accounting(current):return results('recovery_required')
                            continue
                        if not self._zero(current):
                            return results('recovery_required')
                        if command['kind']=='pcf_delete' and command['resource'] in current.associations:
                            return results('recovery_required')
                        if command['kind']=='amf_release' and current.amf_context is not None:
                            return results('recovery_required')
                        self.journal.finish(target,command['kind'],command['resource'],'absence_observed')
            for target in targets:
                for session in target.sessions:
                    # Every target fence remains valid before each native write.
                    current_batch()
                    current=evidence(target)
                    if session not in current.sessions:
                        continue
                    if any(c['kind']=='smf_release' and c['resource']==session.sm_context_ref
                           for c in self.journal.commands(target)):
                        # The dispatch may still be in flight or have an unknown
                        # ACK. Its exact current presence never authorizes replay.
                        continue
                    acknowledged=self._dispatch(target,'smf_release',session.sm_context_ref,current,
                        lambda:self.http.release_session(session))
                    current=evidence(target)
                    if not acknowledged or session in current.sessions:
                        return results('recovery_required')
            if any(not self._zero(evidence(target)) for target in targets):
                return results('recovery_required')
            # Only fresh complete SMF and independently zero kernel views settle
            # uncertain earlier releases; partial projection loss cannot do so.
            for target in targets:
                current=evidence(target)
                if not self._zero(current):return results('recovery_required')
                for command in self.journal.commands(target):
                    if (command['kind']=='smf_release' and command['status'] in {'dispatch_reserved','outcome_unknown'}
                            and all(s.sm_context_ref!=command['resource'] for s in current.sessions)):
                        self.journal.finish(target,command['kind'],command['resource'],'absence_observed')
            for target in targets:
                for association in target.associations:
                    for participant in current_batch():
                        if not self._zero(participant):
                            raise TeardownBlocked('Native sessions reappeared before PCF deletion')
                    current=evidence(target)
                    if association.association_id not in current.associations:
                        continue
                    acknowledged=self._dispatch(target,'pcf_delete',association.association_id,current,
                        lambda:self.http.delete_association(association))
                    current=evidence(target)
                    if not acknowledged or association.association_id in current.associations:
                        return results('recovery_required')
            for target in targets:
                current=current_batch()
                if any(not self._zero(e) or e.associations for e in current):
                    raise TeardownBlocked('AMF removal requires independently absent SMF, kernel and PCF children')
                actual=evidence(target).amf_context
                if actual is None:
                    continue
                acknowledged=self._dispatch(target,'amf_release',target.supi,evidence(target),
                    lambda:self.http.release_amf_context(actual))
                current=evidence(target)
                if not acknowledged or current.amf_context is not None:
                    return results('recovery_required')
            current=current_batch()
            state='native_gone' if all(self._zero(e) and not e.associations and e.amf_absent and e.amf_context_count==0 for e in current) else 'recovery_required'
            return tuple(self._result(target,e,state) for target,e in zip(targets,current))

    def _result(self,target,evidence,state):
        return {'source':'owned-native-teardown/v1','state':state,'target_digest':target.digest,
                'scope':'owned-core-contexts-only','core_contexts_gone':state=='native_gone',
                'native_gone':state=='native_gone','current':asdict(evidence),'commands':self.journal.commands(target)}


class CurrentDrainAuthority:
    """Re-read only the current lease, release operation and generation."""
    def __init__(self,ledger,repository,generation_store,*,clock=time.time):
        self.ledger,self.repository,self.generation_store=ledger,repository,generation_store
        self.clock=clock
        self.journal=None

    def check(self,round_id):
        from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.domain.evidence.sessions import V2
        from backend.onprem.domain.evidence.sessions import session_rows
        authority=self.ledger.leases.intent_traffic_drain_authority(round_id)
        if not authority or type(authority.get('lease')) is not ServiceIntentTrafficLease:
            raise TeardownBlocked('Current typed owned drain authority is unavailable')
        lease,permit=authority['lease'],authority['permit']
        permit.validate(lease,self.clock())
        traffic=self.repository.current_intent_traffic(lease.intent_id,lease.owner_id)
        if not traffic or traffic.get('receipt',{}).get('service_intent_traffic_lease')!=lease.to_dict():
            raise TeardownBlocked('Current traffic lease changed')
        operation=self.repository.operation(permit.release_operation_id,lease.owner_id)
        if (operation.get('intent_id')!=lease.intent_id or operation.get('revision')!=lease.intent_revision
                or operation.get('kind')!='release' or operation.get('status') not in {'running','recovery_required'}
                or operation.get('policy_restoration_complete') is not True or operation.get('admissions_closed') is not True
                or operation.get('receipts') or operation.get('release_purpose','full_release')!='full_release'):
            raise TeardownBlocked('Policy restoration or release operation authority is incomplete')
        # Read-only direct lease check; no transaction survives into native IO.
        with open_db(self.repository.path, mode='ro', timeout=3) as db:
            row=state_records.execute(db, runtime_sql.Query.SELECT_LEASES_CHECK, ('intent:'+lease.intent_id,)).fetchone()
        if row!=(permit.release_operation_id,):
            raise TeardownBlocked('Release operation lost its intent resource lease')
        current=self.ledger.queries.current_service_scope()
        if current.get('roundId')!=round_id or current.get('schemaVersion')!=V2:
            raise TeardownBlocked('Only the current typed device/session round can own fallback cleanup')
        fleet=self.generation_store.current()
        generation=fleet['generation']
        if generation==current.get('generation'):
            from backend.onprem.domain.evidence.ue import population_revision
            try:
                if population_revision(current)!=population_revision(fleet):
                    raise TeardownBlocked('Current population revision changed before owned drain')
            except EvidenceError:
                raise TeardownBlocked('Invalid current population revision before owned drain') from None
        bound=self.journal.drain_binding(permit.release_operation_id) if self.journal else None
        if bound and bound[1] is not None and generation==current.get('generation'):
            raise TeardownBlocked('Committed owned zero generation was rewound')
        if generation!=current.get('generation'):
            from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
            if not bound or bound[1] is None:
                raise TeardownBlocked('Current UE generation changed without an exact owned stop receipt')
            baseline,receipt=bound
            if (baseline.round_id!=round_id or baseline.original_generation!=current.get('generation')
                    or baseline.lease!=lease.to_dict()
                    or baseline.permit['release_operation_id']!=permit.release_operation_id):
                raise TeardownBlocked('Owned zero receipt authority changed')
            OwnedNormalStopRepository(self.generation_store).validate(receipt)
            if OwnedNativeTeardownAdapter._snapshot_digest(current)!=baseline.snapshot_sha256:
                raise TeardownBlocked('Immutable original device/session scope changed after stop')
        session_rows(current)
        if self.repository.other_current_policy_sessions(lease.intent_id):
            raise TeardownBlocked('Other services still own native session policies')
        return lease,permit,current


class RuntimeOwnedTeardownReader:
    def __init__(self,source,authority,round_id):
        self.source,self.authority,self.round_id=source,authority,round_id

    def snapshot(self,target,*,pre_nas=False):
        from backend.onprem.domain.evidence.teardown import CurrentTeardownEvidence
        from backend.onprem.domain.evidence.teardown import OwnedAmfContext
        from backend.onprem.domain.evidence.teardown import OwnedAssociation
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.domain.evidence.teardown import _fresh
        lease,permit,current=self.authority.check(self.round_id)
        if (target.lease_id,target.owner_id,target.operation_id,target.generation)!=(lease.lease_id,lease.owner_id,permit.release_operation_id,current['generation']):
            raise TeardownBlocked('Target no longer owns current runtime drain')
        devices=[d for d in current['devices'] if d.get('supi')==target.supi and d.get('podUid')==target.pod_uid]
        if len(devices)!=1 or (devices[0].get('containerId'),devices[0].get('processEpoch'))!=(target.container_id,target.process_epoch):
            raise TeardownBlocked('Current round device process identity changed')
        authority_at=self.source.clock()
        topology=self.source.topology_read(target.upf_topology)
        identities,epochs,identity_at=self.source.nf_identities()
        if topology is not None:topology.capture_processes(identities,identity_at)
        native,sessions,bindings,smf_at=self.source.census(topology) if topology is not None else self.source.census()
        amf_rows=self.source.oam.amf_contexts()
        amf_at=self.source.clock()
        if len({r['Supi'] for r in amf_rows})!=len(amf_rows):
            raise TeardownBlocked('Duplicate complete AMF context census')
        matches=[r for r in amf_rows if r['Supi']==target.supi]
        amf=OwnedAmfContext.from_native_row(matches[0],amf_epoch=epochs['amf']) if matches else None
        policies=self.source.oam.pcf_associations(target.supi)
        pcf_at=self.source.clock()
        associations=tuple(OwnedAssociation.from_native_oam_row(row,pcf_epoch=epochs['pcf'],
            queried_supi=target.supi,expected_supi=target.supi) for row in policies)
        pods=self.source.pods()
        self.source.validate_inventory(pods,current['devices'],topology) if topology is not None else self.source.validate_inventory(pods,current['devices'])
        selected=[p for p in pods if p.get('metadata',{}).get('uid')==target.pod_uid]
        journal=self.authority.journal
        if pre_nas:
            if len(selected)!=1:
                raise TeardownBlocked('Pre-NAS owned UE Pod is not exactly present')
            self.source.verify_running_device(selected[0],devices[0])
        elif not selected:
            # An exact terminal process was already observed under the current
            # release fence. Fresh complete Pod census proves it is still gone.
            if not journal or journal.terminal(target) is None:
                raise TeardownBlocked('Owned UE Pod absence has no persisted exact terminal proof')
            device_name=devices[0].get('podName')
            if device_name and any(p.get('metadata',{}).get('name')==device_name for p in pods):
                raise TeardownBlocked('Owned device Pod name was reused')
        elif len(selected)==1:
            pod=selected[0]
            statuses=[c for c in pod.get('status',{}).get('containerStatuses',()) if c.get('name')=='ue']
            if (pod.get('metadata',{}).get('namespace')!=target.namespace or len(statuses)!=1
                    or statuses[0].get('containerID')!=target.container_id or not statuses[0].get('state',{}).get('terminated')):
                raise TeardownBlocked('Exact owned UE container terminal quiescence is not confirmed')
            quiet=getattr(self.source.driver,'_quiescent_device_sidecar',None)
            if callable(quiet) and quiet(pod) is not True:
                raise TeardownBlocked('Owned UE traffic sidecar is not independently quiescent')
            if journal:journal.terminal(target,self.source.clock())
        else:raise TeardownBlocked('Owned UE Pod census has duplicate identities')
        terminal_at=self.source.clock()
        kernels=self.source.kernels(bindings,topology) if topology is not None else self.source.kernels(bindings)
        if pre_nas:
            closing_identities,closing_epochs,closing_at=self.source.nf_identities()
            closing_native,closing_sessions,closing_bindings,closing_smf_at=(self.source.census(topology) if topology is not None else self.source.census())
            if (closing_identities!=identities or closing_epochs!=epochs or closing_bindings!=bindings
                    or closing_native['smf_boot_epoch']!=native['smf_boot_epoch']
                    or {s.session_key:s for s in closing_sessions}!={s.session_key:s for s in sessions}):
                raise TeardownBlocked('Native NF or session configuration changed during pre-NAS proof')
            # Keep opening clocks; closing reads cannot make earlier proof fresh.
            _fresh(closing_at,self.source.clock())
            _fresh(closing_smf_at,self.source.clock())
        final_lease,final_permit,final_current=self.authority.check(self.round_id)
        if (lease,permit.release_operation_id,current['generation'])!=(final_lease,final_permit.release_operation_id,final_current['generation']):
            raise TeardownBlocked('Current native release authority changed during observation')
        if topology is not None:topology.finish()
        return CurrentTeardownEvidence(observed_at=min(authority_at,identity_at,smf_at,amf_at,pcf_at,terminal_at),
            operation_id=target.operation_id,lease_id=target.lease_id,owner_id=target.owner_id,generation=target.generation,
            supi=target.supi,pod_uid=target.pod_uid,namespace=target.namespace,container_id=target.container_id,
            process_epoch=target.process_epoch,configuration_seal=self.source.configuration_seal,protected_nf_identities=identities,
            admissions_closed=True,policy_restoration_complete=True,amf_absent=amf is None,amf_observed_at=amf_at,
            ue_terminal=not pre_nas,quiescence_observed_at=terminal_at,smf_complete=True,smf_epoch=native['smf_boot_epoch'],sessions=sessions,
            pcf_epoch=epochs['pcf'],associations=tuple(a.association_id for a in associations),kernels=kernels,
            smf_observed_at=smf_at,pcf_observed_at=pcf_at,authority_observed_at=authority_at,protected_nf_observed_at=identity_at,
            upf_bindings=bindings,amf_context=amf,amf_epoch=epochs['amf'],amf_complete=True,amf_context_count=len(amf_rows),
            pcf_queried_supi=target.supi,pcf_access_types=tuple((a.association_id,'3GPP_ACCESS') for a in associations),
            upf_topology=topology.pin if topology is not None else None)


class CurrentDrainGuard:
    """Borrow the runtime-wide mutation guard; never a new unrelated local lock."""
    def __init__(self,authority,round_id,mutation_guard):
        if not callable(mutation_guard):
            raise ValueError('Shared runtime mutation guard is required')
        self.authority,self.round_id,self.mutation_guard=authority,round_id,mutation_guard

    @contextmanager
    def __call__(self,target):
        from backend.onprem.core.errors import TeardownBlocked
        with self.mutation_guard():
            lease,permit,current=self.authority.check(self.round_id)
            if (target.lease_id,target.owner_id,target.operation_id,target.generation)!=(lease.lease_id,lease.owner_id,permit.release_operation_id,current['generation']):
                raise TeardownBlocked('Mutation guard does not own this native teardown target')
            yield
            self.authority.check(self.round_id)


class OwnedNativeTeardownAdapter:
    """Two-phase private cleanup adapter; no route, restart or automatic NAS dispatch."""
    def __init__(self,source,authority,round_id,*,native_config,mutation_guard,port_factory):
        self.source,self.authority,self.round_id=source,authority,round_id
        self.reader=RuntimeOwnedTeardownReader(source,authority,round_id)
        self.guard=CurrentDrainGuard(authority,round_id,mutation_guard)
        self.port=port_factory(native_config,reader=self.reader,authority_guard=self.guard)
        self.authority.journal=self.port.journal

    def prepare_drain_baseline(self,snapshot=None):
        """Durable pre-stop capture or exact readback; never recapture after stop."""
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.domain.evidence.teardown import OwnedDrainBaseline
        from backend.onprem.domain.evidence.teardown import authority, sha
        from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
        # Hydrate an already committed zero receipt BEFORE checking generation.
        raw=self.authority.ledger.leases.intent_traffic_drain_authority(self.round_id)
        if not raw:raise TeardownBlocked('Current drain authority unavailable')
        operation_id=raw['permit'].release_operation_id
        bound=self.port.journal.drain_binding(operation_id)
        if bound:
            baseline,receipt=bound
            persisted=OwnedNormalStopRepository(self.authority.generation_store).replay(baseline)
            if persisted is not None:self.bind_stop_receipt(persisted)
            self.authority.check(self.round_id)
            if self._snapshot_digest(self.authority.ledger.queries.current_service_scope())!=baseline.snapshot_sha256:
                raise TeardownBlocked('Accepted original drain snapshot changed')
            return baseline
        lease,permit,current=self.authority.check(self.round_id)
        if snapshot is None:raise TeardownBlocked('Accepted pre-stop V2 snapshot is required')
        reader=getattr(self.authority.ledger.queries,'control_snapshot',None)
        accepted=reader() if callable(reader) else snapshot
        if (accepted.get('roundId')!=self.round_id or accepted.get('requestId')!=lease.request_id
                or self._snapshot_digest(accepted)!=self._snapshot_digest(current)
                or self._snapshot_digest(snapshot)!=self._snapshot_digest(current)):
            raise TeardownBlocked('Accepted current V2 allocation snapshot changed')
        original=self.authority.generation_store.read_generation(current['generation'])
        if not original:raise TeardownBlocked('Original owned allocation unavailable')
        allocation_sha=authority(lease,permit,current['generation'],original['allocation'],accepted,self.source.clock())
        if not callable(getattr(self.source.driver,'_quiescent_device_sidecar',None)):
            raise TeardownBlocked('Native driver terminal/idle-sidecar proof is not configured')
        if self.source.current_upfs is None:self.source.validate_inventory(self.source.pods(),current['devices'])
        targets=self.pin_baseline()
        baseline=OwnedDrainBaseline(self.round_id,lease.to_dict(),permit.to_dict(),current['generation'],allocation_sha,
            self._snapshot_digest(current),sha(sorted(t.digest for t in targets)),self.source.configuration_seal,
            upf_topology=targets[0].upf_topology)
        self.port.journal.bind_drain(baseline)
        return baseline

    @staticmethod
    def _snapshot_digest(current):
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.domain.evidence.teardown import sha
        from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS
        fields=('deviceId','supi','podUid','generation','containerId','processEpoch','sessionKeys')
        population_revision=current.get('populationRevision',0)
        if type(population_revision) is not int or population_revision<0:
            raise TeardownBlocked('Invalid current population revision')
        return sha({k:current.get(k) for k in ('roundId','schemaVersion','generation')}|{
            'populationRevision':population_revision,
            'devices':[{k:d.get(k) for k in fields} for d in current.get('devices',[])],
            'perSession':[{k:s.get(k) for k in IDENTITY_FIELDS} for s in current.get('perSession',[])]})

    def bind_stop_receipt(self,receipt):
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
        from backend.onprem.domain.evidence.teardown import sha
        bound=self.port.journal.drain_binding(receipt.baseline.permit['release_operation_id'])
        if not bound or bound[0]!=receipt.baseline:
            raise TeardownBlocked('Zero receipt has no exact pre-stop baseline')
        if sha(sorted(t.digest for t in self.port.journal.targets(receipt.baseline.permit['release_operation_id'])))!=receipt.baseline.targets_sha256:
            raise TeardownBlocked('Immutable pre-stop targets changed')
        if any(t.upf_topology!=receipt.baseline.upf_topology for t in self.port.journal.targets(receipt.baseline.permit['release_operation_id'])):
            raise TeardownBlocked('Owned zero receipt topology differs from immutable target cohort')
        OwnedNormalStopRepository(self.authority.generation_store).validate(receipt)
        self.port.journal.bind_drain(receipt.baseline,receipt)

    def _prepared_nas(self,target,pod,dispatch):
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.runtime.ue.kubernetes import KubeadmDriver
        from backend.onprem.core.native_dispatch import KubeadmMutation, KubeadmMutationKind
        import types, sys
        code=next(c for c in KubeadmDriver.retire_owned_pod.__code__.co_consts
            if isinstance(c,types.CodeType) and c.co_name=='dispatch')
        if (type(dispatch) is not types.FunctionType or dispatch.__code__ is not code
                or dispatch.__globals__ is not vars(sys.modules[KubeadmDriver.retire_owned_pod.__module__])):
            raise TeardownBlocked('Prepared NAS producer is not the exact driver port')
        captured=dict(zip(dispatch.__code__.co_freevars,(c.cell_contents for c in dispatch.__closure__)))
        prepared=getattr(dispatch,'native_dispatch_request',None)
        if (type(prepared) is not KubeadmMutation or prepared.kind is not KubeadmMutationKind.NAS_DEREGISTER
                or prepared.context!=self.source.driver.context or prepared.namespace!=target.namespace
                or json.loads(prepared.target_json)!={'pod':pod,'supis':[target.supi]}
                or prepared.input_text is not None):
            raise TeardownBlocked('Exact prepared normal-owned NAS request required')
        actual_driver=getattr(self.source.driver,'_driver',getattr(self.source.driver,'driver',self.source.driver))
        if captured.get('prepared') is not prepared or captured.get('self') is not actual_driver:
            raise TeardownBlocked('Prepared NAS closure or exact driver changed')
        expected=('kubectl','--context',prepared.context,'--namespace',prepared.namespace,'exec',
            pod['metadata']['name'],'-c','ue','--','sh','-c',
            KubeadmDriver._nas_script([target.supi],'deregister switch-off'))
        if prepared.argv!=expected:
            raise TeardownBlocked('Prepared NAS command differs from exact normal-owned switch-off')
        return prepared

    def _nas_previous_request(self,target):
        # One bounded request-identity row in the EXISTING native journal DB.
        # NAS status/dispatch authority stays solely in the original NAS table.
        # Never adopt a preexisting uncertain dispatch as a new attempt.
        with self.port.journal.connect() as db:
            state_records.execute(db, runtime_sql.Query.CREATE_OWNED_TEARDOWN_NAS_REQUEST_V1_NAS_PREVIOUS_REQUEST)
            row=state_records.execute(db, runtime_sql.Query.SELECT_OWNED_TEARDOWN_NAS_REQUEST_V1_NAS_PREVIOUS_REQUEST, (target.digest,)).fetchone()
            return row[0] if row else None

    def _nas_request_binding(self,target,prepared,binding):
        return json.dumps({'schema':'owned-nas-request/v1','request_id':prepared.request_id,
            'request_sha256':prepared.request_sha256,'body_sha256':prepared.body_sha256,
            'target_digest':target.digest,'pod_uid':target.pod_uid,'baseline_digest':binding[0].digest,
            'release_operation_id':target.operation_id},sort_keys=True,separators=(',',':'))

    def _check_nas_binding(self,db,target,binding):
        from backend.onprem.core.errors import TeardownBlocked
        baseline=state_records.execute(db, runtime_sql.Query.SELECT_OWNED_TEARDOWN_DRAIN_BINDINGS_V1_CHECK_NAS_BINDING, (target.operation_id,)).fetchone()
        pinned=state_records.execute(db, runtime_sql.Query.SELECT_OWNED_TEARDOWN_TARGETS_V2_CHECK_NAS_BINDING, (target.operation_id,target.identity)).fetchone()
        if (not baseline or json.loads(baseline[0])!=binding[0].to_dict()
                or not baseline[1] or json.loads(baseline[1])!=binding[1].to_dict()
                or not pinned or pinned[0]!=target.digest):
            raise TeardownBlocked('Original NAS target or normal-stop nonce changed')

    def _reserve_nas_request(self,target,prepared,binding,previous):
        from backend.onprem.core.errors import TeardownBlocked
        encoded=self._nas_request_binding(target,prepared,binding)
        with self.port.journal.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION);self._check_nas_binding(db,target,binding)
            state=state_records.execute(db, runtime_sql.Query.SELECT_OWNED_TEARDOWN_NAS_V1_RESERVE_NAS_REQUEST, (target.digest,)).fetchone()
            row=state_records.execute(db, runtime_sql.Query.SELECT_OWNED_TEARDOWN_NAS_REQUEST_V1_NAS_PREVIOUS_REQUEST, (target.digest,)).fetchone()
            if (row[0] if row else None)!=previous:
                raise TeardownBlocked('NAS request attempt CAS changed')
            if state is None:
                # A surviving request identity is evidence of a prior attempt.
                # Missing canonical authority is corruption, never fresh scope.
                if row is not None:raise TeardownBlocked('Original NAS dispatch authority missing; readback only')
                state_records.execute(db, runtime_sql.Query.INSERT_OWNED_TEARDOWN_NAS_V1_RESERVE_NAS_REQUEST, (target.digest,))
            elif state==('blocked_not_sent',):
                changed=state_records.execute(db, runtime_sql.Query.UPDATE_OWNED_TEARDOWN_NAS_V1_RESERVE_NAS_REQUEST, (target.digest,)).rowcount
                if changed!=1:raise TeardownBlocked('NAS request attempt CAS changed')
            else:return None
            if row:
                changed=state_records.execute(db, runtime_sql.Query.UPDATE_OWNED_TEARDOWN_NAS_REQUEST_V1_RESERVE_NAS_REQUEST, (encoded,target.digest,previous)).rowcount
                if changed!=1:raise TeardownBlocked('NAS request attempt CAS changed')
            else:state_records.execute(db, runtime_sql.Query.INSERT_OWNED_TEARDOWN_NAS_REQUEST_V1_RESERVE_NAS_REQUEST, (target.digest,encoded))
        return encoded

    def _block_nas_request_not_sent(self,target,prepared,binding,encoded):
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
        OwnedNormalStopRepository(self.authority.generation_store).validate(binding[1])
        if encoded!=self._nas_request_binding(target,prepared,binding):
            raise TeardownBlocked('Original NAS request proof changed')
        with self.port.journal.connect() as db:
            state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION);self._check_nas_binding(db,target,binding)
            changed=state_records.execute(db, runtime_sql.Query.UPDATE_OWNED_TEARDOWN_NAS_V1_BLOCK_NAS_REQUEST_NOT_SENT, (target.digest,encoded)).rowcount
            if changed!=1:raise TeardownBlocked('Original not-sent NAS request CAS changed')
        # The GenerationStore and native journal are separate databases. A
        # post-CAS drift is reported; this never claims a cross-DB atomic commit.
        OwnedNormalStopRepository(self.authority.generation_store).validate(binding[1])

    def nas_shutdown(self,pod,dispatch):
        """One exact switch-off dispatch; uncertain ACK is readback-only forever."""
        from backend.onprem.core.errors import TeardownBlocked
        with self.guard.mutation_guard():
            lease,permit,current=self.authority.check(self.round_id)
            binding=self.port.journal.drain_binding(permit.release_operation_id)
            if not binding or binding[1] is None:
                raise TeardownBlocked('NAS shutdown requires committed typed owned zero receipt')
            from backend.onprem.runtime.ue.allocations import OwnedNormalStopRepository
            OwnedNormalStopRepository(self.authority.generation_store).validate(binding[1])
            targets=[t for t in self.port.journal.targets(permit.release_operation_id)
                if t.pod_uid==pod.get('metadata',{}).get('uid')]
            if len(targets)!=1:raise TeardownBlocked('NAS shutdown Pod is not exactly one pinned physical UE')
            target=targets[0]
            prepared=self._prepared_nas(target,pod,dispatch)
            previous_request=self._nas_previous_request(target)
            if (self.source.configuration_seal!=target.configuration_seal
                    or self.source.configuration_seal_reader()!=target.configuration_seal):
                raise TeardownBlocked('Current native teardown configuration changed before NAS')
            devices=[d for d in current['devices'] if d['podUid']==target.pod_uid]
            if len(devices)!=1:raise TeardownBlocked('Current owned NAS device changed')
            pinned=self.port.journal.targets(permit.release_operation_id)
            if {(t.supi,t.pod_uid) for t in pinned}!={(d['supi'],d['podUid']) for d in current['devices']}:
                raise TeardownBlocked('Pre-NAS baseline does not cover the current owned cohort')
            evidence=self.reader.snapshot(target,pre_nas=True)
            allowed=tuple(s for t in pinned for s in t.sessions)
            self.port.validate_before_nas(target,evidence,allowed)
            if any(t.protected_nf_identities!=evidence.protected_nf_identities for t in pinned):
                raise TeardownBlocked('Pre-NAS protected NF incarnation differs from pinned cohort')
            if self.source.configuration_seal_reader()!=target.configuration_seal:
                raise TeardownBlocked('Current native teardown configuration changed during NAS identity proof')
            final_lease,final_permit,final_scope=self.authority.check(self.round_id)
            if (final_lease!=lease or final_permit.release_operation_id!=permit.release_operation_id
                    or self._snapshot_digest(final_scope)!=self._snapshot_digest(current)
                    or self.port.journal.drain_binding(permit.release_operation_id)!=binding
                    or self.port.journal.targets(permit.release_operation_id)!=pinned):
                raise TeardownBlocked('Current pre-NAS ownership or immutable baseline changed during proof')
            # Recheck original source ages after final durable/config reads.
            self.port.validate_before_nas(target,evidence,allowed)
            request_binding=self._reserve_nas_request(target,prepared,binding,previous_request)
            if request_binding is None:
                raise TeardownBlocked('Owned NAS already dispatched; await exact terminal readback without replay')
            try:
                final_lease,final_permit,final_scope=self.authority.check(self.round_id)
                if (final_lease!=lease or final_permit.release_operation_id!=permit.release_operation_id
                        or self._snapshot_digest(final_scope)!=self._snapshot_digest(current)
                        or self.port.journal.drain_binding(permit.release_operation_id)!=binding
                        or self.port.journal.targets(permit.release_operation_id)!=pinned):
                    raise TeardownBlocked('Owned NAS reservation lost its exact current authority')
                if (self.source.configuration_seal!=target.configuration_seal
                        or self.source.configuration_seal_reader()!=target.configuration_seal):
                    raise TeardownBlocked('Current native teardown configuration changed before NAS dispatch')
                self.port.validate_before_nas(target,evidence,allowed)
                final_permit.validate(final_lease,self.authority.clock())
            except BaseException:
                # Dispatch has not been entered. Persist this fact rather than
                # confusing a locally blocked reservation with an unknown send.
                self._block_nas_request_not_sent(target,prepared,binding,request_binding)
                raise
            from backend.onprem.core.native_dispatch import not_sent_proof
            try:
                value=dispatch()
            except EvidenceError as error:
                not_sent = not_sent_proof(error)
                if not_sent is None:
                    raise
                if not not_sent.matches(prepared):
                    raise TeardownBlocked('Untrusted or foreign NAS no-send proof') from None
                self._block_nas_request_not_sent(target,prepared,binding,request_binding)
                raise
            self.authority.check(self.round_id)
            return target,value

    def acknowledge_nas(self,target):self.port.journal.acknowledge_nas(target)

    def pin_baseline(self):
        """Called under the shared runtime guard after policy restore, BEFORE NAS retirement."""
        from backend.onprem.domain.evidence.teardown import OwnedAmfContext
        from backend.onprem.domain.evidence.teardown import OwnedAssociation
        from backend.onprem.domain.evidence.teardown import OwnedTeardownTarget
        from backend.onprem.core.errors import TeardownBlocked
        from backend.onprem.domain.evidence.sessions import session_rows
        with self.guard.mutation_guard():
            lease,permit,current=self.authority.check(self.round_id)
            topology=self.source.topology_read()
            identities,epochs,identity_at=self.source.nf_identities()
            if topology is not None:topology.capture_processes(identities,identity_at)
            native,sessions,bindings,_=(self.source.census(topology) if topology is not None else self.source.census())
            if topology is not None:
                kernels=self.source.kernels(bindings,topology)
                if any(k.residual_count or k.session_count!=sum(
                        s.native_upf_id==k.native_upf_id and s.upf_node_ip==k.node_ip for s in sessions) for k in kernels):
                    raise TeardownBlocked('Pre-stop full physical topology has unaccounted kernel state')
            rows=session_rows(current)
            rows_by_key={r['sessionKey']:r for r in rows}
            if {s.session_key for s in sessions}!=set(rows_by_key):
                raise TeardownBlocked('Native baseline does not exactly cover the current owned device sessions')
            for session in sessions:
                row=rows_by_key[session.session_key]
                configured=next((u for u in self.source.upfs if u.logical_target==session.upf_id),None)
                current_target=configured.current_session_target_id if configured is not None else topology.current_target(session.upf_id)
                if (session.sm_context_ref,current_target,session.native_upf_id,session.upf_epoch)!=(
                        row['smContextRef'],row['upf'],row['nativeUpfId'],row['upfEpoch']):
                    raise TeardownBlocked('Current round and native baseline session identity differ')
            amf_rows=self.source.oam.amf_contexts()
            if len({r['Supi'] for r in amf_rows})!=len(amf_rows) or not {r['Supi'] for r in amf_rows}<={d['supi'] for d in current['devices']}:
                raise TeardownBlocked('Native AMF baseline contains unowned contexts')
            pods=self.source.pods()
            if topology is not None:self.source.validate_inventory(pods,current['devices'],topology)
            targets=[]
            for device in current['devices']:
                matches=[p for p in pods if p.get('metadata',{}).get('uid')==device['podUid']]
                if len(matches)!=1:
                    raise TeardownBlocked('Current owned device Pod is missing during baseline pin')
                pod=matches[0]
                statuses=[c for c in pod.get('status',{}).get('containerStatuses',()) if c.get('name')=='ue']
                if (len(statuses)!=1 or statuses[0].get('containerID')!=device['containerId']
                        or not statuses[0].get('state',{}).get('running')):
                    raise TeardownBlocked('Current owned device container changed during baseline pin')
                self.source.verify_running_device(pod,device)
                amf=[r for r in amf_rows if r['Supi']==device['supi']]
                policies=self.source.oam.pcf_associations(device['supi'])
                target=OwnedTeardownTarget(permit.release_operation_id,lease.lease_id,lease.owner_id,current['generation'],
                    device['supi'],device['podUid'],self.source.driver.namespace,device['containerId'],device['processEpoch'],
                    self.source.configuration_seal,identities,tuple(s for s in sessions if json.loads(s.session_key)[1]==device['supi']),
                    tuple(OwnedAssociation.from_native_oam_row(row,pcf_epoch=epochs['pcf'],queried_supi=device['supi'],expected_supi=device['supi']) for row in policies),
                    OwnedAmfContext.from_native_row(amf[0],amf_epoch=epochs['amf']) if amf else None,
                    upf_topology=topology.pin if topology is not None else None)
                targets.append(target)
            self.authority.check(self.round_id)
            if topology is not None:topology.finish()
            for target in targets:self.port.journal.bind(target)
            return tuple(targets)

    def retire(self,targets=None):
        """Returns owned-core-contexts-only; normal Pod/RAN/full release proof must follow."""
        from backend.onprem.core.errors import TeardownBlocked
        lease,permit,current=self.authority.check(self.round_id)
        pinned=self.port.journal.targets(permit.release_operation_id)
        if not pinned:
            raise TeardownBlocked('Native baseline must be pinned before NAS retirement')
        if {(t.supi,t.pod_uid) for t in pinned}!={(d['supi'],d['podUid']) for d in current['devices']}:
            raise TeardownBlocked('Pinned baseline does not cover the complete current owned device population')
        if targets is None:
            targets=pinned
        elif {t.digest for t in targets}!={t.digest for t in pinned}:
            raise TeardownBlocked('Supplied targets differ from the immutable pre-NAS baseline')
        return self.port.retire_many(tuple(targets))
