"""Observe native registrations for the current UE population."""
from __future__ import annotations
from backend.onprem.core.json_codec import same_persisted
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, is_fresh
from backend.onprem.core.errors import ContractError
from backend.onprem.storage.ue.population import PopulationTransitionJournal
from backend.onprem.domain.intents.device_contracts import HeldPopulationDelta
from backend.onprem.domain.intents.device_contracts import PopulationReadback
from backend.onprem.core.errors import EvidenceUnavailable
import json
import time


class PopulationRuntime:
    """Runs only under UEController._lock, using its existing native driver."""
    def __init__(self, controller):
        self.controller=controller
        self.repo=PopulationTransitionJournal(controller.store)

    def observer(self):
        observer=getattr(self.controller.adapter,'device_observer',None)
        if observer is None or not all(callable(getattr(observer,k,None)) for k in ('observe','observe_population','population_inventory','population_launch_evidence')):
            raise ContractError('commissioned_population_observer_required')
        return observer

    def _snapshot(self,delta,ids):
        value=self.observer().observe_population(delta,tuple(ids))
        from backend.onprem.domain.evidence.sessions import session_rows
        from backend.onprem.core.time_codec import seconds
        if (value.get('generation')!=delta.generation or value.get('schemaVersion')!='cityverse.current-state/v2'
                or type(value.get('populationRevision',0)) is not int
                or value.get('populationRevision',0)!=self.repo.current()['revision']
                or not is_fresh(seconds(value.get('observedAt')), time.time(), EVIDENCE_WINDOW)
                or {row['deviceId'] for row in value.get('devices',[])}!=set(ids)):
            raise ContractError('fresh_exact_population_snapshot_required')
        session_rows(value)
        return value

    @staticmethod
    def _same_survivors(before,after,ids):
        fields=('deviceId','supi','podUid','containerId','processEpoch','generation','sessionKeys')
        old={r['deviceId']:r for r in before.get('devices',[])}
        new={r['deviceId']:r for r in after.get('devices',[])}
        if any(device not in old or device not in new or any(not same_persisted(old[device].get(k),new[device].get(k)) for k in fields) for device in ids):
            raise ContractError('population_survivor_incarnation_changed')
        session_fields=('sessionKey','smContextRef','establishedEpoch','upfEpoch','nativeUpfId','tun','ueIp','dnn','snssai')
        a={r['sessionKey']:r for r in before.get('perSession',[]) if r.get('deviceId') in ids}
        b={r['sessionKey']:r for r in after.get('perSession',[]) if r.get('deviceId') in ids}
        if set(a)!=set(b) or any(any(not same_persisted(a[key].get(k),b[key].get(k)) for k in session_fields) for key in a):
            raise ContractError('population_survivor_native_binding_changed')

    def readback(self,handle):
        with self.controller.store.connect() as db:
            record=self.repo._owned(db,handle)
        delta=HeldPopulationDelta.from_dict(record['delta'])
        old_ids={r['device']['device_id'] for r in record['births']}
        added={d.device_id for d in delta.added_devices}
        removed=set(delta.removed_device_ids)
        survivor_ids=old_ids-removed if delta.state in {'retiring','committed'} else old_ids
        absent=not removed
        if removed and delta.state in {'retiring','committed'}:
            inventory=self.observer().population_inventory(delta)
            absent=all(inventory['native_absent'].get(r['supi']) is True
                and f"cv-ue-g{delta.generation}-{r['podIndex']}" not in inventory['pods'] for r in delta.removed_records)
        candidate=addition=committed=None
        baseline_ids={r['deviceId'] for r in record['baseline_snapshot']['devices']}
        # One actual complete read serves all projections of the same cohort.
        # Subset views retain native clocks/proofs; they do not invent metrics.
        full_ids=(old_ids|added)-removed if delta.state in {'retiring','committed'} else old_ids|added
        full=None
        if delta.state in {'adding','added_ready','retiring','committed'}:
            try:
                full=self._snapshot(delta,full_ids)
                self._same_survivors(record['baseline_snapshot'],full,(old_ids-removed if delta.state in {'retiring','committed'} else old_ids)&baseline_ids)
            except EvidenceUnavailable:
                pass
        if full is not None:
            committed=json.loads(json.dumps(full))
            committed['devices']=[r for r in full['devices'] if r['deviceId'] in survivor_ids]
            committed['perUe']=committed['devices']
            committed['perSession']=[r for r in full['perSession'] if r['deviceId'] in survivor_ids]
            if added and delta.state in {'adding','added_ready'}:
                addition=full
            if not removed or (absent and delta.state in {'retiring','committed'}):
                candidate=full
        else:
            try:
                committed=self._snapshot(delta,survivor_ids)
                self._same_survivors(record['baseline_snapshot'],committed,survivor_ids&baseline_ids)
            except EvidenceUnavailable:
                pass
        if removed and absent:
            from backend.onprem.core.time_codec import seconds
            if not is_fresh(seconds(inventory['observedAt']), time.time(), EVIDENCE_WINDOW):
                absent=False
                candidate=None
        ready=candidate is not None and absent
        return PopulationReadback(delta.generation,record['revision'],delta.state,ready,absent,candidate,committed,
                                  addition,not added or addition is not None or (delta.state=='committed' and ready))

    def reconcile(self):
        record=self.repo.current()
        if not record or not record.get('delta') or record['delta']['state'] in {'reserved','committed','expired','recovery_required','quiesced'}:
            return None
        delta=HeldPopulationDelta.from_dict(record['delta'])
        if time.time()>=delta.valid_until:
            self.repo.update(delta,state='recovery_required')
            raise ContractError('population_expired_no_new_native_writes')
        current=self.controller.store.current()
        if current['generation']!=delta.generation:
            raise ContractError('population_generation_changed')
        if delta.state=='adding':
            # Read actual managed inventory BEFORE any dispatch. A native error
            # after journalled create cannot lead to another create on restart.
            pods=self.controller.driver.read_pods()['items']
            by_name={p['metadata']['name']:p for p in pods}
            known={f"cv-ue-g{delta.generation}-{r['podIndex']}" for r in record['births']+record['delta']['added_records']}
            if any(p.get('metadata',{}).get('labels',{}).get('cityverse.io/managed-by')=='onprem-ue-controller'
                   and p['metadata']['name'] not in known for p in pods):
                raise ContractError('population_has_unowned_managed_pod')
            for row in delta.added_records:
                name=f"cv-ue-g{delta.generation}-{row['podIndex']}"
                if name in by_name:
                    continue  # Sealed spec/incarnation validated by observer.
                if name in record['writes']:
                    return None  # Unknown create result: readback only.
                evidence=self.observer().population_launch_evidence(delta)
                if self.repo.mark_write(delta,name,'create_dispatched'):
                    self.controller.driver.population_create(delta.generation,row,evidence)
                return None
            ids={r['device']['device_id'] for r in record['births']}|{d.device_id for d in delta.added_devices}
            try:
                proof=self._snapshot(delta,ids)
            except EvidenceUnavailable:
                return None
            self._same_survivors(record['baseline_snapshot'],proof,{r['device']['device_id'] for r in record['births']})
            if delta.removed_device_ids:
                self.repo.update(delta,state='added_ready')
            else:
                self.repo.update(delta,committed=True,observed_snapshot=proof)
            return proof
        if delta.state=='retiring':
            inventory=self.observer().population_inventory(delta)
            original={r['deviceId']:r for r in record['baseline_snapshot']['devices']}
            for row in delta.removed_records:
                name=f"cv-ue-g{delta.generation}-{row['podIndex']}"
                pod=inventory['pods'].get(name)
                if pod is not None:
                    expected_uid=original[row['device']['device_id']]['podUid']
                    if pod['metadata'].get('uid')!=expected_uid:
                        raise ContractError('population_retiring_pod_replaced')
                    if inventory['native_absent'].get(row['supi']) is not True:
                        if self.repo.mark_write(delta,name,'deregister_dispatched',pod_uid=expected_uid):
                            self.controller.driver.population_deregister(pod,row['supi'])
                        return None
                    if self.repo.mark_write(delta,name,'delete_dispatched',pod_uid=expected_uid):
                        self.controller.driver.delete_owned_pod(pod)
                    return None
                if inventory['native_absent'].get(row['supi']) is not True:
                    return None
            ids=({r['device']['device_id'] for r in record['births']}|{d.device_id for d in delta.added_devices})-set(delta.removed_device_ids)
            proof=self._snapshot(delta,ids)
            self._same_survivors(record['baseline_snapshot'],proof,{r['device']['device_id'] for r in record['births']}-set(delta.removed_device_ids))
            self.repo.update(delta,committed=True,observed_snapshot=proof)
            return proof
        return None

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
from dataclasses import asdict
from backend.onprem.runtime.sources.capture_timing import capture_phase
from backend.onprem.domain.evidence.registration import (
    RegistrationPopulationState,
    RegistrationBatchEvidence,
    RegistrationEvidence,
    RegistrationEvidenceUnavailable,
    digest,
    fail,
)


class _PopulationRegistrationObservationMixin:
    def observe_population(self, bindings, *, deadline, focused_supi=None):
        """Read the exact profile roster with shared opening/closing NF censuses.

        bindings is a tuple/list of (native Pod name, SUPI), commissioned by the
        caller, not inferred from names/subscriber counts. Missing source scope
        or a changed fence invalidates the frame; per-UE failures remain unknown.
        """
        try:
            if self.registration_profile is None:
                raise EvidenceIntegrityFault('native_ue_registration_profile_required')
            bindings = self._registration_bindings(bindings)
            if {supi for _, supi in bindings} != {supi for supi, _ in self.registration_profile.authorizations}:
                raise EvidenceConflict('population_roster_differs_from_profile')
            if focused_supi is not None and (not self.config.membership_census
                    or focused_supi not in {supi for _, supi in bindings}):
                raise EvidenceConflict('targeted_population_requires_exact_resident_and_membership')
            return self._observe_population(bindings, deadline, focused_supi=focused_supi)
        except RegistrationEvidenceUnavailable:
            raise
        except EvidenceUnavailable:
            fail('native_population_or_source_evidence_unavailable')
        except (KeyError, TypeError, ValueError, AttributeError):
            raise EvidenceIntegrityFault('native_population_projection_malformed')

    def observe_phase_population(self, commission, bindings, *, deadline, physical_absence, source_targets):
        """Cold/partial bootstrap negative proof, not empty HTTP substitution.

        Composition holds the local host gate and closes the physical source
        again after this read. Every absent protocol source needs its own CRI
        proof; every present source must answer its real empty native census.
        Once any UE Pod exists, the normal population reader is required.
        """
        from backend.onprem.domain.evidence.native_census import RuntimeAbsenceReceipt
        proof = physical_absence
        if (type(proof) is not RuntimeAbsenceReceipt or proof.commission_digest != commission.digest
                or not self._physical_current(proof) or not proof.evidence_refs
                or self.config.membership_census is not True
                or (self.config.context, self.config.namespace) != (commission.context, commission.namespace)
                or type(source_targets) is not dict
                or set(source_targets) != {t.logical_id for t in self.config.targets}):
            fail('bootstrap_physical_source_scope_unavailable')
        from backend.onprem.domain.city.startup import deployed_gnb_cells
        expected = {c['name'] for c in commission.compiled['compiledCity']['coreComponents']} | {
            cell['id'] for cell in deployed_gnb_cells(commission.compiled)}
        if (not set(source_targets.values()) <= expected
                or len(set(source_targets.values())) != len(source_targets)
                or type(bindings) not in (tuple, list)
                or any(type(r) not in (tuple, list) or len(r) != 2
                       or any(type(v) is not str or not v for v in r) for r in bindings)):
            raise EvidenceIntegrityFault('bootstrap_physical_source_mapping_invalid')
        bindings = tuple(sorted(tuple(r) for r in bindings))
        if self.registration_profile is None:
            if type(getattr(commission, 'count', None)) is not int or commission.count != 0 or commission.bindings or bindings:
                raise EvidenceIntegrityFault('bootstrap_zero_ue_profile_scope_invalid')
            authorized = set()
        else:
            authorized = {s for s, _ in self.registration_profile.authorizations}
        if (len({n for n, _ in bindings}) != len(bindings) or len({s for _, s in bindings}) != len(bindings)
                or {s for _, s in bindings} != {b.supi for b in commission.bindings}
                or {s for _, s in bindings} != authorized
                or set(proof.absent_resident_pods) != {n for n, _ in bindings}):
            fail('bootstrap_physical_resident_absence_unavailable')
        raw = json.loads(proof.native_json)
        if (raw.get('complete') is not True or raw.get('ownersComplete') is not True
                or raw.get('scope', {}).get('context') != self.config.context
                or raw.get('scope', {}).get('namespace') != self.config.namespace):
            raise EvidenceIntegrityFault('bootstrap_physical_native_scope_invalid')
        absent = {t.logical_id for t in self.config.targets if source_targets[t.logical_id] in proof.absent_targets}
        absent_smfs = tuple(t.pod_name for t in self.config.smfs if t.logical_id in absent)
        actual = tuple(t for t in self.config.targets if t.logical_id not in absent)
        opened = self.transport.pods(deadline=deadline, absent_smfs=absent_smfs)
        namespace_membership = self.transport.membership(opened)
        if (namespace_membership != tuple(sorted((p['name'], p['uid']) for p in raw['pods']))
                or any(n in opened for n, _ in bindings)
                or any(t.pod_name in opened for t in self.config.targets if t.logical_id in absent)):
            raise EvidenceUnavailable('bootstrap_physical_namespace_changed')
        identities, processes, receipts, cuts = {}, {}, [], []
        process_targets = tuple(t for t in actual if t.role != 'smf')
        for target in actual:
            identities[target.logical_id] = self.transport.identity(opened.get(target.pod_name, {}), target)

        def read_process(target):
            started = self.clock()
            process = self.transport.process(target, deadline=deadline)
            return process, started, self.clock()

        def capture_processes(*, closing):
            values = self._bounded_native_reads(process_targets, read_process, deadline)
            for target, (process, started, received) in zip(process_targets, values):
                if closing and process != processes[target.logical_id]:
                    fail('bootstrap_phase_native_incarnation_changed')
                processes[target.logical_id] = process
                receipts.append(self._source_receipt(
                    source='bootstrap-phase-native-process:'+target.role, target_id=target.logical_id,
                    pod_identity=identities[target.logical_id], process_incarnation=process,
                    observed_at=started, received_at=received, body_sha256=digest(dict(process=process))))

        def read_source(target):
            return self.transport.read(target, deadline=deadline, membership=target.role != 'smf')

        capture_processes(closing=False)
        for phase in ('opening', 'closing'):
            cut = {}
            values = self._bounded_native_reads(actual, read_source, deadline)
            for target, (value, _, received) in zip(actual, values):
                if target.role == 'smf':
                    epoch, observed, rows = self._smf(value)
                    if rows:
                        raise EvidenceConflict('bootstrap_present_smf_contexts_nonzero')
                    projection = dict(epoch=epoch, rows=rows)
                else:
                    projection, observed = self._membership(target, value)
                    epoch = projection['BootEpoch']
                    if projection['Members']:
                        raise EvidenceConflict('bootstrap_present_registration_membership_nonzero')
                cut[target.logical_id] = projection
                receipts.append(self._source_receipt(
                    source='bootstrap-phase-native:'+target.role, target_id=target.logical_id,
                    pod_identity=identities[target.logical_id], process_incarnation=epoch,
                    observed_at=observed, received_at=received,
                    body_sha256=digest(value)))
            cuts.append(cut)
        closing = self.transport.pods(deadline=deadline, absent_smfs=absent_smfs)
        if cuts[0] != cuts[1] or self.transport.membership(closing) != namespace_membership:
            fail('bootstrap_phase_native_census_changed')
        for target in actual:
            if self.transport.identity(closing.get(target.pod_name, {}), target) != identities[target.logical_id]:
                fail('bootstrap_phase_native_incarnation_changed')
        capture_processes(closing=True)
        observed = min(proof.observed_at, *(r.observed_at for r in receipts)) if receipts else proof.observed_at
        self._validate_observed_at(observed)
        self.transport.budget(deadline)
        revision = digest(dict(physical=proof.revision, sources=[asdict(r) for r in receipts], bindings=bindings))
        states = tuple(RegistrationPopulationState(supi, 'absent', 'phase-absence:'+revision) for _, supi in bindings)
        return self._population_frame(revision, observed, bindings, (), (), tuple(receipts),
            0, proof.revision, True, (), states, ())

    def _population_ue(self, name, supi, pods, deadline):
        try:
            return self._native(name, supi, pods, deadline,
                require_registered=not self.config.membership_census), None
        except RegistrationEvidenceUnavailable as exc:
            return None, exc.reason
        except EvidenceUnavailable:
            return None, 'native_ue_identity_unavailable'
        except (KeyError, TypeError, ValueError, AttributeError):
            return None, 'native_ue_projection_malformed'

    def _member_key(self, target):
        """Membership capture key: 'amf', 'gnb' (primary) or 'gnb:<logical id>' (additional)."""
        if target.role != 'gnb' or target.logical_id == self.config.gnb.logical_id:
            return target.role
        return 'gnb:' + target.logical_id

    def _serving_gnb(self, projections, supi):
        """(serving gNB target, None), or (primary target, reason) when none/several report the UE."""
        rows = [(t, projections[t.logical_id][supi]) for t in self.config.gnb_targets]
        present = [t for t, (_, error) in rows if error is None]
        if len(present) == 1:
            return present[0], None
        if present:
            return self.config.gnb, 'ran_registration_ambiguous'
        return self.config.gnb, rows[0][1][1]

    def _population_projection(self, target, value, bindings):
        rows = {}
        # Only bounded per-UE missing/noncurrent observations may remain partial.
        # A malformed source or foreign NF scope must invalidate the whole frame.
        unknown = {'amf_registration_missing', 'amf_ue_connection_not_current',
                   'amf_registration_scope_or_projection_incomplete', 'amf_session_projection_missing',
                   'amf_session_projection_invalid', 'ran_registration_missing'}
        for _, supi in bindings:
            try:
                rows[supi] = ((self._amf(value, supi) if target.role == 'amf' else self._ran(value, supi, target)), None)
            except RegistrationEvidenceUnavailable as exc:
                if exc.reason not in unknown:
                    raise
                rows[supi] = (None, exc.reason)
        return rows

    def _resident_pod_state(self, name, supi, pod):
        """Exact desired resident identity, without inventing a running process."""
        if pod is None:
            return None
        try:
            meta, spec = pod['metadata'], pod['spec']
            annotations = meta['annotations']
            containers = [c for c in spec['containers'] if c['name'] == 'ue']
            if (meta['name'] != name or meta['namespace'] != self.config.namespace
                    or type(meta.get('uid')) is not str or not meta['uid']
                    or meta.get('deletionTimestamp') is not None
                    or annotations['cityverse.io/ue-lifecycle-owner'] != 'resident-population'
                    or annotations['cityverse.io/registration-profile-sha256'] != self.registration_profile.digest
                    or json.loads(annotations['cityverse.io/supis']) != [supi]
                    or len(containers) != 1 or containers[0]['image'] != self.registration_control.expected_image(pod, supi)
                    or containers[0]['command'] != self.registration_profile.command() or containers[0].get('args')):
                return None
            phase = pod['status'].get('phase')
            return (meta['uid'], phase, digest(pod.get('status', {})))
        except (EvidenceUnavailable, KeyError, ValueError, TypeError):
            return None

    def _observe_population(self, bindings, deadline, *, roster=None, checkpoints=None, focused_supi=None):
        started_at = self.clock()
        with capture_phase('population.pods.opening'):
            opening = self.transport.pods(deadline=deadline)
        membership = self.transport.membership(opening)
        expected_names = {name for name, _ in (bindings if roster is None else roster)}
        expected_supis = {supi for _, supi in (bindings if roster is None else roster)}
        full_bindings = bindings
        if focused_supi is not None:
            # Keep the full membership universe and SMF counts for shared
            # admission. Only the selected resident gets a native UE probe.
            bindings = tuple(row for row in bindings if row[1] == focused_supi)
        if any(name not in expected_names and pod.get('metadata', {}).get('annotations', {}).get(
                'cityverse.io/ue-lifecycle-owner') == 'resident-population' for name, pod in opening.items()):
            raise EvidenceConflict('resident_population_scope_contains_unbound_pod')
        identities, processes, captures, receipts = {}, {}, {}, []
        membership_captures = {}
        process_targets = tuple(target for target in self.config.targets if target.role != 'smf')
        def read_process(target):
            return self.transport.process(target, deadline=deadline)
        for target in self.config.targets:
            identities[target.logical_id] = self.transport.identity(opening.get(target.pod_name, {}), target)
        with capture_phase('population.processes.opening'):
            opening_processes = tuple(self._bounded_native_reads(process_targets, read_process, deadline)
                                      if self.config.membership_census else map(read_process, process_targets))
        processes.update((target.logical_id, epoch) for target, epoch in zip(process_targets, opening_processes))

        def read_source(target):
            membership = self.config.membership_census and target.role != 'smf'
            if membership and target.role == 'gnb':
                if target.read_container is not None:
                    return self.transport.read_gnb_pair(target, deadline=deadline)
                return self._bounded_native_reads((True, False),
                    lambda member: self.transport.read(target, deadline=deadline, membership=member), deadline)
            member = self.transport.read(target, deadline=deadline, membership=True) if membership else None
            return member, self.transport.read(target, deadline=deadline)

        def read_batch_sources(targets):
            jobs = []
            for target in targets:
                if target.role == 'gnb' and target.read_container is not None:
                    jobs.append((target, None))
                else:
                    if target.role != 'smf':
                        jobs.append((target, True))
                    jobs.append((target, False))

            def read(job):
                target, membership = job
                if membership is None:
                    return self.transport.read_gnb_pair(target, deadline=deadline)
                return self.transport.read(target, deadline=deadline, membership=membership)

            values = self._bounded_native_reads(jobs, read, deadline)
            by_source = {(target.logical_id, membership): value
                         for (target, membership), value in zip(jobs, values)}
            for target in targets:
                logical = target.logical_id
                if (logical, None) in by_source:
                    yield by_source[logical, None]
                else:
                    yield by_source.get((logical, True)), by_source[logical, False]

        natives, reused, probe_bindings = {}, {}, bindings
        for phase in ('opening', 'closing'):
            # All UEs are bracketed by the same NF opening/closing capture, not
            # separate per-UE windows concatenated and labelled one snapshot.
            if phase == 'closing':
                if checkpoints:
                    reused = self._reuse_registration_checkpoints(
                        bindings, checkpoints, opening, captures['opening'], membership_captures['opening'])
                    probe_bindings = tuple(row for row in bindings if row[1] not in reused)
                with capture_phase('population.ue_status.opening'):
                    natives = reused | self._population_native_batch(probe_bindings, opening, deadline)
            values = {}
            phase_membership = {}
            targets = self.config.targets
            with capture_phase('population.sources.' + phase):
                reads = tuple(read_batch_sources(targets) if self.config.membership_census
                              else map(read_source, targets))
            for target, (member, source) in zip(targets, reads):
                if self.config.membership_census and target.role != 'smf':
                    member_value, _, member_received = member
                    member_projection, member_observed = self._membership(target, member_value)
                    if not set(member_projection['Members']) <= expected_supis:
                        raise EvidenceConflict('registration_membership_contains_unbound_ue')
                    phase_membership[self._member_key(target)] = member_projection
                    receipts.append(self._source_receipt(
                        source=member_projection['SchemaVersion'], target_id=target.logical_id,
                        pod_identity=identities[target.logical_id], process_incarnation=member_projection['BootEpoch'],
                        observed_at=member_observed, received_at=member_received,
                        body_sha256=digest(member_value)))
                value, request_at, received_at = source
                observed_at = request_at
                if target.role == 'smf':
                    epoch, observed_at, projection = self._smf(value)
                    if phase == 'closing' and processes[target.logical_id] != epoch:
                        fail('smf_process_restarted_during_census')
                    processes[target.logical_id] = epoch
                else:
                    projection = self._population_projection(target, value, bindings)
                values[target.logical_id] = projection
                self._validate_observed_at(observed_at)
                receipts.append(self._source_receipt(
                    source={'amf': 'free5gc-v4.2.2:registered-ue-context', 'gnb': 'free-ran-ue:api/gnb/info',
                            'smf': 'cityverse.smf-oam/v2:all-contexts'}[target.role],
                    target_id=target.logical_id, pod_identity=identities[target.logical_id],
                    process_incarnation=processes[target.logical_id], observed_at=observed_at,
                    received_at=received_at,
                    body_sha256=digest(value)))
            captures[phase] = values
            membership_captures[phase] = phase_membership
        if captures['opening'] != captures['closing']:
            fail('native_membership_or_projection_changed')
        if membership_captures['opening'] != membership_captures['closing']:
            fail('atomic_registration_membership_changed')
        with capture_phase('population.pods.closing'):
            closing = self.transport.pods(deadline=deadline)
        if membership != self.transport.membership(closing):
            fail('namespace_membership_changed')
        for target in self.config.targets:
            if self.transport.identity(closing.get(target.pod_name, {}), target) != identities[target.logical_id]:
                fail('native_pod_or_container_restarted')
        with capture_phase('population.processes.closing'):
            closing_processes = tuple(self._bounded_native_reads(process_targets, read_process, deadline)
                                      if self.config.membership_census else map(read_process, process_targets))
        for target, epoch in zip(process_targets, closing_processes):
            if epoch != processes[target.logical_id]:
                fail('native_process_restarted')
        with capture_phase('population.ue_status.closing'):
            closing_natives = self._population_native_batch(probe_bindings, closing, deadline)
        for _, supi in probe_bindings:
            if closing_natives[supi] != natives[supi]:
                fail('native_ue_incarnation_or_state_changed')
        with capture_phase('population.pods.final'):
            final = self.transport.pods(deadline=deadline)
        if membership != self.transport.membership(final):
            fail('namespace_membership_changed')
        for target in self.config.targets:
            if self.transport.identity(final.get(target.pod_name, {}), target) != identities[target.logical_id]:
                fail('native_source_changed_at_closing_fence')
        for name, supi in bindings:
            if self.config.membership_census and not (
                    self._resident_pod_state(name, supi, opening.get(name)) ==
                    self._resident_pod_state(name, supi, closing.get(name)) ==
                    self._resident_pod_state(name, supi, final.get(name))):
                fail('resident_pod_lifecycle_changed_during_census')
            native, error = natives[supi]
            if error is None and self.registration_control.identity(final.get(name, {}), supi, expected_name=name) != native[1]:
                fail('native_ue_pod_changed_at_closing_fence')
        self.transport.budget(deadline)
        self._validate_observed_at(started_at)
        for receipt in receipts:
            self._validate_observed_at(receipt.observed_at)
        contexts = [r for target in self.config.smfs for r in captures['closing'][target.logical_id]]
        if len({(r['Supi'], r['PDUSessionID']) for r in contexts}) != len(contexts):
            raise EvidenceIntegrityFault('duplicate_session_across_smf_instances')
        refs = {role: 'sha256:' + digest([asdict(r) for r in receipts if r.target_id in
                {t.logical_id for t in self.config.targets if t.role == role}]) for role in ('amf', 'gnb', 'smf')}
        observed = min(started_at, *(r.observed_at for r in receipts))
        namespace_ref = 'sha256:' + digest(dict(context=self.config.context, namespace=self.config.namespace,
            membership=membership, observed_at=started_at))
        revision = 'sha256:' + digest(dict(config=asdict(self.config), bindings=bindings, natives=natives,
            reusedNativeEvidence={supi: checkpoints[supi][1] for supi in reused},
            namespace=namespace_ref, sources=[asdict(r) for r in receipts]))
        evidence, failures, states = [], [], []
        by_supi = {}
        for row in contexts:
            by_supi.setdefault(row['Supi'], []).append(row)
        for name, supi in bindings:
            native, error = natives[supi]
            amf, amf_error = captures['closing'][self.config.amf.logical_id][supi]
            serving, ran_error = self._serving_gnb(captures['closing'], supi)
            error = error or amf_error or ran_error
            ue_contexts = tuple(by_supi.get(supi, ()))
            count = len(ue_contexts)
            if native is not None and native[0]['registrationState'] != 'registered':
                error = error or 'native_ue_not_registered'
            if self.config.membership_census and error is None and any(
                    supi not in membership_captures['closing'][key]['Members']
                    for key in ('amf', self._member_key(serving))):
                error = 'atomic_membership_registration_conflict'
            if error is None and len(amf['PduSessions'] or []) != count:
                error = 'amf_smf_session_projection_disagrees'
            if error is not None:
                state = 'unknown'
                members = membership_captures['closing']
                if self.config.membership_census:
                    registration_absent = (count == 0 and set(members) == {'amf', *map(self._member_key, self.config.gnb_targets)}
                        and all(m['InflightCount'] == 0 and supi not in m['Members'] for m in members.values())
                        and amf_error == 'amf_registration_missing' and ran_error == 'ran_registration_missing')
                    absent = name not in final and registration_absent
                    if absent:
                        state = 'absent'
                    elif native is not None and native[0]['registrationState'] == 'registering':
                        state = 'pending'
                    else:
                        pod_state = self._resident_pod_state(name, supi, final.get(name))
                        if pod_state is not None and pod_state[1] in {'Pending', 'Failed', 'Succeeded'}:
                            state = 'pending' if pod_state[1] == 'Pending' else 'failed'
                uid = final.get(name, {}).get('metadata', {}).get('uid')
                states.append(RegistrationPopulationState(supi, state,
                    'sha256:' + digest(dict(frame=revision, supi=supi, state=state)), uid,
                    'absent' if self.config.membership_census and registration_absent else 'unknown'))
                if state == 'unknown':
                    failures.append((supi, error))
                continue
            value, identity = native
            proof = self._corroboration(supi, value['incarnation'], observed, True, True, count,
                refs['amf'], refs['gnb'], refs['smf'], self.registration_profile.services(supi))
            reference = 'sha256:' + digest(dict(frame=revision, supi=supi))
            evidence.append(RegistrationEvidence(proof, value, identity, reference, tuple(receipts), len(contexts),
                serving.logical_id, ue_contexts))
            states.append(RegistrationPopulationState(supi, 'registered', reference, identity[1],
                'idle' if amf['CmState'] == 'IDLE' else 'connected'))
        projected_contexts = tuple((target.logical_id, processes[target.logical_id], row)
            for target in self.config.smfs for row in captures['closing'][target.logical_id])
        if roster is not None:
            members = membership_captures['closing']
            ran_members = frozenset().union(*(members[self._member_key(t)]['Members'] for t in self.config.gnb_targets))
            common = frozenset(members['amf']['Members']).intersection(ran_members)
            return RegistrationBatchEvidence(bindings, tuple(states), tuple(evidence), tuple(receipts), common)
        return self._population_frame(revision, observed, full_bindings, tuple(evidence), tuple(failures),
            tuple(receipts), len(contexts), namespace_ref, not failures, projected_contexts, tuple(states),
            tuple(sorted(pod['metadata']['uid'] for pod in final.values() if pod.get('metadata', {}).get(
                'annotations', {}).get('cityverse.io/ue-lifecycle-owner') == 'resident-population')),
            None, focused_supi)
