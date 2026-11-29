"""Fresh bootstrap census contract. No Pod-Ready or subscriber-count shortcuts."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from dataclasses import dataclass, field
import json
import math

from backend.onprem.domain.evidence.registration import RegistrationCorroboration, native_snapshot
from backend.onprem.domain.evidence.registration import validate_resident_fence


def bootstrap_native_facts(native):
    """State plus object incarnations/RVs; transport/watch clocks are not state."""
    from backend.onprem.domain.evidence.native_census import census_facts
    if (type(native.get('pods')) is not list or type(native.get('nodes')) is not list
            or type(native.get('controllers')) is not dict or native.get('ownersComplete') is not True
            or any(type(rows) is not list for rows in native['controllers'].values())):
        raise EvidenceUnavailable('Complete mandatory bootstrap native lists required')
    configmaps = native.get('configmaps')
    if configmaps is None:
        if native.get('configmapsComplete') is True or any(
                source.get('scope') == 'configmaps' for source in native.get('sources', ())):
            raise EvidenceUnavailable('Requested bootstrap ConfigMap list unavailable')
        configmaps = ()  # Explicitly unrequested optional domain, not absence.
    elif type(configmaps) is not list:
        raise EvidenceIntegrityFault('Invalid bootstrap ConfigMap list')
    facts = census_facts(native)
    rows = [*native['pods'], *configmaps]
    rows += [row for values in native.get('controllers', {}).values() for row in values]
    facts['objectVersions'] = sorted((row.get('kind', ''), row.get('namespace') or '',
        row['name'], row['uid'], row.get('resource_version')) for row in rows)
    return facts


def inspect_bootstrap_source_cut(before, after, *, parent, receipt, claim=None, native_readback=None):
    """Close exact facts, allowing only the explicitly identified own write.

    Both inputs are complete captures. No operation-wide/table-wide exclusion
    is used: only the passed claim and exact prepared parent are recognized.
    """
    # The stored opening cut is JSON, while native readers may use tuples.
    # Canonicalize containers, not fields: UID/RV and every fact remain present.
    left, right = (json.loads(json.dumps(value, sort_keys=True, allow_nan=False))
                   for value in (before, after))
    identifier = claim['id'] if claim is not None else None
    if claim is not None:
        actual = right['claims'].get(identifier)
        if claim['operation_id'] != receipt['operationId']:
            raise EvidenceConflict('Bootstrap claim belongs to another operation')
        if actual != claim:
            raise EvidenceUnavailable('Bootstrap closing own claim differs')
        previous = left['claims'].get(identifier)
        if previous is not None and (previous['payload']['request'] != claim['payload']['request']
                or previous['owner_ref'] != claim['owner_ref'] or previous['target_key'] != claim['target_key']):
            raise EvidenceUnavailable('Bootstrap closing changed original claim request')
        if claim['status'] not in {'held', 'dispatch_unknown', 'committed'}:
            raise EvidenceConflict('Bootstrap closing claim is terminal')
        for cut in (left, right):
            cut['claims'].pop(identifier, None)
            cut['effective'].pop(identifier, None)
    for role in left['journals']:
        a, b = left['journals'][role], right['journals'].get(role)
        if b is None:
            raise EvidenceUnavailable('Bootstrap closing writer missing')
        for value in (a, b):
            value.pop('observedAt', None); value.pop('revision', None)
            if identifier is not None:
                value['deployment_claims'] = [r for r in value.get('deployment_claims', []) if r['id'] != identifier]
                table = value.get('tables', {}).get('city_deployment_claims')
                if table is not None:
                    value['tables']['city_deployment_claims'] = [r for r in table if r['id'] != identifier]
        seeds_a = a.get('tables', {}).get('city_population_seed', [])
        seeds_b = b.get('tables', {}).get('city_population_seed', [])
        if len(seeds_a) != len(seeds_b):
            raise EvidenceUnavailable('Bootstrap closing resident seed changed')
        for old, new in zip(seeds_a, seeds_b):
            old_commands, new_commands = old.get('bootstrap_commands', {}), new.get('bootstrap_commands', {})
            if new_commands.get(parent) != receipt:
                raise EvidenceUnavailable('Bootstrap closing prepared parent changed')
            if parent in old_commands:
                new_commands[parent] = old_commands[parent]
            else:
                new_commands.pop(parent, None)
    if native_readback is not None and claim is not None:
        # Exact independent readback already proves the owner chain. Remove
        # only the new controller/owned children absent from the opening cut.
        original_uids = {r['uid'] for r in left['native'].get('pods', [])}
        original_uids.update(r['uid'] for r in (left['native'].get('configmaps') or ()))
        original_uids.update(r['uid'] for rows in left['native'].get('controllers', {}).values() for r in rows)
        allowed = {native_readback.pod_uid, *(r[0] for r in native_readback.native_pods)} - original_uids
        controllers = right['native'].get('controllers', {})
        allowed.update(r['uid'] for rows in controllers.values() for r in rows
            if any(owner.get('uid') in allowed for owner in r.get('owner_references', [])))
        def strip(value):
            if isinstance(value, list):
                return [strip(r) for r in value if not isinstance(r, dict) or r.get('uid') not in allowed]
            if isinstance(value, dict):
                return {k:strip(v) for k,v in value.items()}
            return value
        right['native'] = strip(right['native'])
        right['native']['objectVersions'] = [row for row in right['native'].get('objectVersions', []) if row[3] not in allowed]
    if left != right:
        raise EvidenceUnavailable('Bootstrap native/source/ledger cut changed')


@dataclass(frozen=True)
class BootstrapInfrastructureProgress:
    """One verified new child; an invocation-local resume hint, never authority.

    Native permission always requires the NEXT complete census/current basis.
    There is deliberately no decoder or persistent reconstruction path.
    """
    operation_id: str
    target_id: str
    kind: str
    new_child_id: str
    committed: tuple
    remaining: tuple
    parent_receipt_json: str
    _dispatch_run: object = field(repr=False,compare=False)
    _invocation: object = field(default=None,repr=False,compare=False)

    @staticmethod
    def child_pin(row):
        from backend.onprem.domain.intents.infrastructure import digest
        return (row['id'],row['revision'],row['payload'].get('pod_uid'),
            row['payload']['request']['request_digest'],digest(row))

    @classmethod
    def from_committed_child(cls, *, commission, basis, run_identity, target, kind,
            parent_receipt, new_child, committed, remaining, previous_ids):
        basis.assert_write_current(operation_id=parent_receipt['operationId'],
            commission=commission,run_identity=run_identity)
        if kind not in {'core','ran'} or any(row['owner_kind']!='bootstrap'
                or row['owner_ref']!=commission.execution_digest
                or row['operation_id']!=parent_receipt['operationId'] for row in committed):
            raise EvidenceConflict('Infrastructure child does not belong to this operation')
        if (len({row['id'] for row in committed})!=len(committed) or len(set(remaining))!=len(remaining)
                or set(remaining)&{row['id'] for row in committed}):
            raise EvidenceIntegrityFault('Duplicate or contradictory infrastructure frontier')
        if (new_child['status']!='committed'
                or new_child['id'] in previous_ids or not remaining
                or any(row['status']!='committed' or not row['payload'].get('pod_uid') for row in committed)
                or new_child not in committed):
            raise EvidenceUnavailable('Verified new infrastructure frontier required')
        return cls(parent_receipt['operationId'],target,kind,new_child['id'],
            tuple(cls.child_pin(row) for row in committed),tuple(remaining),
            json.dumps(parent_receipt,sort_keys=True,allow_nan=False),run_identity)

    def bind_invocation(self, invocation):
        from dataclasses import replace
        if invocation is None or self._invocation is not None:
            raise EvidenceConflict('Infrastructure progress invocation already consumed')
        return replace(self,_invocation=invocation)

    def receipt(self):
        from backend.onprem.domain.intents.infrastructure import digest
        return dict(operation_id=self.operation_id,status='children-progress',
            evidence_ref=digest(dict(committed=self.committed,remaining=self.remaining,new=self.new_child_id)))


@dataclass(frozen=True)
class BootstrapTarget:
    target_id: str
    kind: str
    state: str  # absent is an affirmative full-scope absence proof
    evidence_ref: str
    resumable: bool = False
    dependencies: tuple[str, ...] = ()


@dataclass(frozen=True)
class BootstrapUe:
    ue_id: str
    state: str
    serving_gnb_id: str | None
    native_json: str | None
    pod_identity: tuple[str, str, str, int, str, str] | None
    corroboration: RegistrationCorroboration | None
    evidence_ref: str
    registration_absent: bool = False


@dataclass(frozen=True)
class BootstrapInfrastructureEvidence:
    """Closed physical/app/capacity cut, never a protocol absence proof."""
    physical_before: object
    physical_after: object
    capacity_receipt: object
    application_json: str
    resident_bindings: tuple
    native_scope: tuple

    def inspect(self, commission, *, revision, now):
        try:
            return self._inspect(commission, revision=revision, now=now)
        except (KeyError, TypeError, ValueError, AttributeError) as error:
            raise EvidenceIntegrityFault('Invalid restricted infrastructure source evidence') from error

    def _inspect(self, commission, *, revision, now):
        from backend.onprem.domain.evidence.native_census import RuntimeAbsenceReceipt, census_facts
        from backend.onprem.domain.intents.allocation_ports import DeploymentCapacityReceipt
        before, after, capacity = self.physical_before, self.physical_after, self.capacity_receipt
        if (type(before) is not RuntimeAbsenceReceipt or type(after) is not RuntimeAbsenceReceipt
                or type(capacity) is not DeploymentCapacityReceipt
                or type(self.resident_bindings) is not tuple
                or any(type(r) is not tuple or len(r) != 2 or any(type(v) is not str or not v for v in r)
                       for r in self.resident_bindings)
                or len({r[0] for r in self.resident_bindings}) != len(self.resident_bindings)
                or len({r[1] for r in self.resident_bindings}) != len(self.resident_bindings)
                or {r[1] for r in self.resident_bindings} != {b.supi for b in commission.bindings}):
            raise EvidenceIntegrityFault('Typed exact infrastructure provenance required')
        names = {r[0] for r in self.resident_bindings}
        scope_fields = {'context', 'namespace', 'namespaceUid', 'clusterUid', 'networkScope', 'policyManifestDigest'}
        if (type(self.native_scope) is not tuple or len(self.native_scope) != len(scope_fields)
                or any(type(row) is not tuple or len(row) != 2 or any(type(v) is not str or not v for v in row)
                       for row in self.native_scope)
                or {row[0] for row in self.native_scope} != scope_fields):
            raise EvidenceConflict('Commissioned native infrastructure scope required')
        native_scope = dict(self.native_scope)
        if (native_scope['context'], native_scope['namespace']) != (commission.context, commission.namespace):
            raise EvidenceConflict('Infrastructure source scope differs from commission')
        def stable(receipt):
            native = json.loads(receipt.native_json)
            if (type(receipt.runtime_identity) is not tuple or len(receipt.runtime_identity) != 11
                    or not receipt.runtime_identity[0] or type(receipt.runtime_identity[1]) is not int
                    or receipt.runtime_identity[1] <= 0 or type(receipt.runtime_identity[2]) is not int
                    or receipt.runtime_identity[2] <= 0
                    or receipt.commission_digest != commission.digest or not receipt.revision or not receipt.evidence_refs
                    or set(receipt.absent_resident_pods) != names
                    or native.get('scope') != native_scope
                    or any(native.get(k) is not True for k in ('complete', 'ownersComplete', 'hostComplete', 'namespaceComplete'))
                    or any(p['name'] in names for p in native['pods'])
                    or any(p[0] in names for p in receipt.runtime_pods)
                    or any(state not in {'SANDBOX_READY', 'SANDBOX_NOTREADY'}
                        or not any(p['name'] == name and p['uid'] == uid for p in native['pods'])
                        for name, uid, state in receipt.runtime_pods)
                    or not any(n['uid'] == capacity.node_uid and n['name'] == capacity.node_name for n in native['nodes'])
                    or tuple(sorted(receipt.journal_revisions)) != tuple(sorted(capacity.writer_revisions))):
                raise EvidenceUnavailable('Infrastructure physical or journal scope incomplete')
            return (receipt.absent_targets, receipt.absent_resident_pods, receipt.runtime_pods,
                    receipt.journal_revisions, receipt.runtime_identity, census_facts(native))
        before_native,after_native=json.loads(before.native_json),json.loads(after.native_json)
        if (not before_native.get('evidenceRef')
                or after_native.get('continuityFrom')!=before_native['evidenceRef']):
            raise EvidenceUnavailable('Infrastructure physical continuity evidence unavailable')
        if stable(before) != stable(after):
            raise EvidenceUnavailable('Infrastructure physical cut changed')
        app = json.loads(self.application_json)
        if (app.get('complete') is not True or app.get('nativeComplete') is not True
                or app.get('revision') != revision or app.get('namespace') != commission.namespace
                or not app.get('evidenceRef')
                or any(type(app.get(k)) is not int or app[k] != 0 for k in
                    ('activeJobs', 'inflightJobs', 'activeConsumers', 'applicationServers', 'undeclaredWorkloads'))):
            raise EvidenceUnavailable('Infrastructure full application absence unavailable')
        clocks = (before.observed_at, after.observed_at, capacity.observed_at.timestamp(), app.get('observedAt'))
        if (any(type(v) not in (int, float) or not math.isfinite(v) or v > now for v in clocks)
                or not before.observed_at <= after.observed_at):
            raise EvidenceUnavailable('Infrastructure observation clocks differ')
        return min(clocks)


@dataclass(frozen=True)
class BootstrapCensus:
    commission_digest: str
    revision: str
    observed_at: float
    complete: bool
    targets: tuple[BootstrapTarget, ...]
    ues: tuple[BootstrapUe, ...]
    pdu_session_count: int | None
    application_job_count: int | None
    application_server_count: int | None
    undeclared_workload_count: int | None
    census_refs: tuple[str, ...]
    total_smf_contexts: int | None
    infrastructure_evidence: BootstrapInfrastructureEvidence | None = None
    source_cut_json: str | None = None
    runtime_identity: object = None
    city_snapshot: object = None
    city_owner_projection: object = None

    def dependency_targets(self):
        """Validate the complete dependency graph before selecting any work.

        References are target identities, not display order or NF type names.
        A missing/cyclic dependency is unavailable evidence, never an empty
        dependency list or an excuse to create the dependent workload early.
        """
        targets = {t.target_id: t for t in self.targets}
        if len(targets) != len(self.targets):
            raise EvidenceIntegrityFault('Duplicate bootstrap dependency target')
        for target in self.targets:
            deps = target.dependencies
            if (type(deps) is not tuple or any(type(d) is not str or not d for d in deps)
                    or len(set(deps)) != len(deps) or target.target_id in deps
                    or any(d not in targets for d in deps)
                    or target.kind != 'ran' and any(targets[d].kind == 'ran' for d in deps)):
                raise EvidenceIntegrityFault('Bootstrap dependency identities unavailable or invalid')
        visiting, visited = set(), set()
        def visit(name):
            if name in visiting:
                raise EvidenceIntegrityFault('Bootstrap dependency graph contains a cycle')
            if name in visited:
                return
            visiting.add(name)
            for dependency in targets[name].dependencies:
                visit(dependency)
            visiting.remove(name)
            visited.add(name)
        for name in targets:
            visit(name)
        return targets

    def dependencies_ready(self, target_id):
        targets = self.dependency_targets()
        if target_id not in targets:
            raise EvidenceIntegrityFault('Bootstrap dependency target missing')
        remaining = list(targets[target_id].dependencies)
        checked = set()
        while remaining:
            name = remaining.pop()
            if name in checked:
                continue
            checked.add(name)
            if targets[name].state != 'ready':
                return False
            remaining.extend(targets[name].dependencies)
        return True

    @classmethod
    def from_infrastructure(cls, commission, *, revision, physical_before, physical_after,
                            capacity_receipt, application_receipt, resident_bindings, targets, native_scope):
        proof = BootstrapInfrastructureEvidence(physical_before, physical_after, capacity_receipt,
            json.dumps(application_receipt, sort_keys=True, separators=(',', ':'), allow_nan=False), resident_bindings,
            tuple(sorted(native_scope.items())))
        observed = proof.inspect(commission, revision=revision, now=physical_after.observed_at)
        refs = tuple(dict.fromkeys((*physical_before.evidence_refs, *physical_after.evidence_refs,
                                  capacity_receipt.evidence_ref, application_receipt['evidenceRef'])))
        return cls(commission.digest, revision, observed, False, tuple(targets),
            tuple(BootstrapUe(b.ue_id, 'unknown', None, None, None, None,
                'protocol-not-observed:' + b.ue_id) for b in commission.bindings),
            None, 0, 0, 0, refs, None, proof)

    @classmethod
    def from_capture(cls, commission, *, revision, population_frame, application_receipt, targets,
                     capture_complete=False, capture_revision=None, serving_gnb_mapping=None):
        """Project already captured sources without refreshing their clocks.

        Trusted composition supplies renderer-bound target facts. Neither a
        missing UE nor a failed registration read becomes an absence claim.
        This adapter performs no additional reads and grants no execution right.
        """
        frame, app = population_frame, application_receipt
        from backend.onprem.domain.city.startup import deployed_gnb_cells
        deployed_ids = {cell['id'] for cell in deployed_gnb_cells(commission.compiled)}
        if serving_gnb_mapping is not None and (type(serving_gnb_mapping) is not dict
                or not 1 <= len(serving_gnb_mapping) <= len(deployed_ids)
                or len(set(serving_gnb_mapping.values())) != len(serving_gnb_mapping)
                or any(type(alias) is not str or not alias or component not in deployed_ids
                       for alias, component in serving_gnb_mapping.items())):
            raise EvidenceIntegrityFault('Exact commissioned bootstrap gNB source mapping required')
        rows = {}
        classified = {}
        if frame is not None:
            from backend.onprem.domain.evidence.registration import (
                RegistrationPopulationState,
                RegistrationPopulationEvidence,
            )
            if type(frame) is not RegistrationPopulationEvidence:
                raise EvidenceIntegrityFault('Typed bootstrap registration source required')
            for state in frame.states:
                if (type(state) is not RegistrationPopulationState or state.supi in classified
                        or state.state not in {'registered', 'absent', 'pending', 'failed', 'unknown'}
                        or not state.evidence_ref or state.state == 'absent' and state.pod_uid is not None):
                    raise EvidenceIntegrityFault('Invalid registration membership classification')
                classified[state.supi] = state
            for evidence in frame.evidence:
                supi = evidence.native_snapshot.get('supi')
                if supi in rows:
                    raise EvidenceIntegrityFault('Duplicate registration evidence identity')
                rows[supi] = evidence
        ues = []
        for binding in commission.bindings:
            row = rows.get(binding.supi)
            if row is None:
                state = classified.get(binding.supi)
                ues.append(BootstrapUe(binding.ue_id, state.state if state is not None and state.state != 'registered' else 'unknown',
                    None, None, None, None, state.evidence_ref if state is not None else
                    'registration-unavailable:'+binding.ue_id,
                    state is not None and state.connection_state == 'absent'))
            else:
                if classified and classified.get(binding.supi, None) is None:
                    raise EvidenceIntegrityFault('Positive registration omitted from membership classification')
                if classified and (classified[binding.supi].state != 'registered'
                        or classified[binding.supi].pod_uid != row.pod_identity[1]):
                    raise EvidenceIntegrityFault('Positive registration conflicts with membership classification')
                serving_gnb = row.serving_gnb_id
                if serving_gnb_mapping is not None:
                    from backend.onprem.domain.evidence.registration import RegistrationSourceReceipt
                    receipts = [r for r in frame.source_receipts if r.source == 'free-ran-ue:api/gnb/info'
                                and r.target_id == serving_gnb]
                    if (serving_gnb not in serving_gnb_mapping
                            or row.source_receipts != frame.source_receipts or len(receipts) != 2
                            or any(type(r) is not RegistrationSourceReceipt
                                   or r.target_id != serving_gnb or not r.pod_identity or not r.process_incarnation for r in receipts)
                            or receipts[0].pod_identity != receipts[1].pod_identity
                            or receipts[0].process_incarnation != receipts[1].process_incarnation):
                        raise EvidenceIntegrityFault('Fenced bootstrap gNB source identity required')
                    serving_gnb = serving_gnb_mapping[serving_gnb]
                ues.append(BootstrapUe(binding.ue_id, 'registered', serving_gnb,
                    json.dumps(row.native_snapshot, separators=(',', ':'), allow_nan=False),
                    row.pod_identity, row.proof, row.evidence_ref))
        source_clocks = [app.get('observedAt')]
        if frame is not None:
            source_clocks.append(frame.observed_at)
        valid_clocks = all(type(n) in (int, float) and math.isfinite(n) for n in source_clocks)
        complete = (capture_complete is True and capture_revision == revision
            and frame is not None and frame.complete is True and frame.contexts is not None
            and type(frame.total_smf_contexts) is int and frame.total_smf_contexts == len(frame.contexts)
            and {supi for _, supi in frame.bindings} == {b.supi for b in commission.bindings}
            and (set(rows) == {b.supi for b in commission.bindings} if not classified else
                 set(classified) == {b.supi for b in commission.bindings}
                 and all(s.state != 'unknown' and (s.state != 'registered' or s.supi in rows)
                         for s in classified.values()))
            and app.get('complete') is True and app.get('revision') == revision and valid_clocks
            and all(type(t) is BootstrapTarget for t in targets))
        count = frame.total_smf_contexts if frame is not None and frame.contexts is not None else None
        jobs = app.get('activeJobs')
        if any(type(app.get(k)) is not int or app[k] != 0 for k in ('inflightJobs', 'activeConsumers')):
            jobs = None
        refs = [app.get('evidenceRef')]
        if frame is not None:
            refs.extend([frame.namespace_evidence_ref, *[r.evidence_ref for r in frame.evidence]])
            refs.extend(s.evidence_ref for s in classified.values())
        return cls(commission.digest, revision,
            min(source_clocks) if valid_clocks else 0,
            bool(complete), tuple(targets), tuple(ues), count, jobs,
            app.get('applicationServers'), app.get('undeclaredWorkloads'),
            tuple(r for r in refs if isinstance(r, str) and r), count)

    def _inspect_scope(self, commission, *, now):
        if (self.commission_digest != commission.digest or not self.revision
                or not self.census_refs or any(not r for r in self.census_refs)
                or any(type(v) not in (int, float) or not math.isfinite(v)
                       for v in (self.observed_at, now)) or self.observed_at > now):
            raise EvidenceUnavailable('Complete config-pinned bootstrap census unavailable')
        compiled = commission.compiled
        expected = {c['name']: c['kind'] for c in compiled['compiledCity']['coreComponents']}
        from backend.onprem.domain.city.startup import deployed_gnb_cells
        expected.update((cell['id'], 'ran') for cell in deployed_gnb_cells(compiled))
        if (len({t.target_id for t in self.targets}) != len(self.targets)
                or {t.target_id: t.kind for t in self.targets} != expected
                or len({r.ue_id for r in self.ues}) != len(self.ues)
                or {r.ue_id for r in self.ues} != {r.ue_id for r in commission.bindings}
                or any(t.state not in {'ready', 'absent', 'pending', 'failed', 'unknown'}
                       or not t.evidence_ref or type(t.resumable) is not bool
                       or t.resumable and t.state != 'pending' for t in self.targets)):
            raise EvidenceConflict('Bootstrap census scope or target identity differs')
        self.dependency_targets()

    def inspect_infrastructure(self, commission, *, now):
        self._inspect_scope(commission, now=now)
        if (self.complete is not False or type(self.infrastructure_evidence) is not BootstrapInfrastructureEvidence
                or self.pdu_session_count is not None or self.total_smf_contexts is not None
                or any(type(v) is not int or v != 0 for v in (self.application_job_count,
                    self.application_server_count, self.undeclared_workload_count))
                or any(r.state != 'unknown' or not r.evidence_ref or any(v is not None for v in
                    (r.native_json, r.pod_identity, r.corroboration, r.serving_gnb_id)) for r in self.ues)):
            raise EvidenceIntegrityFault('Restricted infrastructure census cannot assert protocol state')
        observed = self.infrastructure_evidence.inspect(commission, revision=self.revision, now=now)
        if self.observed_at != observed:
            raise EvidenceUnavailable('Infrastructure census observation differs from source evidence')
        absent = set(self.infrastructure_evidence.physical_before.absent_targets)
        if (not absent <= {t.target_id for t in self.targets}
                or any(t.state == 'absent' and t.target_id not in absent for t in self.targets)):
            raise EvidenceUnavailable('Infrastructure target absence differs from physical proof')
        return {r.ue_id: 'unknown' for r in self.ues}

    def inspect(self, commission, *, now):
        self._inspect_scope(commission, now=now)
        if self.complete is not True or self.infrastructure_evidence is not None:
            raise EvidenceUnavailable('Full protocol bootstrap census required')
        # Full zero-session, zero-app and exact workload scope are required even at N=0.
        # The all-context SMF inventory includes inactive/pending contexts which
        # a per-SUPI or active-session counter can omit.
        counts = (self.pdu_session_count, self.total_smf_contexts, self.application_job_count,
                  self.application_server_count, self.undeclared_workload_count)
        if any(type(n) is not int or n != 0 for n in counts):
            raise EvidenceUnavailable('Bootstrap zero-session/application/full workload census unavailable or nonzero')
        bindings = {r.ue_id: r for r in commission.bindings}
        from backend.onprem.domain.city.startup import assign_bootstrap_gnbs
        city = commission.city
        assigned = assign_bootstrap_gnbs(city.definition,
            city.profile(city.definition.ues.identity_profile_ref, 'identity'), commission.compiled)
        cut = json.loads(self.source_cut_json) if self.source_cut_json else {}
        claims = {}
        for claim in (cut.get('claims') or {}).values():
            prefix = claim['owner_ref'] + ':ue:'
            if claim['owner_kind'] == 'bootstrap' and claim['operation_id'].startswith(prefix):
                target = claim['operation_id'][len(prefix):]
                if target in claims:
                    raise EvidenceIntegrityFault('Ambiguous resident image census claim')
                claims[target] = claim
        states = {}
        for row in self.ues:
            if row.state not in {'registered', 'absent', 'pending', 'failed', 'unknown'} or not row.evidence_ref:
                raise EvidenceIntegrityFault('Invalid per-UE registration census')
            binding = bindings[row.ue_id]
            if row.state == 'absent':
                if any(v is not None for v in (row.native_json, row.pod_identity, row.corroboration, row.serving_gnb_id)):
                    raise EvidenceIntegrityFault('Contradictory native absence proof')
                states[row.ue_id] = 'absent'
                continue
            if row.state != 'registered':
                states[row.ue_id] = row.state
                continue
            try:
                native = native_snapshot(row.native_json, supi=binding.supi,
                    services=commission.registration.services(binding.supi))
                identity = row.pod_identity
                image = commission.registration.image
                claim = claims.get(row.ue_id)
                if claim is not None:
                    replacement = claim['payload'].get('resident_replacement')
                    if any(r and r.get('ue_image') for r in
                           [*claim['payload'].get('resident_replacement_history', ()), replacement]):
                        if claim['payload']['pod_uid'] != identity[1]:
                            raise EvidenceUnavailable('Resident replacement census changed Pod identity')
                        manifest = cut['effective'][claim['id']]
                        container, = (c for c in manifest['spec']['containers'] if c['name'] == 'ue')
                        image = container['image']
                validate_resident_fence(identity, image=image)
                proof = row.corroboration
                ready = (type(proof) is RegistrationCorroboration
                    and row.serving_gnb_id == assigned[row.ue_id]
                    and proof.readiness(native, now=now)['bootstrapReady'])
            except (KeyError, ValueError, TypeError, EvidenceUnavailable):
                ready = False
            states[row.ue_id] = 'registered' if ready else 'unknown'
        return states


@dataclass(frozen=True)
class BootstrapCurrentBasis:
    """Non-restorable, revocable facts for exactly one operation in one run.

    The record is diagnostic data, not a serialization of this live object.
    Native/source/version validation still runs in the installed write ports.
    """
    operation_id: str
    commission_digest: str
    config_revision: str
    census: BootstrapCensus
    source_cut_digest: str
    _run_identity: object = field(repr=False, compare=False)
    _active: list = field(default_factory=lambda: [True], repr=False, compare=False)
    _current_guard: list = field(default_factory=lambda: [None], repr=False, compare=False)
    reconciliation_claim: str | None = None

    @classmethod
    def create(cls, *, operation_id, commission, census, run_identity, reconciliation_claim=None):
        from backend.onprem.core.struct_digest import digest
        if (type(operation_id) is not str or not operation_id or run_identity is None
                or type(census) is not BootstrapCensus or census.commission_digest != commission.digest
                or reconciliation_claim is not None and (type(reconciliation_claim) is not str or not reconciliation_claim)):
            raise EvidenceConflict('Exact current bootstrap operation facts required')
        census._inspect_scope(commission, now=census.observed_at)
        cut = dict(snapshotRevision=census.revision, evidenceRefs=census.census_refs,
                   sources=census.source_cut_json, runtimeIdentity=census.runtime_identity,
                   reconciliationClaim=reconciliation_claim)
        if census.infrastructure_evidence is not None:
            evidence = census.infrastructure_evidence
            cut.update(nativeBefore=evidence.physical_before.native_json,
                nativeAfter=evidence.physical_after.native_json,
                ledger=evidence.capacity_receipt.writer_revisions,
                capacityEvidence=evidence.capacity_receipt.evidence_ref,
                runtimeIdentity=evidence.physical_after.runtime_identity)
        return cls(operation_id, commission.digest, commission.city.config_revision,
                   census, digest(cut), run_identity, reconciliation_claim=reconciliation_claim)

    def assert_current(self, *, operation_id, commission, run_identity):
        if (not self._active[0] or run_identity is not self._run_identity
                or self.operation_id != operation_id or self.commission_digest != commission.digest
                or self.config_revision != commission.city.config_revision
                or self.census.commission_digest != commission.digest):
            raise EvidenceConflict('Current bootstrap basis operation/run/configuration differs')
        expected = type(self).create(operation_id=operation_id, commission=commission,
            census=self.census, run_identity=run_identity, reconciliation_claim=self.reconciliation_claim)
        if expected.source_cut_digest != self.source_cut_digest:
            raise EvidenceUnavailable('Current bootstrap basis source cut changed')

    def revoke(self):
        self._active[0] = False

    def bind_current_guard(self, guard):
        if not callable(guard) or self._current_guard[0] is not None or not self._active[0]:
            raise EvidenceConflict('Exact current basis repository guard required')
        self._current_guard[0] = guard

    def assert_write_current(self, *, operation_id, commission, run_identity):
        self.assert_current(operation_id=operation_id, commission=commission, run_identity=run_identity)
        guard = self._current_guard[0]
        if not callable(guard) or guard() is not None:
            raise EvidenceUnavailable('Current basis persistence changed or unavailable')

    def to_record(self):
        value = dict(schemaVersion='cityverse.bootstrap-current-basis/v1', operationId=self.operation_id,
            commissionDigest=self.commission_digest, configRevision=self.config_revision,
            snapshotRevision=self.census.revision, evidenceRefs=list(self.census.census_refs),
            observedAt=self.census.observed_at, sourceCutDigest=self.source_cut_digest)
        if self.reconciliation_claim is not None:
            value['reconciliationClaimId'] = self.reconciliation_claim
        return value


@dataclass(frozen=True)
class HistoricalBootstrapDecision:
    """Immutable query-only decision history. Never accepted by write ports."""
    _document: str

    @classmethod
    def create(cls, *, outcome, action, basis_record, observed_at, summary, reason=''):
        value = dict(schemaVersion='cityverse.bootstrap-historical-decision/v1', outcome=outcome,
            action=action, basisRef=basis_record.get('sourceCutDigest') if basis_record else None,
            basis=basis_record, observedAt=observed_at, summary=summary, reason=reason)
        return cls.from_record(value)

    @classmethod
    def from_record(cls, value):
        fields = {'schemaVersion', 'outcome', 'action', 'basisRef', 'basis', 'observedAt', 'summary', 'reason'}
        if (type(value) is not dict or set(value) != fields
                or value['schemaVersion'] != 'cityverse.bootstrap-historical-decision/v1'
                or type(value['outcome']) is not str or type(value['action']) is not dict
                or type(value['summary']) is not dict or type(value['reason']) is not str
                or value['basis'] is not None and type(value['basis']) is not dict
                or value['observedAt'] is not None and (type(value['observedAt']) not in (int, float)
                    or not math.isfinite(value['observedAt']))):
            raise EvidenceConflict('Exact historical bootstrap decision required')
        return cls(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False))

    def to_record(self):
        return json.loads(self._document)
