"""services responsibilities."""

import json
import math
from dataclasses import dataclass, asdict
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.runtime.scenarios.engine import ExecutionDeadlineExceeded


def _source_json(value):
    import msgspec
    return json.dumps(msgspec.to_builtins(value), sort_keys=True, separators=(',', ':'), allow_nan=False)


def _seal_current_snapshot(snapshot, digest, *, collector_reuse=None):
    import msgspec
    from backend.onprem.domain.city.evidence import Evidence
    from backend.onprem.domain.city.observations import CollectionReceipt
    def seal(value):
        if type(value) in (Evidence, CollectionReceipt):
            return msgspec.structs.replace(value, source_cut_digest=digest, valid_until=None)
        if isinstance(value, msgspec.Struct):
            return msgspec.structs.replace(value, **{field: seal(getattr(value, field))
                for field in value.__struct_fields__})
        if isinstance(value, tuple):
            return tuple(seal(item) for item in value)
        return value
    result = seal(snapshot)
    if snapshot.application_census is not None and snapshot.application_census.traffic_runs:
        from backend.onprem.core.struct_digest import digest as fact_digest
        original_sessions = {session.key: fact_digest(session) for session in snapshot.sessions or ()}
        sealed_sessions = {session.key: fact_digest(session) for session in result.sessions or ()}
        application = result.application_census
        runs = tuple(
            msgspec.structs.replace(run, path_proof=msgspec.structs.replace(run.path_proof,
                session_binding_digest=sealed_sessions[run.session_key]))
            if run.path_proof is not None and run.session_key in sealed_sessions
            and run.path_proof.session_binding_digest == original_sessions[run.session_key] else run
            for run in application.traffic_runs
        )
        result = msgspec.structs.replace(result, application_census=msgspec.structs.replace(application,
            traffic_runs=runs))
    if collector_reuse is not None:
        result = _reseal_collector_reuse(snapshot, result, collector_reuse)
    return result


def _reseal_collector_reuse(original, sealed, generated):
    """Rebind only this collector's verified qualifications to its final sessions.

    The witness is private, same-operation object identity, not serialized proof.
    This does not create compatibility or repair an unverified input binding.
    """
    import msgspec
    from backend.onprem.core.struct_digest import digest
    from backend.onprem.domain.city.observations import SessionReuseQualification
    if (type(generated) is not tuple
            or original.reuse_qualifications is not generated
            or len(sealed.reuse_qualifications or ()) != len(generated)):
        raise ActuationBlocked('Collector reuse qualification witness changed')
    seen = set()
    replacements = []
    for row, final_row in zip(generated, sealed.reuse_qualifications or ()):
        if type(row) is not SessionReuseQualification:
            raise ActuationBlocked('Collector reuse qualification type changed')
        key = (row.scenario_run_id, row.scenario_revision, row.demand_id, row.session_key)
        if key in seen:
            raise ActuationBlocked('Duplicate collector reuse qualification')
        seen.add(key)
        before = [s for s in original.sessions or () if s.key == row.session_key]
        after = [s for s in sealed.sessions or () if s.key == row.session_key]
        if (len(before) != 1 or len(after) != 1
                or row.binding_digest != digest(before[0])):
            raise ActuationBlocked('Collector reuse qualification session binding changed')
        replacements.append(msgspec.structs.replace(final_row, binding_digest=digest(after[0])))
    return msgspec.structs.replace(sealed, reuse_qualifications=tuple(replacements))


def _current_source_key(frame, snapshot):
    """Keep raw body hashes and every identity; exclude acquisition clocks only."""
    def structural(value):
        if isinstance(value, dict):
            return {k: structural(v) for k, v in value.items()
                    if k not in {'observed_at', 'received_at', 'expires_at', 'observedAt',
                                 'validUntil', 'evidenceRef', 'evidence_ref', 'evidenceRefs'}}
        if isinstance(value, (list, tuple)):
            return [structural(v) for v in value]
        return value
    import msgspec
    population = asdict(frame)
    # Capture revisions identify acquisitions, not mutable native pool versions.
    population.pop('revision', None)
    population.pop('namespace_evidence_ref', None)
    instance = msgspec.to_builtins(snapshot)
    # This reader's own session/flow projections are not new native authority.
    instance = {k: instance.get(k) for k in ('cityId', 'configRevision', 'snapshotRevision',
        'scope', 'host', 'nfInstances', 'gnbInstances', 'resourceCensus')}
    return _source_json((structural(population), structural(instance)))


def _current_population(frame, now):
    from backend.onprem.domain.evidence.registration import RegistrationPopulationEvidence
    if (type(frame) is not RegistrationPopulationEvidence
            or frame.complete is not True or frame.failures or frame.contexts is None
            or type(frame.total_smf_contexts) is not int
            or frame.total_smf_contexts != len(frame.contexts) or not frame.revision
            or not frame.namespace_evidence_ref or not frame.source_receipts):
        raise ActuationBlocked('Complete current population source required')
    stamps = [frame.observed_at]
    for receipt in frame.source_receipts:
        stamps.extend((receipt.observed_at, receipt.received_at))
        if (not receipt.source or not receipt.target_id or not receipt.pod_identity
                or not receipt.process_incarnation or not receipt.body_sha256):
            raise ActuationBlocked('Current population source identity unavailable')
    for member in frame.evidence:
        stamps.append(member.proof.observed_at)
    if any(type(v) not in (int, float) or not math.isfinite(v) or v > now for v in stamps):
        raise ActuationBlocked('Current population source clock invalid')


class _CurrentSessionRun:
    """Private in-memory operation lifecycle, never a wire authorization."""
    __slots__ = ('identity', 'active', 'deadline', 'clock', 'scope', 'native_scope', 'owner_thread',
                 'domain', 'app_proofs')

    def __init__(self, identity, deadline, clock):
        if type(identity) is not object:
            raise ActuationBlocked('Explicit current capture operation identity required')
        self.identity, self.active = identity, True
        self.deadline, self.clock = deadline, clock
        self.scope = None
        self.native_scope = None
        self.owner_thread = None
        self.domain, self.app_proofs = 'session', ()


@dataclass(frozen=True)
class CurrentSessionCapture:
    """Live closed-source handle. Its JSON projections never restore this handle.

    This conveys read qualification only, never dispatch or mutation authority.
    The operation deadline limits rechecks; it is not written as data expiry.
    """
    snapshot: object
    source_cut_digest: str
    source_cut_json: str
    _check: object
    _snapshot_json: str = ''
    _run: object = None
    scoped_paths: object = None
    resolved_source: object = None

    @classmethod
    def _from_closed_bootstrap_app(cls, snapshot, *, qualification, source_cut_json):
        """Whitelist app/aggregate members after the collector's real closing.

        This private mode grants no session/path/profile read qualification.
        A wire snapshot or dictionary alone cannot enter it.
        """
        import hashlib, threading, msgspec
        from backend.onprem.runtime.scenarios.traffic_absence import _CurrentApplicationCapture
        from backend.onprem.domain.city.observations import CitySnapshot
        if (type(qualification) is not _CurrentApplicationCapture
                or qualification.closing_check is None or qualification.minted
                or type(snapshot) is not CitySnapshot or snapshot.collection_issues
                or snapshot.evidence.completeness != 'complete'):
            raise ActuationBlocked('Closed bootstrap application source witness required')
        receipt=json.loads(qualification.receipt_json) if qualification.receipt_json else None
        qualification.assert_receipt(receipt)
        qualification.closing_check()
        app=snapshot.application_census
        rows=[r for r in snapshot.collection_receipts if r.source=='native-application-census']
        public_fields=('schemaVersion','complete','nativeComplete','namespace','revision',
            'observedAt','expiresAt','evidenceRef','activeJobs','inflightJobs','activeConsumers',
            'applicationServers','undeclaredWorkloads','members','nativeReceipts','journalRevision','reasons')
        if (app is None or app.instances != () or app.endpoints != () or app.traffic_runs != ()
                or (snapshot.city_id,snapshot.config_revision,snapshot.scope)!=qualification.city_scope
                or snapshot.snapshot_revision!=receipt['revision']
                or len(rows)!=1 or rows[0].source_revision!=receipt['revision']
                or rows[0].evidence_refs!=(receipt['evidenceRef'],)
                or json.loads(rows[0].payload_json)!={k:receipt[k] for k in public_fields if k in receipt}
                or app.evidence.evidence_refs!=(receipt['evidenceRef'],)
                or app.evidence.revision!=snapshot.snapshot_revision):
            raise ActuationBlocked('Bootstrap application sealed member differs')
        raw=_source_json(dict(source=json.loads(source_cut_json),application=receipt))
        digest='sha256:'+hashlib.sha256(raw.encode()).hexdigest()
        def seal(proof):return msgspec.structs.replace(proof,valid_until=None,source_cut_digest=digest)
        app_proof,aggregate,app_receipt=seal(app.evidence),seal(snapshot.evidence),seal(rows[0])
        sealed=msgspec.structs.replace(snapshot,evidence=aggregate,
            application_census=msgspec.structs.replace(app,evidence=app_proof),
            collection_receipts=tuple(app_receipt if r is rows[0] else r for r in snapshot.collection_receipts))
        run=_CurrentSessionRun(qualification.run_identity,qualification.deadline.timestamp(),qualification.reader.clock)
        run.owner_thread,run.domain,run.app_proofs=threading.get_ident(),'bootstrap-app',(app_proof,aggregate)
        qualification.minted=True
        def check():
            qualification.assert_receipt(receipt)
            qualification.closing_check()
        return cls(sealed,digest,raw,check,_source_json(sealed),run)

    def bind_operation_scope(self, stack):
        """Keep the real collector execution scope until same-thread closure."""
        from contextlib import ExitStack
        import threading
        self.assert_current(run_identity=self._run.identity)
        if self._run.domain != 'session' or type(stack) is not ExitStack or self._run.native_scope is not None:
            raise ActuationBlocked('Exact current operation scope required')
        self._run.native_scope = stack
        self._run.owner_thread = threading.get_ident()

    @classmethod
    def _begin(cls, reader, revision, deadline, frame, snapshot, closing_reader, run_identity):
        from backend.onprem.domain.city.observations import CitySnapshot
        city = reader.commission.city
        expected = (city.definition.city_id, city.config_revision, revision, 'city')
        if (type(snapshot) is not CitySnapshot
                or (snapshot.city_id, snapshot.config_revision, snapshot.snapshot_revision, snapshot.scope) != expected
                or snapshot.evidence.completeness != 'complete'
                or snapshot.evidence.revision != revision or snapshot.evidence.scope != 'city'
                or snapshot.evidence.observed_at.tzinfo is None
                or snapshot.evidence.observed_at.timestamp() > reader.clock()
                or not snapshot.evidence.source or not snapshot.evidence.evidence_refs
                or deadline.tzinfo is None or deadline.timestamp() <= reader.clock()):
            raise ActuationBlocked('Exact current city source and operation deadline required')
        _current_population(frame, reader.clock())
        expected_bindings = {b.supi for b in reader.commission.bindings}
        if ({supi for _, supi in frame.bindings} != expected_bindings
                or len(frame.bindings) != len(expected_bindings)
                or len({m.proof.supi for m in frame.evidence}) != len(frame.evidence)):
            raise ActuationBlocked('Exact current resident population required')
        opening_key = _current_source_key(frame, snapshot)

        def check(native_recheck=None):
            if reader.clock() >= deadline.timestamp():
                raise ExecutionDeadlineExceeded()
            from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
            with deadline_scope(NativeDeadline.at(deadline.timestamp(), clock=reader.clock)):
                if native_recheck is not None:
                    native_recheck()
                final_frame, final_snapshot = closing_reader()
                _current_population(final_frame, reader.clock())
                if (type(final_snapshot) is not CitySnapshot
                        or _current_source_key(final_frame, final_snapshot) != opening_key):
                    raise ActuationBlocked('Current population or city source changed during capture')
            if reader.clock() >= deadline.timestamp():
                raise ExecutionDeadlineExceeded()

        return cls(None, '', _source_json(dict(population=asdict(frame), snapshot=snapshot)),
                   check, _run=_CurrentSessionRun(run_identity, deadline.timestamp(), reader.clock))

    def _finish(self, snapshot, native_cuts, native_recheck, scoped_paths, resolved_source):
        import hashlib
        self._check()
        raw = _source_json(dict(opening=json.loads(self.source_cut_json), native=native_cuts))
        digest = 'sha256:' + hashlib.sha256(raw.encode()).hexdigest()
        result = _seal_current_snapshot(snapshot, digest)
        def check():
            self._check(native_recheck)
        return CurrentSessionCapture(result, digest, raw, check, _source_json(result),
                                     self._run, scoped_paths, resolved_source)

    def with_snapshot(self, snapshot, *, run_identity, closing_check=None, collector_reuse=None):
        """Seal an actual same-operation consumer projection, not arbitrary JSON.

        Called only by the commissioned collector/flow adapters after their
        native source fences. It does not create or extend the run lifecycle.
        """
        import hashlib
        from backend.onprem.domain.city.observations import CitySnapshot
        self.assert_current(run_identity=run_identity)
        if self._run.domain != 'session':
            raise ActuationBlocked('Bootstrap application scope cannot qualify session projections')
        if (type(snapshot) is not CitySnapshot or snapshot.evidence.completeness != 'complete'
                or snapshot.collection_issues
                or (snapshot.city_id, snapshot.config_revision, snapshot.snapshot_revision, snapshot.scope)
                != (self.snapshot.city_id, self.snapshot.config_revision, self.snapshot.snapshot_revision, 'city')):
            raise ActuationBlocked('Complete same-operation current consumer snapshot required')
        raw = _source_json(dict(parentCut=json.loads(self.source_cut_json), consumer=snapshot))
        digest = 'sha256:' + hashlib.sha256(raw.encode()).hexdigest()
        result = _seal_current_snapshot(snapshot, digest, collector_reuse=collector_reuse)
        def check():
            self._check()
            if closing_check is not None:
                closing_check()
        return CurrentSessionCapture(result, digest, raw, check, _source_json(result),
                                     self._run, self.scoped_paths, self.resolved_source)

    def assert_current(self, *, run_identity):
        import hashlib
        if (self.snapshot is None or not self.source_cut_digest
                or self.source_cut_digest != 'sha256:' + hashlib.sha256(self.source_cut_json.encode()).hexdigest()
                or _source_json(self.snapshot) != self._snapshot_json):
            raise ActuationBlocked('Closed current session capture required')
        self._assert_live(run_identity=run_identity)

    def _assert_live(self, *, run_identity):
        if (type(self._run) is not _CurrentSessionRun or not self._run.active
                or run_identity is not self._run.identity):
            raise ActuationBlocked('Current session capture operation is no longer active')
        self._assert_operation_thread()
        if self._run.clock() >= self._run.deadline:
            self.revoke()
            raise ExecutionDeadlineExceeded()

    def _assert_operation_thread(self):
        import threading
        if self._run.owner_thread is not None and self._run.owner_thread != threading.get_ident():
            raise ActuationBlocked('Current native operation cannot move across worker threads')

    def contains_proof(self, proof):
        """Only proofs actually sealed in this operation's immutable snapshot."""
        import msgspec
        from backend.onprem.domain.city.evidence import Evidence
        if type(self._run) is _CurrentSessionRun and self._run.domain=='bootstrap-app':
            return proof in self._run.app_proofs
        def contains(value):
            if type(value) is Evidence:
                return value == proof
            if isinstance(value, msgspec.Struct):
                return any(contains(getattr(value, name)) for name in value.__struct_fields__)
            if isinstance(value, tuple):
                return any(contains(item) for item in value)
            return False
        return contains(self.snapshot)

    def close(self, *, run_identity):
        """One terminal native closure, then revoke even when the source drifts."""
        if type(self._run) is not _CurrentSessionRun or run_identity is not self._run.identity:
            raise ActuationBlocked('Current session capture operation differs')
        self._assert_operation_thread()
        try:
            self.assert_current(run_identity=run_identity)
            self._check()
        finally:
            self.revoke()

    def revoke(self):
        if type(self._run) is _CurrentSessionRun:
            self._assert_operation_thread()
            self._run.active = False
            stack, self._run.native_scope = self._run.native_scope, None
            if stack is not None:
                stack.close()

    def __enter__(self):
        self.assert_current(run_identity=self._run.identity)
        if self._run.scope is not None:
            raise ActuationBlocked('Current capture scope already entered')
        from backend.onprem.domain.city.evidence import current_capture_scope
        self._run.scope = current_capture_scope(self, run_identity=self._run.identity)
        self._run.scope.__enter__()
        return self

    def __exit__(self, kind, error, traceback):
        try:
            if kind is None and self._run.active:
                self.close(run_identity=self._run.identity)
            else:
                self.revoke()
        finally:
            scope, self._run.scope = self._run.scope, None
            if scope is not None:
                scope.__exit__(kind, error, traceback)
