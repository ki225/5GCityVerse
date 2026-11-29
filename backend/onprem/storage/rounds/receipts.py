"""Batch receipt sessions: control projection, ownership checks and archived raw/report evidence in one transaction."""
from __future__ import annotations

import json
import math
import re
from copy import deepcopy
from threading import Lock

from backend.onprem.domain.evidence.decoding import decode_checked_report
from backend.onprem.domain.evidence.decoding import decode_control
from backend.onprem.domain.evidence.batch import (
    _ExpectedControlBinding,
    binding,
    CONTROL_ACTION_FIELDS,
    CONTROL_FIELDS,
    DETACHED_RESERVATION_JSON_MAX,
)
from backend.onprem.core.json_codec import canonical_json as encoded, text_sha256 as digest
from backend.onprem.core.json_codec import decode_full
from backend.onprem.core.json_codec import parser_policy
from backend.onprem.core.json_codec import same_persisted
from backend.onprem.storage.rounds.store import ReceiptSQL, RoundSQL


class BatchControlProjection:
    """One parsed source keyed by exact fresh bytes and parser policy.

    No authority or native observations are cached. Reference bindings are read
    again in the caller's transaction; returned objects never alias this source.
    """

    def __init__(self):
        self._lock = Lock()
        self._raw = self._entry = None
        self._parser_policy = None

    def read(self, db, raw, *, ownership_only=False, current_only=False):
        with self._lock:
            policy = parser_policy()
            if raw != self._raw or policy != self._parser_policy:
                snapshot = decode_control(raw, root_fields=CONTROL_FIELDS, action_fields=CONTROL_ACTION_FIELDS)
                if (not isinstance(snapshot, dict) or not isinstance(snapshot.get('actions', []), list)
                        or not isinstance(snapshot.get('perUe', []), list)
                        or any(not isinstance(a, dict) for a in snapshot.get('actions', []))
                        or any(not isinstance(r, dict) for r in snapshot.get('perUe', []))):
                    raise ValueError('Malformed batch control source')
                source = {k: snapshot[k] for k in CONTROL_FIELDS if k in snapshot}
                source['perUe'] = [{k: r[k] for k in ('supi', 'scenario', 'slice', 'podUid') if k in r}
                                   for r in snapshot.get('perUe', [])]
                source['actions'] = [{k: a[k] for k in CONTROL_ACTION_FIELDS if k in a}
                                     for a in snapshot.get('actions', [])]
                expected = []
                for action in snapshot.get('actions', []):
                    diagnostics = action.get('workerDiagnostics')
                    is_dict = isinstance(diagnostics, dict)
                    expected_binding = binding_error = reservation_error = None
                    if is_dict and 'rawRecords' not in diagnostics:
                        try:
                            expected_binding = binding(snapshot, action)
                        except (KeyError, TypeError, ValueError) as error:
                            binding_error = (type(error), error.args)
                    mode, reservation = action.get('executionMode'), action.get('detachedReservation')
                    valid = mode is None and reservation is None
                    if not valid and mode == 'detached-shard-v1' and isinstance(reservation, dict):
                        try:
                            valid = len(encoded(reservation).encode()) <= DETACHED_RESERVATION_JSON_MAX
                        except (KeyError, TypeError, ValueError) as error:
                            reservation_error = (type(error), error.args)
                    expected.append(_ExpectedControlBinding(action.get('id'), is_dict,
                        is_dict and 'rawRecordsRef' in diagnostics,
                        is_dict and 'rawRecords' in diagnostics,
                        deepcopy(diagnostics.get('rawRecordsRef')) if is_dict else None,
                        expected_binding, valid, binding_error, reservation_error))
                # This private entry contains only pure derivations. Publishing
                # it never grants authority; every read validates fresh DB rows.
                entry = (source, tuple(expected))
                if parser_policy() == policy:
                    self._raw, self._entry, self._parser_policy = raw, entry, policy
            else:
                entry = self._entry
            source, expected = entry
        require_coverage(db, source, projected=current_only)
        if parser_policy() != policy:
            json.loads(raw)  # Validate changed policy without publishing a wrong cache key.
        # Keep this entry's immutable lifetime while another thread replaces
        # the one cache slot. No returned object ever aliases its nested tree.
        identifiers = [a['id'] for a in source['actions'] if a.get('kind') == 'traffic_window']
        rows = ReceiptSQL.control_rows(db, source['roundId'], identifiers)
        owned = set(rows)
        matches = [item for item in expected if item.action_id in owned]
        if len(matches) != len(owned) or {item.action_id for item in matches} != owned:
            raise ValueError('Immutable batch receipt action missing or duplicated')
        if any(not item.diagnostics_dict for item in matches):
            raise ValueError('Immutable batch diagnostics missing')
        for item in expected:
            row = rows.get(item.action_id)
            if row is None and not item.has_reference:
                continue
            if (row is None or not item.diagnostics_dict or item.inline
                    or not isinstance(row[1], str) or re.fullmatch(r'[0-9a-f]{64}', row[1]) is None):
                raise ValueError('Invalid immutable batch control reference/binding')
            if item.binding_error:
                error_type, args = item.binding_error
                raise error_type(*args)
            if (item.binding is None or row[0] != item.binding
                    or item.reference != {'schema': 'cityverse.batch-raw/v1', 'sha256': row[1]}):
                raise ValueError('Invalid immutable batch control reference/binding')
            if item.reservation_error:
                error_type, args = item.reservation_error
                raise error_type(*args)
            if not item.reservation_valid:
                raise ValueError('Invalid detached batch control reservation')
        result = {'controlOnly': True, **source}
        if ownership_only:
            result = {k: result[k] for k in ('controlOnly', *CONTROL_FIELDS, 'perUe') if k in result}
        if parser_policy() != policy:
            json.loads(raw)
        return deepcopy(result)

def receipt(db, snapshot, action):
    row=ReceiptSQL.raw_record(db, (snapshot['roundId'],action['id'])).fetchone()
    if not row or row[0]!=binding(snapshot,action) or digest(row[2])!=row[1]:
        raise ValueError('Missing/corrupt or mismatched immutable batch receipt')
    return row

def require_coverage(db, snapshot, *, projected=False):
    """Fresh ownership checks, including the parsed-source cache-hit path."""
    validate_index(db, snapshot)
    ids = [a.get('id') for a in snapshot.get('actions', ())]
    authority = ids
    if projected and RoundSQL.round_table_exists(db).fetchone():
        # live_state omits earlier CLOSED windows that can still be owned in
        # the compact main journal until the next archive boundary. Inspect
        # compact IDs only, inside this same caller-owned read transaction.
        row = RoundSQL.latest_generation(db).fetchone()
        if row is None:
            # First startup has no owner; an idle projection must not hide any
            # unarchived immutable owner in this same coherent read transaction.
            if (snapshot['roundId'] is not None or snapshot.get('generation') is not None
                    or snapshot.get('stage') != 'idle' or ids or snapshot.get('perUe')
                    or snapshot.get('devices') or snapshot.get('perSession')
                    or snapshot.get('fleetLease') is not None):
                raise ValueError('Empty ledger projection claims immutable batch ownership')
            for table in ('batch_raw_receipts', 'canonical_batch_reports'):
                if RoundSQL.table_exists(db, (table,)).fetchone():
                    current = ReceiptSQL.current_archive_clause(db, table)
                    if ReceiptSQL.current_receipts_exist(db, table).fetchone():
                        raise ValueError('Empty ledger contains unclaimed current immutable receipts')
            return set()
        if row != (snapshot['roundId'],snapshot.get('generation')):
            raise ValueError('Current immutable batch ownership generation changed')
        authority = [r[0] for r in RoundSQL.action_ids(db, (snapshot['roundId'],))]
        if not set(ids) <= set(authority):
            raise ValueError('Current immutable batch projection contains foreign action')
        validate_index(db, {'roundId':snapshot['roundId'],'actions':[{'id':a} for a in authority]})
    current = ReceiptSQL.current_archive_clause(db, 'batch_raw_receipts')
    marks = ','.join('?' for _ in authority)
    # SQL coverage proves that no unarchived immutable owner is hidden, while
    # Python only receives the bounded current-action subset.
    missing = ReceiptSQL.has_unowned_raw(db, (snapshot['roundId'], *authority), ).fetchone()
    if missing:
        raise ValueError('Immutable batch receipt action missing or duplicated')
    owned = {row[0] for row in ReceiptSQL.owned_raw_ids(db, (snapshot['roundId'], *authority), )} if authority else set()
    if len([a for a in authority if a in owned]) != len(owned):
        raise ValueError('Immutable batch receipt action missing or duplicated')
    return owned

def require_actions(db, snapshot):
    owned = require_coverage(db, snapshot)
    actions = [a for a in snapshot.get('actions',[]) if a.get('id') in owned]
    if len(actions)!=len(owned) or {a['id'] for a in actions}!=owned:
        raise ValueError('Immutable batch receipt action missing or duplicated')
    if any(not isinstance(a.get('workerDiagnostics'),dict) for a in actions):
        raise ValueError('Immutable batch diagnostics missing')

def control_projection(db, snapshot):
    """Ownership/workload control only; NOT hydrated evidence or policy input.

    Validate references and binding metadata without reading raw_json. Actual
    raw bytes are still hash-verified by every public hydration/acceptance path.
    """
    require_actions(db, snapshot)
    ids = [a.get('id') for a in snapshot.get('actions', ())]
    rows = {a: (b, h) for a, b, h in ReceiptSQL.current_raw_hashes(db, (snapshot['roundId'], *ids), )} if ids else {}
    for action in snapshot.get('actions', []):
        diagnostics = action.get('workerDiagnostics')
        reference = diagnostics.get('rawRecordsRef') if isinstance(diagnostics, dict) else None
        row = rows.get(action.get('id'))
        if row is None and not (isinstance(diagnostics, dict) and 'rawRecordsRef' in diagnostics):
            continue  # Actions without a raw record reference carry no archived evidence.
        if (row is None or not isinstance(diagnostics, dict)
                or 'rawRecords' in diagnostics
                or not isinstance(row[1], str) or re.fullmatch(r'[0-9a-f]{64}', row[1]) is None
                or row[0] != binding(snapshot, action)
                or reference != {'schema': 'cityverse.batch-raw/v1', 'sha256': row[1]}):
            raise ValueError('Invalid immutable batch control reference/binding')
        mode, reservation = action.get('executionMode'), action.get('detachedReservation')
        if mode is not None or reservation is not None:
            if (mode != 'detached-shard-v1' or not isinstance(reservation, dict)
                    or len(encoded(reservation).encode()) > DETACHED_RESERVATION_JSON_MAX):
                raise ValueError('Invalid detached batch control reservation')
    return {'controlOnly': True, **{k: snapshot[k] for k in CONTROL_FIELDS if k in snapshot},
            'perUe': [{k: r[k] for k in ('supi', 'scenario', 'slice', 'podUid') if k in r}
                      for r in snapshot.get('perUe', [])],
            'actions': [{k: a[k] for k in CONTROL_ACTION_FIELDS if k in a}
                        for a in snapshot.get('actions', [])]}

def hydrate(db, snapshot, *, copy_snapshot=True, report_repository=None):
    """Verify raw receipts; consume an explicitly owned tree when requested.

    The default keeps caller-owned snapshots independent. A repository read
    directly decoded from SQLite may hydrate that new local tree in place.
    Reference, binding and raw hash checks are identical in either mode.
    """
    require_actions(db,snapshot)
    result=deepcopy(snapshot) if copy_snapshot else snapshot
    for action in result.get('actions',[]):
        diagnostics=action.get('workerDiagnostics')
        if not isinstance(diagnostics,dict) or 'rawRecordsRef' not in diagnostics:
            if isinstance(diagnostics,dict) and ReceiptSQL.raw_exists(db, (result['roundId'],action['id'])).fetchone():
                raise ValueError('Immutable batch reference missing')
            continue
        if 'rawRecords' in diagnostics:
            raise ValueError('Ambiguous inline/referenced batch receipt')
        row=receipt(db,result,action)
        if diagnostics.pop('rawRecordsRef') != {'schema':'cityverse.batch-raw/v1','sha256':row[1]}:
            raise ValueError('Invalid immutable batch receipt reference')
        diagnostics['rawRecords']=json.loads(row[2])

    if report_repository is None:
        # This repository never escapes this call. Transfer its fresh reports
        # instead of copying them; rawRecords were independently decoded above.
        return RoundReceiptSession(db).hydrate(result, copy_snapshot=False, consume_payloads=True)
    return report_repository.hydrate(result, copy_snapshot=False)

def compact(db, snapshot, *, copy_snapshot=True, report_repository=None, accept_hydrated_reports=False, raw_ids=None):
    """Validate raw receipts, optionally consuming a private, newly decoded tree.

    The default keeps caller-owned snapshots independent. Opting out of the
    copy is only safe for a disposable local tree: a later validation failure
    may leave earlier actions compacted. The caller retains its transaction
    rollback boundary; receipt, binding and raw hash checks remain identical.
    """
    require_actions(db,snapshot)
    result=deepcopy(snapshot) if copy_snapshot else snapshot
    for action in result.get('actions',[]):
        if raw_ids is not None and action.get('id') not in raw_ids:
            continue
        diagnostics=action.get('workerDiagnostics')
        if not isinstance(diagnostics,dict): continue
        if 'rawRecordsRef' in diagnostics:
            # Internal references are validated even on metadata-only updates.
            row=receipt(db,result,action)
            if diagnostics['rawRecordsRef']!={'schema':'cityverse.batch-raw/v1','sha256':row[1]} or 'rawRecords' in diagnostics:
                raise ValueError('Invalid immutable batch reference')
            continue
        existing=ReceiptSQL.raw_exists(db, (result['roundId'],action['id'])).fetchone()
        if existing:
            row=receipt(db,result,action)
            if digest(encoded(diagnostics.get('rawRecords')))!=row[1]:
                raise ValueError('Immutable batch raw evidence changed')
            diagnostics.pop('rawRecords')
            diagnostics['rawRecordsRef']={'schema':'cityverse.batch-raw/v1','sha256':row[1]}

    return (report_repository or RoundReceiptSession(db)).normalize(
        result, accept_hydrated=accept_hydrated_reports)


def validate_index(db, snapshot):
    if not ReceiptSQL.archive_installed(db):
        return
    if not ReceiptSQL.archive_has_records(db, (snapshot['roundId'],)).fetchone():
        return  # Rounds with no transferred owner need no archive validation.
    # Historical integrity is validated at transfer/explicit offline repair.
    # Indexed archival owners and their original action bytes are immutable.
    # Never hydrate or enumerate the history on a current-state read.
    triggers = {r[0] for r in ReceiptSQL.archive_triggers(db)}
    if not {'batch_archive_immutable_update','batch_archive_immutable_delete','batch_archive_immutable_insert',
            'batch_archive_index_immutable_update','batch_archive_index_immutable_delete',
            'batch_archive_raw_immutable_update','batch_archive_raw_immutable_delete',
            'batch_archive_reports_immutable_update','batch_archive_reports_immutable_delete'} <= triggers:
        raise ValueError('Immutable batch archive schema incomplete')
    ids = [a.get('id') for a in snapshot.get('actions', ())]
    if ids and ReceiptSQL.archived_ids_exist(db, (snapshot['roundId'], *ids), ).fetchone():
        raise ValueError('Archived immutable batch action duplicated in current ownership')

def transfer(db, snapshot, action):
    """Called in the same writer transaction that prunes this CLOSED action."""


    ReceiptSQL.install_archive(db)
    raw = ReceiptSQL.raw_record(db, (snapshot['roundId'], action['id'])).fetchone()
    if raw is None:
        if (action.get('workerDiagnostics') or {}).get('rawRecordsRef'):
            raise ValueError('Archived batch raw receipt missing')
        return False  # A non-batch sampler has no immutable raw ownership.
    if (action.get('kind') != 'traffic_window' or action.get('mode') != 'batch'
            or action.get('accepted') is not True or action.get('cleanupVerified') is not True
            or raw[0] != binding(snapshot, action) or digest(raw[2]) != raw[1]
            or action.get('workerDiagnostics', {}).get('rawRecordsRef') != {'schema':'cityverse.batch-raw/v1','sha256':raw[1]}
            or 'rawRecords' in action.get('workerDiagnostics', {})):
        raise ValueError('Unverified immutable batch archive transfer')
    canonical = ReceiptSQL.report_record(db, (snapshot['roundId'], action['id'])).fetchone()
    sha = None
    if canonical:
        repo = RoundReceiptSession(db)
        if canonical[0] != raw[0] or action.get('reportsRef') != repo._reference(canonical[1]) or 'reports' in action:
            raise ValueError('Archived canonical report binding/reference mismatch')
        repo._payload(action, canonical)  # Original full payload hash and shape.
        sha = canonical[1]
    elif action.get('reportsRef') is not None:
        raise ValueError('Archived canonical report missing')
    archived = ReceiptSQL.archived_window(db, (snapshot['roundId'], action['id'])).fetchone()
    if archived is None or not same_persisted(json.loads(archived[0]), action):
        raise ValueError('Archived batch action bytes differ from owner transfer')
    values = (snapshot['roundId'], action['id'], raw[0], raw[1], sha)
    previous = ReceiptSQL.archived_index_record(db, values[:2]).fetchone()
    if previous is not None and previous != values:
        raise ValueError('Archived batch index cannot change')
    ReceiptSQL.insert_archive_index(db, values)
    return True



SCHEMA = 'cityverse.batch-reports/v1'

class RoundReceiptSession:
    """One transaction's fresh rows and decoded lists; never authority cache."""

    def __init__(self, db, *, consumed_ids=None, action_ids=None):
        self.db = db
        self.action_ids = None if action_ids is None else tuple(sorted(set(action_ids)))
        self.consumed_ids = None if consumed_ids is None else frozenset(consumed_ids)
        self._round = None
        self._rows = None
        self._decoded = {}
        self._nonfinite = {}
        self._policy = parser_policy()
        self._trusted = {}
        self._strict_json = False

    @staticmethod
    def _reference(sha):
        return {'schema': SCHEMA, 'sha256': sha}

    def _load(self, snapshot):

        validate_index(self.db, snapshot)
        current = ReceiptSQL.current_archive_clause(self.db, 'canonical_batch_reports')
        identifiers = tuple(a.get('id') for a in snapshot.get('actions', ()))
        marks = ','.join('?' for _ in identifiers)
        owner = snapshot['roundId']
        policy = parser_policy()
        if self._rows is None or owner != self._round or policy != self._policy:
            self._round, self._policy = owner, policy
            self._decoded = {}
            self._nonfinite = {}
            present = ReceiptSQL.reports_table_exists(self.db).fetchone()
            if not present:
                rows = []
            elif self.action_ids is not None:
                wanted = self.action_ids
                rows = list(ReceiptSQL.selected_report_records(self.db, (owner, *wanted), )) if wanted else []
            elif self.consumed_ids is None:
                if ReceiptSQL.has_unowned_reports(self.db, (owner, *identifiers), ).fetchone():
                    raise ValueError('Immutable canonical report action missing or duplicated')
                rows = list(ReceiptSQL.owned_report_records(self.db, (owner,*identifiers), )) if identifiers else []
            else:
                # Metadata is always fresh; full payloads only for evidence this
                # transition actually consumes. No result cache grants authority.
                metadata = list(ReceiptSQL.owned_report_hashes(self.db, (owner,*identifiers), )) if identifiers else []
                if ReceiptSQL.has_unowned_reports(self.db, (owner,*identifiers), ).fetchone():
                    raise ValueError('Immutable canonical report action missing or duplicated')
                wanted = sorted(self.consumed_ids)
                payloads = dict(ReceiptSQL.selected_report_texts(self.db, (owner, *wanted), )) if wanted else {}
                rows = [(identifier, binding, sha, payloads.get(identifier))
                        for identifier, binding, sha in metadata]
            if len({r[0] for r in rows}) != len(rows):
                raise ValueError('Duplicate immutable canonical reports')
            self._rows = {r[0]: r[1:] for r in rows}
        return self._rows

    def _payload(self, action, row):
        binding, sha, text = row
        key = action['id']
        if key not in self._decoded:
            if (type(sha) is not str or re.fullmatch('[0-9a-f]{64}', sha) is None
                    or type(text) is not str or digest(text) != sha):
                raise ValueError('Corrupt immutable canonical reports')
            reports, nonfinite = (decode_checked_report(text) if self._strict_json else (decode_full(text), True))
            if (not isinstance(reports, list) or not isinstance(action.get('jobs'), list)
                    or len(reports) != len(action['jobs'])
                    or any(not isinstance(report, dict) for report in reports)):
                raise ValueError('Invalid immutable canonical report list')
            self._decoded[key] = reports
            # Reads use the complete fast decoder. Strict writes track overflow
            # during parsing, avoiding a second walk of ordinary finite reports.
            # Cached read payloads conservatively retain the final-tree check.
            self._nonfinite[key] = nonfinite
        # Persisted-form comparison (same_persisted): hydrated write-back may carry tuples
        # where the stored copy has lists; bool and int stay distinct, as they do in the stored JSON.
        return self._decoded[key]

    def _checked(self, snapshot, *, hydrated=False):
        from backend.onprem.domain.evidence.batch import binding
        rows = self._load(snapshot)
        actions = snapshot.get('actions', [])
        relevant = [a for a in actions if a.get('id') in rows or 'reportsRef' in a]
        if (len({a.get('id') for a in relevant}) != len(relevant)
                or set(rows) - {a.get('id') for a in relevant}):
            raise ValueError('Immutable canonical report action missing or duplicated')
        result = {}
        for action in relevant:
            row = rows.get(action.get('id'))
            if (row is None or action.get('kind') != 'traffic_window' or action.get('mode') != 'batch'
                    or row[0] != binding(snapshot, action)
                    or type(row[1]) is not str or re.fullmatch('[0-9a-f]{64}', row[1]) is None):
                raise ValueError('Immutable canonical report binding changed')
            reference = self._reference(row[1])
            consumed = self.consumed_ids is None or action['id'] in self.consumed_ids
            payload = self._payload(action, row) if consumed else None
            if 'reportsRef' in action:
                if 'reports' in action or not same_persisted(action['reportsRef'], reference):
                    raise ValueError('Invalid or ambiguous immutable canonical report reference')
            elif (not hydrated or self._trusted.get(action['id']) != (row[0], reference)
                    or not same_persisted(action.get('reports'), payload)):
                raise ValueError('Immutable canonical reports changed or reference missing')
            result[action['id']] = (action, payload, reference)
        return result

    def validate(self, snapshot):
        """Validate stored representation before any caller patch is applied."""
        checked = self._checked(snapshot)
        self._trusted = {key: (self._rows[key][0], deepcopy(ref))
                         for key, (_, _, ref) in checked.items()}
        return checked

    def policy_inputs(self):
        """Already-read text for a display's original post-derivation guard."""
        return tuple(row[2] for row in (self._rows or {}).values())

    def revalidate_policy(self):
        if parser_policy() != self._policy:
            for text in self.policy_inputs():
                json.loads(text)

    def hydrate(self, snapshot, *, copy_snapshot=True, consume_payloads=False):
        if self.consumed_ids is not None:
            raise ValueError('Scoped report writer cannot hydrate a complete snapshot')
        checked = self._checked(snapshot)
        result = deepcopy(snapshot) if copy_snapshot else snapshot
        for action in result.get('actions', []):
            if action.get('id') in checked:
                _, payload, _ = checked[action['id']]
                action.pop('reportsRef')
                # Only a fresh, privately-owned repository may transfer its
                # trees. Reusable repositories retain independent return values.
                action['reports'] = payload if consume_payloads else deepcopy(payload)
                if consume_payloads:
                    self._decoded.pop(action['id'], None)
                    self._nonfinite.pop(action['id'], None)
        return result

    def normalize(self, snapshot, *, accept_hydrated=False, originate_ids=(), strict_json=False):
        """Keep existing refs; only typed publication may originate new rows."""
        previous_strict = self._strict_json
        self._strict_json = strict_json
        try:
            checked = self._checked(snapshot, hydrated=accept_hydrated)
        finally:
            self._strict_json = previous_strict
        if strict_json:
            for key, (_, payload, _) in checked.items():
                if payload is not None and self._nonfinite[key]:
                    # A duplicate JSON key can overwrite an earlier NaN/Inf.
                    # Inspect the final tree only for this rare token flag;
                    # ordinary finite payloads never take a second traversal.
                    pending, actual = [payload], False
                    while pending:
                        value = pending.pop()
                        if isinstance(value, dict):
                            pending.extend(value.values())
                        elif isinstance(value, list):
                            pending.extend(value)
                        elif type(value) is float and not math.isfinite(value):
                            actual = True
                            break
                    self._nonfinite[key] = actual
                    if actual:
                        raise ValueError('Out of range float values are not JSON compliant')
        for action, _, reference in checked.values():
            action.pop('reports', None)
            action['reportsRef'] = deepcopy(reference)
        if not originate_ids:
            return snapshot

        wanted = set(originate_ids)
        matches = [a for a in snapshot.get('actions', []) if a.get('id') in wanted]
        if len(wanted) != len(originate_ids) or len(matches) != len(wanted):
            raise ValueError('Canonical report publication action missing or duplicated')
        for action in matches:
            if action['id'] in checked:
                continue
            if (action.get('kind') != 'traffic_window' or action.get('mode') != 'batch'
                    or action.get('accepted') is not True or 'reportsRef' in action
                    or not isinstance(action.get('reports'), list)
                    or not isinstance(action.get('jobs'), list)
                    or len(action['reports']) != len(action['jobs'])
                    or any(not isinstance(report, dict) for report in action['reports'])):
                raise ValueError('Invalid canonical report publication')
            # Keep original raw hash/binding checks. Store the exact reports;
            # never rebuild a mismatching client/server pair from correct raw.
            receipt(self.db, snapshot, action)
            text = encoded(action['reports'])
            sha = digest(text)
            bind = binding(snapshot, action)
            ReceiptSQL.insert_report_record(self.db, (snapshot['roundId'], action['id'], bind, sha, text))
            self._rows[action['id']] = (bind, sha, text)
            self._decoded[action['id']] = json.loads(text)
            self._nonfinite[action['id']] = False  # encoded(...allow_nan=False) just succeeded.
            action.pop('reports')
            action['reportsRef'] = self._reference(sha)
        return snapshot
