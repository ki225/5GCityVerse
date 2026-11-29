"""Persist registration batches and compose the city allocation ledger."""
from contextlib import contextmanager, nullcontext
from hashlib import sha256
import json
import logging
import math
import re
import time

from backend.onprem.domain.intents.allocations import AllocationConflict, require_id
from backend.onprem.domain.intents.allocation_ports import (
    DeploymentCapacityReceipt, DeploymentReadback, CurrentRegistrationBatchAdmission,
)
from backend.onprem.storage.city.allocation_base import _city_site_ceilings
from backend.onprem.storage.core.codec import row_dict, dumps
from backend.onprem.storage.core.connection import Row


class Registration:
    @staticmethod
    def _registration_batch_receipt(db, header):
        if header is None:
            return None
        selected = json.loads(header['selected_json'])
        rows = {row['ue_id']: row for row in db.execute(
            'SELECT * FROM city_registration_batch_targets WHERE batch_id=?', (header['id'],))}
        states = {'held': 'pending', 'dispatch_unknown': 'unknown', 'pending': 'pending',
                  'registered': 'registered', 'failed': 'failed', 'not_sent': 'not-sent'}
        per_ue = []
        for ue_id in selected:
            row = rows.get(ue_id)
            state = states[row['status']] if row is not None else (
                'failed' if header['state'] == 'rejected' else 'pending')
            result = dict(ueId=ue_id, state=state, evidenceRef=row['evidence_ref'] if row else None)
            if row is not None and row['status'] == 'pending' and row['native_registration_ref'] is not None:
                result['nativeRegistrationObserved'] = True
            if state == 'registered':
                result['registrationPath'] = 'created' if row['entered_at'] is not None else 'reused'
            per_ue.append(result)
        registered = sum(target['state'] == 'registered' for target in per_ue)
        complete = registered == len(selected)
        status = header['state']
        if status == 'admitted':
            status = ('registered' if complete else 'failed'
                      if all(target['state'] in {'registered', 'failed', 'not-sent'} for target in per_ue) else 'pending')
        if (status == 'pending' and header['reason'] == 'registration_batch_dispatch_deferred'
                and all(row['status'] == 'held' for row in rows.values())):
            status = 'admitting'
        return dict(operationId=header['id'], commissionDigest=header['commission_digest'], status=status,
                    requestedUes=len(selected), registeredUes=registered, perUe=per_ue,
                    complete=complete, reasonCode=header['reason'])

    @staticmethod
    def _registration_selection(ue_ids):
        if isinstance(ue_ids, (str, bytes, dict)):
            raise ValueError('resident IDs must be a sequence')
        selected = tuple(ue_ids)
        if not selected or len(set(require_id(ue_id) for ue_id in selected)) != len(selected):
            raise ValueError('nonempty unique resident IDs required')
        return sorted(selected)

    def _begin_registration_batch(self, db, commission_digest, idempotency_key, selected):
        require_id(idempotency_key)
        if not isinstance(commission_digest, str) or re.fullmatch(r'[0-9a-f]{64}', commission_digest) is None:
            raise ValueError('invalid registration commission digest')
        batch_id = 'ue-registration-' + sha256(dumps([commission_digest, idempotency_key]).encode()).hexdigest()
        old = db.execute('SELECT * FROM city_registration_batches WHERE id=?', (batch_id,)).fetchone()
        if old is not None:
            if json.loads(old['selected_json']) != selected:
                raise AllocationConflict('registration batch idempotency key changed')
            return old, False
        db.execute('INSERT INTO city_registration_batches VALUES (?,?,?,?,?,?,?)',
                   (batch_id, commission_digest, idempotency_key, dumps(selected), 'admitting', None, self.clock()))
        return db.execute('SELECT * FROM city_registration_batches WHERE id=?', (batch_id,)).fetchone(), True

    def begin_registration_batch(self, commission_digest, idempotency_key, ue_ids):
        selected = self._registration_selection(ue_ids)
        with self.write() as db:
            header, created = self._begin_registration_batch(db, commission_digest, idempotency_key, selected)
            return dict(self._registration_batch_receipt(db, header), requestCreated=created)

    def reject_registration_batch(self, operation_id, reason_code):
        require_id(reason_code)
        with self.write() as db:
            # A terminal readback refusal must retain every native claim and its original fence.
            terminal_evidence = reason_code in {'EVIDENCE_CONFLICT', 'MANUAL_INTERVENTION_REQUIRED'}
            db.execute("UPDATE city_registration_batches SET state='rejected',reason=? WHERE id=? "
                       "AND (state='admitting' OR (state='admitted' AND ? AND EXISTS "
                       "(SELECT 1 FROM city_registration_batch_targets WHERE batch_id=? AND status!='registered')))",
                       (reason_code, operation_id, terminal_evidence, operation_id))
            header = db.execute('SELECT * FROM city_registration_batches WHERE id=?', (operation_id,)).fetchone()
            if header is None:
                raise AllocationConflict('registration batch unavailable')
            return self._registration_batch_receipt(db, header)

    @contextmanager
    def _registration_batch_snapshot(self):
        from backend.onprem.storage.core.connection import RoundDatabase
        # A receipt is a projection of committed rows. Waiting on the host
        # writer fence here would make a timed-out request wait for admission.
        with RoundDatabase(self.path).readonly_connection() as db:
            db.row_factory = Row
            yield db

    def registration_batch_by_key(self, commission_digest, idempotency_key):
        with self._registration_batch_snapshot() as db:
            header = db.execute('SELECT * FROM city_registration_batches WHERE commission_digest=? AND idempotency_key=?',
                                (commission_digest, idempotency_key)).fetchone()
            return self._registration_batch_receipt(db, header)

    def registration_batch(self, operation_id):
        with self._registration_batch_snapshot() as db:
            header = db.execute('SELECT * FROM city_registration_batches WHERE id=?', (operation_id,)).fetchone()
            return self._registration_batch_receipt(db, header)

    def registration_batch_blocks_legacy(self, commission_digest):
        with self.connect() as db:
            return db.execute("""SELECT 1 FROM city_registration_batches AS batch
                WHERE batch.commission_digest=? AND (batch.state='admitting' OR EXISTS (
                    SELECT 1 FROM city_registration_batch_targets AS target
                    WHERE target.batch_id=batch.id AND target.status IN ('held','dispatch_unknown','pending')))
                LIMIT 1""", (commission_digest,)).fetchone() is not None

    @staticmethod
    def _registration_claim_in_progress(db, claim_id):
        return db.execute("""SELECT 1 FROM city_registration_batch_targets WHERE claim_id=?
          AND status IN ('held','dispatch_unknown','pending')""", (claim_id,)).fetchone() is not None

    @staticmethod
    def _registration_claim(db, operation_id, ue_id):
        selected = db.execute('SELECT * FROM city_registration_batch_targets WHERE batch_id=? AND ue_id=?',
                              (operation_id, ue_id)).fetchone()
        if selected is None:
            raise AllocationConflict('registration batch target unavailable')
        if selected['status'] == 'not_sent':
            return selected, json.loads(selected['retired_claim_json'])
        claim = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?',
                                (selected['claim_id'],)).fetchone())
        if claim is None or (selected['status'] in {'held', 'dispatch_unknown', 'pending'}
                              and claim['payload'].get('registration_batch_id') != operation_id):
            raise AllocationConflict('registration batch claim identity changed')
        return selected, claim

    _REGISTRATION_OPERATIONS_QUERY = """
        SELECT target.ue_id, target.status AS target_status, target.pod_uid AS target_pod_uid, target.retired_claim_json,
               target.native_registration_ref, target.native_registration_details_json, claim.*
        FROM city_registration_batch_targets AS target
        LEFT JOIN city_deployment_claims AS claim ON claim.id=target.claim_id
        WHERE target.batch_id=?"""

    @staticmethod
    def _registration_operation(row, operation_id):
        data = dict(row)
        ue_id = data.pop('ue_id')
        status = data.pop('target_status')
        receipt_uid = data.pop('target_pod_uid')
        retired = data.pop('retired_claim_json')
        native_ref = data.pop('native_registration_ref')
        native_details = data.pop('native_registration_details_json')
        if status == 'not_sent':
            claim = json.loads(retired)
        else:
            claim = row_dict(data) if data['id'] is not None else None
            if claim is None or (status in {'held', 'dispatch_unknown', 'pending'}
                                 and claim['payload'].get('registration_batch_id') != operation_id):
                raise AllocationConflict('registration batch claim identity changed')
        if status == 'pending' and native_ref is not None:
            status = 'awaiting_verification'
        result = dict(ue_id=ue_id, status=status, claim=claim)
        if receipt_uid is not None:
            result['receipt_pod_uid'] = receipt_uid
        if native_details is not None:
            result['native_details'] = json.loads(native_details)
            result['native_evidence_ref'] = native_ref
        return result

    def registration_batch_operation(self, operation_id, ue_id):
        """Read the exact target and claim in one statement outside the host writer fence."""
        with self._registration_batch_snapshot() as db:
            row = db.execute(self._REGISTRATION_OPERATIONS_QUERY + ' AND target.ue_id=?',
                             (operation_id, ue_id)).fetchone()
        if row is None:
            raise AllocationConflict('registration batch target unavailable')
        return self._registration_operation(row, operation_id)

    def registration_batch_operations(self, operation_id, *, ue_ids=None):
        query, params = self._REGISTRATION_OPERATIONS_QUERY, (operation_id,)
        if ue_ids is not None:
            query += ' AND target.ue_id IN (SELECT value FROM json_each(?))'
            params += (dumps(tuple(ue_ids)),)
        with self._registration_batch_snapshot() as db:
            rows = db.execute(query + ' ORDER BY target.ue_id', params).fetchall()
        return [self._registration_operation(row, operation_id) for row in rows]

    @contextmanager
    def _registration_write(self, phase, operation_id, *, ue_id=None, host_fence=False):
        """Time the host fence, SQLite writer wait, and transaction separately."""
        from backend.onprem.storage.core.host_admission import host_journal_fence
        started = time.monotonic()
        acquired = sqlite_started = transaction_started = None
        outcome = 'interrupted'
        try:
            with host_journal_fence(self.path) if host_fence else nullcontext():
                acquired = time.monotonic()
                with self.write(begin=None, fenced=False) as db:
                    sqlite_started = time.monotonic()
                    db.execute('BEGIN IMMEDIATE')
                    transaction_started = time.monotonic()
                    yield db
                outcome = 'complete'
        finally:
            finished = time.monotonic()
            logging.getLogger('backend.onprem.storage.city.allocation_registration').info(
                'UE registration ledger timing operationId=%s phase=%s target=%s outcome=%s '
                'hostFenceWaitMs=%.1f connectionMs=%.1f sqliteWriterWaitMs=%.1f transactionMs=%.1f',
                operation_id, phase, ue_id or '-', outcome,
                ((acquired or finished) - started) * 1000,
                ((sqlite_started or finished) - acquired) * 1000 if acquired is not None else 0,
                ((transaction_started or finished) - sqlite_started) * 1000 if sqlite_started is not None else 0,
                (finished - transaction_started) * 1000 if transaction_started is not None else 0,
            )

    def reserve_registration_batch(self, *, commission_digest, idempotency_key, targets, capacity,
                                   node_hostname=None, admission=None):
        """Create all resident charges and commands, or roll back the complete set."""
        targets = tuple(targets)
        required = {'ue_id', 'claim_id', 'operation_id', 'target_key', 'cpu_millicores',
                    'memory_bytes', 'request_digest', 'manifest'}
        verified = {'verified_pod_uid', 'evidence_ref'}
        if any(type(target) is not dict or set(target) not in (required, required | verified) for target in targets):
            raise ValueError('exact registration batch target fields required')
        selected = self._registration_selection(target['ue_id'] for target in targets)
        if node_hostname is not None:
            require_id(node_hostname)
        if type(capacity) is not DeploymentCapacityReceipt:
            raise AllocationConflict('typed registration batch capacity required')
        if admission is not None and type(admission) is not CurrentRegistrationBatchAdmission:
            raise AllocationConflict('typed current registration batch admission required')
        with self.write() as db:
            if admission is not None:
                admission.assert_current(capacity=capacity, commission_digest=commission_digest, ue_ids=tuple(selected))
            header, _ = self._begin_registration_batch(db, commission_digest, idempotency_key, selected)
            if header['state'] != 'admitting':
                return self._registration_batch_receipt(db, header)
            for target in targets:
                self._reserve_registration_target(db, header, target, capacity, node_hostname, admission=admission)
            if admission is not None:
                admission.assert_current(capacity=capacity, commission_digest=commission_digest, ue_ids=tuple(selected))
            db.execute("UPDATE city_registration_batches SET state='admitted' WHERE id=?", (header['id'],))
            header = db.execute('SELECT * FROM city_registration_batches WHERE id=?', (header['id'],)).fetchone()
            return self._registration_batch_receipt(db, header)

    def _reserve_registration_target(self, db, header, target, capacity, node_hostname, *, admission=None):
        commission = header['commission_digest']
        operation = commission + ':ue:' + target['ue_id']
        manifest = target['manifest']
        if type(manifest) is not dict or manifest.get('kind') != 'Pod' or manifest.get('apiVersion') != 'v1':
            raise AllocationConflict('exact commissioned resident Pod required')
        metadata = manifest.get('metadata', {})
        claim_id = 'bootstrap-ue-' + sha256(operation.encode()).hexdigest()[:40]
        digest = 'sha256:' + sha256(dumps(manifest).encode()).hexdigest()
        for value in (metadata.get('name'), metadata.get('namespace'), target['target_key']):
            require_id(value)
        if (operation != target['operation_id'] or claim_id != target['claim_id'] or 'generateName' in metadata
                or metadata.get('labels', {}).get('cityverse.io/deployment-claim') != claim_id
                or metadata.get('labels', {}).get('cityverse.io/deployment-owner') != 'bootstrap'
                or not target['target_key'].endswith('/' + metadata['namespace'] + '/Pod/' + metadata['name'])
                or digest != target['request_digest']):
            raise AllocationConflict('exact commissioned resident deployment identity required')
        from backend.onprem.domain.capacity.pod_requests import pod_spec_requests
        spec = manifest['spec']
        amount = pod_spec_requests(spec)
        node_name = spec.get('nodeName')
        exact_placement = node_name == capacity.node_name or (node_name is None and node_hostname is not None
            and spec.get('nodeSelector', {}).get('kubernetes.io/hostname') == node_hostname)
        if (not exact_placement or amount.cpu_millicores != target['cpu_millicores']
                or amount.memory_bytes != target['memory_bytes']):
            raise AllocationConflict('resident deployment placement or requests changed')
        current = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
        if 'verified_pod_uid' in target:
            require_id(target['verified_pod_uid'])
            require_id(target['evidence_ref'])
            if (current is None or current['status'] != 'committed' or current['owner_kind'] != 'bootstrap'
                    or current['owner_ref'] != commission or current['site_id'] is not None
                    or current['operation_id'] != operation or current['target_key'] != target['target_key']
                    or current['payload'].get('pod_uid') != target['verified_pod_uid']
                    or current['payload']['request']['manifest'] != manifest
                    or current['payload']['request']['node_uid'] != capacity.node_uid
                    or current['payload']['request']['request_digest'] != digest
                    or self._registration_claim_in_progress(db, claim_id)):
                raise AllocationConflict('exact existing registered resident claim required')
            state = 'registered'
        else:
            if current is not None:
                raise AllocationConflict('prior resident deployment requires registration readback')
            self._admit_deployment(db, claim_id=claim_id, owner_kind='bootstrap', owner_ref=commission,
                operation_id=operation, target_key=target['target_key'], site_id=None,
                cpu_millicores=target['cpu_millicores'], memory_bytes=target['memory_bytes'],
                request_digest=digest, manifest=manifest, capacity=capacity, registration_batch_id=header['id'],
                registration_admission=admission)
            state = 'held'
        db.execute("""INSERT INTO city_registration_batch_targets
            (batch_id,ue_id,claim_id,status,evidence_ref,pod_uid) VALUES (?,?,?,?,?,?)""",
            (header['id'], target['ue_id'], claim_id, state, target.get('evidence_ref'), target.get('verified_pod_uid')))

    def claim_registration_batch_target(self, operation_id, ue_id, *, max_pending, launch_burst,
                                        tempo_seconds, batch_interval_seconds, return_wait=False):
        """Reserve one dispatch slot globally and persist uncertainty before transport."""
        if (type(max_pending) is not int or max_pending < 1 or type(launch_burst) is not int or launch_burst < 1
                or any(type(value) not in (int, float) or not math.isfinite(value) or value < 0
                       for value in (tempo_seconds, batch_interval_seconds))):
            raise ValueError('invalid resident registration pacing')
        # The charge already exists. This transaction only tracks dispatch
        # slots; the host fence still protects admission and native CREATE.
        # Joining that fence here would block unrelated claims during I/O.
        with self._registration_write('dispatch-claim', operation_id, ue_id=ue_id) as db:
            if db.execute("SELECT 1 FROM city_registration_batches WHERE id=? AND state='admitted'",
                          (operation_id,)).fetchone() is None:
                raise AllocationConflict('registration batch no longer admits dispatch')
            selected, claim = self._registration_claim(db, operation_id, ue_id)
            if selected['status'] != 'held' or claim['status'] != 'held':
                raise AllocationConflict('resident registration already dispatched')
            if db.execute("""SELECT 1 FROM city_registration_batch_targets
              WHERE batch_id=? AND status='failed' LIMIT 1""", (operation_id,)).fetchone() is not None:
                raise AllocationConflict('resident registration batch already failed')
            catalog, _ = _city_site_ceilings(self.site_catalog_reader)
            if catalog != claim['payload']['catalog_digest']:
                raise AllocationConflict('registration site catalog changed')
            pending, armed = db.execute("""SELECT count(*),
                count(CASE WHEN status='dispatch_unknown' AND entered_at IS NULL THEN 1 END)
                FROM city_registration_batch_targets WHERE status='dispatch_unknown'
                 OR (status='pending' AND native_registration_ref IS NULL)""").fetchone()
            legacy_pending = db.execute("""SELECT count(*) FROM city_deployment_claims
                WHERE owner_kind='bootstrap' AND status='dispatch_unknown'
                  AND instr(operation_id,owner_ref || ':ue:')=1
                  AND json_extract(payload_json,'$.registration_batch_id') IS NULL""").fetchone()[0]
            sent, last_sent = db.execute('SELECT count(entered_at), max(entered_at) FROM city_registration_batch_targets').fetchone()
            now = self.clock()
            gap = max(tempo_seconds, batch_interval_seconds) if sent % launch_burst == 0 else tempo_seconds
            if armed or pending + legacy_pending >= max_pending:
                return (None, None) if return_wait else None
            if last_sent is not None and now < last_sent + gap:
                return (None, last_sent + gap - now) if return_wait else None
            db.execute("UPDATE city_registration_batch_targets SET status='dispatch_unknown',sent_at=? "
                       "WHERE batch_id=? AND ue_id=?", (now, operation_id, ue_id))
            db.execute("UPDATE city_deployment_claims SET status='dispatch_unknown',revision=revision+1,updated_at=? "
                       "WHERE id=?", (now, claim['id']))
            db.execute("UPDATE city_registration_batches SET reason=NULL WHERE id=? "
                       "AND reason='registration_batch_dispatch_deferred'", (operation_id,))
            updated = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim['id'],)).fetchone())
            return (updated, None) if return_wait else updated

    def defer_registration_batch_dispatch(self, operation_id, ue_id, *, expected_revision, not_sent):
        """Rearm only the exact CREATE proven to have missed transport entry."""
        from backend.onprem.core.native_dispatch import KubeadmMutationKind, NativeDispatchNotSent
        if type(not_sent) is not NativeDispatchNotSent or not not_sent.matches(not_sent.mutation):
            raise AllocationConflict('Exact resident CREATE rejection required')
        mutation = not_sent.mutation
        target = json.loads(mutation.target_json)
        with self._registration_write('dispatch-deferred', operation_id, ue_id=ue_id) as db:
            row, claim = self._registration_claim(db, operation_id, ue_id)
            manifest = claim['payload']['request']['manifest']
            if (claim['revision'] != expected_revision or claim['status'] != 'dispatch_unknown'
                    or row['status'] != 'dispatch_unknown' or row['entered_at'] is not None):
                return  # Another worker consumed the slot. Only independent readback is safe.
            if (mutation.kind is not KubeadmMutationKind.POD_CREATE or target != dict(
                    bootstrapCommissionDigest=claim['owner_ref'], registrationBatchId=operation_id,
                    claimRevision=expected_revision, operationId=claim['operation_id'], ueId=ue_id, manifest=manifest)
                    or claim['target_key'] != '/'.join((mutation.context, mutation.namespace, 'Pod', manifest['metadata']['name']))
                    or mutation.namespace != manifest['metadata']['namespace']
                    or mutation.argv != ('kubectl', '--context', mutation.context, '--namespace', mutation.namespace,
                                         'create', '-f', '-', '-o', 'json')
                    or mutation.input_text != dumps(manifest)):
                raise AllocationConflict('Resident CREATE rejection differs from the armed claim')
            db.execute("UPDATE city_registration_batch_targets SET status='held',sent_at=NULL "
                       "WHERE batch_id=? AND ue_id=?", (operation_id, ue_id))
            claim['payload']['registration_not_sent'] = dict(
                heldRevision=expected_revision + 1, requestSha256=mutation.request_sha256)
            db.execute("UPDATE city_deployment_claims SET status='held',revision=revision+1,payload_json=?,updated_at=? "
                       "WHERE id=?", (dumps(claim['payload']), self.clock(), claim['id']))
            db.execute("UPDATE city_registration_batches SET reason='registration_batch_dispatch_deferred' "
                       "WHERE id=? AND state='admitted'", (operation_id,))

    def consume_registration_batch_dispatch(self, operation_id, ue_id, *, claim_id, expected_revision):
        """Consume the one native transport entry for an armed resident."""
        with self._registration_write('dispatch-entry', operation_id, ue_id=ue_id, host_fence=True) as db:
            selected, claim = self._registration_claim(db, operation_id, ue_id)
            if (selected['status'] != 'dispatch_unknown' or selected['entered_at'] is not None
                    or claim['status'] != 'dispatch_unknown' or claim['id'] != claim_id
                    or claim['revision'] != expected_revision):
                raise AllocationConflict('resident registration native dispatch already entered or changed')
            db.execute('UPDATE city_registration_batch_targets SET entered_at=? WHERE batch_id=? AND ue_id=?',
                       (self.clock(), operation_id, ue_id))
            return claim

    def record_registration_batch_deployment(self, operation_id, ue_id, readback):
        if type(readback) is not DeploymentReadback:
            raise AllocationConflict('typed resident deployment readback required')
        with self._registration_write('deployment-commit', operation_id, ue_id=ue_id, host_fence=True) as db:
            selected, claim = self._registration_claim(db, operation_id, ue_id)
            if (claim['id'] != readback.claim_id or selected['entered_at'] is None
                    or selected['status'] == 'held'):
                raise AllocationConflict('resident registration native readback identity changed')
            if selected['status'] in {'pending', 'registered', 'failed'}:
                if (claim['status'] != 'committed' or readback.pod_uid != selected['pod_uid']
                        or readback.request_digest != claim['payload']['request']['request_digest']
                        or readback.node_uid != claim['payload']['request']['node_uid']):
                    raise AllocationConflict('resident registration Pod incarnation changed')
                return claim
            claim = self._commit_deployment(db, readback, registration_batch_id=operation_id)
            db.execute("UPDATE city_registration_batch_targets SET status='pending',pod_uid=? "
                       "WHERE batch_id=? AND ue_id=?", (readback.pod_uid, operation_id, ue_id))
            return claim

    def record_registration_batch_native(self, operation_id, ue_id, *, pod_uid, evidence_ref, native_details=None):
        require_id(evidence_ref)
        require_id(pod_uid)
        if native_details is not None:
            if (type(native_details) is not dict
                    or set(native_details) - {'incarnation', 'revision', 'requestedNssai', 'allowedNssai', 'pod_identity'}
                    or type(native_details.get('incarnation')) is not str
                    or not re.fullmatch(r'[a-fA-F0-9]{32}', native_details['incarnation'])
                    or type(native_details.get('revision')) is not int or native_details['revision'] < 1):
                raise ValueError('invalid native registration process identity')
            identity = native_details.get('pod_identity')
            if 'pod_identity' in native_details and (
                type(identity) is not list or len(identity) != 6 or identity[1] != pod_uid
                or type(identity[3]) is not int or identity[3] != 0
                or any(type(identity[i]) is not str or not identity[i] for i in (0, 1, 2, 4, 5))
            ):
                raise ValueError('invalid native registration container identity')
            for field in ('requestedNssai', 'allowedNssai'):
                if field not in native_details:
                    continue
                slices = native_details[field]
                if type(slices) is not list or len(slices) > 256 or any(
                    type(item) is not dict or set(item) != {'sst', 'sd'}
                    or type(item['sst']) is not int or not 0 <= item['sst'] <= 255
                    or type(item['sd']) is not str or not re.fullmatch(r'[a-fA-F0-9]{6}', item['sd'])
                    for item in slices
                ):
                    raise ValueError('invalid native registration NSSAI')
            native_details = dumps(native_details)
        # The already committed Pod retains its capacity charge. This write
        # only advances a registration slot, so it needs no native writer lock.
        with self._registration_write('native-checkpoint', operation_id, ue_id=ue_id) as db:
            selected, claim = self._registration_claim(db, operation_id, ue_id)
            if (selected['status'] != 'pending' or selected['pod_uid'] != pod_uid
                    or claim['status'] != 'committed' or claim['payload'].get('pod_uid') != pod_uid):
                raise AllocationConflict('native registration does not match the committed Pod')
            if selected['native_registration_ref'] is None:
                db.execute("""UPDATE city_registration_batch_targets
                    SET native_registration_ref=?,native_registration_details_json=? WHERE batch_id=? AND ue_id=?""",
                           (evidence_ref, native_details, operation_id, ue_id))

    def verify_registration_batch(self, operation_id, results):
        with self._registration_write('final-verification', operation_id, host_fence=True) as db:
            header = db.execute('SELECT * FROM city_registration_batches WHERE id=?', (operation_id,)).fetchone()
            if header is None or header['state'] != 'admitted' or set(results) != set(json.loads(header['selected_json'])):
                raise AllocationConflict('verified registration selection differs from admitted batch')
            rows = {row['ue_id']: row for row in db.execute(self._REGISTRATION_OPERATIONS_QUERY, (operation_id,))}
            if rows.keys() != results.keys():
                raise AllocationConflict('registration batch target unavailable')
            updates = []
            for ue_id, result in results.items():
                pod_uid = require_id(result['pod_uid'])
                evidence_ref = require_id(result['evidence_ref'])
                selected = rows[ue_id]
                observed = self._registration_operation(selected, operation_id)
                claim = observed['claim']
                if (result['state'] != 'registered' or claim['status'] != 'committed'
                        or selected['target_pod_uid'] != pod_uid or claim['payload'].get('pod_uid') != pod_uid
                        or observed['status'] not in {'registered', 'awaiting_verification'}):
                    raise AllocationConflict('final registration proof differs from native checkpoint')
                updates.append((evidence_ref, operation_id, ue_id))
            db.executemany("UPDATE city_registration_batch_targets SET status='registered',evidence_ref=? "
                           "WHERE batch_id=? AND ue_id=?", updates)

    def stop_registration_batch_unsent(self, operation_id):
        """Return known-unused charges after definite failure, retaining the batch record."""
        with self.write() as db:
            header = db.execute('SELECT * FROM city_registration_batches WHERE id=?', (operation_id,)).fetchone()
            if header is None:
                raise AllocationConflict('registration batch unavailable')
            failed = db.execute("""SELECT 1 FROM city_registration_batch_targets
                WHERE batch_id=? AND status='failed' AND evidence_ref IS NOT NULL LIMIT 1""",
                (operation_id,)).fetchone()
            if failed is not None:
                entries = db.execute("""SELECT ue_id FROM city_registration_batch_targets
                    WHERE batch_id=? AND status='held'""", (operation_id,)).fetchall()
                for entry in entries:
                    ue_id = entry['ue_id']
                    selected, claim = self._registration_claim(db, operation_id, ue_id)
                    proof = claim['payload'].get('registration_not_sent') or {}
                    original_or_rearmed = (claim['revision'] == 1 or
                        (proof.get('heldRevision') == claim['revision']
                         and re.fullmatch(r'[a-f0-9]{64}', proof.get('requestSha256', ''))))
                    if (claim['status'] != 'held' or not original_or_rearmed or selected['sent_at'] is not None
                            or selected['entered_at'] is not None):
                        raise AllocationConflict('resident hold no longer known unsent')
                    db.execute("""UPDATE city_registration_batch_targets SET status='not_sent',retired_claim_json=?
                        WHERE batch_id=? AND ue_id=?""", (dumps(claim), operation_id, ue_id))
                    db.execute('DELETE FROM city_deployment_claims WHERE id=?', (claim['id'],))
            return self._registration_batch_receipt(db, header)

    def fail_registration_batch_target(self, operation_id, ue_id, *, pod_uid, evidence_ref):
        require_id(evidence_ref)
        require_id(pod_uid)
        with self.write() as db:
            selected, claim = self._registration_claim(db, operation_id, ue_id)
            if (selected['status'] not in {'pending', 'failed'} or claim['status'] != 'committed'
                    or selected['pod_uid'] != claim['payload'].get('pod_uid')
                    or selected['pod_uid'] != pod_uid):
                raise AllocationConflict('exact resident Pod readback required before registration result')
            if selected['status'] == 'pending':
                db.execute("UPDATE city_registration_batch_targets SET status='failed',evidence_ref=? WHERE batch_id=? AND ue_id=?",
                           (evidence_ref, operation_id, ue_id))
            header = db.execute('SELECT * FROM city_registration_batches WHERE id=?', (operation_id,)).fetchone()
            return self._registration_batch_receipt(db, header)

from backend.onprem.storage.city.allocation_base import AllocationBase
from backend.onprem.storage.city.allocation_demand_release import DemandRelease
from backend.onprem.storage.city.allocation_deployment import Deployment
from backend.onprem.storage.city.allocation_base import Grants


class CityAllocationRepository(AllocationBase, DemandRelease, Deployment, Registration, Grants):
    pass
