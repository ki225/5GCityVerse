"""Resize and deployment claims of the city allocation ledger."""

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, NO_SKEW_WINDOW, age_fresh, is_fresh
from datetime import datetime, timezone
import json
import re

from backend.onprem.domain.intents.allocations import (
    AllocationConflict, require_digest, require_id, require_revision,
)
from backend.onprem.domain.intents.allocation_ports import (
    DeploymentCapacityReceipt, DeploymentReadback, DeploymentAbsenceReadback,
    BootstrapDeploymentCapacityReceipt, CurrentRegistrationBatchAdmission,
)
from backend.onprem.storage.city.allocation_base import _city_site_ceilings
from backend.onprem.storage.core.codec import row_dict, dumps
from backend.onprem.storage.core.connection import IntegrityError


class Deployment:
    def mark_resident_handoff_activation(self, claim_id, expected_revision, operation_id, pod_uid, *, not_sent=None):
        """Reserve a single NAS send on the committed replacement Pod."""
        with self.write() as db:
            row = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
            replacement = (row or {}).get('payload', {}).get('resident_replacement') or {}
            if (not row or row['revision'] != expected_revision or row['status'] != 'committed'
                    or replacement.get('new_uid') != pod_uid or replacement.get('phase') != 'committed'
                    or replacement.get('managed_handoff', {}).get('operationId') != operation_id
                    or bool(replacement.get('activation_reserved')) != (not_sent is not None)):
                raise AllocationConflict('Resident handoff activation already reserved or superseded')
            if not_sent is not None:
                from backend.onprem.core.native_dispatch import NativeDispatchNotSent, KubeadmMutationKind
                if type(not_sent) is not NativeDispatchNotSent:
                    raise AllocationConflict('Typed resident activation not-sent proof required')
                mutation = not_sent.mutation
                target = json.loads(mutation.target_json)
                pin = replacement['managed_handoff']
                if (not not_sent.matches(mutation) or mutation.kind is not KubeadmMutationKind.UE_SESSION_ACTIVATE
                        or mutation.request_id != operation_id or target.get('operationId') != operation_id
                        or (target.get('podIdentity') or [])[:2] != [row['payload']['request']['manifest']['metadata']['name'], pod_uid]
                        or target.get('bootstrapCommissionDigest') != pin['commissionDigest']
                        or target.get('cityScenario') != {k:pin[k] for k in ('scenarioRunId','generation','demandId','ueId')}):
                    raise AllocationConflict('Resident activation rejection belongs to another dispatch')
            replacement['activation_reserved'] = not_sent is None
            db.execute('UPDATE city_deployment_claims SET revision=revision+1,payload_json=?,updated_at=? WHERE id=?',
                       (dumps(row['payload']), self.clock(), claim_id))
            return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())

    def deployment_claim(self, claim_id: str) -> dict | None:
        require_id(claim_id)
        with self.connect() as db:
            return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())

    def deployment_claim_for_read(self, claim_id: str) -> dict | None:
        """Read a committed ledger snapshot without joining native dispatch's writer fence."""
        require_id(claim_id)
        with self._registration_batch_snapshot() as db:
            return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())

    def resize_claim(self, claim_id):
        require_id(claim_id)
        with self.connect() as db:
            return row_dict(db.execute('SELECT * FROM city_resize_claims WHERE id=?', (claim_id,)).fetchone())

    def admit_resize(self, *, claim_id, principal_id, allocation_id, round_id, operation_id,
                     expected_allocation_revision, request, capacity):
        """Hold only positive in-place deltas under the existing host writer fence.

        The exact before/after Pod amounts and resource leaves are independently
        compiled by the native adapter. Negative deltas never free capacity
        until runtime-confirmed readback and a subsequent fresh full census.
        """
        for value in (claim_id, principal_id, allocation_id, round_id, operation_id):
            require_id(value)
        require_revision(expected_allocation_revision)
        fields = {'target','namespace','podUid','resourceVersion','container','nodeName','nodeUid','siteId',
                  'beforeResources','afterResources','beforeAmount','afterAmount','beforeLeaves','afterLeaves',
                  'configurationDigest','afterConfigurationDigest','nativeEpoch','actionRequest','policyDigest'}
        if type(request) is not dict or set(request) != fields or type(capacity) is not DeploymentCapacityReceipt:
            raise AllocationConflict('exact typed resize admission required')
        for key in fields - {'beforeResources','afterResources','beforeAmount','afterAmount',
                             'beforeLeaves','afterLeaves','actionRequest'}:
            require_id(request[key])
        for key in ('beforeAmount','afterAmount'):
            if (type(request[key]) is not list or len(request[key]) != 2
                    or any(type(v) is not int or v < 0 for v in request[key])):
                raise AllocationConflict('invalid exact resize amount')
        from backend.onprem.domain.intents.action_contracts import ActionRequest
        import re
        try:
            action = ActionRequest.from_dict(request['actionRequest'])
            before_leaves, after_leaves = request['beforeLeaves'], request['afterLeaves']
            changed = {key for key in set(before_leaves)|set(after_leaves)
                       if before_leaves.get(key) != after_leaves.get(key)}
            valid = (action.action == 'resize_nf' and action.target_id == request['target']
                and action.operation_id == operation_id and action.expected_version == request['resourceVersion']
                and action.parameters['container'] == request['container']
                and action.parameters['resources'] == request['afterResources']
                and bool(changed) and all(key in before_leaves and key in after_leaves
                    and re.fullmatch(r'/containers/[0-9]+/resources/(requests|limits)/(cpu|memory)',key)
                    for key in changed))
        except (KeyError, TypeError, ValueError):
            valid = False
        if not valid:
            raise AllocationConflict('resize exact resource-only request required')
        before, after = request['beforeAmount'], request['afterAmount']
        delta = [max(0, a-b) for a,b in zip(after,before)]
        immutable = json.loads(dumps(dict(request=request, allocation_revision=expected_allocation_revision)))
        with self.write() as db:
            old = row_dict(db.execute('SELECT * FROM city_resize_claims WHERE id=?', (claim_id,)).fetchone())
            if old:
                if (old['payload']['authority'] != immutable or old['operation_id'] != operation_id
                        or old['principal_id'] != principal_id or old['round_id'] != round_id):
                    raise AllocationConflict('resize replay authority changed')
                return old
            now = datetime.fromtimestamp(self.clock(), timezone.utc)
            if not capacity.observed_at <= now < capacity.expires_at or (now-capacity.observed_at).total_seconds() > EVIDENCE_MAX_AGE_SECONDS:
                raise AllocationConflict('resize census stale')
            owner = db.execute('SELECT * FROM city_allocations WHERE id=?', (allocation_id,)).fetchone()
            demand = db.execute("SELECT 1 FROM city_demands WHERE allocation_id=? AND round_id=? "
                "AND status IN ('accepted','active')", (allocation_id,round_id)).fetchone()
            if (owner is None or owner['principal_id'] != principal_id or owner['status'] != 'active'
                    or owner['revision'] != expected_allocation_revision or demand is None):
                raise AllocationConflict('resize allocation or scenario authority changed')
            rows = [row_dict(r) for r in db.execute('SELECT * FROM city_resize_claims')]
            if capacity.accounted_reservations:
                raise AllocationConflict('resize capacity changed after census')
            if tuple(sorted((r['id'],r['revision']) for r in rows)) != tuple(sorted(capacity.accounted_resizes)):
                raise AllocationConflict('resize claims changed after census')
            if any(r['pod_uid'] == request['podUid'] and r['status'] != 'committed' for r in rows):
                raise AllocationConflict('resize outcome unresolved')
            native = {r[0]:r[1:] for r in capacity.native_pods}
            if (native.get(request['podUid']) != (request['siteId'],*before)
                    or (request['nodeName'],request['nodeUid']) != (capacity.node_name,capacity.node_uid)):
                raise AllocationConflict('resize native identity or amount changed')
            catalog_digest, ceilings = _city_site_ceilings(self.site_catalog_reader)
            site = request['siteId']
            usage = {r[0]:r[1:] for r in capacity.site_usage}
            if site not in ceilings or site not in usage:
                raise AllocationConflict('resize site census incomplete')
            # The full-host reader already includes existing resize holds. It
            # excludes deployment holds, so charge their unmaterialized part.
            pending, site_pending = [0,0], [0,0]
            for row in db.execute("SELECT * FROM city_deployment_claims WHERE status!='released'"):
                child = row_dict(row)
                if child['backing_id'] != capacity.backing_id:
                    continue
                if child['backing_uid'] != capacity.backing_uid:
                    raise AllocationConflict('resize backing incarnation changed')
                materialized = [0,0]
                for identifier,uid,cpu,memory in capacity.materialized_claims:
                    if identifier == child['id']:
                        materialized[0] += cpu; materialized[1] += memory
                for i,field in enumerate(('cpu_millicores','memory_bytes')):
                    amount = max(0,child[field]-materialized[i])
                    pending[i] += amount
                    if child['site_id'] == site: site_pending[i] += amount
            for i,(occupied,limit) in enumerate(((capacity.occupied_cpu_millicores,capacity.cpu_millicores),
                                                (capacity.occupied_memory_bytes,capacity.memory_bytes))):
                if occupied+pending[i]+delta[i] > limit:
                    raise AllocationConflict('resize shared host capacity exceeded')
                if usage[site][i]+site_pending[i]+delta[i] > ceilings[site][i]:
                    raise AllocationConflict('resize fixed site cap exceeded')
            payload = dict(authority=immutable, catalog_digest=catalog_digest, delta=delta,
                evidence_ref=capacity.evidence_ref, observed_at=capacity.observed_at.isoformat(),
                expires_at=capacity.expires_at.isoformat(), writer_revisions=capacity.writer_revisions)
            stamp = self.clock()
            db.execute('INSERT INTO city_resize_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (claim_id,operation_id,principal_id,allocation_id,round_id,request['podUid'],site,
                 capacity.backing_id,capacity.backing_uid,1,'held',dumps(payload),stamp,stamp))
            return row_dict(db.execute('SELECT * FROM city_resize_claims WHERE id=?',(claim_id,)).fetchone())

    def cancel_held_resize(self, claim_id, *, principal_id, expected_revision):
        """Drop an exact un-dispatched reservation; never undo a native write."""
        with self.write() as db:
            row = row_dict(db.execute('SELECT * FROM city_resize_claims WHERE id=?',(claim_id,)).fetchone())
            if (row is None or row['principal_id'] != principal_id
                    or row['revision'] != expected_revision or row['status'] != 'held'):
                raise AllocationConflict('only exact undispatched resize admission can be cancelled')
            db.execute('DELETE FROM city_resize_claims WHERE id=? AND revision=? AND status=?',
                (claim_id,expected_revision,'held'))
            return dict(row,status='cancelled')

    def claim_resize_dispatch(self, claim_id, expected_revision):
        with self.write() as db:
            row = row_dict(db.execute('SELECT * FROM city_resize_claims WHERE id=?',(claim_id,)).fetchone())
            now = datetime.fromtimestamp(self.clock(),timezone.utc)
            if (row is None or row['revision'] != expected_revision or row['status'] != 'held'
                    or not iso_datetime(row['payload']['observed_at'], normalize_z=False) <= now
                       < iso_datetime(row['payload']['expires_at'], normalize_z=False)):
                raise AllocationConflict('resize already dispatched or admission expired')
            if _city_site_ceilings(self.site_catalog_reader)[0] != row['payload']['catalog_digest']:
                raise AllocationConflict('resize fixed site catalog changed')
            owner = db.execute('SELECT * FROM city_allocations WHERE id=?',(row['allocation_id'],)).fetchone()
            demand = db.execute("SELECT 1 FROM city_demands WHERE allocation_id=? AND round_id=? "
                "AND status IN ('accepted','active')",(row['allocation_id'],row['round_id'])).fetchone()
            if (owner is None or owner['status'] != 'active' or owner['principal_id'] != row['principal_id']
                    or owner['revision'] != row['payload']['authority']['allocation_revision'] or demand is None):
                raise AllocationConflict('resize allocation changed before dispatch')
            db.execute("UPDATE city_resize_claims SET status='dispatch_unknown',revision=revision+1,updated_at=? WHERE id=?",
                (self.clock(),claim_id))
            return row_dict(db.execute('SELECT * FROM city_resize_claims WHERE id=?',(claim_id,)).fetchone())

    def commit_resize(self, claim_id, native_receipt):
        from backend.onprem.domain.intents.action_contracts import ActionReceipt
        if type(native_receipt) is not ActionReceipt or native_receipt.state not in {'installation_confirmed','effect_verified'}:
            raise AllocationConflict('resize runtime confirmation required')
        with self.write() as db:
            row = row_dict(db.execute('SELECT * FROM city_resize_claims WHERE id=?',(claim_id,)).fetchone())
            if row is None or row['status'] not in {'dispatch_unknown','committed'}:
                raise AllocationConflict('resize has no durable dispatch')
            if (row['status'] == 'committed'
                    and dumps(row['payload'].get('nativeReceipt')) == dumps(native_receipt.to_dict())):
                # Replay returns the original durable evidence; it does not
                # refresh its clocks or grant a second mutation.
                return row
            request = row['payload']['authority']['request']
            actual = native_receipt.installed
            selected = [c for c in actual.get('containers',[]) if c['name'] == request['container']]
            stamp = native_receipt.installation_confirmed_at
            if (dumps(native_receipt.request.to_dict()) != dumps(request['actionRequest'])
                    or actual.get('uid') != row['pod_uid'] or actual.get('node') != request['nodeName']
                    or len(selected) != 1 or selected[0].get('resources') != request['afterResources']
                    or stamp is None or not is_fresh(stamp, self.clock(), NO_SKEW_WINDOW)):
                raise AllocationConflict('resize runtime identity or resource readback changed')
            if row['status'] == 'committed': return row
            payload = dict(row['payload'], nativeReceipt=native_receipt.to_dict())
            db.execute("UPDATE city_resize_claims SET status='committed',revision=revision+1,payload_json=?,updated_at=? WHERE id=?",
                (dumps(payload),self.clock(),claim_id))
            return row_dict(db.execute('SELECT * FROM city_resize_claims WHERE id=?',(claim_id,)).fetchone())

    def admit_deployment(self, *, claim_id: str, owner_kind: str, owner_ref: str,
                         operation_id: str, target_key: str, site_id: str | None,
                         cpu_millicores: int, memory_bytes: int, request_digest: str,
                         manifest: dict, capacity: DeploymentCapacityReceipt) -> dict:
        """Atomically admit one exact native request; never hold DB lock over I/O.

        A commissioned writer fence must span census + this admission + dispatch.
        Concurrent calls from this ledger are additionally charged in this SQL
        transaction, even when they share the same captured native census.
        """
        with self.write() as db:
            return self._admit_deployment(db, claim_id=claim_id, owner_kind=owner_kind,
                owner_ref=owner_ref, operation_id=operation_id, target_key=target_key, site_id=site_id,
                cpu_millicores=cpu_millicores, memory_bytes=memory_bytes,
                request_digest=request_digest, manifest=manifest, capacity=capacity)

    def _admit_deployment(self, db, *, claim_id, owner_kind, owner_ref, operation_id, target_key, site_id,
                          cpu_millicores, memory_bytes, request_digest, manifest, capacity,
                          registration_batch_id=None, registration_admission=None):
        for value in (claim_id, owner_ref, operation_id, target_key):
            require_id(value)
        require_digest(request_digest)
        current_capacity = type(capacity) is BootstrapDeploymentCapacityReceipt
        if registration_admission is not None:
            prefix = owner_ref + ':ue:'
            if (type(registration_admission) is not CurrentRegistrationBatchAdmission
                    or registration_batch_id is None or owner_kind != 'bootstrap' or site_id is not None
                    or not operation_id.startswith(prefix)
                    or operation_id[len(prefix):] not in registration_admission.ue_ids):
                raise AllocationConflict('current capacity requires its exact resident registration batch')
            registration_admission.assert_current(capacity=capacity, commission_digest=owner_ref,
                                                   ue_ids=registration_admission.ue_ids)
        if current_capacity and capacity.basis.reconciliation_claim is not None:
            raise AllocationConflict('Bootstrap readback-only basis cannot admit a CREATE')
        if owner_kind not in {'bootstrap', 'allocation'} or type(capacity) not in (
                DeploymentCapacityReceipt, BootstrapDeploymentCapacityReceipt):
            raise AllocationConflict('typed deployment authority and census required')
        if current_capacity:
            capacity.assert_write_current(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)
        if owner_kind == 'bootstrap':
            # BootstrapCommission uses the city-model bare SHA-256 contract;
            # existing deployment authorities also support tagged digests.
            # Preserve the supplied identity exactly: never normalize on replay.
            if not isinstance(owner_ref, str) or not re.fullmatch(r'(?:sha256:)?[0-9a-f]{64}', owner_ref):
                raise ValueError('invalid bootstrap commission digest')
        if site_id is not None:
            require_id(site_id)
        if any(type(v) is not int or v < 0 for v in (cpu_millicores, memory_bytes)):
            raise ValueError('invalid deployment capacity')
        if site_id is None and (cpu_millicores or memory_bytes):
            # RAN/UE physical reserves are not infrastructure-site NF budgets.
            # The commissioned final guard additionally binds the exact selected
            # facility/resident and immutable manifest before native dispatch.
            host_kind = {'Deployment': 'ran', 'Pod': 'ue'}.get(manifest.get('kind'))
            prefix = owner_ref + ':' + (host_kind or '') + ':'
            if (owner_kind != 'bootstrap' or host_kind is None
                    or not operation_id.startswith(prefix) or not operation_id[len(prefix):]):
                raise AllocationConflict('host-only deployment requires exact bootstrap RAN or UE authority')
        if not isinstance(manifest, dict) or not manifest:
            raise ValueError('exact deployment manifest required')
        immutable = dict(owner_kind=owner_kind, owner_ref=owner_ref, operation_id=operation_id,
            target_key=target_key, site_id=site_id, cpu_millicores=cpu_millicores,
            memory_bytes=memory_bytes, request_digest=request_digest, manifest=manifest,
            backing_id=capacity.backing_id, backing_uid=capacity.backing_uid,
            node_name=capacity.node_name, node_uid=capacity.node_uid)
        old = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
        if old:
            if old['payload'].get('registration_batch_id') is not None:
                raise AllocationConflict('deployment claim is managed by a resident registration batch')
            if old['payload']['request'] != immutable:
                raise AllocationConflict('deployment idempotency key changed')
            if old['payload'].get('bootstrap_basis') is not None and not current_capacity:
                raise AllocationConflict('Current bootstrap deployment capacity required')
            if (old['status'] != 'held' or not current_capacity
                    and self.clock() < iso_datetime(old['payload']['expires_at'], normalize_z=False).timestamp()):
                return old
            # Only never-dispatched held claims may be renewed from a NEW
            # complete census. Unknown/native claims never take this path.
        now = datetime.fromtimestamp(self.clock(), timezone.utc)
        if current_capacity:
            capacity.assert_write_current(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)
        elif (capacity.observed_at > now or registration_admission is None
                and (now >= capacity.expires_at or (now-capacity.observed_at).total_seconds() > EVIDENCE_MAX_AGE_SECONDS)):
            raise AllocationConflict('deployment capacity census stale or future')
        if owner_kind == 'allocation':
            owner = db.execute('SELECT status FROM city_allocations WHERE id=?', (owner_ref,)).fetchone()
            if owner is None or owner['status'] != 'active':
                raise AllocationConflict('deployment allocation authority inactive')
        catalog_digest, ceilings = _city_site_ceilings(self.site_catalog_reader)
        if site_id is not None and site_id not in ceilings:
            raise AllocationConflict('deployment site absent from fixed catalog')
        claims = [row_dict(r) for r in db.execute("SELECT * FROM city_deployment_claims WHERE status!='released'")]
        if capacity.accounted_reservations:
            raise AllocationConflict('deployment capacity changed after census')
        if owner_kind == 'allocation' and db.execute(
                'SELECT 1 FROM city_site_grants WHERE backing_id=? LIMIT 1', (capacity.backing_id,)).fetchone():
            grant = db.execute('SELECT * FROM city_site_grants WHERE allocation_id=? AND site_id=? AND backing_id=?',
                (owner_ref, site_id, capacity.backing_id)).fetchone()
            if grant is None or grant['backing_uid'] != capacity.backing_uid:
                raise AllocationConflict('deployment city site grant unavailable')
            owned = [c for c in claims if c['id'] != claim_id and c['owner_kind'] == 'allocation'
                     and c['owner_ref'] == owner_ref and c['site_id'] == site_id and c['backing_id'] == capacity.backing_id]
            if (sum(c['cpu_millicores'] for c in owned) + cpu_millicores > grant['cpu_millicores']
                    or sum(c['memory_bytes'] for c in owned) + memory_bytes > grant['memory_mib']*1024**2):
                raise AllocationConflict('deployment city site grant exceeded')
        pending_cpu, pending_memory, site_cpu, site_memory = 0, 0, 0, 0
        native = {row[0]: row[1:] for row in capacity.native_pods}
        claim_ids = {claim['id'] for claim in claims}
        if any(identifier not in claim_ids for identifier, *_ in capacity.materialized_claims):
            raise AllocationConflict('materialized deployment authority missing')
        for claim in claims:
            if old is not None and claim['id'] == claim_id:
                continue
            if (claim['backing_id'] == capacity.backing_id) != (claim['backing_uid'] == capacity.backing_uid):
                raise AllocationConflict('deployment physical backing alias or incarnation changed')
            if claim['backing_id'] != capacity.backing_id:
                continue
            materialized_cpu, materialized_memory = 0, 0
            verified_now = [(uid, cpu, memory) for identifier, uid, cpu, memory in capacity.materialized_claims
                            if identifier == claim['id']]
            materialized_rows = verified_now or claim['payload'].get('native_pods', [])
            for uid, cpu, memory in materialized_rows:
                if uid not in native:
                    if verified_now:
                        raise AllocationConflict('materialized deployment Pod absent from census')
                    continue
                if (claim['status'] not in {'committed', 'dispatch_unknown'}
                        or native[uid] != (claim['site_id'], cpu, memory)):
                    raise AllocationConflict('deployment native accounting changed')
                materialized_cpu += cpu
                materialized_memory += memory
            if materialized_cpu > claim['cpu_millicores'] or materialized_memory > claim['memory_bytes']:
                raise AllocationConflict('materialized deployment exceeds admitted envelope')
            remaining_cpu = max(0, claim['cpu_millicores'] - materialized_cpu)
            remaining_memory = max(0, claim['memory_bytes'] - materialized_memory)
            pending_cpu += remaining_cpu
            pending_memory += remaining_memory
            if claim['site_id'] == site_id:
                site_cpu += remaining_cpu
                site_memory += remaining_memory
        if (capacity.occupied_cpu_millicores + pending_cpu + cpu_millicores > capacity.cpu_millicores
                or capacity.occupied_memory_bytes + pending_memory + memory_bytes > capacity.memory_bytes):
            raise AllocationConflict('deployment shared host capacity exceeded')
        if site_id is not None:
            usage = {row[0]: row[1:] for row in capacity.site_usage}
            if site_id not in usage:
                raise AllocationConflict('deployment site census incomplete')
            if (usage[site_id][0] + site_cpu + cpu_millicores > ceilings[site_id][0]
                    or usage[site_id][1] + site_memory + memory_bytes > ceilings[site_id][1]):
                raise AllocationConflict('deployment fixed site cap exceeded')
        payload = dict(request=immutable, catalog_digest=catalog_digest,
            writer_revisions=list(capacity.writer_revisions), evidence_ref=capacity.evidence_ref,
            observed_at=capacity.observed_at.isoformat())
        if current_capacity:
            capacity.assert_write_current(operation_id=operation_id, owner_kind=owner_kind, owner_ref=owner_ref)
            payload['bootstrap_basis'] = capacity.basis.to_record()
        elif registration_batch_id is not None:
            payload['registration_batch_id'] = registration_batch_id
        else:
            payload['expires_at'] = capacity.expires_at.isoformat()
        stamp = self.clock()
        if old is not None:
            db.execute('UPDATE city_deployment_claims SET revision=revision+1,payload_json=?,updated_at=? WHERE id=?',
                       (dumps(payload), stamp, claim_id))
            return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
        try:
            db.execute('INSERT INTO city_deployment_claims VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (claim_id, owner_kind, owner_ref, operation_id, target_key, capacity.backing_id,
                 capacity.backing_uid, site_id, cpu_millicores, memory_bytes, 1, 'held',
                 dumps(payload), stamp, stamp))
        except IntegrityError as exc:
            raise AllocationConflict('deployment target or operation already owned') from exc
        return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())

    def claim_deployment_dispatch(self, claim_id: str, expected_revision: int, *, current_capacity=None) -> dict:
        """One process may send once. Crash after this transaction means unknown."""
        require_id(claim_id)
        require_revision(expected_revision)
        with self.write() as db:
            row = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
            if row is None or row['revision'] != expected_revision or row['status'] != 'held':
                raise AllocationConflict('deployment already dispatched or revision changed')
            if row['payload'].get('registration_batch_id') is not None:
                raise AllocationConflict('deployment claim is managed by a resident registration batch')
            now = datetime.fromtimestamp(self.clock(), timezone.utc)
            if type(current_capacity) is BootstrapDeploymentCapacityReceipt:
                if current_capacity.basis.reconciliation_claim is not None:
                    raise AllocationConflict('Bootstrap readback-only basis cannot dispatch CREATE')
                current_capacity.assert_write_current(operation_id=row['operation_id'],
                    owner_kind=row['owner_kind'], owner_ref=row['owner_ref'])
                if (row['payload'].get('bootstrap_basis') is not None
                        and row['payload']['bootstrap_basis'] != current_capacity.basis.to_record()):
                    raise AllocationConflict('deployment current basis changed before dispatch')
            elif row['payload'].get('bootstrap_basis') is not None or not iso_datetime(row['payload']['observed_at'], normalize_z=False) <= now < iso_datetime(row['payload']['expires_at'], normalize_z=False):
                raise AllocationConflict('deployment admission expired before dispatch')
            catalog_digest, _ = _city_site_ceilings(self.site_catalog_reader)
            if catalog_digest != row['payload']['catalog_digest']:
                raise AllocationConflict('deployment site catalog changed')
            db.execute("UPDATE city_deployment_claims SET status='dispatch_unknown',revision=revision+1,updated_at=? WHERE id=?",
                       (self.clock(), claim_id))
            return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())

    def commit_deployment(self, receipt: DeploymentReadback, *, current_capacity=None) -> dict:
        if type(receipt) is not DeploymentReadback:
            raise AllocationConflict('typed native deployment readback required')
        with self.write() as db:
            return self._commit_deployment(db, receipt, current_capacity=current_capacity)

    def _commit_deployment(self, db, receipt, *, current_capacity=None, registration_batch_id=None):
        row = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (receipt.claim_id,)).fetchone())
        now = datetime.fromtimestamp(self.clock(), timezone.utc)
        if row is None:
            raise AllocationConflict('deployment readback unavailable')
        if row['payload'].get('registration_batch_id') != registration_batch_id:
            raise AllocationConflict('deployment claim belongs to another registration writer')
        if type(current_capacity) is BootstrapDeploymentCapacityReceipt:
            if (current_capacity.basis.reconciliation_claim is not None
                    and current_capacity.basis.reconciliation_claim != row['id']):
                raise AllocationConflict('Bootstrap readback-only claim differs')
            current_capacity.assert_write_current(operation_id=row['operation_id'],
                owner_kind=row['owner_kind'], owner_ref=row['owner_ref'])
        elif registration_batch_id is None and (row['payload'].get('bootstrap_basis') is not None
                or not age_fresh((now-receipt.observed_at).total_seconds(), NO_SKEW_WINDOW)):
            raise AllocationConflict('deployment readback unavailable or stale')
        request = row['payload']['request']
        if receipt.request_digest != request['request_digest'] or receipt.node_uid != request['node_uid']:
            raise AllocationConflict('deployment readback identity changed')
        if row['status'] == 'committed':
            if row['payload'].get('pod_uid') != receipt.pod_uid:
                raise AllocationConflict('deployment native incarnation changed')
        elif row['status'] != 'dispatch_unknown':
            raise AllocationConflict('deployment was not dispatched')
        if (sum(p[1] for p in receipt.native_pods) > row['cpu_millicores']
                or sum(p[2] for p in receipt.native_pods) > row['memory_bytes']):
            raise AllocationConflict('deployment native amount exceeds admitted envelope')
        body = dict(row['payload'], pod_uid=receipt.pod_uid, native_pods=receipt.native_pods, resource_version=receipt.pod_resource_version,
                    readback_evidence_ref=receipt.evidence_ref, readback_at=receipt.observed_at.isoformat())
        db.execute("UPDATE city_deployment_claims SET status='committed',revision=revision+1,payload_json=?,updated_at=? WHERE id=?",
                   (dumps(body), self.clock(), receipt.claim_id))
        return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (receipt.claim_id,)).fetchone())

    def release_deployment(self, receipt: DeploymentAbsenceReadback) -> dict:
        """Unknown creation is never released from a negative lookup alone."""
        if type(receipt) is not DeploymentAbsenceReadback:
            raise AllocationConflict('typed deployment absence readback required')
        with self.write() as db:
            row = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (receipt.claim_id,)).fetchone())
            now = datetime.fromtimestamp(self.clock(), timezone.utc)
            if (row is None or row['status'] != 'committed'
                    or self._registration_claim_in_progress(db, receipt.claim_id)
                    or not age_fresh((now-receipt.observed_at).total_seconds(), NO_SKEW_WINDOW)
                    or row['payload'].get('pod_uid') != receipt.removed_uid
                    or row['payload']['request']['node_uid'] != receipt.node_uid
                    or row['payload']['request']['request_digest'] != receipt.request_digest):
                raise AllocationConflict('deployment absence identity or settled dispatch unavailable')
            body = dict(row['payload'], removal_evidence_ref=receipt.evidence_ref,
                        removed_at=receipt.observed_at.isoformat())
            db.execute("UPDATE city_deployment_claims SET status='released',revision=revision+1,payload_json=?,updated_at=? WHERE id=?",
                       (dumps(body), self.clock(), receipt.claim_id))
            return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (receipt.claim_id,)).fetchone())

    def checkpoint_resident_replacement(self, claim_id, expected_revision, *, phase,
                                        old_uid, parent=None, evidence_ref=None, readback=None, not_sent=None,
                                        maximum_attempts=None, ue_image=None, managed_handoff=None):
        """Replace one stopped bootstrap resident without ever dropping its charge.

        The immutable CREATE request is retained. Every transition is a SQLite
        CAS; a sent CREATE is readback-only across processes. This is not a
        general rollout/release interface and cannot move a resident to a site.
        """
        require_id(claim_id)
        require_id(old_uid)
        require_revision(expected_revision)
        if managed_handoff is not None and (phase != 'delete-ready' or not_sent is not None or ue_image is not None):
            raise AllocationConflict('Managed handoff must open an exact new resident replacement')
        if ue_image is not None and (phase != 'delete-ready' or not_sent is not None
                or not isinstance(ue_image, str) or not re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', ue_image)):
            raise AllocationConflict('Immutable UE image required when opening a replacement')
        with self.write() as db:
            row = row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
            if (row is None or row['revision'] != expected_revision or row['owner_kind'] != 'bootstrap'
                    or row['site_id'] is not None or row['payload']['request']['manifest'].get('kind') != 'Pod'
                    or self._registration_claim_in_progress(db, claim_id)):
                raise AllocationConflict('resident replacement claim identity changed')
            body = dict(row['payload'])
            prior = body.get('resident_replacement')
            if prior is not None and (type(prior) is not dict
                    or type(prior.get('attempt')) is not int or type(prior.get('max_attempts')) is not int
                    or not 1 <= prior['attempt'] <= prior['max_attempts']
                    or type(prior.get('retry_exhausted')) is not bool):
                raise AllocationConflict('resident replacement attempt scope unavailable')
            if not_sent is not None:
                from backend.onprem.core.native_dispatch import NativeDispatchNotSent, KubeadmMutationKind
                if type(not_sent) is not NativeDispatchNotSent:
                    raise AllocationConflict('typed exact resident not-sent proof required')
                mutation = not_sent.mutation
                target = json.loads(mutation.target_json)
                action = {'delete-ready':KubeadmMutationKind.POD_DELETE,
                          'create-ready':KubeadmMutationKind.POD_CREATE}.get(phase)
                if (not not_sent.matches(mutation) or action is None or mutation.kind is not action
                        or target.get('residentReplacement') != claim_id or target.get('oldUid') != old_uid
                        or target.get('bootstrapCommissionDigest') !=
                           ((prior or {}).get('managed_handoff') or {}).get('commissionDigest', row['owner_ref'])
                        or ((prior or {}).get('managed_handoff') and target.get('handoff') != prior['managed_handoff'])
                        or type(prior) is not dict or prior.get('old_uid') != old_uid
                        or target.get('replacementAttempt') != prior['attempt']
                        or prior['retry_exhausted']
                        or prior.get('phase') != phase.replace('-ready','-unknown')
                        or row['status'] != 'dispatch_unknown'):
                    raise AllocationConflict('resident not-sent proof does not match current operation')
                replacement = dict(prior,phase=phase)
                # Reserve the next operation attempt once, under the same CAS.
                # DELETE+CREATE are normal phases of one recovery, not two
                # attempts. Only independently proven not-sent permits retry.
                if prior['attempt'] < prior['max_attempts']:
                    replacement['attempt']=prior['attempt']+1
                else:
                    replacement['retry_exhausted']=True
            elif phase == 'delete-ready':
                if (row['status'] != 'committed' or body.get('pod_uid') != old_uid
                        or prior is not None and prior.get('phase') != 'committed'
                        or type(parent) is not dict or parent.get('operationId') != row['operation_id']
                        or type(parent.get('attempt')) is not int or parent['attempt'] < 1
                        or type(maximum_attempts) is not int or maximum_attempts < 1
                        or prior is not None and prior.get('old_uid') == old_uid
                        or any(v.get('old_uid')==old_uid for v in body.get('resident_replacement_history',()))
                        or not evidence_ref):
                    raise AllocationConflict('exact settled resident replacement required')
                history = list(body.get('resident_replacement_history', []))
                if body.get('registration_batch_id') and 'replacement_origin' not in body:
                    fields = ('native_pods','pod_uid','resource_version','readback_evidence_ref','readback_at',
                              'resident_replacement','resident_replacement_history')
                    body['replacement_origin'] = dict(revision=row['revision'], updated_at=row['updated_at'],
                        payload={key:body[key] for key in fields if key in body})
                if prior is not None:
                    history.append(prior)
                body['resident_replacement_history'] = history
                replacement = dict(phase=phase, old_uid=old_uid, previous_parent=parent,
                    attempt=1, max_attempts=maximum_attempts,retry_exhausted=False,evidence_ref=evidence_ref,
                    previous_claim_revision=row['revision'], previous_claim_updated_at=row['updated_at'],
                    previous_readback={k:body.get(k) for k in
                        ('pod_uid', 'native_pods', 'resource_version', 'readback_evidence_ref', 'readback_at')})
                if managed_handoff is not None:
                    from backend.onprem.domain.city.population import resident_manifest
                    resident_manifest(self._effective_deployment_manifest(db, row), managed_handoff)
                    replacement['managed_handoff'] = dict(managed_handoff)
                if ue_image is not None:
                    manifest = self._effective_deployment_manifest(db, row)
                    annotations = manifest['metadata'].get('annotations', {})
                    containers = [c for c in manifest['spec']['containers'] if c.get('name') == 'ue']
                    if (annotations.get('cityverse.io/ue-lifecycle-owner') != 'resident-population'
                            or len(containers) != 1 or containers[0]['image'] == ue_image):
                        raise AllocationConflict('Replacement image must change only the resident UE container')
                    replacement['ue_image'] = ue_image
            else:
                previous = {'delete-unknown':'delete-ready', 'create-ready':'delete-unknown',
                            'create-unknown':'create-ready', 'committed':'create-unknown'}
                if (type(prior) is not dict or prior.get('old_uid') != old_uid
                        or prior.get('phase') != previous.get(phase) or row['status'] != 'dispatch_unknown'):
                    raise AllocationConflict('resident replacement phase changed or already sent')
                if prior['retry_exhausted']:
                    raise AllocationConflict('resident replacement attempt limit reached')
                replacement = dict(prior, phase=phase)
                if phase == 'create-ready':
                    if not evidence_ref:
                        raise AllocationConflict('resident deletion absence evidence required')
                    replacement['absence_evidence_ref'] = evidence_ref
                    body['native_pods'] = []
                if phase == 'committed':
                    request = body['request']
                    if (type(readback) is not DeploymentReadback or readback.claim_id != claim_id
                            or readback.request_digest != request['request_digest']
                            or readback.node_uid != request['node_uid'] or readback.pod_uid == old_uid
                            or tuple(readback.native_pods) != ((readback.pod_uid, row['cpu_millicores'], row['memory_bytes']),)):
                        raise AllocationConflict('resident replacement exact new incarnation required')
                    body.update(pod_uid=readback.pod_uid, native_pods=readback.native_pods,
                        resource_version=readback.pod_resource_version,
                        readback_evidence_ref=readback.evidence_ref, readback_at=readback.observed_at.isoformat())
                    replacement.update(new_uid=readback.pod_uid, readback_evidence_ref=readback.evidence_ref)
            body['resident_replacement'] = replacement
            # One unchanged capacity envelope remains held throughout deletion,
            # absence, unknown creation and commit. Never release/re-admit it.
            status = 'committed' if phase == 'committed' else 'dispatch_unknown'
            db.execute('UPDATE city_deployment_claims SET status=?,revision=revision+1,payload_json=?,updated_at=? WHERE id=?',
                (status, dumps(body), self.clock(), claim_id))
            return row_dict(db.execute('SELECT * FROM city_deployment_claims WHERE id=?', (claim_id,)).fetchone())
