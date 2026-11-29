"""Demand admission, session bindings and release of the city allocation ledger."""

from backend.onprem.core.time_codec import iso_datetime
from datetime import datetime, timezone
from hashlib import sha256
import json

from backend.onprem.domain.intents.allocations import (
    AllocationConflict, AllocationScope, DemandReleaseProof, DemandStatus, require_digest, require_id,
    require_revision, validate_transition,
)
from backend.onprem.domain.intents.allocation_ports import NativeDemandReleaseReceipt
from backend.onprem.storage.city.allocation_base import _ref
from backend.onprem.storage.core.codec import row_dict, dumps
from backend.onprem.storage.core.connection import IntegrityError, Row


class DemandRelease:
    def get_admit_request(self, principal_id: str, idempotency_key: str) -> dict | None:
        require_id(principal_id)
        require_id(idempotency_key)
        # Read the committed request mapping. Admission still rechecks its
        # idempotency key and ownership inside its fenced write transaction.
        from backend.onprem.storage.core.connection import RoundDatabase
        with RoundDatabase(self.path).readonly_connection() as db:
            db.row_factory = Row
            return row_dict(db.execute("SELECT * FROM city_allocation_requests WHERE principal_id=? "
                                   "AND action='admit_demand' AND idempotency_key=?",
                                   (principal_id, idempotency_key)).fetchone())

    def _admission_result(self, db, allocation_id: str, demand_id: str) -> dict:
        owner = row_dict(db.execute("SELECT * FROM city_allocations WHERE id=?",
                                (allocation_id,)).fetchone())
        demand = row_dict(db.execute("SELECT * FROM city_demands WHERE id=?",
                                 (demand_id,)).fetchone())
        leases = list(db.execute("SELECT resource_id,revision FROM city_dependency_leases WHERE demand_id=? AND status!='released'",
                                 (demand_id,)))
        lease_versions = {row["resource_id"]: row["revision"] for row in leases}
        if len(lease_versions) != len(leases):
            raise AllocationConflict("multiple live lease scopes require explicit scope authorization")
        prepared = db.execute('SELECT prepared_json FROM city_demand_preparations WHERE demand_id=?', (demand_id,)).fetchone()
        members = json.loads(prepared[0])['scope'] if prepared else {}
        return {"allocation": owner, "demand": demand,
                "scope_members": {"lease_versions": lease_versions,
                                  "reservation_ids": [],
                                  "evidence_refs": members.get('evidence_refs', []),
                                  "allowed_actions": members.get('allowed_actions', []),
                                  "target_ids": members.get('target_ids', [])}}

    def admit_city_demand(self, *, principal_id: str, allocation_id: str,
                          infrastructure_intent_id: str, demand_id: str, round_id: str,
                          catalog_ref: dict, budget_ref: dict, demand_ref: dict,
                          continuity_policy: dict, idempotency_key: str,
                          request_digest: str) -> dict:
        """One writer transaction creates or reuses the city and claims its round."""
        for value in (principal_id, allocation_id, infrastructure_intent_id,
                      demand_id, round_id, idempotency_key):
            require_id(value)
        require_digest(request_digest)
        for value in (catalog_ref, budget_ref, demand_ref):
            _ref(value)
        from backend.onprem.domain.scenarios.lifecycle import require_continuity_policy
        require_continuity_policy(continuity_policy, internal=True)
        with self.write() as db:
            previous = db.execute("SELECT * FROM city_allocation_requests WHERE principal_id=? "
                                  "AND action='admit_demand' AND idempotency_key=?",
                                  (principal_id, idempotency_key)).fetchone()
            if previous is not None:
                if (previous["request_digest"] != request_digest
                        or previous["allocation_id"] != allocation_id or previous["result_id"] != demand_id):
                    raise AllocationConflict("city admission idempotency key reused")
                owner = db.execute("SELECT * FROM city_allocations WHERE id=?", (allocation_id,)).fetchone()
                demand = db.execute("SELECT * FROM city_demands WHERE id=?", (demand_id,)).fetchone()
                if owner is None or demand is None or demand["round_id"] != round_id:
                    raise AllocationConflict("city admission receipt is incomplete")
                return self._admission_result(db, allocation_id, demand_id)
            owner = db.execute("SELECT * FROM city_allocations WHERE id=?", (allocation_id,)).fetchone()
            now = self.clock()
            if owner is None:
                payload = {"schema_version": "cityverse.city-allocation/v1", "mode": "continuous",
                           "catalog_ref": catalog_ref, "budget_ref": budget_ref,
                           "recovery_required": False, "last_operation_id": None, "capabilities": []}
                try:
                    db.execute("INSERT INTO city_allocations VALUES (?,?,?,?,?,?,?,?,?)",
                               (allocation_id, principal_id, infrastructure_intent_id, 1,
                                "active", None, dumps(payload), now, now))
                except IntegrityError as exc:
                    raise AllocationConflict("city allocation identity conflict") from exc
                owner = db.execute("SELECT * FROM city_allocations WHERE id=?", (allocation_id,)).fetchone()
            owner_payload = json.loads(owner["payload_json"])
            if (owner["principal_id"] != principal_id
                    or owner["infrastructure_intent_id"] != infrastructure_intent_id
                    or owner["status"] != "active" or owner["active_demand_id"] is not None
                    or owner_payload.get("recovery_required") is not False
                    or owner_payload.get("catalog_ref") != catalog_ref
                    or owner_payload.get("budget_ref") != budget_ref):
                raise AllocationConflict("city allocation is not available for this round")
            demand_payload = {"schema_version": "cityverse.city-demand/v1",
                              "continuity_policy": continuity_policy, "demand_ref": demand_ref,
                              "operation_id": None, "execution_outcome": "unknown", "reason_code": None}
            try:
                db.execute("INSERT INTO city_demands VALUES (?,?,?,?,?,?,?,?,?)",
                           (demand_id, allocation_id, round_id, 1, "accepted", None,
                            dumps(demand_payload), now, now))
                changed = db.execute("UPDATE city_allocations SET revision=revision+1,"
                                     "active_demand_id=?,updated_at=? WHERE id=? AND revision=? "
                                     "AND status='active' AND active_demand_id IS NULL",
                                     (demand_id, now, allocation_id, owner["revision"])).rowcount
                if changed != 1:
                    raise AllocationConflict("city admission revision changed")
                db.execute("INSERT INTO city_allocation_requests VALUES (?,?,?,?,?,?)",
                           (principal_id, "admit_demand", idempotency_key, request_digest,
                            allocation_id, demand_id))
            except IntegrityError as exc:
                raise AllocationConflict("city demand identity conflict") from exc
            return self._admission_result(db, allocation_id, demand_id)

    def publish_session_bindings(self, *, observation, expected_demand_revision):
        from datetime import timezone
        from backend.onprem.domain.intents.infrastructure import NativeDemandObservation, wire, digest
        from backend.onprem.core.time_codec import fresh
        from backend.onprem.core.time_codec import instant
        if type(observation) is not NativeDemandObservation:
            raise AllocationConflict('Typed native session observation required')
        o = observation
        principal_id, allocation_id, demand_id, round_id = o.principal_id, o.allocation_id, o.demand_id, o.round_id
        expected_allocation_revision = o.allocation_revision
        expected_round_sequence, expected_generation = o.expected_round_sequence, o.expected_generation
        if (o.principal_id, o.allocation_id, o.demand_id, o.round_id, o.allocation_revision, o.demand_revision,
                o.expected_round_sequence, o.expected_generation) != (principal_id, allocation_id, demand_id,
                round_id, expected_allocation_revision, expected_demand_revision, expected_round_sequence, expected_generation):
            raise AllocationConflict('Session observation authority mismatch')
        now = datetime.fromtimestamp(self.clock(), timezone.utc)
        fresh(o.observed_at, now)
        if not o.complete:
            raise AllocationConflict('Incomplete native session census')
        with self.write() as db:
            saved = db.execute('SELECT * FROM city_demand_observations WHERE demand_id=?', (demand_id,)).fetchone()
            if saved and saved['receipt_digest'] == digest(o):
                return {'bindings': [row_dict(r) for r in db.execute('SELECT * FROM city_session_bindings WHERE allocation_id=?', (allocation_id,))],
                        'scope': self._current_prepared_scope(db, demand_id), 'observation_ref': saved['evidence_ref']}
            owner = db.execute('SELECT * FROM city_allocations WHERE id=?', (allocation_id,)).fetchone()
            demand = db.execute('SELECT * FROM city_demands WHERE id=?', (demand_id,)).fetchone()
            preparation = db.execute('SELECT * FROM city_demand_preparations WHERE demand_id=?', (demand_id,)).fetchone()
            if (owner is None or demand is None or preparation is None or owner['principal_id'] != principal_id
                    or owner['active_demand_id'] != demand_id or owner['revision'] != expected_allocation_revision
                    or demand['revision'] != expected_demand_revision or demand['round_id'] != round_id
                    or demand['status'] not in {'admitting_sessions', 'measuring', 'operating'}):
                raise AllocationConflict('Session binding owner, revision or state changed')
            if saved and (expected_generation != saved['generation'] or expected_round_sequence <= saved['sequence']):
                raise AllocationConflict('Stale or replaced session generation requires explicit recovery')
            p = json.loads(preparation['receipt_json'])
            if p['request_id'] != o.request_id or instant(p['lease_valid_until']) <= now:
                raise AllocationConflict('Session request changed or operating lease expired')
            paths = {path['group_id']: path for path in p['expected_paths']}
            groups = {key: set() for key in paths}
            for binding in o.bindings:
                path = paths.get(binding.group_id)
                if (path is None or any(getattr(binding, k) != path[k] for k in ('gnb_id','upf_id','endpoint_id'))
                        or any(v != 'passed' for v in binding.verdicts.values())):
                    raise AllocationConflict('Native session path or verdict invalid')
                fresh(binding.observed_at, now)
                expected_id = 'binding-' + sha256(f'{allocation_id}:{demand_id}:{binding.logical_session_id}'.encode()).hexdigest()[:40]
                if binding.binding_id != expected_id:
                    raise AllocationConflict('Native session binding identity changed')
                groups[binding.group_id].add(binding.device_id)
            if any(len(groups[key]) != path['ue_count'] for key, path in paths.items()):
                raise AllocationConflict('Native session census does not cover required UE roster')
            if p['expected_roster'] and {b.device_id for b in o.bindings} != set(p['expected_roster']):
                raise AllocationConflict('Native device roster changed')
            for binding in o.bindings:
                old = db.execute('SELECT * FROM city_session_bindings WHERE id=?', (binding.binding_id,)).fetchone()
                payload = wire(binding)
                payload.update(demand_id=demand_id, round_id=round_id, request_id=o.request_id,
                               generation=expected_generation, round_sequence=expected_round_sequence)
                if old:
                    if old['native_session_key'] != binding.native_session_key or old['status'] != 'serving':
                        raise AllocationConflict('Native session replacement requires recovery')
                    db.execute('UPDATE city_session_bindings SET revision=revision+1,payload_json=?,updated_at=? WHERE id=?',
                               (dumps(payload), self.clock(), binding.binding_id))
                else:
                    db.execute('INSERT INTO city_session_bindings VALUES (?,?,?,?,?,1,?,NULL,?,?,?)',
                               (binding.binding_id, allocation_id, binding.device_id, binding.logical_session_id,
                                binding.native_session_key, 'serving', dumps(payload), self.clock(), self.clock()))
            db.execute('INSERT INTO city_demand_observations VALUES (?,?,?,?,?,?) ON CONFLICT(demand_id) DO UPDATE SET '
                       'sequence=excluded.sequence,generation=excluded.generation,evidence_ref=excluded.evidence_ref,'
                       'receipt_digest=excluded.receipt_digest,receipt_json=excluded.receipt_json',
                       (demand_id, expected_round_sequence, expected_generation, o.evidence_ref, digest(o), dumps(wire(o))))
            return {'bindings': [row_dict(r) for r in db.execute('SELECT * FROM city_session_bindings WHERE allocation_id=?', (allocation_id,))],
                    'scope': self._current_prepared_scope(db, demand_id), 'observation_ref': o.evidence_ref}

    def _current_prepared_scope(self, db, demand_id):
        row = db.execute('SELECT prepared_json FROM city_demand_preparations WHERE demand_id=?', (demand_id,)).fetchone()
        if row is None:
            raise AllocationConflict('Demand preparation missing')
        value = json.loads(row[0])['scope']
        demand = db.execute('SELECT * FROM city_demands WHERE id=?', (demand_id,)).fetchone()
        owner = db.execute('SELECT * FROM city_allocations WHERE id=?', (demand['allocation_id'],)).fetchone()
        value['allocation_revision'], value['demand_revision'] = owner['revision'], demand['revision']
        return AllocationScope.from_record(value)

    def begin_demand_release(self, *, principal_id, allocation_id, demand_id, round_id,
                             idempotency_key, expected_round_sequence, deadline_at, read_only=False):
        from backend.onprem.domain.intents.infrastructure import wire
        from backend.onprem.core.time_codec import utc
        utc(deadline_at)
        if type(read_only) is not bool:
            raise AllocationConflict('Explicit release read-only mode required')
        for value in (principal_id, allocation_id, demand_id, round_id, idempotency_key):
            require_id(value)
        if type(expected_round_sequence) is not int or expected_round_sequence < 1:
            raise AllocationConflict('Release native round sequence required')
        with self.write() as db:
            previous = db.execute('SELECT value FROM city_demand_release_authority WHERE demand_id=?', (demand_id,)).fetchone()
            if previous:
                authority = json.loads(previous[0])
                if any(authority[k] != v for k,v in {'principal_id':principal_id,'allocation_id':allocation_id,
                    'round_id':round_id,'idempotency_key':idempotency_key}.items()):
                    raise AllocationConflict('Release command authority changed')
                if (authority.get('release_mode') == 'read_only_reconciliation') != read_only:
                    raise AllocationConflict('Release command mode cannot change')
                return authority
            owner = db.execute('SELECT * FROM city_allocations WHERE id=?', (allocation_id,)).fetchone()
            demand = db.execute('SELECT * FROM city_demands WHERE id=?', (demand_id,)).fetchone()
            if (owner is None or demand is None or owner['principal_id'] != principal_id
                    or owner['active_demand_id'] != demand_id or owner['status'] != 'active'
                    or demand['allocation_id'] != allocation_id or demand['round_id'] != round_id
                    or demand['status'] not in {'admitting_sessions','measuring','operating','draining_demand'}
                    or json.loads(owner['payload_json']).get('recovery_required')):
                raise AllocationConflict('Release demand authority changed')
            scope = self._current_prepared_scope(db, demand_id).to_record()
            if demand['status'] != 'draining_demand':
                db.execute("UPDATE city_demands SET status='draining_demand',revision=revision+1,updated_at=? WHERE id=?",
                           (self.clock(), demand_id))
                scope['demand_revision'] += 1
            deadline = min(deadline_at, AllocationScope.from_record(scope).valid_until)
            if deadline.timestamp() <= self.clock() and not read_only:
                raise AllocationConflict('Release command deadline expired')
            scope['valid_until'] = wire(deadline)
            scope['allowed_actions'] = [] if read_only else ['release']
            token = sha256((principal_id + ':' + demand_id + ':' + idempotency_key).encode()).hexdigest()[:40]
            operation_id, native_id, round_id_command = 'release-' + token, 'native-release-' + token, 'round-release-' + token
            authority = dict(principal_id=principal_id, allocation_id=allocation_id, demand_id=demand_id,
                round_id=round_id, operation_id=operation_id, native_command_id=native_id,
                round_command_id=round_id_command, expected_allocation_revision=owner['revision'],
                expected_demand_revision=scope['demand_revision'], expected_round_sequence=expected_round_sequence,
                deadline_at=wire(deadline), idempotency_key=idempotency_key, scope=scope)
            if read_only:
                authority['release_mode'] = 'read_only_reconciliation'
            fingerprint = 'sha256:' + sha256(dumps(authority).encode()).hexdigest()
            now = self.clock()
            db.execute('INSERT INTO operations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                       (operation_id, owner['infrastructure_intent_id'], principal_id, 'release',
                        1, operation_id, fingerprint, 'running', 'city_demand_release', dumps(authority), now, now))
            db.execute('INSERT INTO city_allocation_operations VALUES (?,?,?,?,?,?,?,?,?,?)',
                       (operation_id, allocation_id, demand_id, 'demand_release', dumps(scope), fingerprint,
                        principal_id, 'demand_release', idempotency_key, now))
            db.execute('INSERT INTO city_demand_release_authority VALUES (?,?,?,?)',
                       (operation_id, native_id, demand_id, dumps(authority)))
            return authority

    def release_authority(self, command_id, *, missing_ok=False):
        require_id(command_id)
        if type(missing_ok) is not bool:
            raise AllocationConflict('Explicit authority read mode required')
        with self.connect() as db:
            row = db.execute('SELECT value FROM city_demand_release_authority WHERE native_command_id=?', (command_id,)).fetchone()
            if row is None:
                if missing_ok:
                    return None
                raise AllocationConflict('Native release command authority missing')
            return json.loads(row[0])

    def release_authority_for_round(self, round_command_id):
        """Resolve the independently persisted original child, never caller proof."""
        require_id(round_command_id)
        with self.connect() as db:
            rows = db.execute("SELECT value FROM city_demand_release_authority WHERE json_extract(value,'$.round_command_id')=?",
                              (round_command_id,)).fetchall()
            if len(rows) != 1:
                raise AllocationConflict('Unique round release command authority missing')
            return json.loads(rows[0][0])

    def reconcile_demand_release(self, *, operation_id, receipt, expected_demand_revision):
        """Advance only the original recovery chain after exact native readback."""
        from backend.onprem.domain.intents.infrastructure import wire
        if type(receipt) is not NativeDemandReleaseReceipt:
            raise AllocationConflict('Typed release recovery receipt required')
        with self.write() as db:
            row = db.execute('SELECT value FROM city_demand_release_authority WHERE operation_id=?', (operation_id,)).fetchone()
            if row is None:
                raise AllocationConflict('Release recovery authority missing')
            authority = json.loads(row[0])
            if any(getattr(receipt, k) != authority[a] for k,a in (('operation_id','operation_id'),
                ('command_id','native_command_id'),('allocation_id','allocation_id'),('demand_id','demand_id'),('round_id','round_id'))):
                raise AllocationConflict('Release readback command changed')
            demand = db.execute('SELECT * FROM city_demands WHERE id=?', (receipt.demand_id,)).fetchone()
            owner = db.execute('SELECT * FROM city_allocations WHERE id=?', (receipt.allocation_id,)).fetchone()
            if (demand['status'] != 'recovery_required' or demand['resume_status'] != 'draining_demand'
                    or demand['revision'] != expected_demand_revision
                    or expected_demand_revision != authority['expected_demand_revision'] + 1
                    or owner['revision'] != authority['expected_allocation_revision'] + 1):
                raise AllocationConflict('Release recovery version chain changed')
            from backend.onprem.core.time_codec import fresh
            fresh(receipt.observed_at, datetime.fromtimestamp(self.clock(), timezone.utc))
            body = json.loads(owner['payload_json'])
            body['recovery_required'] = False
            db.execute("UPDATE city_demands SET status='draining_demand',resume_status=NULL,revision=revision+1 WHERE id=?", (receipt.demand_id,))
            db.execute('UPDATE city_allocations SET revision=revision+1,payload_json=? WHERE id=?', (dumps(body), receipt.allocation_id))
            authority['expected_demand_revision'] = demand['revision'] + 1
            authority['expected_allocation_revision'] = owner['revision'] + 1
            authority['scope']['demand_revision'] = authority['expected_demand_revision']
            authority['scope']['allocation_revision'] = authority['expected_allocation_revision']
            authority['recovery_receipt'] = wire(receipt)
            db.execute('UPDATE city_demand_release_authority SET value=? WHERE operation_id=?', (dumps(authority), operation_id))
            db.execute('UPDATE city_allocation_operations SET scope_json=? WHERE operation_id=?', (dumps(authority['scope']), operation_id))
            return authority

    def get_allocation(self, allocation_id: str, principal_id: str | None = None) -> dict | None:
        require_id(allocation_id)
        with self.connect() as db:
            if principal_id is None:
                row = db.execute("SELECT * FROM city_allocations WHERE id=?", (allocation_id,)).fetchone()
            else:
                require_id(principal_id)
                row = db.execute("SELECT * FROM city_allocations WHERE id=? AND principal_id=?",
                                 (allocation_id, principal_id)).fetchone()
            return row_dict(row)

    def get_demand(self, demand_id: str) -> dict | None:
        require_id(demand_id)
        with self.connect() as db:
            return row_dict(db.execute("SELECT * FROM city_demands WHERE id=?", (demand_id,)).fetchone())

    def update_demand_with_cas(self, demand_id: str, expected_revision: int, *, status: str,
                               resume_status: str | None = None) -> dict:
        require_id(demand_id)
        require_revision(expected_revision)
        if status == "released":
            raise AllocationConflict("use atomic demand release handoff")
        with self.write() as db:
            current = db.execute("SELECT * FROM city_demands WHERE id=?", (demand_id,)).fetchone()
            if current is None or current["revision"] != expected_revision:
                raise AllocationConflict("demand revision changed")
            prior_resume = current["resume_status"]
            validate_transition(DemandStatus, current["status"], status,
                                resume_status=prior_resume if current["status"] in {"blocked", "recovery_required"} else resume_status,
                                proof_ref=None)
            next_resume = current["status"] if status in {"blocked", "recovery_required"} else None
            payload = json.loads(current["payload_json"])
            changed = db.execute("UPDATE city_demands SET revision=revision+1,status=?,resume_status=?,payload_json=?,updated_at=? "
                                 "WHERE id=? AND revision=? AND status=?",
                                 (status, next_resume, dumps(payload), self.clock(), demand_id,
                                  expected_revision, current["status"])).rowcount
            if changed != 1:
                raise AllocationConflict("demand revision changed")
            if status == "recovery_required":
                owner = db.execute("SELECT payload_json FROM city_allocations WHERE id=?",
                                   (current["allocation_id"],)).fetchone()
                owner_payload = json.loads(owner["payload_json"])
                owner_payload["recovery_required"] = True
                db.execute("UPDATE city_allocations SET revision=revision+1,payload_json=?,updated_at=? WHERE id=?",
                           (dumps(owner_payload), self.clock(), current["allocation_id"]))
            return row_dict(db.execute("SELECT * FROM city_demands WHERE id=?", (demand_id,)).fetchone())

    def claim(self, allocation_id: str, demand_id: str, expected_revision: int) -> dict:
        """Activate one accepted demand and advance the allocation authority together."""
        for value in (allocation_id, demand_id):
            require_id(value)
        require_revision(expected_revision)
        with self.write() as db:
            current = db.execute("SELECT * FROM city_allocations WHERE id=?", (allocation_id,)).fetchone()
            demand = db.execute("SELECT * FROM city_demands WHERE id=? AND allocation_id=?", (demand_id, allocation_id)).fetchone()
            if (current is None or current["revision"] != expected_revision or current["status"] != "active"
                    or current["active_demand_id"] is not None or demand is None or demand["status"] != "accepted"):
                raise AllocationConflict("demand claim conflict")
            db.execute("UPDATE city_demands SET revision=revision+1,status='planning_infrastructure',updated_at=? WHERE id=? AND revision=?",
                       (self.clock(), demand_id, demand["revision"]))
            changed = db.execute("UPDATE city_allocations SET revision=revision+1,active_demand_id=?,updated_at=? "
                                 "WHERE id=? AND revision=? AND status='active' AND active_demand_id IS NULL",
                                 (demand_id, self.clock(), allocation_id, expected_revision)).rowcount
            if changed != 1:
                raise AllocationConflict("allocation revision changed")
            return row_dict(db.execute("SELECT * FROM city_allocations WHERE id=?", (allocation_id,)).fetchone())

    def verify_demand_release(self, proof: DemandReleaseProof) -> bool:
        if not isinstance(proof, DemandReleaseProof):
            raise TypeError("typed demand release proof required")
        with self.connect() as db:
            demand = db.execute("SELECT * FROM city_demands WHERE id=? AND round_id=? AND allocation_id=?",
                                (proof.demand_id, proof.round_id, proof.allocation_id)).fetchone()
            if demand is None or demand["status"] != "released":
                raise AllocationConflict("demand release is not durable")
            payload = json.loads(demand["payload_json"])
            recorded = payload.get("release_proof")
            if (not isinstance(recorded, dict) or recorded.get("observed_at") != proof.observed_at.isoformat()
                    or any(recorded.get(name) != getattr(proof, name)
                    for name in ("evidence_ref", "traffic_stop_ref", "policy_release_ref",
                                 "admission_release_ref", "lease_release_ref"))):
                raise AllocationConflict("demand release proof mismatch")
            if db.execute("SELECT 1 FROM city_dependency_leases WHERE demand_id=? AND status!='released' LIMIT 1",
                          (proof.demand_id,)).fetchone() is not None:
                raise AllocationConflict('demand still has adopted dependency leases')
            if db.execute("SELECT 1 FROM city_allocation_outbox o JOIN city_allocation_operations a "
                          "ON a.operation_id=o.operation_id WHERE a.demand_id=? AND o.status!='confirmed' LIMIT 1",
                          (proof.demand_id,)).fetchone() is not None:
                raise AllocationConflict("demand has pending child command")
            return True

    def verify_round_completion_handoff(self, command_id: str) -> dict:
        """Authenticate one pending round handoff without treating it as confirmed.

        The round consumer still needs trusted native readback of every proof ref.
        All city records are read from one SQLite snapshot before that readback.
        """
        require_id(command_id)
        with self.connect() as db:
            db.execute("BEGIN")
            outbox = db.execute("SELECT * FROM city_allocation_outbox WHERE command_id=?", (command_id,)).fetchone()
            if (outbox is None or outbox["child_key"] != "round_completion"
                    or outbox["target"] != "round-ledger"
                    or outbox["status"] not in {"prepared", "dispatched", "unknown"}):
                raise AllocationConflict("round completion handoff is unavailable")
            payload = json.loads(outbox["payload_json"])
            expected_keys = {"schema_version", "allocation_id", "demand_id", "round_id",
                             "expected_sequence", "release_proof"}
            if (not isinstance(payload, dict) or set(payload) != expected_keys
                    or payload["schema_version"] != "cityverse.round-completion/v1"
                    or type(payload["expected_sequence"]) is not int or payload["expected_sequence"] < 0):
                raise AllocationConflict("invalid round completion handoff")
            operation = db.execute("SELECT * FROM city_allocation_operations WHERE operation_id=?",
                                   (outbox["operation_id"],)).fetchone()
            demand = db.execute("SELECT * FROM city_demands WHERE id=?", (payload["demand_id"],)).fetchone()
            allocation = db.execute("SELECT * FROM city_allocations WHERE id=?", (payload["allocation_id"],)).fetchone()
            if (operation is None or demand is None or allocation is None
                    or operation["purpose"] != "demand_release"
                    or operation["allocation_id"] != payload["allocation_id"]
                    or operation["demand_id"] != payload["demand_id"]
                    or operation["actor_id"] != allocation["principal_id"]
                    or demand["allocation_id"] != payload["allocation_id"]
                    or demand["round_id"] != payload["round_id"] or demand["status"] != "released"):
                raise AllocationConflict("round completion authority mismatch")
            scope_record = json.loads(operation["scope_json"])
            scope = AllocationScope.from_record(scope_record)
            native_authority = db.execute('SELECT value FROM city_demand_release_authority WHERE operation_id=?',
                                          (outbox['operation_id'],)).fetchone()
            original = json.loads(native_authority[0]) if native_authority else None
            local_read_only = original is not None and original.get('release_mode') == 'read_only_reconciliation'
            if local_read_only and (scope.allowed_actions or original.get('scope') != scope_record
                    or original.get('operation_id') != outbox['operation_id']
                    or original.get('expected_allocation_revision') != scope.allocation_revision
                    or original.get('expected_demand_revision') != scope.demand_revision
                    or iso_datetime(original['deadline_at']) != scope.valid_until):
                raise AllocationConflict('Read-only round completion scope changed')
            if (scope.allocation_id != payload["allocation_id"] or scope.demand_id != payload["demand_id"]
                    or scope.principal_id != allocation["principal_id"]
                    or scope.infrastructure_intent_id != allocation["infrastructure_intent_id"]
                    or scope.allocation_revision >= allocation["revision"]
                    or scope.demand_revision + 1 != demand["revision"]
                    or ("release" not in scope.allowed_actions and not local_read_only)):
                raise AllocationConflict("round completion scope mismatch")
            recorded = json.loads(demand["payload_json"]).get("release_proof")
            required_proof = {"evidence_ref", "traffic_stop_ref", "policy_release_ref",
                              "admission_release_ref", "lease_release_ref", "observed_at"}
            if (not isinstance(recorded, dict) or set(recorded) != required_proof
                    or payload["release_proof"] != recorded or recorded["lease_release_ref"] != command_id):
                raise AllocationConflict("round completion proof mismatch")
            proof = DemandReleaseProof(payload["demand_id"], payload["round_id"], payload["allocation_id"],
                                       recorded["evidence_ref"], iso_datetime(recorded["observed_at"], normalize_z=False),
                                       recorded["traffic_stop_ref"], recorded["policy_release_ref"],
                                       recorded["admission_release_ref"], recorded["lease_release_ref"])
            if native_authority:
                if (original['round_command_id'] != command_id or original['round_id'] != proof.round_id
                        or original['allocation_id'] != proof.allocation_id or original['demand_id'] != proof.demand_id
                        or original['expected_round_sequence'] != payload['expected_sequence']
                        or original['principal_id'] != scope.principal_id):
                    raise AllocationConflict('Original release handoff authority changed')
            elif proof.observed_at > scope.valid_until:
                raise AllocationConflict("round completion proof exceeded scope deadline")
            leases = db.execute('SELECT * FROM city_dependency_leases WHERE demand_id=?',
                                (payload['demand_id'],)).fetchall()
            matching = [lease for lease in leases
                        if lease["resource_id"] in scope.lease_versions
                        and lease["revision"] == scope.lease_versions[lease["resource_id"]] + 1
                        and json.loads(lease["payload_json"]).get("proof_ref") == proof.evidence_ref]
            if (any(lease["status"] != "released" for lease in leases)
                    or len(matching) != len(scope.lease_versions)
                    or {lease["resource_id"] for lease in matching} != set(scope.lease_versions)):
                raise AllocationConflict("round completion leases mismatch")
            pending = db.execute("SELECT o.command_id FROM city_allocation_outbox o "
                                 "JOIN city_allocation_operations a ON a.operation_id=o.operation_id "
                                 "WHERE a.demand_id=? AND o.status!='confirmed'", (payload["demand_id"],)).fetchall()
            if len(pending) != 1 or pending[0]["command_id"] != command_id:
                raise AllocationConflict("other pending child command blocks round completion")
            return {"command_id": command_id, "round_id": proof.round_id,
                    "allocation_id": proof.allocation_id, "demand_id": proof.demand_id,
                    "expected_sequence": payload["expected_sequence"], "release_proof": proof}

    def close_application_demand(self, *, round_id, principal_id, command_key, round_authority):
        """Close only the completed application's demand; retain native sessions/NFs.

        Typed scenario startup does not acquire per-demand resource leases.
        Such leases or unresolved commands require their own explicit reconciliation,
        never a silent release/retirement here.
        """
        from backend.onprem.storage.rounds.authority import ScenarioAuthority
        if type(round_authority) is not ScenarioAuthority:
            raise AllocationConflict('Durable scenario authority required')
        completion = round_authority.read_application_handoff_completion(round_id,
            principal_id=principal_id, command_key=command_key)
        allocation_id, demand_id = completion['allocationId'], completion['demandId']
        proof = dict(roundId=round_id, commandKey=command_key,
                     resultId=completion['releaseProof']['resultId'], applicationOnly=True)
        with self.write() as db:
            allocation = db.execute('SELECT * FROM city_allocations WHERE id=?', (allocation_id,)).fetchone()
            demand = db.execute('SELECT * FROM city_demands WHERE id=?', (demand_id,)).fetchone()
            if (allocation is None or demand is None or allocation['principal_id'] != principal_id
                    or demand['allocation_id'] != allocation_id or demand['round_id'] != round_id):
                raise AllocationConflict('Application demand ownership changed')
            body = json.loads(demand['payload_json'])
            if demand['status'] == 'released':
                if body.get('application_handoff') != proof:
                    raise AllocationConflict('Application demand completion differs')
                return row_dict(demand)
            if allocation['status'] != 'active' or allocation['active_demand_id'] != demand_id:
                raise AllocationConflict('Application demand is not current')
            if db.execute("SELECT 1 FROM city_dependency_leases WHERE demand_id=? AND status!='released'", (demand_id,)).fetchone():
                raise AllocationConflict('Per-demand network leases require explicit reconciliation')
            if db.execute("SELECT 1 FROM city_allocation_outbox o JOIN city_allocation_operations a "
                          "ON a.operation_id=o.operation_id WHERE a.demand_id=? AND o.status!='confirmed'",
                          (demand_id,)).fetchone():
                raise AllocationConflict('Application demand has unresolved child commands')
            body['application_handoff'] = proof
            now = self.clock()
            db.execute("UPDATE city_demands SET status='released',revision=revision+1,payload_json=?,updated_at=? WHERE id=?",
                       (dumps(body), now, demand_id))
            db.execute('UPDATE city_allocations SET active_demand_id=NULL,revision=revision+1,updated_at=? WHERE id=?',
                       (now, allocation_id))
            return row_dict(db.execute('SELECT * FROM city_demands WHERE id=?', (demand_id,)).fetchone())

    def commit_demand_release(self, receipt: NativeDemandReleaseReceipt, *,
                              expected_allocation_revision: int,
                              expected_demand_revision: int,
                              round_command_id: str, expected_round_sequence: int) -> DemandReleaseProof:
        """Commit exact consumer release and the round handoff command together."""
        if not isinstance(receipt, NativeDemandReleaseReceipt):
            raise TypeError("native release receipt required")
        require_revision(expected_allocation_revision)
        require_revision(expected_demand_revision)
        require_id(round_command_id)
        if type(expected_round_sequence) is not int or expected_round_sequence < 0:
            raise ValueError("invalid round sequence")
        proof = DemandReleaseProof(
            receipt.demand_id, receipt.round_id, receipt.allocation_id, receipt.evidence_ref,
            receipt.observed_at, receipt.traffic_stop_ref, receipt.policy_release_ref,
            receipt.admission_release_ref, round_command_id,
        )
        now = self.clock()
        with self.write() as db:
            allocation = db.execute("SELECT * FROM city_allocations WHERE id=?", (receipt.allocation_id,)).fetchone()
            demand = db.execute("SELECT * FROM city_demands WHERE id=? AND allocation_id=? AND round_id=?",
                                (receipt.demand_id, receipt.allocation_id, receipt.round_id)).fetchone()
            if allocation is None or allocation["revision"] != expected_allocation_revision or demand is None \
                    or demand["revision"] != expected_demand_revision or demand["status"] != "draining_demand":
                raise AllocationConflict("release authority revision changed")
            if json.loads(allocation["payload_json"]).get("recovery_required") is not False:
                raise AllocationConflict("allocation has unresolved recovery")
            if allocation["status"] not in {"active", "releasing"}:
                raise AllocationConflict("allocation is not releasable")
            link = db.execute("SELECT * FROM city_allocation_operations WHERE operation_id=? AND allocation_id=? "
                              "AND demand_id=? AND purpose='demand_release'",
                              (receipt.operation_id, receipt.allocation_id, receipt.demand_id)).fetchone()
            if link is None:
                raise AllocationConflict("release operation link missing")
            scope = AllocationScope.from_record(json.loads(link["scope_json"]))
            authority_row = db.execute('SELECT value FROM city_demand_release_authority WHERE operation_id=?', (receipt.operation_id,)).fetchone()
            if authority_row:
                authority = json.loads(authority_row[0])
                if (receipt.command_id != authority['native_command_id'] or round_command_id != authority['round_command_id']
                        or expected_round_sequence != authority['expected_round_sequence']
                        or receipt.round_id != authority['round_id'] or scope.principal_id != authority['principal_id']):
                    raise AllocationConflict('Release child command changed')
                from backend.onprem.core.time_codec import fresh
                fresh(receipt.observed_at, datetime.fromtimestamp(now, timezone.utc))
            if (scope.allocation_id != receipt.allocation_id or scope.demand_id != receipt.demand_id
                    or scope.principal_id != allocation["principal_id"]
                    or scope.infrastructure_intent_id != allocation["infrastructure_intent_id"]
                    or link["actor_id"] != allocation["principal_id"]
                    or (authority_row is None and receipt.observed_at > scope.valid_until)
                    or scope.allocation_revision != expected_allocation_revision
                    or scope.demand_revision != expected_demand_revision):
                raise AllocationConflict("release scope revision changed")
            if db.execute("SELECT 1 FROM city_allocation_outbox o JOIN city_allocation_operations a "
                          "ON a.operation_id=o.operation_id WHERE a.demand_id=? AND o.status!='confirmed' LIMIT 1",
                          (receipt.demand_id,)).fetchone() is not None:
                raise AllocationConflict("unresolved child command blocks release")
            leases = [('city_dependency_leases', lease) for lease in db.execute(
                "SELECT * FROM city_dependency_leases WHERE demand_id=? AND status!='released'", (receipt.demand_id,))]
            if len({r["resource_id"] for _, r in leases}) != len(leases) or set(scope.lease_versions) != {r["resource_id"] for _, r in leases}:
                raise AllocationConflict("release lease set differs from scope")
            for table, lease in leases:
                if scope.lease_versions[lease["resource_id"]] != lease["revision"]:
                    raise AllocationConflict("lease revision changed")
                payload = json.loads(lease["payload_json"])
                payload["proof_ref"] = receipt.evidence_ref
                if db.execute(f"UPDATE {table} SET revision=revision+1,status='released',payload_json=?,updated_at=? "
                              "WHERE id=? AND revision=? AND status=?",
                              (dumps(payload), now, lease["id"], lease["revision"], lease["status"])).rowcount != 1:
                    raise AllocationConflict("lease revision changed")
            body = json.loads(demand["payload_json"])
            authority_row = db.execute('SELECT value FROM city_demand_release_authority WHERE operation_id=?', (receipt.operation_id,)).fetchone()
            if authority_row:
                authority = json.loads(authority_row[0])
                if receipt.command_id != authority['native_command_id'] or round_command_id != authority['round_command_id']:
                    raise AllocationConflict('Release child command changed')
            db.execute("UPDATE city_session_bindings SET status='retired',revision=revision+1,updated_at=? "
                       "WHERE allocation_id=? AND json_extract(payload_json,'$.demand_id')=? AND status!='retired'",
                       (now, receipt.allocation_id, receipt.demand_id))
            body["release_proof"] = {
                "evidence_ref": proof.evidence_ref,
                "traffic_stop_ref": proof.traffic_stop_ref,
                "policy_release_ref": proof.policy_release_ref,
                "admission_release_ref": proof.admission_release_ref,
                "lease_release_ref": proof.lease_release_ref,
                "observed_at": proof.observed_at.isoformat(),
            }
            if db.execute("UPDATE city_demands SET revision=revision+1,status='released',resume_status=NULL,"
                          "payload_json=?,updated_at=? WHERE id=? AND revision=? AND status='draining_demand'",
                          (dumps(body), now, receipt.demand_id, expected_demand_revision)).rowcount != 1:
                raise AllocationConflict("demand revision changed")
            if db.execute("UPDATE city_allocations SET revision=revision+1,"
                          "active_demand_id=CASE WHEN active_demand_id=? THEN NULL ELSE active_demand_id END,updated_at=? "
                          "WHERE id=? AND revision=? AND status IN ('active','releasing')",
                          (receipt.demand_id, now, receipt.allocation_id, expected_allocation_revision)).rowcount != 1:
                raise AllocationConflict("allocation revision changed")
            outbox_payload = {
                "schema_version": "cityverse.round-completion/v1", "allocation_id": receipt.allocation_id,
                "demand_id": receipt.demand_id, "round_id": receipt.round_id,
                "expected_sequence": expected_round_sequence, "release_proof": body["release_proof"],
            }
            try:
                db.execute("INSERT INTO city_allocation_outbox VALUES (?,?,?,?,?,?,?,?,?)",
                           (round_command_id, receipt.operation_id, "round_completion", "round-ledger",
                            dumps(outbox_payload), "prepared", None, now, now))
            except IntegrityError as exc:
                raise AllocationConflict("round completion command conflict") from exc
            return proof
