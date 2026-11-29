"""Read and publish round command state through the round journal."""
from __future__ import annotations
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, EXTENDED_MAX_AGE_SECONDS
import json
from copy import deepcopy

from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.lifecycle import continuous_drain_marker, maintenance_pending
from backend.onprem.storage.core.codec import dumps
from backend.onprem.storage.rounds import state as live_state
from backend.onprem.storage.rounds.store import ReceiptSQL, RoundSQL


class RoundPublications:
    def __init__(self, rounds):
        self.rounds = rounds

    def retain_completed_observation(self, round_id, generation):
        """Keep one bounded complete cohort separately from in-flight display."""
        from backend.onprem.domain.scenarios.readiness import completed_observation, observation_job_scopes
        with self.rounds.database.connection() as db:
            snapshot = self.rounds.queries.live_snapshot(round_id, _db=db)
            if (snapshot.get('roundId') != round_id or snapshot.get('generation') != generation
                    or snapshot.get('stage') not in {'measuring_baseline', 'measuring_result'}
                    or snapshot.get('cancelRequested') or snapshot.get('executionOutcome') is not None):
                raise RoundConflict('Completed observation ownership changed')
            selected = completed_observation(snapshot)
            # Never republish a retained fallback as a newly completed window.
            if selected is not snapshot or not snapshot.get('measurements'):
                return
            rows = deepcopy(snapshot['measurements'])
            for row in rows:
                row['windows'] = [{key: value for key, value in report.items() if key not in {'client', 'server'}}
                                  for report in row.get('windows', [])]
            windows = [a for a in snapshot['actions'] if a.get('kind') == 'traffic_window']
            completed = dict(schemaVersion='cityverse.completed-observation/v1',
                roundId=round_id, generation=generation, populationRevision=snapshot.get('populationRevision', 0),
                stage=snapshot.get('stage'),
                measurements=rows, observedAt=snapshot.get('observedAt'),
                maximumAge=EXTENDED_MAX_AGE_SECONDS if len(windows) > 1 else EVIDENCE_MAX_AGE_SECONDS, jobScopes=observation_job_scopes(snapshot))
            changed = RoundSQL.retain_completed_observation_cas(db, (dumps(completed, sort=False, compact=False), snapshot['sequence']+1, round_id, snapshot['sequence'])).rowcount
            if changed != 1:
                raise RoundConflict('Completed observation sequence changed')

    def begin_measurement(self, round_id, generation, stage):
        """Reset only live measurement state; never hydrate historical receipts."""
        if stage not in {'measuring_baseline','measuring_result'} or type(generation) is not int:
            raise RoundConflict('Invalid current measurement transition')
        with self.rounds.database.connection() as db:
            row = RoundSQL.latest_release_state(db).fetchone()
            if not row or row[0] != round_id or row[1]:
                raise RoundConflict('Current measurement owner changed')
            snapshot = live_state.read_current_state(db, round_id)
            if (type(snapshot.get('generation')) is not int or snapshot.get('generation') != generation or snapshot.get('stage') == 'completed'
                    or snapshot.get('executionOutcome') is not None or maintenance_pending(snapshot)):
                raise RoundConflict('Current measurement generation/state changed')
            if continuous_drain_marker(snapshot) is not None:
                raise RoundConflict('Continuous demand traffic is draining')
            sequence = snapshot['sequence']
            changed = RoundSQL.begin_measurement_cas(db, (stage,sequence+1,round_id,sequence)).rowcount
            if changed != 1:
                raise RoundConflict('Current measurement sequence superseded')
            updated = live_state.read_current_state(db, round_id)
            self.rounds.authority.round_stage(db, snapshot, updated)
            return updated

    def save_rtt_observation(self, round_id, generation, traffic_action_id, observation):
        """Sidecar diagnostics never advance the authoritative publication fence."""
        if not isinstance(observation, dict) or observation.get("roundId") != round_id or observation.get("generation") != generation:
            raise RoundConflict("RTT observation belongs to another round")
        with self.rounds.database.connection() as db:
            row = RoundSQL.snapshot_by_id(db, (round_id,)).fetchone()
            snapshot = json.loads(row[0]) if row else {}
            from backend.onprem.domain.evidence.identity import cohort_fingerprint
            if (snapshot.get("generation") != generation or snapshot.get("stage") not in {"measuring_baseline", "measuring_result"}
                    or observation.get("cohortSha256") != cohort_fingerprint(snapshot)
                    or not any(a.get("id") == traffic_action_id and a.get("kind") in {"traffic_window", "traffic_aggregate"}
                               and a.get("accepted") is True for a in snapshot.get("actions", []))):
                raise RoundConflict("RTT observation does not own a traffic window")
            encoded = dumps(observation, compact=False)
            prior = ReceiptSQL.rtt_record(db, (round_id, generation, traffic_action_id)).fetchone()
            if prior and prior[0] != encoded:
                raise RoundConflict("RTT observation is immutable")
            ReceiptSQL.insert_rtt_record(db, (round_id, generation, traffic_action_id, encoded))

from contextlib import nullcontext

from backend.onprem.domain.scenarios.demand import idle_snapshot, RoundDisplayRead
from backend.onprem.storage.core.connection import open_db
from backend.onprem.storage.rounds import receipts as batch_receipts
from backend.onprem.storage.rounds.receipts import RoundReceiptSession


class RoundQueries:
    def __init__(self, rounds):
        self.rounds = rounds
        self._batch_control_projection = batch_receipts.BatchControlProjection()

    def durable_traffic_members_census(self):
        """All persisted owners, not merely the current or successfully read Pods."""
        import hashlib
        from pathlib import Path
        path = Path(self.rounds.path)
        if not path.is_absolute() or path.is_symlink() or not path.is_file():
            raise ValueError('Durable round ownership database unavailable')
        with open_db(path, mode='ro', timeout=1, snapshot=True) as db:
            rows = db.execute('SELECT r.round_id,r.snapshot,l.snapshot FROM rounds r '
                'LEFT JOIN round_live_state l ON l.round_id=r.round_id ORDER BY r.round_id').fetchall()
            if db.execute('SELECT 1 FROM round_live_state l LEFT JOIN rounds r ON r.round_id=l.round_id '
                          'WHERE r.round_id IS NULL LIMIT 1').fetchone():
                raise ValueError('Orphan durable live round ownership')
        members = {}
        owners = {}
        fields = {'podUid', 'containerId', 'container', 'restartCount', 'startedAt'}
        for identifier, original, live in rows:
            documents = [json.loads(raw) for raw in (original, live) if raw is not None]
            if any(type(d) is not dict or d.get('roundId') != identifier for d in documents):
                raise ValueError('Durable round identity differs')
            rosters = [(d['ownedTrafficMembers'], d.get('generation')) for d in documents if 'ownedTrafficMembers' in d]
            if not rosters:
                raise ValueError('Historical round has no durable traffic denominator')
            for roster, generation in rosters:
                if type(roster) is not list:
                    raise ValueError('Durable traffic denominator unavailable')
                if roster and (type(generation) is not int or generation <= 0):
                    raise ValueError('Durable traffic generation unavailable')
                seen = set()
                for row in roster:
                    if (type(row) is not dict or set(row) != fields
                            or any(type(row[k]) is not str or not row[k] for k in fields - {'restartCount'})
                            or type(row['restartCount']) is not int or row['restartCount'] < 0
                            or row['container'] != 'traffic' or row['podUid'] in seen):
                        raise ValueError('Invalid durable traffic member identity')
                    seen.add(row['podUid'])
                    if row['podUid'] in members and members[row['podUid']] != row:
                        raise ValueError('Conflicting durable traffic incarnation')
                    members[row['podUid']] = row
                    owner = dict(roundId=identifier, generation=generation)
                    if owner not in owners.setdefault(row['podUid'], []):
                        owners[row['podUid']].append(owner)
        encoded = dumps(rows, sort=False).encode()
        return {'members': [members[k] for k in sorted(members)],
                'owners': {k: owners[k] for k in sorted(owners)},
                'revision': hashlib.sha256(encoded).hexdigest(), 'roundCount': len(rows)}

    def current(self):
        # DELETE reads keep a coherent SHARED snapshot and the physical
        # EXCLUSIVE fence without reserving the sole writer. Other journal
        # modes retain read_connection's existing writer reservation.
        with self.rounds.database.read_connection() as db:
            row = RoundSQL.latest_snapshot(db).fetchone()
            return batch_receipts.hydrate(db, json.loads(row[0]), copy_snapshot=False) if row else idle_snapshot()

    def control_snapshot(self):
        """Current durable control journal with references, never historical payloads.

        Cleanup needs all outstanding resource identities, including older shards.
        These journal references are not decoded traffic reports.
        """
        with self.rounds.database.read_connection() as db:
            row = RoundSQL.latest_snapshot(db).fetchone()
            snapshot = json.loads(row[0]) if row else idle_snapshot()
            batch_receipts.control_projection(db, snapshot)
            RoundReceiptSession(db, consumed_ids=()).validate(snapshot)
            return snapshot

    def live_snapshot(self, round_id=None, *, _db=None, _texts=None, _raw=None):
        """Current owner, latest cohort and latest measurements; no historical payloads.

        This is a runtime input, not a complete round history or mutation patch.
        All consumed current raw/report hashes are checked in this read transaction.
        """
        with (self.rounds.database.read_connection() if _db is None else nullcontext(_db)) as db:
            raw = live_state.read_current_state(db, round_id, decode=False) if _raw is None else _raw
            snapshot = json.loads(raw)
            dumps(snapshot, sort=False, compact=False)
            if _texts is not None:
                _texts.append(raw)
            self._batch_control_projection.read(db, raw, ownership_only=True, current_only=True)
            windows = [a for a in snapshot['actions'] if a.get('kind') == 'traffic_window']
            if windows and windows[-1].get('shardCount') is not None:
                count = windows[-1]['shardCount']
                if (type(count) is not int or not 2 <= count <= 10 or len(windows) != count
                        or [a.get('shardIndex') for a in windows] != list(range(count))
                        or any(a.get('shardCount') != count or a.get('stage') != windows[-1].get('stage') for a in windows)):
                    raise RoundConflict('Current measurement cohort is incomplete')
            for action in windows:
                diagnostics = action.get('workerDiagnostics')
                if isinstance(diagnostics, dict) and 'rawRecordsRef' in diagnostics:
                    row = batch_receipts.receipt(db, snapshot, action)
                    if ('rawRecords' in diagnostics or diagnostics['rawRecordsRef'] != {'schema':'cityverse.batch-raw/v1','sha256':row[1]}):
                        raise ValueError('Current raw receipt reference changed')
                    if _texts is not None:
                        _texts.append(row[2])
                    diagnostics.pop('rawRecordsRef')
                    diagnostics['rawRecords'] = json.loads(row[2])
            reports = RoundReceiptSession(db, action_ids=[a['id'] for a in windows])
            result = reports.hydrate(snapshot, copy_snapshot=False, consume_payloads=True)
            if _texts is not None:
                _texts.extend(reports.policy_inputs())
            return result



    def summary_read(self):
        """Fresh committed display input, never hydrated/native acceptance proof.

        Validate immutable reference bindings in the same read transaction, but
        do not load or validate raw bytes. Full current() remains authoritative.
        """
        with self.rounds.database.read_connection() as db:
            row = RoundSQL.latest_snapshot(db).fetchone()
            snapshot = json.loads(row[0]) if row else idle_snapshot()
            batch_receipts.control_projection(db, snapshot)
            snapshot = RoundReceiptSession(db).hydrate(snapshot, copy_snapshot=False)
            return RoundDisplayRead(snapshot, maintenance_pending(snapshot),
                tuple(snapshot.get(k) for k in ('roundId', 'generation', 'sequence')))

    def summary_snapshot(self):
        """Keep the display dictionary port for existing consumers."""
        return self.summary_read().checked_snapshot()


    def has_pending_maintenance(self):
        """Fresh maintenance metadata under the existing read/exclusive fence.

        Checking quarantine never needs to reserve a writer or reconstruct
        native traffic reports. Unknown maintenance markers still block.
        """
        with self.rounds.database.read_connection() as db:
            return maintenance_pending(live_state.read_current_state(db))

    def observation_snapshot(self, round_id, *, hydrate=True):
        """Exact historical display evidence; never reserve a writer or hydrate a live probe."""
        with self.rounds.database.readonly_connection() as db:
            row = RoundSQL.snapshot_by_id(db, (round_id,)).fetchone()
            if row is None:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            if hydrate:
                snapshot = batch_receipts.hydrate(db, snapshot, copy_snapshot=False)
                if ReceiptSQL.rtt_table_exists(db).fetchone():
                    snapshot["rttObservations"] = {r[0]: json.loads(r[1]) for r in ReceiptSQL.rtt_records(db, (round_id, snapshot.get("generation")))}
            else:
                snapshot = RoundReceiptSession(db).hydrate(snapshot, copy_snapshot=False)
            return snapshot

    def observation_metadata(self, round_id):
        """Exact journal metadata for a selected event; no historical report payloads."""
        with self.rounds.database.read_connection() as db:
            row = RoundSQL.snapshot_by_id(db, (round_id,)).fetchone()
            if row is None:
                raise KeyError(round_id)
            return json.loads(row[0])

    def observation_event_scope(self, round_id):
        """Fresh historical event thread only; no receipt/native authority.

        Ordinary events previously used observation_snapshot(hydrate=False),
        which has this same read transaction and no receipt/maintenance gate.
        Keep rich action-filtered reads on that original port.
        """
        from backend.onprem.domain.evidence.decoding import decode_scope
        with self.rounds.database.readonly_connection() as db:
            row = RoundSQL.snapshot_by_id(db, (round_id,)).fetchone()
            if row is None:
                raise KeyError(round_id)
            return decode_scope(row[0])


    def released_snapshot_matches(self, snapshot):
        """Read-only proof that this exact snapshot is the latest released round."""
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("roundId"), str):
            return False
        with self.rounds.database.readonly_connection(snapshot=False) as db:
            row = RoundSQL.latest_owner(db).fetchone()
            return bool(row and row[0] == snapshot["roundId"] and row[2] == 1
                        and (json.loads(row[1]) == snapshot or self.live_snapshot(_db=db) == snapshot))

    def batch_control(self):
        """Fresh compact ownership read, never a measurement/acceptance snapshot."""
        return self._read_control(ownership_only=False)

    def ownership_control(self):
        """Same fresh immutable reference checks; omit unused action copies."""
        return self._read_control(ownership_only=True)

    def current_service_scope(self):
        """Current identity metadata only; no traffic reports or archived actions."""
        with self.rounds.database.read_connection() as db:
            row=RoundSQL.service_identity(db).fetchone()
            return json.loads(row[0]) if row else {'roundId':None,'generation':None,'perUe':[]}

    def _read_control(self, *, ownership_only):
        with self.rounds.database.read_connection() as db:
            raw = live_state.read_current_state(db, decode=False)
            return self._batch_control_projection.read(db, raw, ownership_only=ownership_only, current_only=True)

import hashlib
from pathlib import Path
from uuid import uuid4

from backend.onprem.domain.scenarios.demand import RequestIdConflict, require_traffic_strategy, validate_round
from backend.onprem.domain.scenarios.lifecycle import (
    completed_round,
    prepare_round,
    validate_completion,
    validate_round_patch,
    validate_round_update,
)
from backend.onprem.storage.core.connection import RoundDatabase
from backend.onprem.storage.rounds import store
from backend.onprem.storage.rounds.authority import ScenarioAuthority
from backend.onprem.storage.rounds.state import decode_reservation_snapshot
from backend.onprem.storage.scenario import population as scenario_population
from backend.onprem.storage.scenario.population import (
    drain_permit,
    held_allocation,
    held_table_exists,
    read_lease,
)


class RoundCommands:
    def __init__(self, rounds):
        self.rounds = rounds

    def replay_request(self, body, *, current_only=False):
        """Resolve retries before native reads, even after another round started."""
        fingerprint = hashlib.sha256(dumps(body, compact=False, strict=False).encode()).hexdigest()
        with self.rounds.database.connection() as db:
            duplicate = RoundSQL.request_receipt(db, (body["requestId"],)).fetchone()
            if duplicate is None:
                return None
            if duplicate[0] != fingerprint:
                raise RequestIdConflict("requestId was already used for different input")
            return (self.rounds.queries.live_snapshot(_db=db, _raw=RoundSQL.derive_current_record(db, (duplicate[1],)).fetchone()[0])
                    if current_only else batch_receipts.hydrate(db, json.loads(duplicate[1])))

    def reserve(self, body, *, baseline_verified: bool, capabilities, fleet_lease=None, current_only=False,
                fixed_population=None,allocation_scope=None,
                reserved_round_id=None):
        body = require_traffic_strategy(validate_round(body))
        if reserved_round_id is not None:
            from uuid import UUID
            try:
                if (type(reserved_round_id) is not str or str(UUID(reserved_round_id, version=4)) != reserved_round_id):
                    raise ValueError
            except (ValueError, AttributeError) as exc:
                raise RoundConflict('Trusted reserved round ID must be UUID4') from exc
        from backend.onprem.domain.intents.allocations import AllocationScope
        if type(allocation_scope) is not AllocationScope or allocation_scope.demand_id is None:
            raise RoundConflict('Typed demand allocation scope required')
        fingerprint = hashlib.sha256(dumps(body, compact=False, strict=False).encode()).hexdigest()
        with self.rounds.database.connection() as db:
            if live_state.pending_maintenance(db, decode=decode_reservation_snapshot, predicate=maintenance_pending):
                raise RoundConflict("Maintenance reservation is unresolved")
            duplicate = RoundSQL.request_receipt(db, (body["requestId"],)).fetchone()
            if duplicate:
                if duplicate[0] != fingerprint:
                    raise RequestIdConflict("requestId was already used for different input")
                previous_snapshot = json.loads(duplicate[1])
                if (previous_snapshot.get('allocationMode') != 'continuous'
                        or previous_snapshot.get('allocationId') != allocation_scope.allocation_id
                        or previous_snapshot.get('demandId') != allocation_scope.demand_id):
                    raise RequestIdConflict('requestId is owned by another allocation demand')
                return (self.rounds.queries.live_snapshot(_db=db, _raw=RoundSQL.derive_current_record(db, (duplicate[1],)).fetchone()[0])
                        if current_only else batch_receipts.hydrate(db, json.loads(duplicate[1])))
            from datetime import datetime, timezone
            if allocation_scope.valid_until is None or allocation_scope.valid_until <= datetime.now(timezone.utc):
                raise RoundConflict('Active demand allocation scope required')
            if RoundSQL.has_unreleased_round(db).fetchone():
                raise RoundConflict("Previous round still owns reserved resources")
            if not baseline_verified or capabilities.get("start") is not True:
                raise RoundConflict("Fresh, verified clean resource baseline is required")
            if body["strategy"] != "none" and capabilities.get(body["strategy"] + "Policy") is not True:
                raise RoundConflict("Requested policy capability has not been verified")
            previous = RoundSQL.latest_snapshot(db).fetchone()
            sequence = decode_reservation_snapshot(previous[0])["sequence"] + 1 if previous else 1
            control = self.rounds.authority._current(db)
            pending_id = control.get('pendingRoundId')
            if pending_id is not None and reserved_round_id != pending_id:
                raise RoundConflict('Scenario reservation differs from admitted round ID')
            if control.get('principalId') is not None:
                if (control.get('cityScope') != allocation_scope.to_record()
                        or allocation_scope.principal_id != control['principalId']):
                    raise RoundConflict('Trusted admitted city allocation scope is required')
            snapshot = prepare_round(body, capabilities, fleet_lease, fixed_population,
                self.rounds.qos_objectives, sequence,
                reserved_round_id or str(uuid4()),
                allocation_scope=allocation_scope)
            RoundSQL.insert_round(db, (snapshot["roundId"], body["requestId"], fingerprint, dumps(snapshot, sort=False, compact=False, strict=False)))
            self.rounds.authority.round_reserved(db, snapshot)
            return snapshot

    def reserve_population(self, lease, operation_id, request, idempotency_key):
        return scenario_population.reserve(self.rounds, lease, operation_id, request, idempotency_key)

    def population_readback(self, operation_id, owner):
        return scenario_population.read(self.rounds, operation_id, owner)

    def update(self, round_id, expected_sequence, patch, *, current_only=False):
        validate_round_patch(patch)
        with self.rounds.database.connection() as db:
            row = RoundSQL.snapshot_and_release(db, (round_id,)).fetchone()
            if not row:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            validate_round_update(snapshot, patch, expected_sequence, row[1])
            report_repository = RoundReceiptSession(db, consumed_ids=() if current_only else None)
            report_repository.validate(snapshot)
            before = dict(snapshot)
            snapshot.update(deepcopy(patch))
            snapshot = batch_receipts.compact(db, snapshot, report_repository=report_repository,
                                               accept_hydrated_reports=True, raw_ids=() if current_only else None)
            snapshot["sequence"] += 1
            RoundSQL.replace_snapshot(db, (dumps(snapshot, sort=False, compact=False, strict=False), round_id))
            self.rounds.authority.round_stage(db, before, snapshot)
            return live_state.read_current_state(db, round_id) if current_only else batch_receipts.hydrate(db, snapshot, report_repository=report_repository)

    def complete(self, round_id, expected_sequence, release_proof, *, current_only=False,
                 allocation_repository=None, round_command_id=None):
        with self.rounds.database.connection() as db:
            row = RoundSQL.snapshot_and_release(db, (round_id,)).fetchone()
            if not row:
                raise KeyError(round_id)
            snapshot = json.loads(row[0])
            if snapshot.get('allocationMode') == 'continuous':
                from backend.onprem.domain.intents.allocations import DemandReleaseProof

                verifier = getattr(allocation_repository, 'verify_round_completion_handoff', None)
                if (type(release_proof) is not DemandReleaseProof or not callable(verifier)
                        or not isinstance(round_command_id, str) or not round_command_id):
                    raise RoundConflict('Continuous demand release is not verified for round completion')
                handoff = verifier(round_command_id)
                if (not isinstance(handoff, dict)
                        or handoff.get('command_id') != round_command_id
                        or handoff.get('round_id') != round_id
                        or handoff.get('allocation_id') != snapshot.get('allocationId')
                        or handoff.get('demand_id') != snapshot.get('demandId')
                        or handoff.get('expected_sequence') != expected_sequence
                        or handoff.get('release_proof') != release_proof
                        or release_proof.lease_release_ref != round_command_id):
                    raise RoundConflict('Continuous round completion handoff scope mismatch')
                durable_proof = {
                    'schemaVersion': 'cityverse.round-release/v1',
                    'allocationId': release_proof.allocation_id,
                    'demandId': release_proof.demand_id,
                    'roundId': release_proof.round_id,
                    'roundCommandId': round_command_id,
                    'evidenceRef': release_proof.evidence_ref,
                    'trafficStopRef': release_proof.traffic_stop_ref,
                    'policyReleaseRef': release_proof.policy_release_ref,
                    'admissionReleaseRef': release_proof.admission_release_ref,
                    'leaseReleaseRef': release_proof.lease_release_ref,
                    'observedAt': release_proof.observed_at.isoformat(),
                }
                if row[1] == 1:
                    if (snapshot.get('stage') != 'completed' or snapshot.get('cleanupStatus') != 'verified'
                            or snapshot.get('sequence') != expected_sequence + 1
                            or snapshot.get('releaseProof') != durable_proof):
                        raise RoundConflict('Completed round has a different release proof')
                    return (live_state.read_current_state(db, round_id) if current_only
                            else batch_receipts.hydrate(db, snapshot))
                validate_completion(snapshot, expected_sequence)
                report_repository = RoundReceiptSession(db, consumed_ids=() if current_only else None)
                report_repository.normalize(snapshot)
                snapshot = completed_round(snapshot, expected_sequence, durable_proof)
                RoundSQL.release_round(db, (dumps(snapshot, sort=False, compact=False, strict=False), round_id))
                self.rounds.authority.round_completed(db, snapshot)
                return (live_state.read_current_state(db, round_id) if current_only
                        else batch_receipts.hydrate(db, snapshot, report_repository=report_repository))
            # Completion needs a durable city release and round outbox receipt.
            raise RoundConflict('Continuous demand release is not verified for round completion')


class RoundLeases:
    def __init__(self, rounds):
        self.rounds = rounds

    def intent_traffic_lease(self,round_id=None):
        """Private current-round lease port; no archived reports are read."""
        with self.rounds.database.read_connection() as db:
            current=RoundSQL.latest_round_id(db).fetchone()
            if current is None or (round_id is not None and round_id!=current[0]):
                return None
            return read_lease(db,current[0])

    def intent_traffic_held(self,round_id):
        with self.rounds.database.read_connection() as db:
            if not held_table_exists(db).fetchone():
                return None
            current=RoundSQL.latest_round_id(db).fetchone()
            if current is None or current[0]!=round_id:
                raise RoundConflict('Held traffic allocation is no longer current')
            row=held_allocation(db, (round_id,)).fetchone()
            if row is None:
                return None
            from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
            return HeldUEAllocation.from_dict(json.loads(row[0]))

    def intent_traffic_drain_authority(self,round_id):
        """Current durable typed cleanup authority, without native observations."""
        from backend.onprem.domain.scenarios.readiness import (
            ServiceIntentTrafficLease,
            IntentTrafficDrainPermit,
        )
        with self.rounds.database.read_connection() as db:
            current=RoundSQL.latest_round_id(db).fetchone()
            if current is None or current[0]!=round_id:
                raise RoundConflict('Drain authority round is no longer current')
            entry=read_lease(db,round_id)
            if entry is None or entry['state']!='draining':
                return None
            row=drain_permit(db, (round_id,)).fetchone()
            if row is None:
                raise RoundConflict('Current formal drain permit is missing')
            return dict(lease=ServiceIntentTrafficLease.from_dict(entry['lease']),
                permit=IntentTrafficDrainPermit(**json.loads(row[0])))


class RoundServices:
    """Explicit transaction, command and query dependencies for one round journal."""
    def __init__(self, path, *, qos_objectives=None, canonical_reports=False, initialize=True):
        if type(canonical_reports) is not bool:
            raise ValueError('Canonical report writer flag must be boolean')
        from backend.onprem.domain.scenarios.objectives import validate_objectives
        from backend.onprem.core.config_files import read_qos_objectives
        self.canonical_reports = canonical_reports
        self.qos_objectives = validate_objectives(qos_objectives) if qos_objectives is not None else validate_objectives(read_qos_objectives())
        self.database = RoundDatabase(path)
        if initialize:
            self.initialize()
        self._compose()

    def initialize(self):
        store.initialize(self.database)

    @property
    def path(self):
        return self.database.path

    def _compose(self):
        self.queries = RoundQueries(self)
        self.authority = ScenarioAuthority(self)
        self.commands = RoundCommands(self)
        self.publications = RoundPublications(self)
        self.leases = RoundLeases(self)

    @classmethod
    def open_existing(cls, path):
        source = Path(path)
        if source.is_symlink():
            raise RoundConflict('Existing RoundLedger authority is unavailable')
        path = source.resolve(strict=True)
        if not path.is_file():
            raise RoundConflict('Existing RoundLedger authority is unavailable')
        instance = cls.__new__(cls)
        instance.database = RoundDatabase(path)
        instance.canonical_reports = False
        instance.qos_objectives = None
        store.check_existing(instance.database)
        instance._compose()
        return instance
