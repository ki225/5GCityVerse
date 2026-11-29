"""Read scenario rounds and project their saved observation history."""
from __future__ import annotations
import sys
from threading import Lock


def _reference_source(snapshot):
    source = {key: snapshot[key] for key in ('roundId', 'generation') if key in snapshot}
    fields = ('id', 'kind', 'mode', 'token', 'jobs', 'shardIndex', 'shardCount',
              'executionMode', 'detachedReservation', 'reportsRef')
    source['actions'] = []
    for action in snapshot.get('actions', []):
        row = {key: action[key] for key in fields if key in action}
        if 'reportsRef' in action and 'reports' in action:
            row['reports'] = None  # Presence detects ambiguous persisted formats.
        if 'workerDiagnostics' in action:
            diagnostics = action['workerDiagnostics']
            row['workerDiagnostics'] = (
                {key: None if key == 'rawRecords' else diagnostics[key]
                 for key in ('rawRecords', 'rawRecordsRef') if key in diagnostics}
                if isinstance(diagnostics, dict) else diagnostics)
        source['actions'].append(row)
    return source


def _retained_size(value, limit):
    """Account owned Python objects, including Unicode keys, without recursion."""
    pending, seen, total = [value], set(), 0
    while pending:
        current = pending.pop()
        identity = id(current)
        if identity in seen:
            continue
        seen.add(identity)
        total += sys.getsizeof(current)
        if total > limit:
            return total
        if isinstance(current, dict):
            pending.extend(current.keys())
            pending.extend(current.values())
        elif isinstance(current, (list, tuple)):
            pending.extend(current)
    return total


class SummaryProjection:
    """Memoize parsing/derivation, never DB authority or runtime observations."""

    MAX_RETAINED_BYTES = 64 * 1024 * 1024
    _COUNTER_MAX = (1 << 63) - 1

    def __init__(self):
        self._lock = Lock()
        self._entry = None
        self._counters = dict(hit=0, miss=0, oversize=0, retainedBytes=0)
        self._last_sample = 0

    def _increment(self, key):
        self._counters[key] = min(self._COUNTER_MAX, self._counters[key] + 1)

    def statistics(self):
        """Private bounded numeric diagnostics; not an admission/evidence port."""
        with self._lock:
            return dict(self._counters)

from copy import deepcopy
from dataclasses import dataclass
import json
from backend.onprem.core.json_codec import parser_policy



@dataclass(frozen=True)
class _PreparedObservation:
    raw: str
    policy: tuple
    rtt_present: bool
    rtt_rows: tuple
    entry: tuple | None
    snapshot: dict | None
    cacheable: bool
    round_id: str
    reference: dict
    report_texts: tuple


class ObservationProjection:
    """One exact-source pure entry. No native/DB validation result is cached."""

    MAX_RETAINED_BYTES = 64 * 1024 * 1024

    def __init__(self):
        self._lock = Lock()
        self._entry = None
        self._counters = dict(hit=0, miss=0, oversize=0, retainedBytes=0)

    def statistics(self):
        with self._lock:
            return dict(self._counters)

    @staticmethod
    def _validate_policy(raw, rows, policy, report_texts=()):
        if parser_policy() != policy:
            # Revalidate all text against the new CPython parser policy. Never
            # publish old-policy derived data under a new key or retry a read.
            json.loads(raw)
            for _, encoded in rows:
                json.loads(encoded)
            for encoded in report_texts:
                json.loads(encoded)


    def project(self, prepared):
        """Pure derivation/copy after the read transaction has finished."""
        if prepared.entry is not None:
            entry = prepared.entry
            with self._lock:
                self._counters['hit'] = min((1 << 63) - 1, self._counters['hit'] + 1)
        else:
            snapshot = prepared.snapshot
            if prepared.rtt_present:
                snapshot['rttObservations'] = {key: json.loads(value) for key, value in prepared.rtt_rows}
            from backend.onprem.api.network.query_observations import _derive_observation
            derived = _derive_observation(snapshot)
            entry = (prepared.raw, prepared.policy, prepared.rtt_present,
                     prepared.rtt_rows, derived, prepared.reference, prepared.round_id)
            retained = _retained_size(entry, self.MAX_RETAINED_BYTES)
            with self._lock:
                self._counters['miss'] = min((1 << 63) - 1, self._counters['miss'] + 1)
                if retained > self.MAX_RETAINED_BYTES:
                    self._counters['oversize'] = min((1 << 63) - 1, self._counters['oversize'] + 1)
                if (prepared.cacheable and retained <= self.MAX_RETAINED_BYTES
                        and parser_policy() == prepared.policy):
                    self._entry = entry
                    self._counters['retainedBytes'] = retained
                else:
                    self._entry = None
                    self._counters['retainedBytes'] = 0
        # All nested dictionaries/lists returned to a service are private.
        from backend.onprem.api.network.query_observations import _ObservationProjection
        result = _ObservationProjection(*deepcopy(entry[4]))
        self._validate_policy(prepared.raw, prepared.rtt_rows, prepared.policy, prepared.report_texts)
        return result

import time

import logging









from backend.onprem.storage.rounds import receipts as batch_receipts

from backend.onprem.storage.rounds.receipts import RoundReceiptSession

from backend.onprem.domain.scenarios.demand import idle_snapshot, RoundDisplayRead

from backend.onprem.domain.scenarios.lifecycle import maintenance_pending



from backend.onprem.storage.rounds.store import ReceiptSQL, RoundSQL

class RoundViews:
    def __init__(self, rounds):
        self.rounds, self.raw = rounds, rounds.queries
        self._summary_projection = SummaryProjection()
        self._observation_projection = ObservationProjection()

    def live_summary_read(self):
        from backend.onprem.api.projections.scenarios import project_round_summary, with_traffic_counts
        from backend.onprem.core.json_codec import parser_policy
        policy, texts = parser_policy(), []
        snapshot = self.raw.live_snapshot(_texts=texts)
        marker = maintenance_pending(snapshot)
        projected = with_traffic_counts(project_round_summary(snapshot, now=time.time()))
        if parser_policy() != policy:
            for text in texts:
                json.loads(text)
        return RoundDisplayRead(projected, marker,
            tuple(snapshot.get(k) for k in ('roundId','generation','sequence')))

    def live_observation_read(self, round_id):
        from backend.onprem.api.network.query_observations import _derive_observation, _ObservationProjection
        from backend.onprem.core.json_codec import parser_policy
        policy, texts = parser_policy(), []
        # RTT belongs to the selected window only, not every earlier traffic action.
        with self.rounds.database.read_connection() as db:
            snapshot = self.raw.live_snapshot(round_id, _db=db, _texts=texts)
            identifiers = [a['id'] for a in snapshot['actions'] if a.get('kind') == 'traffic_window']
            if identifiers and ReceiptSQL.rtt_table_exists(db).fetchone():
                rows = ReceiptSQL.selected_rtt_records(db, (round_id, snapshot['generation'], *identifiers), ).fetchall()
                snapshot['rttObservations'] = {key:json.loads(value) for key,value in rows}
                texts.extend(value for _,value in rows)
        result = _ObservationProjection(*_derive_observation(snapshot))
        if parser_policy() != policy:
            for text in texts:
                json.loads(text)
        return result

    def projected_summary_read(self):
        """Already-derived display only; original summary/native ports stay raw."""
        with self.rounds.database.read_connection() as db:
            row = RoundSQL.latest_snapshot(db).fetchone()
            if row is None:
                from backend.onprem.api.projections.scenarios import project_round_summary, with_traffic_counts
                snapshot = idle_snapshot()
                batch_receipts.control_projection(db, snapshot)
                return RoundDisplayRead(with_traffic_counts(project_round_summary(snapshot, now=time.time())),
                    maintenance_pending(snapshot), tuple(snapshot.get(key) for key in ('roundId', 'generation', 'sequence')))
            snapshot, marker, scope = read_summary_projection(self._summary_projection, db, row[0], maintenance_pending)
            return RoundDisplayRead(snapshot, marker, scope)

    def projected_observation_read(self, round_id):
        """Opt-in historical display only; preserve original evidence ports."""
        with self.rounds.database.read_connection() as db:
            row = RoundSQL.snapshot_by_id(db, (round_id,)).fetchone()
            if row is None:
                raise KeyError(round_id)
            prepared = capture_observation(self._observation_projection, db, row[0], round_id)
        # Avoid extending the original DB reservation across pure derivation.
        return self._observation_projection.project(prepared)


def read_summary_projection(cache, db, raw, maintenance):
    policy = parser_policy()
    reports = RoundReceiptSession(db)
    with cache._lock:
        hit = (cache._entry is not None and cache._entry[0] == raw
               and cache._entry[1] == policy)
        if hit:
            entry = cache._entry
            cache._increment('hit')
        else:
            cache._increment('miss')
            snapshot = json.loads(raw)
            # Retain complete raw input until all original verdicts derive.
            batch_receipts.control_projection(db, snapshot)
            reference = _reference_source(snapshot)
            snapshot = reports.hydrate(snapshot, copy_snapshot=False)
            marker = maintenance(snapshot)
            from backend.onprem.api.projections.scenarios import project_round_summary, with_traffic_counts
            projected = with_traffic_counts(project_round_summary(snapshot, now=time.time()))
            scope = tuple(snapshot.get(key) for key in ('roundId', 'generation', 'sequence'))
            entry = (raw, policy, projected, reference, marker, scope)
            retained = _retained_size(entry, cache.MAX_RETAINED_BYTES)
            if retained <= cache.MAX_RETAINED_BYTES and parser_policy() == policy:
                cache._entry = entry
                cache._counters['retainedBytes'] = retained
            else:
                cache._entry = None
                cache._counters['retainedBytes'] = 0
                if retained > cache.MAX_RETAINED_BYTES:
                    cache._increment('oversize')
        attempts = cache._counters['hit'] + cache._counters['miss']
        sample = None
        if attempts > cache._last_sample and attempts & (attempts - 1) == 0:
            cache._last_sample = attempts
            sample = dict(cache._counters)
    if sample is not None:
        try:
            logging.getLogger('uvicorn.error').info(
                'round.summary_projection_cache hit=%d miss=%d oversize=%d retainedBytes=%d',
                *(sample[key] for key in ('hit', 'miss', 'oversize', 'retainedBytes')))
        except Exception:
            pass  # Numeric diagnostics cannot replace display validation.
    # Use one invocation's private entry even if another source replaces it.
    # No cache lock spans a warm read's fresh reference validation.
    if hit:
        batch_receipts.control_projection(db, entry[3])
        reports.validate(entry[3])
    result = deepcopy(entry[2]), entry[4], deepcopy(entry[5])
    if parser_policy() != policy:
        # Do not promote old-policy parse data to a new key or retry a read.
        json.loads(raw)
    reports.revalidate_policy()
    return result

def capture_observation(cache, db, raw, round_id):
    """Fresh proof and RTT reads in the caller's original transaction."""
    policy = parser_policy()
    with cache._lock:
        entry = cache._entry
    source_match = (entry is not None and type(raw) is str
                    and entry[0] == raw and entry[1] == policy and entry[6] == round_id)
    snapshot = None if source_match else json.loads(raw)
    reference = entry[5] if source_match else snapshot
    # These are the original validators, not memoized acceptance flags.
    batch_receipts.control_projection(db, reference)
    for action in reference.get('actions', []):
        diagnostics = action.get('workerDiagnostics')
        if isinstance(diagnostics, dict) and 'rawRecordsRef' in diagnostics:
            batch_receipts.receipt(db, reference, action)
    reports = RoundReceiptSession(db)
    reports.validate(reference)
    present = bool(ReceiptSQL.rtt_table_exists(db).fetchone())
    rows = tuple(ReceiptSQL.rtt_records(db, (round_id, reference.get('generation'))).fetchall()) if present else ()
    # Never deduplicate the key. A legacy table with duplicate action IDs
    # retains the original row-order/last-wins behavior without caching.
    unique = len({row[0] for row in rows}) == len(rows)
    cacheable_rows = unique and all(type(key) is str and type(value) is str for key, value in rows)
    exact_rows = tuple(sorted(rows)) if cacheable_rows else rows
    hit = source_match and cacheable_rows and entry[2] is present and entry[3] == exact_rows
    if not hit and snapshot is None:
        snapshot = json.loads(raw)
    proof_source = entry[5] if source_match else _reference_source(snapshot)
    if snapshot is not None:
        snapshot = reports.hydrate(snapshot, copy_snapshot=False)
    report_texts = reports.policy_inputs()
    cache._validate_policy(raw, rows, policy, report_texts)
    return _PreparedObservation(raw, policy, present, exact_rows,
                                entry if hit else None, snapshot,
                                type(raw) is str and cacheable_rows, round_id, proof_source, report_texts)

from backend.onprem.core.time_codec import iso_datetime
from typing import Callable

@dataclass(frozen=True)
class ScenarioQueryPorts:
    round_ledger: object
    scenario_schedule: object
    coordinator: Callable
    scheduler: Callable
    shutting_down: Callable
    maintenance: Callable
    runtime_policy_clear: Callable
    unavailable_reason: Callable
    topology_monitor: Callable
    city_access_catalog: dict | None = None


from backend.onprem.domain.scenarios.lifecycle import submission_receipt










from backend.onprem.core.errors import RoundConflict






import asyncio
import re
from backend.onprem.core.errors import ApplicationError
from backend.onprem.api.projections.scenarios import with_traffic_counts

from backend.onprem.api.projections.scenarios import legacy_round
class ScenarioQueries:
    def __init__(self, dependencies: ScenarioQueryPorts, control):
        self.ports = dependencies
        self.control = control
        self._attachment_snapshot = control._attachment_snapshot
        self.read_attachment = control.read_attachment
        self.round_views = RoundViews(dependencies.round_ledger)

    async def readiness(self, round_id):
        from backend.onprem.api.projections.scenarios import sanitize_progress
        return sanitize_progress(await self.control.readiness(round_id))

    def _observation_scope(self, round_id, *, hydrate=True, event_scope=False, projected=False, current_only=True):
        """Read an exact durable round without refreshing its network evidence."""
        try:
            narrow = getattr(self.ports.round_ledger.queries, 'observation_event_scope', None)
            if event_scope and callable(narrow):
                snapshot = narrow(round_id)
            elif not hydrate:
                snapshot = self.ports.round_ledger.queries.observation_metadata(round_id)
            elif current_only:
                snapshot = (self.round_views.live_observation_read(round_id) if projected
                            else self.ports.round_ledger.queries.live_snapshot(round_id))
            else:
                raise ValueError('Runtime observation supports current state only')
        except KeyError as exc:
            raise ApplicationError(404, "ROUND_NOT_FOUND", "Scenario round was not found") from exc
        runtime = getattr(self.ports.coordinator(), "adaptive_runtime", None)
        journal = getattr(runtime, "journal_path", None)
        path = journal.with_name(journal.stem + ".graph-evidence.db") if journal is not None else None
        return snapshot, runtime, path

    def _observability_view(self, reading, runtime, path):
        from backend.onprem.api.network.query_observations import observability, _ObservationProjection
        snapshot = reading.snapshot if isinstance(reading, _ObservationProjection) else reading
        status = getattr(runtime, "status", None)
        result = observability(reading, graph_path=path, runtime_status=status() if callable(status) else None,
            journal_path=getattr(runtime, "journal_path", None),
            capabilities=getattr(self.ports.coordinator(), "capabilities", None))
        # Round history is anchored to the original receiver observation.
        # Current runtime health has its own /api/network/topology endpoint.
        import math
        from backend.onprem.domain.evidence.topology import unknown_nodes
        monitor = self.ports.topology_monitor()
        stamp = snapshot.get('observedAt')
        health = None
        if monitor is not None and stamp:
            try:
                moment = iso_datetime(stamp).timestamp() if isinstance(stamp, str) else float(stamp)
                if not math.isfinite(moment):
                    raise ValueError('Invalid observation time')
                health = monitor.snapshot(at=moment,
                    round_id=snapshot['roundId'], generation=snapshot['generation'])
            except (ValueError, TypeError):
                pass
        if health is not None and health['fresh']:
            result['nodeStates'] = health['nodeStates']
        else:
            result.setdefault('nodeStates', unknown_nodes('no_saved_evidence'))
        if snapshot.get("spatialDemand") is not None:
            from backend.onprem.api.projections.scenarios import spatial_display
            result["spatialDemand"] = spatial_display(snapshot["spatialDemand"])
        return result

    async def observation_view(self, round_id, *, after=0, limit=100, scenario=None, view="current"):
        """One fresh durable read for both display projections, no evidence renewal.

        Scope/sequence describe that persisted source. Runtime, graph and saved
        topology retain their independent original observation clocks.
        """
        from backend.onprem.domain.scenarios.demand import SCENARIO_SLICES
        from backend.onprem.api.network.query_observations import page_arguments
        # Only query validation becomes a client error. Evidence/decoder and
        # dynamic overlay failures retain the original sanitized server error.
        try:
            if view != "current":
                raise ValueError("Runtime observation supports current state only")
            after, limit = page_arguments(after, limit)
            if scenario is not None and scenario not in SCENARIO_SLICES:
                raise ValueError("Unknown scenario")
        except ValueError as exc:
            raise ApplicationError(400, "INVALID_OBSERVABILITY_QUERY", str(exc)) from exc
        def read():
            from backend.onprem.api.network.query_observations import measurement_page, _ObservationProjection
            reading, runtime, path = self._observation_scope(round_id, projected=True, current_only=view == "current")
            samples = measurement_page(reading, after=after, limit=limit, scenario=scenario)
            snapshot = reading.snapshot if isinstance(reading, _ObservationProjection) else reading
            return {'schemaVersion': 'cityverse.round-observation-view/v1',
                'roundId': snapshot.get('roundId'), 'generation': snapshot.get('generation'),
                'sequence': snapshot.get('sequence'),
                'observability': self._observability_view(reading, runtime, path),
                'measurements': samples}
        return await asyncio.to_thread(read)

    @staticmethod
    def _action_query(cycle=None, action_id=None, call_id=None):
        from backend.onprem.api.network.query_observations import page_arguments
        if cycle is not None:
            cycle = page_arguments(cycle, 1)[0]
            if cycle > 10000:
                raise ValueError("Action cycle must be between 0 and 10000")
        if any(value is not None and (not isinstance(value, str) or re.fullmatch(r"[A-Za-z0-9_.:-]{1,256}", value) is None)
               for value in (action_id, call_id)):
            raise ValueError("Invalid action or call id")
        return cycle, action_id, call_id

    async def observation_events(self, round_id, *, after=0, limit=100, cycle=None, action_id=None, call_id=None, role=None):
        def read():
            from backend.onprem.api.network.query_observations import event_page, page_arguments
            page_arguments(after, limit)
            if role is not None and role not in {"planner", "executor", "validator"}:
                raise ValueError("Invalid agent role")
            selected_cycle, selected_action, selected_call = self._action_query(cycle, action_id, call_id)
            snapshot, runtime, path = self._observation_scope(round_id, hydrate=False,
                event_scope=selected_action is None)
            return event_page(path, snapshot, after=after, limit=limit, cycle=selected_cycle,
                action_id=selected_action, call_id=selected_call, role=role, journal_path=getattr(runtime, "journal_path", None))
        try:
            return await asyncio.to_thread(read)
        except ValueError as exc:
            raise ApplicationError(400, "INVALID_OBSERVABILITY_QUERY", str(exc)) from exc

    async def action_evidence(self, round_id, *, cycle=None, action_id=None, call_id=None):
        def read():
            from backend.onprem.api.scenarios.history_actions import action_evidence
            selected_cycle, selected_action, selected_call = self._action_query(cycle, action_id, call_id)
            if selected_cycle is None and selected_action is None and selected_call is None:
                raise ValueError("Select an action cycle, actionId or callId")
            snapshot, runtime, path = self._observation_scope(round_id, hydrate=False)
            return action_evidence(snapshot, graph_path=path, journal_path=getattr(runtime, "journal_path", None),
                cycle=selected_cycle, action_id=selected_action, call_id=selected_call)
        try:
            return await asyncio.to_thread(read)
        except ValueError as exc:
            raise ApplicationError(400, "INVALID_OBSERVABILITY_QUERY", str(exc)) from exc

    async def action_logs(self, round_id, *, cycle=None, action_id=None, call_id=None, role=None, after=0, limit=100):
        def read():
            from backend.onprem.api.network.topology import action_logs
            from backend.onprem.api.network.query_observations import page_arguments
            cursor, count = page_arguments(after, limit)
            if count > 100 or role is not None and role not in {"planner", "executor", "validator"}:
                raise ValueError("Invalid log limit or agent role")
            selected_cycle, selected_action, selected_call = self._action_query(cycle, action_id, call_id)
            if selected_cycle is None and selected_action is None and selected_call is None:
                raise ValueError("Select an action cycle, actionId or callId")
            snapshot, runtime, path = self._observation_scope(round_id, hydrate=False)
            return action_logs(snapshot, graph_path=path, journal_path=getattr(runtime, "journal_path", None),
                cycle=selected_cycle, action_id=selected_action, call_id=selected_call, role=role, after=cursor, limit=count)
        try:
            return await asyncio.to_thread(read)
        except ValueError as exc:
            raise ApplicationError(400, "INVALID_OBSERVABILITY_QUERY", str(exc)) from exc

    async def connection_progress(self, round_id, *, after=0, limit=200):
        from backend.onprem.api.network.query_observations import page_arguments
        try:
            after, limit = page_arguments(after, limit)
        except ValueError as exc:
            raise ApplicationError(400, 'INVALID_CONNECTION_PROGRESS_QUERY', str(exc)) from exc
        producer, definition, summary, snapshot, fresh = await self.control.typed_startup(round_id)
        readiness = self.control.startup_readiness(producer, definition, summary, snapshot, fresh)
        statuses = {u.ue_id:u for u in summary.ues} if fresh and summary else {}
        rows = []
        for participant in definition.participants:
            status = statuses.get(participant.ue_id)
            successful = True if status and status.status == 'success' else None
            active = True if status and all(d.traffic_active and not d.issues for d in status.demands) else None
            rows.append(dict(deviceId=participant.ue_id, groupId='', profileId='',
                expectedGnbId=None, actualGnbId=None, podName=None, podUid=None,
                status='ready' if active else 'pdu_established' if successful else
                    'failed' if status and status.status == 'failed' else 'waiting',
                registered=successful, pduEstablished=successful, trafficStarted=active, receiverVerified=active,
                observedAt=snapshot.evidence.observed_at.isoformat() if fresh else None, logs=[]))
        def count(key):
            values = [row[key] for row in rows]
            return sum(values) if values and all(value is not None for value in values) else None
        ready = readiness['ready']
        return dict(schemaVersion='cityverse.ue-connection-progress/v1', roundId=round_id,
            generation=producer.get('generation'), sequence=producer['sequence'], stage=producer['stage'],
            status='ready' if ready else 'failed' if fresh and summary and summary.status == 'failed' else 'preparing',
            observedAt=snapshot.evidence.observed_at.isoformat() if fresh else None,
            updatedAt=snapshot.evidence.observed_at.isoformat() if snapshot else None,
            refreshAfterSeconds=10, requestedUes=len(definition.participants),
            counts=dict(allocated=None, registered=count('registered'), pduEstablished=count('pduEstablished'),
                approvedGnb=count('pduEstablished'), trafficStarted=count('trafficStarted'), receiverVerified=count('receiverVerified')),
            error=None if ready else dict(code='typed_startup_not_ready', detail='Fresh typed startup workload evidence required'),
            readiness=readiness, ues=rows, historical=False,
            logSourceError='typed_connection_logs_not_collected', logRetention='none',
            logs=dict(items=[], after=after, nextAfter=after, hasMore=False, total=0))


    async def current(self, view="full"):
        ports = self.ports
        if view not in {"full", "summary"}:
            raise ApplicationError(400, "INVALID_SCENARIO_VIEW", "view must be full or summary")
        from os import environ
        from backend.onprem.domain.capacity.path_calibration import calibration_from_environment
        from backend.onprem.api.projections.scenarios import project_round_summary
        from backend.onprem.domain.scenarios.demand import RoundDisplayRead
        display_read = None
        if ports.coordinator() is None:
            def unavailable():
                summary_reader = getattr(self.round_views, 'live_summary_read', None) or getattr(ports.round_ledger.queries, 'summary_read', None)
                reading = summary_reader() if view == 'summary' and callable(summary_reader) else None
                if reading is not None and not isinstance(reading, RoundDisplayRead):
                    raise RoundConflict('Invalid round display read')
                value = (reading.checked_snapshot() if reading is not None else
                         ports.round_ledger.queries.summary_snapshot() if view == "summary" else ports.round_ledger.queries.live_snapshot())
                value["capabilities"] = {
                    **calibration_from_environment(environ).capabilities(), "start": False,
                    "staticPolicy": False, "aiPolicy": False, "reason": ports.unavailable_reason(),
                }
                return value, reading
            snapshot, display_read = await asyncio.to_thread(unavailable)
        elif view == "summary":
            summary_reader = (lambda: execution_summary_read(ports.coordinator(), self.round_views))
            if callable(summary_reader):
                display_read = await summary_reader()
                if not isinstance(display_read, RoundDisplayRead):
                    raise RoundConflict('Invalid round display read')
                snapshot = display_read.checked_snapshot()
            else:
                snapshot = await execution_summary_read(ports.coordinator(), self.round_views)
        else:
            snapshot = await ports.coordinator().snapshot()
        def present():
            if ports.coordinator() is not None:
                from backend.onprem.api.projections.scenarios import strategy_capabilities
                snapshot["capabilities"] = {**snapshot["capabilities"], **strategy_capabilities()}
            # Ledger/control reads and large display projections must not run
            # on the event loop used by cancellation and lightweight requests.
            if display_read is not None:
                display_read.checked_snapshot()
            maintenance = (ports.maintenance() or
                           (display_read.maintenance_pending if display_read is not None
                            else ports.round_ledger.queries.has_pending_maintenance()))
            if (ports.shutting_down() or ports.maintenance()
                    or maintenance
                    or (ports.coordinator() is not None and not ports.runtime_policy_clear())):
                snapshot["capabilities"] = {
                    **snapshot["capabilities"], "start": False, "staticPolicy": False, "aiPolicy": False,
                    "reason": "Admission stopped or policy ownership is unresolved",
                }
            from backend.onprem.api.projections.scenarios import VIEW_SCHEMA
            from backend.onprem.api.projections.scenarios import project_agent_runtime
            projected = view == "summary" and snapshot.get("viewSchema") == VIEW_SCHEMA
            # Coordinator summary already derived counts, SLA and performance.
            # Full snapshots are independent per-read objects; retain their
            # evidence tree rather than recursively copying it a second time.
            result = (dict(snapshot) if projected and isinstance(snapshot.get('trafficCounts'), dict)
                      else with_traffic_counts(snapshot, copy_snapshot=False))
            result['lifecycle'] = ports.scheduler().lifecycle(result)
            if ports.shutting_down() or maintenance or ports.coordinator() is None:
                result['lifecycle'].update(canSubmitEvaluation=False, submissionMode='blocked')
            if view == "summary":
                return result if projected else project_round_summary(result, now=time.time())
            if "agentRuntime" in result:
                progress = project_agent_runtime(result["agentRuntime"])
                if progress is None:
                    result.pop("agentRuntime")
                else:
                    result["agentRuntime"] = progress
            return legacy_round(result)
        return await asyncio.to_thread(present)

    async def service_capabilities(self):
        from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
        from backend.onprem.domain.scenarios.demand import DEFAULT_TRAFFIC, public_catalog
        from backend.onprem.api.projections.scenarios import strategy_capabilities
        city = self.ports.city_access_catalog
        if city is None:
            city = {'schemaVersion': 'cityverse.city-catalog/v2', 'status': 'not_configured',
                    'reason': 'trusted_metre_city_or_spatial_authority_unavailable',
                    'nativeConnectivityVerified': False}
        return {**ServiceRequirementCompiler.capabilities(), **strategy_capabilities(),
                "cityAccessCatalog": city, "profileCatalog": public_catalog(),
                "spatialDemand": {"supported": callable(getattr(getattr(self.ports.coordinator(), "resources", None), "prepare_spatial", None)),
                    "locationTypes": ["point"], "optionalFields": ["sourceLocation.buildingId", "serviceId"],
                    "selection": "nearest_commissioned_eligible_native_gnb",
                    "requiresNativeAttachmentProof": True, "coordinateUnit": "m",
                    "requiresSpatialContext": True, "topologyRevisionFormat": "canonical-decimal-string",
                    "configuredDoesNotProveConnectivity": True}, "trafficDefaults": {name:dict(row) for name,row in DEFAULT_TRAFFIC.items()}}

    async def queue(self, request_id=None):
        if request_id is not None:
            receipt = await asyncio.to_thread(self.ports.scenario_schedule.find, request_id=request_id)
            if receipt is None:
                raise ApplicationError(404, 'SUBMISSION_NOT_FOUND', 'Scenario submission was not found')
            return submission_receipt(receipt)
        return {'schemaVersion': 'cityverse.scenario-queue/v1',
                'entries': await asyncio.to_thread(self.ports.scenario_schedule.entries)}


async def execution_summary_read(coordinator, round_views):
    """Display projection without raw hydration or native observation."""
    def read():
        from backend.onprem.api.projections.scenarios import project_round_summary
        from backend.onprem.api.projections.scenarios import with_traffic_counts
        from backend.onprem.api.projections.scenarios import project_agent_runtime, project_capabilities
        projected_reader = getattr(round_views, 'live_summary_read', None) or getattr(round_views, 'projected_summary_read', None)
        projected = callable(projected_reader)
        reading = projected_reader() if projected else round_views.summary_read()
        snapshot = reading.checked_snapshot()
        snapshot["capabilities"] = (project_capabilities(coordinator.capabilities, now=time.time()) if projected
                                    else deepcopy(coordinator.capabilities))
        status = getattr(getattr(coordinator, "adaptive_runtime", None), "status", None)
        if callable(status):
            progress = status()
            if (isinstance(progress, dict) and snapshot.get("roundId") is not None
                    and (progress.get("roundId"), progress.get("generation"))
                    == (snapshot.get("roundId"), snapshot.get("generation"))):
                if projected:
                    progress = project_agent_runtime(progress)
                    if progress is None:
                        snapshot.pop('agentRuntime', None)
                    else:
                        snapshot['agentRuntime'] = progress
                else:
                    snapshot["agentRuntime"] = progress
        if reading.maintenance_pending:
            snapshot["capabilities"].update(start=False, staticPolicy=False, aiPolicy=False,
                reason="Admission stopped or policy ownership is unresolved")
        if projected:
            return reading.with_snapshot(snapshot)
        # Project before the traffic-count helper's deepcopy, so duplicated
        # private report trees never enter that display-only copy.
        return reading.with_snapshot(with_traffic_counts(project_round_summary(snapshot, now=time.time())))
    return await asyncio.to_thread(read)
