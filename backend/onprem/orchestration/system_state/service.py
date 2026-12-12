"""Serve the single system state and guard every write that must wait for it."""
from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone

from backend.onprem.core.errors import ApplicationError
from backend.onprem.orchestration.system_state.state import (
    CITY_STATES, SCHEMA, STALE_AFTER_SECONDS, derive, fingerprint)


# A registered UE Pod that is being replaced (reattach) makes the city read partial until the new Pod is Ready, which
# takes longer than a cache hiccup: while a round is live the last ready city is held for the length of an action.
CITY_HOLD_SECONDS = 20
ROUND_CITY_HOLD_SECONDS = 180


class SystemState:
    def __init__(self, context):
        self.context = context
        # Seeded from the clock so a restarted process never reuses a revision a client may still hold.
        self._revision = int(time.time() * 1000)
        self._fingerprint = None
        self.submit_lock = asyncio.Lock()
        self._last_city = None  # (monotonic time, city snapshot) of the last time the city was ready

    # -- collection -------------------------------------------------------------------------------------
    @property
    def coordinator(self):
        return getattr(self.context, 'round_coordinator', None)

    def _runner(self):
        service = getattr(self.context, 'intent_service', None)
        return getattr(service, 'scenario_iteration_runner', None)

    def _timeouts(self):
        runner = self._runner()
        policy = getattr(runner, 'policy', None) or {}
        return policy.get('decisionTimeoutSeconds', 150) + policy.get('actionTimeoutSeconds', 180)

    def _collect(self):
        coordinator = self.coordinator
        snapshot = entries = None
        if coordinator is not None:
            snapshot = coordinator.direct.store.display()
            entries = self.context.scenario_schedule.entries()
        return snapshot, entries or []

    def _editable_draft(self, city):
        workspace = getattr(self.context, 'city_demand_workspace', None)
        if workspace is None or not city.get('cityId'):
            return None
        return workspace.repository.latest_editable(city['cityId'])

    def _hold_city(self, city, live=False):
        """A city that was ready a moment ago and merely reads as absent/partial (cache relist, kubectl timeout under
        load) keeps its last known snapshot, marked stale; a city that is starting, failed or blocked, or whose
        absence outlasts CITY_HOLD_SECONDS (ROUND_CITY_HOLD_SECONDS while a round is live), is reported as is."""
        now = time.monotonic()
        if city.get('state') == 'ready':
            self._last_city = (now, city)
            return city, False
        last = self._last_city
        if last and city.get('state') in ('partial', 'absent') and now - last[0] <= (ROUND_CITY_HOLD_SECONDS if live else CITY_HOLD_SECONDS):
            return last[1], True
        return city, False

    async def read(self):
        city = await self.context.city_bootstrap.status()
        snapshot, entries = await asyncio.to_thread(self._collect)
        city, stale = self._hold_city(city, live=bool(snapshot and snapshot.get('roundId')
                                                      and snapshot.get('stage') in ('queued', 'starting', 'running')))
        draft = await asyncio.to_thread(self._editable_draft, city)
        coordinator = self.coordinator
        run = (snapshot or {}).get('roundId')
        runner = self._runner()

        def current_state(snapshot, entries, *, check_orphan=True):
            active_run = (snapshot or {}).get('roundId')
            alive = bool(coordinator and active_run and coordinator.ai_alive(active_run))
            return derive(city, snapshot, entries, ai_alive=alive, max_cycles=getattr(runner, 'max_rounds', None),
                          orphan_after=self._timeouts() * 1.5 if check_orphan else float('inf'), editable_draft=draft)

        value = current_state(snapshot, entries)
        if value.pop('orphaned') and coordinator is not None:
            # A retry can start while the watchdog reads or updates the old decision.
            released = await coordinator.release_orphaned_lock(run)
            snapshot, entries = await asyncio.to_thread(self._collect)
            value = current_state(snapshot, entries, check_orphan=False)
            value.pop('orphaned')
            if released and (snapshot or {}).get('roundId') == run and not value['error']:
                value['error'] = dict(code='ai_lock_orphaned', scope='ai', retryable=True, at=time.time())
        key = fingerprint(city, value)
        if key != self._fingerprint:
            self._fingerprint = key
            self._revision += 1
        return dict(schemaVersion=SCHEMA, stateRevision=self._revision, observedAt=time.time(),
                    staleAfterSeconds=STALE_AFTER_SECONDS,
                    city=dict(state=CITY_STATES.get(city.get('state'), 'CITY_ABSENT'), stage=city.get('stage'),
                              reason=city.get('gateReason'), **(dict(stale=True) if stale else {})),
                    **value)

    # -- guards -----------------------------------------------------------------------------------------
    @staticmethod
    def _refuse(state, code, detail):
        raise ApplicationError(409, code, detail, body={'state': state, 'lock': state['lock']})

    def check(self, state, *, expected_revision=None, need_round=False):
        """Refuse a write unless the system is in EDITING. Order: AI lock, other state, stale revision."""
        scenario = state['scenario']
        if state['lock']['held']:
            self._refuse(state, 'system.locked_by_ai', state['lock']['reason'] or 'AI is changing the network')
        if scenario['state'] != 'EDITING':
            self._refuse(state, 'system.not_editing', f"Scenario is {scenario['state']}, not editable")
        if need_round and scenario['roundSeq'] < 1:
            self._refuse(state, 'system.not_editing', 'No previous round to copy from')
        if expected_revision is not None and expected_revision != state['stateRevision']:
            self._refuse(state, 'system.state_changed', 'System state changed; reload and retry')

    async def ensure_editing(self, *, expected_revision=None, need_round=False):
        state = await self.read()
        self.check(state, expected_revision=expected_revision, need_round=need_round)
        return state

    async def close_window(self, run):
        await self.coordinator.close_edit_window(run)

    async def reopen_window(self, run):
        await self.coordinator.open_edit_window(run)
