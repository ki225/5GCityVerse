"""Read the persisted direct round for each public scenario view."""
import asyncio
import re
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.scenarios.lifecycle import submission_receipt
from backend.onprem.domain.scenarios.demand import idle_snapshot


class ScenarioQueries:
    def __init__(self, context):
        self.context = context
        self.control = context.scenario_service.control

    async def readiness(self, round_id):
        return await self.control.readiness(round_id)

    async def traffic_query(self, request):
        from backend.onprem.core import agent_gateway
        from backend.onprem.domain.intents.traffic_query import validate
        from backend.onprem.agents.tools.traffic_query import dispatch

        observed = validate(request)
        run, key = request["roundId"], request["demandId"]
        try:
            with agent_gateway.call("read", "traffic.query", roundId=run):
                snapshot, targets = await asyncio.to_thread(self.control.store.observation_snapshot, run)
                if not snapshot or snapshot.get("roundId") != run or not snapshot.get("directExecution"):
                    raise ApplicationError(404, "ROUND_NOT_FOUND", "Scenario round was not found")
                demand = next((r for r in snapshot["startupReceipt"]["demands"] if r["demandId"] == key), None)
                if demand is None:
                    raise ApplicationError(404, "DEMAND_NOT_FOUND", "Service demand was not found")
                return dict(schemaVersion="cityverse.traffic-query/v1", roundId=run, demandId=key, road=request["road"],
                            stage=snapshot["stage"], **dispatch(request, observed, snapshot, targets, demand))
        except agent_gateway.GatewayUnavailable:
            raise ApplicationError(503, "GATEWAY_UNAVAILABLE", "Application query temporarily unavailable") from None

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
        value, targets = await asyncio.to_thread(self.control.store.observation_snapshot, round_id)
        if value and value.get('directExecution'):
            from backend.onprem.api.scenarios.direct_views import observation_view, scenario_for
            from backend.onprem.domain.scenarios.lifecycle import round_released
            context = self.control.context
            archived = None
            if after < value.get('intervalsDiscardedThrough', 0):
                demands = [d['demandId'] for d in value['startupReceipt']['demands'] if scenario is None or
                           scenario_for(d['serviceId'], None if round_released(value) else
                                        context.city_bootstrap.bindings.get(d['ueId'])) == scenario]
                archived = await asyncio.to_thread(self.control.store.archived_intervals, value['roundId'],
                                                   after, value['sequence'], limit + 1, demands)
            return observation_view(value, context, after, limit, scenario, archived, targets)
        raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')

    async def decision_history(self, run, key, calls_after=None):
        from backend.onprem.api.scenarios.decision_history import gateway_page, timeline
        if not all(isinstance(v, str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,256}', v) for v in (run, key)):
            raise ApplicationError(400, 'INVALID_REQUEST', 'Invalid round or decision')
        decision = await asyncio.to_thread(self.control.store.decision_record, run, key)
        if not decision:
            raise ApplicationError(404, 'DECISION_NOT_FOUND', 'Decision is unavailable for this round')
        result = dict(schemaVersion='cityverse.decision-history/v1', roundId=run, decisionId=key)
        if calls_after is not None:
            if not re.fullmatch(r'[0-9]{1,18}', str(calls_after)):
                raise ApplicationError(400, 'INVALID_REQUEST', 'Invalid call cursor')
            ledger = getattr(self.context, 'agent_ledger', None)
            result["gateway"] = await asyncio.to_thread(gateway_page, ledger, run, decision, int(calls_after))
        else:
            result["timeline"] = timeline(decision)
            result["checkpoints"] = [dict(at=c["at"], phase=c["phase"], calls=len(c.get("calls") or ()))
                                     for c in decision.get("checkpoints", ()) if c.get("decisionId") == key
                                     and c.get("phase") in ("brief", "propose", "review", "revise")]
            record = decision.get("negotiation") or {}
            if record.get("arbitration") and record.get("protocol") == "brief-propose-review-revise-arbitrate/v2":
                from backend.onprem.orchestration.managed_rounds.negotiation_audit import contributions
                result["contributions"] = contributions(record)
        return result

    async def round_events(self, round_id, *, after=0, limit=1000):
        try:
            after, limit = int(after), int(limit)
            if after < 0 or not 1 <= limit <= 5000:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise ApplicationError(400, 'INVALID_OBSERVABILITY_QUERY', 'afterSeq and limit must be non-negative integers') from exc
        if round_id is not None and re.fullmatch(r'[A-Za-z0-9_.:-]{1,256}', round_id) is None:
            raise ApplicationError(400, 'INVALID_OBSERVABILITY_QUERY', 'Invalid round id')
        return await asyncio.to_thread(self.control.store.events, round_id, after, limit)

    async def round_event_rounds(self, *, limit=30):
        try:
            limit = int(limit)
            if not 1 <= limit <= 200:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise ApplicationError(400, 'INVALID_OBSERVABILITY_QUERY', 'limit must be an integer between 1 and 200') from exc
        return await asyncio.to_thread(self.control.store.event_rounds, limit)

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
            from backend.onprem.api.network.query_observations import page_arguments
            cursor, count = page_arguments(after, limit)
            if role is not None and role not in {"planner", "executor", "validator"}:
                raise ValueError("Invalid agent role")
            selected_cycle, selected_action, selected_call = self._action_query(cycle, action_id, call_id)
            value = self.control.store.display(round_id)
            if value and value.get('directExecution'):
                from backend.onprem.api.scenarios.direct_views import page
                from backend.onprem.domain.scenarios.decision_results import discussion
                filters = dict(cycle=selected_cycle, actionId=selected_action, callId=selected_call, role=role)
                decisions = [dict(e, message='決策失敗') if e.get('phase') == 'failed' else e
                             for e in value.get('aiEvents', [])]
                combined = sorted([*value.get('progressEvents', []), *decisions],
                                  key=lambda e: e['sequence'])
                # Older rounds reserved a cursor before closing timed-out measurements, then reused
                # the last measurement's cursor for 'deciding'. Fill the gap before filtering by role.
                for i in range(len(combined) - 2, -1, -1):
                    event = combined[i]
                    if event.get('phase') == 'measured' and event['sequence'] == combined[i + 1]['sequence']:
                        seq = event['sequence'] - 1
                        combined[i] = dict(event, sequence=seq, id=f"{value['roundId']}:{seq}")
                events = [event for event in combined
                          if all(wanted is None or event.get(key) == wanted for key, wanted in filters.items())]
                return dict(schemaVersion='cityverse.discussion-events/v1', roundId=round_id,
                            orchestration=discussion(value), **page(events, 'events', cursor, count))
            raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')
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
            snapshot = self.control.store.display(round_id)
            if not snapshot:
                raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')
            return action_evidence(snapshot,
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
            snapshot = self.control.store.display(round_id)
            if not snapshot:
                raise ApplicationError(404, 'ROUND_NOT_FOUND', 'Scenario round was not found')
            return action_logs(snapshot,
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
        return await self.control.progress(round_id, after, limit)

    async def current(self, view="full"):
        if view not in {'full', 'summary'}:
            raise ApplicationError(400, 'INVALID_SCENARIO_VIEW', 'view must be full or summary')
        from backend.onprem.api.scenarios.direct_views import current_view
        value = await asyncio.to_thread(self.control.store.display)
        value = value or idle_snapshot()
        live_demands = (await asyncio.to_thread(self.context.city_bootstrap.live_demands, value)
                        if value.get('roundId') else None)
        return current_view(value, self.context, view == 'summary', live_demands)

    async def service_capabilities(self):
        from backend.onprem.domain.scenarios.service_requirements import ServiceRequirementCompiler
        from backend.onprem.api.projections.scenarios import strategy_capabilities
        city = self.context.city_access_catalog
        if city is None:
            city = {'schemaVersion': 'cityverse.city-catalog/v2', 'status': 'not_configured',
                    'reason': 'trusted_metre_city_or_spatial_authority_unavailable',
                    'nativeConnectivityVerified': False}
        return {**ServiceRequirementCompiler.capabilities(), **strategy_capabilities(),
                "cityAccessCatalog": city,
                "spatialDemand": {"supported": self.context.round_coordinator is not None,
                    "locationTypes": ["point"], "optionalFields": ["sourceLocation.buildingId", "serviceId"],
                    "selection": "nearest_commissioned_eligible_native_gnb",
                    "coordinateUnit": "m",
                    "requiresSpatialContext": True, "topologyRevisionFormat": "canonical-decimal-string",
                    "configuredDoesNotProveConnectivity": True}}

    async def queue(self, request_id=None):
        if request_id is not None:
            receipt = await asyncio.to_thread(self.context.scenario_schedule.find, request_id=request_id)
            if receipt is None:
                raise ApplicationError(404, 'SUBMISSION_NOT_FOUND', 'Scenario submission was not found')
            return submission_receipt(receipt)
        return {'schemaVersion': 'cityverse.scenario-queue/v1',
                'entries': await asyncio.to_thread(self.context.scenario_schedule.entries)}
