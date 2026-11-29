"""Three-domain LangGraph discussion over one immutable city demand decision input.

The coordinator binds identity, budgets and provenance, not action authority.
There is deliberately no executor, Kubernetes client, or journal in this module.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import asdict, is_dataclass
import inspect
import json
import re
import time
from typing import TypedDict

from langgraph.graph import END, START, StateGraph

from backend.onprem.core.errors import ContractError
from backend.onprem.agents.roles.registry import AGENTS, baseline_definition, definitions
from backend.onprem.agents.roles.domain_roles import DomainRoleRuntime
from backend.onprem.intents.planning.discussion_contracts import (
    DiscussionBudget,
    DiscussionResult,
    RoundBinding,
    parse_agent_content,
)
from backend.onprem.domain.evidence.observations import digest, instant
from backend.onprem.agents.discussion.model import (
    PHASES,
    bind_managed_candidate,
    local_plan_id,
    managed_observation_view,
    managed_role_input,
    managed_reply_schema,
    managed_tool_view,
    request_arguments,
    response_schema,
)
from backend.onprem.agents.roles.registry import ROLES

TERMINAL_TOOL = 'submit_domain_assessment'
# Rejection reasons are recorded only from this closed vocabulary. Anything else
# (free-form ContractError/ValueError text that could echo a model value) keeps
# just its exception type; the recorded call site still locates the failed check.
_FIXED_REASONS = frozenset({
    'discussion_invalid_message', 'decision_budget_exhausted', 'scenario_managed_binding_changed',
    'observation_stale', 'observation_missing', 'model_unavailable',
    'proposal_source_identity_changed', 'proposal_target_version_changed'})
_CONTRACT_REASON = re.compile(r'discussion_(?:invalid|duplicate)_[a-z_]{1,64}')
_SCHEMA_REASON = re.compile(r'schema:[a-z_]{1,32}:root(?:\.(?:field|item)\[[0-9]{1,4}\]){0,12}')


def _safe_rejection_reason(error):
    from backend.onprem.domain.intents.proposal_schema import SchemaMismatch
    if isinstance(error, SchemaMismatch):
        reason = f'schema:{error.reason}:{error.path}'
        return reason if _SCHEMA_REASON.fullmatch(reason) else type(error).__name__
    reason = error.reason if isinstance(error, _Stopped) else str(error)
    if isinstance(reason, str) and (reason in _FIXED_REASONS or _CONTRACT_REASON.fullmatch(reason)):
        return reason
    return type(error).__name__


class _State(TypedDict, total=False):
    phase: str
    stopped: bool


class _Stopped(Exception):
    def __init__(self, reason):
        self.reason = reason


def _bytes(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                      allow_nan=False).encode('utf-8')


def _normalize_reference_lists(arguments):
    """Drop blank and repeated citation/code strings; the strict wire cannot express uniqueness.

    Only reference lists are touched, never findings, candidates or their order.
    Any other malformed shape is left for parse_agent_content to reject.
    """
    arguments = deepcopy(arguments)
    if type(arguments) is not dict:
        return arguments
    def clean(values):
        if type(values) is not list or any(type(value) is not str for value in values):
            return values
        return list(dict.fromkeys(value for value in values if value.strip()))
    for key in ('reasonCodes', 'requestedEvidenceRefs'):
        if key in arguments:
            arguments[key] = clean(arguments[key])
    for group in ('findings', 'objections', 'responses'):
        rows = arguments.get(group)
        for row in rows if type(rows) is list else ():
            if type(row) is dict and 'evidenceRefs' in row:
                row['evidenceRefs'] = clean(row['evidenceRefs'])
    return arguments

def _document(value):
    if callable(getattr(value, 'to_dict', None)):
        return value.to_dict()
    return asdict(value) if is_dataclass(value) else deepcopy(value)
class DiscussionCoordinator:
    """One run-local graph per call, safe for concurrent distinct decisions.

    ``checker`` is an optional independent *read-only* deterministic function:
    checker(proposal, *, canonical, context, now) -> feasibility report. It must
    never reserve/authorize/execute. A missing checker never implies feasibility.
    ``clock`` is UTC epoch for contracts; only ``monotonic`` measures elapsed time.
    """

    def __init__(self, model, *, budget=None, clock=time.time, monotonic=time.monotonic,
                 checker=None, canonical=None, policy_view=None, candidate_parser=None,
                 prior_response_ids=(), managed_intent_guard=None, native_assessment_seconds=None):
        self.model = model
        self.budget = (budget if isinstance(budget, DiscussionBudget) else
                       DiscussionBudget.from_dict(budget) if budget is not None else DiscussionBudget())
        self.clock, self.monotonic = clock, monotonic
        self.checker, self.canonical = checker, deepcopy(canonical)
        self.policy_view = deepcopy(policy_view or {})
        self.candidate_parser = candidate_parser
        self.managed_intent_guard = managed_intent_guard
        self.native_assessment_seconds = native_assessment_seconds
        if (not isinstance(prior_response_ids, (list, tuple, set, frozenset))
                or any(not isinstance(value, str) or not value for value in prior_response_ids)):
            raise ContractError('discussion_invalid_prior_response_ids')
        self.prior_response_ids = frozenset(prior_response_ids)

    async def deliberate(self, *, intent, snapshot, membership, city_context,
                         control_options=None, validator_feedback=(), baseline=False):
        run = _DiscussionRun(self, intent, snapshot, membership, city_context,
                             control_options, validator_feedback, baseline)
        return await run.execute()
class _DiscussionRun:
    def __init__(self, owner, intent, snapshot, membership, context, options, feedback, baseline):
        self.owner, self.budget = owner, owner.budget
        self.intent, self.snapshot, self.membership = intent, snapshot, membership
        self.options, self.feedback = deepcopy(options or {}), deepcopy(feedback)
        self.context = deepcopy(context)
        self.canonical = deepcopy(owner.canonical)
        self.baseline = bool(baseline)
        self.roles = ROLES[:1] if self.baseline else ROLES
        self.result = DiscussionResult(binding={})
        self.result.mode = 'single_proposer' if self.baseline else 'multi_domain'
        self.result.budget = self.budget.to_dict()
        self.started = owner.monotonic()
        self.end = self.started + self.budget.wall_seconds
        self.calls = 0
        self.tool_reads = 0
        self.used_tokens = 0
        self.pending_tokens = 0
        self.input_tokens = self.output_tokens = 0
        self.usage_known = True
        self.candidates = {}
        self.findings = {}
        self.objections = {}
        self.message_ids = set()
        self.response_ids = set(owner.prior_response_ids)
        self.role_proposals = {}
        self.stopped = False
        from backend.onprem.domain.intents.managed_actions import TOPOLOGY_ACTION_KINDS
        self.placement_scope = (not self.baseline and self.intent.validity_mode == 'scenario-managed' and
                                bool(TOPOLOGY_ACTION_KINDS.intersection(self.options.get('allowed_actions', ()))))
        self.invalid_placement_reviews = False

    def stop(self, reason):
        self.stopped = True
        self.result.decision = 'unknown'
        if reason not in self.result.reason_codes:
            self.result.reason_codes.append(reason)

    def remaining(self):
        return self.end - self.owner.monotonic()

    def check_current(self, deadline=None):
        if self.owner.monotonic() >= (self.end if deadline is None else deadline):
            raise _Stopped('decision_budget_exhausted')
        if self.intent.validity_mode=='scenario-managed':
            from backend.onprem.intents.planning.discussion_contracts import current_managed_binding
            current=current_managed_binding(self.intent,self.owner.managed_intent_guard)
            if current['bindingDigest']!=self.binding.managed_binding_digest:
                raise _Stopped('scenario_managed_binding_changed')
        elif self.binding.valid_until and self.owner.clock() >= instant(self.binding.valid_until).timestamp():
            raise _Stopped('observation_stale')

    async def execute(self):
        try:
            if not isinstance(self.canonical, dict) or not isinstance(self.context, dict):
                raise _Stopped('observation_missing')
            model_canonical = deepcopy(self.canonical)
            # Native aliases are server-only joins, not a replacement city
            # intent. Their complete values already have dedicated native data.
            model_canonical.pop('nativeIntentRef', None)
            model_canonical.pop('nativeObservationId', None)
            self.canonical.update(nativeIntentRef=dict(id=self.intent.intent_id, revision=self.intent.revision),
                                  nativeObservationId=self.snapshot.observation_id)
            identity = self.context.get('identityAndVersion', {})
            self.binding = RoundBinding.from_context(self.canonical, self.context,
                round_id=identity.get('decisionRoundId'), profile_version=self.budget.profile_version,
                now=self.owner.clock(),
                **(dict(managed_intent=self.intent,managed_intent_guard=self.owner.managed_intent_guard)
                   if self.intent.validity_mode=='scenario-managed' else {}))
            self.result.binding = self.binding.to_dict()
            if not callable(getattr(self.owner.model, 'complete', None)):
                raise _Stopped('model_unavailable')
            native = _document(self.snapshot)
            # City stores the full CityDecisionContext inside its native input
            # for provenance. Send that exact data only once, with an explicit
            # reference at the duplicated location; never truncate the city or
            # discard the remaining scenario producer proof.
            spatial = native.get('spatial_context', {}) if isinstance(native, dict) else {}
            iteration = spatial.get('scenarioIterationInput', {}) if isinstance(spatial, dict) else {}
            if (isinstance(iteration, dict) and 'cityDecisionContext' in iteration
                    and digest(iteration['cityDecisionContext']) == digest(self.context)):
                iteration['cityDecisionContext'] = {'$ref': '#/cityDecisionContext'}
            if (isinstance(iteration, dict) and 'canonicalIntent' in iteration
                    and digest(iteration['canonicalIntent']) == digest(model_canonical)):
                iteration['canonicalIntent'] = {'$ref': '#/canonicalIntent'}
            model_city=self.context
            if self.intent.validity_mode=='scenario-managed':
                model_city,native=managed_observation_view(self.context,native)
            role_definitions = definitions()
            if self.intent.validity_mode=='scenario-managed':
                role_definitions = {key:role_definitions[key] for key in ('roleContractVersion','toolContractVersion')}
                role_definitions['roles'] = list(self.roles)
            self.frozen = _bytes(dict(canonicalIntent=model_canonical, cityDecisionContext=model_city,
                intent=_document(self.intent), nativeObservation=native,
                membership=_document(self.membership), authorizedOptions=self.owner.policy_view,
                controlOptions=self.options, validatorFeedback=self.feedback,
                agentDefinitions=role_definitions))
            if len(self.frozen) > self.budget.max_context_bytes:
                raise _Stopped('decision_budget_exhausted')
            self.input_digest = digest(json.loads(self.frozen))
            self.result.role_definitions = definitions()
            self.role_runtime = DomainRoleRuntime(context=self.context,
                binding=self.binding.to_dict(), input_digest=self.input_digest)
            self.schema = response_schema(self.owner.policy_view,
                max_candidates=self.budget.max_candidates, max_actions=self.budget.max_actions,
                managed=self.intent.validity_mode=='scenario-managed')
            # These are real graph nodes and phase barriers. No challenge can
            # run before all accepted initial reports have become shared data.
            graph = StateGraph(_State)
            for phase in PHASES:
                async def node(state, selected=phase):
                    await self.phase(selected)
                    return {'phase': selected, 'stopped': self.stopped}
                graph.add_node(phase, node)
            graph.add_edge(START, 'initial')
            graph.add_conditional_edges('initial', lambda state: END if state['stopped'] else 'challenge')
            graph.add_conditional_edges('challenge', lambda state: END if state['stopped'] else 'response')
            graph.add_edge('response', END)
            await graph.compile().ainvoke({'stopped': False})
            if self.invalid_placement_reviews and not self.has_placement_choice():
                self.stop('discussion_invalid_message')
            if not self.stopped or self.result.reason_codes == ['agent_stopped']:
                await self.choose_placement()
            if not self.stopped:
                await self.assess()
        except asyncio.CancelledError:
            # Cancellation never executes or emits a synthetic successful plan.
            # A synchronous HTTP worker may still finish within its socket TTL.
            raise
        except _Stopped as error:
            self.stop(error.reason)
        except ContractError:
            self.stop('discussion_invalid_message')
        except (asyncio.TimeoutError, TimeoutError):
            self.stop('decision_budget_exhausted')
        finally:
            self.result.candidates = [deepcopy(value) for value in self.candidates.values()]
            self.result.usage = dict(inputTokens=self.input_tokens if self.usage_known else None,
                outputTokens=self.output_tokens if self.usage_known else None,
                totalTokens=self.used_tokens if self.usage_known else None, usageKnown=self.usage_known,
                modelCalls=self.calls, toolReads=self.tool_reads,
                elapsedSeconds=max(0, self.owner.monotonic()-self.started),
                inputDigest=getattr(self, 'input_digest', None))
        return self.result

    def has_placement_choice(self):
        from backend.onprem.domain.intents.managed_actions import TOPOLOGY_ACTION_KINDS
        if self.placement_scope and len(self.candidates) == 1:
            candidate = next(iter(self.candidates.values()))
            if candidate['decision_kind'] == 'no-op' and not candidate['actions']:
                return True
        return any(p['actions'] and all(a['kind'] in TOPOLOGY_ACTION_KINDS for a in p['actions'])
                   for p in self.candidates.values())

    async def choose_placement(self):
        from backend.onprem.domain.intents.contracts import compact_json_digest
        if self.baseline or self.intent.validity_mode != 'scenario-managed' or not self.has_placement_choice():
            return
        options = {compact_json_digest(p):p for p in self.candidates.values()}
        if len(options) == 1:
            key, plan = next(iter(options.items()))
            self.result.placement_selection = dict(candidateDigest=key,modelResponseId=plan['model_response_id'],
                                                   source='proposal')
            return
        self.check_current()
        if self.calls >= self.budget.max_calls or not self.usage_known:
            raise _Stopped('decision_budget_exhausted')
        view = json.loads(self.frozen)
        city = view['cityDecisionContext']
        packet = dict(serviceDemands=view['canonicalIntent']['serviceDemands'],
            upfPlacementInventory=view['authorizedOptions'].get('upfPlacementInventory', {'status':'unknown'}),
            serviceEvaluations=city['observedCityState'].get('serviceEvaluations'),derivedViews=city['derivedViews'],
            options={k:dict(actions=p['actions'],decision=p['decision_kind'],reason=p['decision_reason'],
                            evidence=p['evidence'],uncertainty=p['uncertainty']) for k,p in options.items()})
        if len(_bytes(packet)) > self.budget.max_context_bytes:
            raise _Stopped('decision_budget_exhausted')
        timeout = min(self.remaining(),self.budget.model_timeout_seconds)
        args = dict(role='capacity_deployment',phase='placement_choice',instruction=(
            'Choose the single submitted plan to carry forward for this demand using the evidence and objectives. '
            'Compare UPF site tiers and the actions offered this round. Native preflight is still required. '
            'A no-op option holds the current state. Return the selected digest. Respect the declared constraints.'),
            messages=[{'role':'user','content':_bytes(packet).decode()}],tools=[dict(type='function',
            name='select_plan',description='Choose one submitted candidate',strict=True,parameters={
                'type':'object','additionalProperties':False,'required':['candidateDigest'],
                'properties':{'candidateDigest':{'type':'string','enum':list(options)}}})],
            max_output_tokens=self.budget.max_output_tokens,max_retries=0,timeout_seconds=timeout,
            deadline_at=self.owner.clock()+timeout)
        reservation = len(_bytes(args))+1024+self.budget.max_output_tokens
        available = self.budget.max_total_tokens-self.used_tokens-self.pending_tokens
        if reservation > available:
            reservation = await self.provider_reservation(args,available)
        self.pending_tokens += reservation
        self.calls += 1
        _, response, reason = await self.request('capacity_deployment',args,reservation,timeout)
        if reason or not self.usage_known:
            raise _Stopped(reason or 'model_usage_unavailable')
        self.check_current()
        calls = response.get('calls', ())
        response_id = response.get('response_id')
        if (len(calls) != 1 or calls[0].get('name') != 'select_plan' or not isinstance(response_id,str)
                or not response_id or response_id in self.response_ids):
            raise _Stopped('discussion_invalid_message')
        selected = calls[0].get('arguments', {}).get('candidateDigest')
        if selected not in options:
            raise _Stopped('discussion_invalid_message')
        self.response_ids.add(response_id)
        self.result.placement_selection = dict(candidateDigest=selected,modelResponseId=response_id,source='model-choice')

    async def provider_reservation(self, kwargs, available):
        """Refine a conservative byte ceiling only after all previous calls have settled."""
        limit = self.budget.max_output_tokens
        counter = getattr(self.owner.model, 'count_input_tokens', None)
        if not callable(counter) or available <= limit:
            raise _Stopped('decision_budget_exhausted')
        timeout = min(self.remaining(), self.budget.model_timeout_seconds)
        if timeout <= 0:
            raise _Stopped('decision_budget_exhausted')
        try:
            count = await asyncio.wait_for(asyncio.to_thread(counter, **dict(kwargs,
                timeout_seconds=timeout, deadline_at=self.owner.clock()+timeout)), timeout=timeout)
        except Exception:
            # Without an authoritative count only the byte ceiling is admissible.
            raise _Stopped('decision_budget_exhausted') from None
        self.check_current()
        if type(count) is not int or count <= 0 or count + limit > available:
            raise _Stopped('decision_budget_exhausted')
        return count + limit

    async def phase(self, phase):
        processing=None
        try:
            self.check_current()
            if PHASES.index(phase) >= self.budget.max_rounds:
                raise _Stopped('decision_budget_exhausted')
            if self.calls + len(self.roles) > self.budget.max_calls:
                raise _Stopped('decision_budget_exhausted')
            if len(self.result.messages)+len(self.roles) > self.budget.max_messages:
                raise _Stopped('decision_budget_exhausted')
            # Snapshot the *complete* shared transcript once per phase. Each
            # model gets a separately decoded copy of the same immutable input.
            shared = deepcopy(self.result.messages)
            visible_findings = set(self.findings)
            visible_objections = set(self.objections)
            visible_proposals = set(self.candidates)
            requests = []
            views, turns, schemas = {}, {}, {}
            for role in self.roles:
                model_input = json.loads(self.frozen)
                role_messages = shared
                if self.intent.validity_mode == 'scenario-managed' and not self.baseline:
                    model_input = managed_role_input(model_input, role)
                    role_messages = [{key:row[key] for key in ('messageId','senderRole','phase',
                        'proposalDigests','content','modelResponseId')} for row in shared]
                view = dict(binding=self.binding.to_dict(), inputDigest=self.input_digest,
                    input=model_input, sharedMessages=deepcopy(role_messages),
                    mode=self.result.mode, role=role, phase=phase,
                    proposalRefs=sorted(self.candidates), objectionRefs=sorted(self.objections))
                remaining = min(self.remaining(), self.budget.model_timeout_seconds)
                views[role], turns[role] = view, 0
                schemas[role]=(managed_reply_schema(self.schema,role,phase,findings=visible_findings,
                    proposals=visible_proposals,objections=visible_objections)
                    if self.intent.validity_mode=='scenario-managed' else deepcopy(self.schema))
                kwargs = request_arguments(self.owner.model, role=role, phase=phase, view=view,
                    schema=schemas[role], deadline_at=self.owner.clock()+remaining,
                    timeout_seconds=remaining, max_output_tokens=self.budget.max_output_tokens)
                # UTF-8 request bytes plus framing allowance form a conservative
                # pre-dispatch upper bound, not fabricated actual token usage.
                reservation = len(json.dumps(kwargs, sort_keys=True, allow_nan=False,
                                             ensure_ascii=True).encode('utf-8'))+1024+self.budget.max_output_tokens
                if len(_bytes(view)) > self.budget.max_context_bytes:
                    raise _Stopped('decision_budget_exhausted')
                requests.append((role, kwargs, reservation, remaining))
            # A large city can fit one bounded call but not three simultaneous
            # worst-case reservations. Adapt concurrency instead of calling that
            # transient reservation pressure a physical/budget impossibility.
            # All requests still use the same frozen phase-barrier transcript.
            while requests and not self.stopped:
                self.check_current()
                batch = []
                while requests:
                    role, kwargs, reservation, _ = requests[0]
                    if self.calls + len(batch) >= self.budget.max_calls:
                        if not batch:
                            raise _Stopped('decision_budget_exhausted')
                        break
                    available = self.budget.max_total_tokens - self.used_tokens - self.pending_tokens
                    if reservation > available:
                        if batch:
                            break
                        reservation = await self.provider_reservation(kwargs, available)
                    requests.pop(0)
                    timeout = min(self.remaining(), self.budget.model_timeout_seconds)
                    if 'deadline_at' in kwargs:
                        kwargs['deadline_at'] = self.owner.clock()+timeout
                    if 'timeout_seconds' in kwargs:
                        kwargs['timeout_seconds'] = timeout
                    self.pending_tokens += reservation
                    batch.append((role, kwargs, reservation, timeout))
                self.calls += len(batch)
                results = await asyncio.gather(*(self.request(*request) for request in batch))
                # Acceptance is deterministic by dispatcher role order, not
                # network completion order. Models cannot reference a same-phase
                # report that was never present in their actual supplied input.
                for (role, response, reason), (_, sent, _, _) in zip(results, batch):
                    processing=None
                    if reason:
                        if reason == 'invalid_placement_review':
                            self.invalid_placement_reviews = True
                        else:
                            self.stop(reason)
                        continue
                    calls = response.get('calls') if type(response) is dict else None
                    processing=(role,response.get('response_id'),calls) if type(response) is dict else None
                    if (type(calls) is list and len(calls) == 1 and type(calls[0]) is dict
                            and calls[0].get('name') == 'submit_domain_assessment'):
                        self.accept_report(role, phase, response, visible_findings=visible_findings,
                            visible_objections=visible_objections, visible_proposals=visible_proposals)
                        continue
                    if turns[role] != 0:
                        raise _Stopped('decision_budget_exhausted')
                    continuation = self.read_tools(role, phase, response)
                    turns[role] += 1
                    messages = deepcopy(sent['messages']) + continuation
                    remaining = min(self.remaining(), self.budget.model_timeout_seconds)
                    kwargs = request_arguments(self.owner.model, role=role, phase=phase, view=views[role],
                        schema=schemas[role], deadline_at=self.owner.clock()+remaining,
                        timeout_seconds=remaining, max_output_tokens=self.budget.max_output_tokens,
                        terminal_only=True, messages=messages)
                    if len(_bytes(messages)) > self.budget.max_context_bytes:
                        raise _Stopped('decision_budget_exhausted')
                    reservation = len(json.dumps(kwargs, sort_keys=True, allow_nan=False,
                        ensure_ascii=True).encode('utf-8'))+1024+self.budget.max_output_tokens
                    requests.append((role, kwargs, reservation, remaining))
                if not self.usage_known:
                    self.stop('model_usage_unavailable')
        except _Stopped as error:
            if error.reason=='discussion_invalid_message':
                self.record_message_rejection(processing,error)
            self.stop(error.reason)
        except (ContractError, ValueError, TypeError, KeyError) as error:
            self.record_message_rejection(processing,error)
            self.stop('discussion_invalid_message')

    def record_message_rejection(self,processing,error):
        if not processing:return
        import traceback
        from pathlib import Path
        role,response_id,calls=processing
        for row in self.result.model_provenance:
            if row['role']==role and row['responseId']==response_id:
                frames=traceback.extract_tb(error.__traceback__)
                accepted={'coordinator.py','discussion_contracts.py','proposals.py','model.py'}
                sites=[dict(file=Path(f.filename).name,function=f.name,line=f.lineno) for f in frames
                    if Path(f.filename).name in accepted]
                allowed={tool.name for tool in AGENTS[role].definition.tools}|{TERMINAL_TOOL}
                row['messageRejection']=dict(reason=_safe_rejection_reason(error),sites=sites[-3:],
                    calls=[c.get('name') if c.get('name') in allowed else 'unknown' for c in (calls or [])[:4]
                        if isinstance(c,dict)])

    def read_tools(self, role, phase, response):
        """Dispatch real pure reads; their results return to the same role only."""
        self.check_current()
        if type(response) is not dict:
            raise _Stopped('discussion_invalid_message')
        calls, response_id = response.get('calls'), response.get('response_id')
        if (type(calls) is not list or not isinstance(response_id, str) or not response_id
                or response_id in self.response_ids or any(type(call) is not dict for call in calls)):
            raise _Stopped('discussion_invalid_message')
        # Read tools may run in parallel, so a provider can return one premature
        # terminal report beside the reads. It is not accepted: the reads run,
        # the role is told so, and its terminal-only turn must submit again.
        deferred = [call for call in calls if call.get('name') == TERMINAL_TOOL]
        reads = [call for call in calls if call.get('name') != TERMINAL_TOOL]
        if not 1 <= len(reads) <= 2 or len(deferred) > 1:
            raise _Stopped('discussion_invalid_message')
        wire_size = response.get('argument_bytes', len(_bytes(calls)))
        if type(wire_size) is not int or not 0 <= wire_size <= self.budget.max_reply_bytes:
            raise _Stopped('decision_budget_exhausted')
        if self.tool_reads + len(reads) > self.budget.max_tool_reads:
            raise _Stopped('decision_budget_exhausted')
        state = dict(role=role, calls=reads)
        output = (self.role_runtime.run_role(baseline_definition(), state) if self.baseline else
                  AGENTS[role].run(state, self.role_runtime))
        if self.intent.validity_mode == 'scenario-managed':
            output = [dict(row, result=managed_tool_view(row['result'])) for row in output]
        encoded = [_bytes(row['result']).decode('utf-8') for row in output]
        if sum(len(value.encode('utf-8')) for value in encoded) > self.budget.max_reply_bytes:
            raise _Stopped('decision_budget_exhausted')
        self.response_ids.add(response_id)
        self.tool_reads += len(reads)
        self.result.tool_trace.extend(dict(role=role, phase=phase,
            modelResponseId=response_id, **deepcopy(row)) for row in output)
        if deferred:
            for row in self.result.model_provenance:
                if row['role'] == role and row['responseId'] == response_id:
                    row['deferredTerminalCall'] = True
        wires = {call['id']: wire for call, wire in zip(reads, encoded)}
        refused = json.dumps(dict(accepted=False, reason='terminal_call_mixed_with_reads'),
                             separators=(',', ':'))
        # Reasoning-capable Responses models require their opaque reasoning
        # items alongside function-call outputs. They remain assistant data,
        # never system instructions. Reconstruct calls from validated arguments.
        continuation = response.get('continuation', [])
        reasoning = [deepcopy(item) for item in continuation if type(item) is dict
                     and item.get('type') == 'reasoning'] if type(continuation) is list else []
        return reasoning + [dict(type='function_call', call_id=call['id'], name=call['name'],
                arguments=json.dumps(call['arguments'], allow_nan=False)) for call in calls] + [
            dict(type='function_call_output', call_id=call['id'], output=wires.get(call['id'], refused))
            for call in calls]

    async def request(self, role, kwargs, reservation, timeout):
        try:
            complete = self.owner.model.complete
            if inspect.iscoroutinefunction(complete):
                response = await asyncio.wait_for(complete(**kwargs), timeout)
            else:
                response = await asyncio.wait_for(asyncio.to_thread(complete, **kwargs), timeout)
            usage = response.get('usage') if type(response) is dict else None
            exceeded = self.record_usage(usage)
            if type(response) is dict:
                self.received_response(role, kwargs['phase'], response.get('response_id'), response.get('reported_model'),
                    usage=usage)
            if self.remaining() <= 0 or exceeded:
                return role, None, 'decision_budget_exhausted'
            return role, response, None
        except asyncio.CancelledError:
            raise
        except (asyncio.TimeoutError, TimeoutError):
            self.usage_known = False
            return role, None, 'decision_budget_exhausted'
        except Exception as error:
            from backend.onprem.core.errors import SafeModelFailure
            safe = getattr(error, 'safe_evidence', {})
            usage = getattr(error,'provider_usage',None) if isinstance(error,SafeModelFailure) else None
            exceeded = self.record_usage(usage)
            if type(safe) is dict:
                self.received_response(role, kwargs['phase'], safe.get('response_id'),
                    getattr(error,'reported_model',None),usage=usage,
                    failure=safe if isinstance(error,SafeModelFailure) else None)
            if (not exceeded and self.usage_known and self.placement_scope and
                    isinstance(error, SafeModelFailure) and safe.get('stage') == 'tool'
                    and safe.get('reason') in {'schema','tool'} and safe.get('response_id')):
                return role, None, 'invalid_placement_review'
            return role, None, 'decision_budget_exhausted' if exceeded else 'model_unavailable'
        finally:
            self.pending_tokens -= reservation

    @staticmethod
    def valid_usage(usage):
        return (type(usage) is dict and all(type(usage.get(k)) is int and usage[k]>=0
                for k in ('input_tokens','output_tokens','total_tokens'))
                and usage['input_tokens']+usage['output_tokens']==usage['total_tokens'])

    def record_usage(self,usage):
        if not self.valid_usage(usage):
            self.usage_known=False
            return False
        self.used_tokens+=usage['total_tokens']
        self.input_tokens+=usage['input_tokens']
        self.output_tokens+=usage['output_tokens']
        return usage['output_tokens']>self.budget.max_output_tokens or self.used_tokens>self.budget.max_total_tokens

    def received_response(self, role, phase, response_id, reported_model=None, *, usage=None, failure=None):
        # Record genuine, safely bounded provider identifiers even if the later
        # tool payload is rejected. A manual retry must not replay an earlier
        # received response simply because it never became an accepted message.
        if isinstance(response_id, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,128}', response_id):
            evidence = dict(role=role,
                phase=phase.removeprefix('discussion_'), responseId=response_id,
                model=getattr(self.owner.model, 'model', None))
            if isinstance(reported_model, str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}', reported_model):
                evidence['reportedModel'] = reported_model
            if self.valid_usage(usage):
                evidence['usage']={k:usage[k] for k in ('input_tokens','output_tokens','total_tokens')}
            if failure:
                evidence['providerFailure']={k:failure[k] for k in ('reason','stage','http_status','field_path',
                    'schema_failure_reason','incomplete_reason') if k in failure}
            self.result.model_provenance.append(evidence)

    def accept_report(self, role, phase, response, **visible):
        if not self.placement_scope:
            return self.accept(role, phase, response, **visible)
        # A rejected report must contribute neither partial candidates nor peer references.
        # Keep the consumed response ID and provider usage to prevent replay.
        keys = ('candidates','role_proposals','findings','objections','message_ids')
        before = {k:deepcopy(getattr(self,k)) for k in keys}
        try:
            self.accept(role, phase, response, **visible)
        except (_Stopped, ContractError, ValueError, TypeError, KeyError) as error:
            if isinstance(error,_Stopped) and error.reason != 'discussion_invalid_message':
                raise
            for k,v in before.items():
                setattr(self,k,v)
            self.record_message_rejection((role,response.get('response_id'),response.get('calls')),error)
            self.invalid_placement_reviews = True

    def accept(self, role, phase, response, *, visible_findings, visible_objections, visible_proposals):
        self.check_current()
        if type(response) is not dict:
            raise _Stopped('discussion_invalid_message')
        calls = response.get('calls')
        response_id = response.get('response_id')
        if (not isinstance(response_id, str) or not response_id or response_id in self.response_ids
                or type(calls) is not list or len(calls) != 1 or type(calls[0]) is not dict
                or calls[0].get('name') != 'submit_domain_assessment'
                or set(calls[0]) != {'id', 'name', 'arguments'}):
            raise _Stopped('discussion_invalid_message')
        self.response_ids.add(response_id)
        wire_size = response.get('argument_bytes', len(_bytes(calls[0]['arguments'])))
        if (type(wire_size) is not int or wire_size < 0 or wire_size > self.budget.max_reply_bytes):
            raise _Stopped('decision_budget_exhausted')
        arguments=_normalize_reference_lists(calls[0]['arguments'])
        local_ids={}
        if self.intent.validity_mode=='scenario-managed':
            from backend.onprem.domain.intents.proposal_schema import validate
            arguments=deepcopy(arguments)
            for proposal in arguments['candidates']:
                bind_managed_candidate(proposal,self.intent,self.snapshot,self.schema)
                # The wire alias is reply-local. Plan IDs key placement records,
                # receipts and guards, so the stored plan gets a unique identity.
                if proposal.get('plan_id')==local_plan_id(role):
                    proposal['plan_id']=local_plan_id(role)+':'+response_id
                    local_ids[proposal['plan_id']]=local_plan_id(role)
            validate(arguments,self.schema)
        content = parse_agent_content(arguments, max_candidates=self.budget.max_candidates,
                                      max_actions=self.budget.max_actions)
        if any(finding['domain'] != role for finding in content['findings']):
            raise _Stopped('discussion_invalid_message')
        if phase == 'initial' and (content['objections'] or content['responses']):
            raise _Stopped('discussion_invalid_message')
        if phase == 'challenge' and content['responses']:
            raise _Stopped('discussion_invalid_message')
        message_id = self.binding.round_id + ':' + self.input_digest + ':' + phase + ':' + role
        if message_id in self.message_ids:
            raise _Stopped('discussion_invalid_message')
        self.message_ids.add(message_id)
        plan_aliases = {}
        for raw in content['candidates']:
            if raw.get('model_response_id') or raw.get('model_name'):
                raise _Stopped('discussion_invalid_message')
            from backend.onprem.domain.intents.resource_plan import ResourcePlan
            from backend.onprem.domain.intents.proposal_policy import proposal_fingerprint
            parser = self.owner.candidate_parser or ResourcePlan.from_dict
            candidate = parser(deepcopy(raw))
            candidate_raw = json.loads(_bytes(_document(candidate)))
            self.check_current()
            validity=(candidate.expires_at is None if self.intent.validity_mode=='scenario-managed' else
                candidate.expires_at is not None and self.owner.clock()<candidate.expires_at<=self.intent.valid_until)
            if ((candidate.intent_id, candidate.intent_revision, candidate.observation_id)
                    != (self.intent.intent_id, self.intent.revision, self.snapshot.observation_id)
                    or not validity):
                raise _Stopped('discussion_invalid_message')
            fingerprint = proposal_fingerprint(candidate)
            ref = 'proposal:' + fingerprint
            plan_aliases[local_ids.get(candidate_raw['plan_id'], candidate_raw['plan_id'])] = ref
            candidate_raw['model_response_id'] = response_id
            candidate_raw['model_name'] = getattr(self.owner.model, 'model', 'offline-scripted-model')
            if ref not in self.candidates:
                if len(self.candidates) >= self.budget.max_candidates:
                    raise _Stopped('decision_budget_exhausted')
                self.candidates[ref] = candidate_raw
            # Same candidate supported by different roles is normal. Do not
            # confuse that with a new independent alternative or a budget error.
            self.role_proposals.setdefault(role, set()).add(ref)
        for finding in content['findings']:
            local = finding['findingId']
            finding['findingId'] = message_id + ':finding:' + local
            ref = finding['proposalRef']
            if (self.intent.validity_mode=='scenario-managed' and ref==local_plan_id(role)
                    and ref not in plan_aliases):
                # The wire offers the reply-local alias before the model decides
                # whether to propose. Without a candidate it names no proposal.
                ref = ''
            finding['proposalRef'] = plan_aliases.get(ref, ref)
            if (finding['proposalRef'] and finding['proposalRef'] not in visible_proposals
                    and finding['proposalRef'] not in plan_aliases.values()):
                raise _Stopped('discussion_invalid_message')
            self.findings[finding['findingId']] = deepcopy(finding)
        for objection in content['objections']:
            # A challenge must identify a genuine earlier finding and proposal,
            # rather than introduce hidden cross-round or self-claimed identity.
            if objection['findingId'] not in visible_findings:
                raise _Stopped('discussion_invalid_message')
            if (objection['proposalRef'] and objection['proposalRef'] not in visible_proposals
                    and objection['proposalRef'] not in plan_aliases.values()):
                raise _Stopped('discussion_invalid_message')
            objection['objectionId'] = message_id + ':objection:' + objection['objectionId']
            self.objections[objection['objectionId']] = deepcopy(objection)
        for reply in content['responses']:
            if phase != 'response' or reply['objectionId'] not in visible_objections:
                raise _Stopped('discussion_invalid_message')
        envelope = dict(messageId=message_id, roundId=self.binding.round_id, senderRole=role,
            intentRevision=deepcopy(self.binding.intent_revision), observationId=self.binding.observation_id,
            contextDigest=self.binding.context_digest, inputDigest=self.input_digest,
            messageKind={'initial': 'proposal', 'challenge': 'challenge', 'response': 'response'}[phase],
            phase=phase, proposalDigests=list(plan_aliases.values()), content=content,
            modelResponseId=response_id)
        self.result.messages.append(envelope)
        if content['stopReason']:
            self.stop('agent_stopped')

    async def assess(self):
        from backend.onprem.intents.planning.feasibility import assess_proposal, produce_service_evaluation
        self.check_current()
        deadline = self.end
        if self.intent.validity_mode == 'scenario-managed' and self.owner.native_assessment_seconds is not None:
            deadline = self.owner.monotonic() + self.owner.native_assessment_seconds
        viable = []
        unresolved_by_ref = {}
        for ref, candidate in self.candidates.items():
            self.check_current(deadline)
            context = deepcopy(self.context)
            scoped_objections = {key: value for key, value in self.objections.items()
                                 if not value['proposalRef'] or value['proposalRef'] == ref}
            # The independent checker sees every objection, including one that
            # all language-model reviewers claim to have verbally resolved.
            context['discussion'] = dict(messages=deepcopy(self.result.messages),
                unresolvedObjections=list(deepcopy(scoped_objections).values()), proposalRef=ref)
            checker = self.owner.checker or assess_proposal
            now=self.owner.clock()
            options={}
            if self.owner.checker is None:
                evaluation=produce_service_evaluation(candidate,canonical=self.canonical,
                    context=context,native_snapshot=self.snapshot,now=now)
                options['trusted_checks']=dict(proposalDigest=digest(candidate),contextDigest=digest(context),
                    checkedAt=now,validUntil=evaluation['validUntil'],evaluationEvidence=evaluation,
                    servicePredictions=evaluation['servicePredictions'],protectedServices=evaluation['protectedServices'])
            result = checker(deepcopy(candidate), canonical=deepcopy(self.canonical), context=context,
                             now=now,**options)
            if inspect.isawaitable(result):
                result = await asyncio.wait_for(result, deadline - self.owner.monotonic())
            self.check_current(deadline)
            if type(result) is not dict:
                raise _Stopped('discussion_invalid_guard_result')
            self.result.guards.append(deepcopy(result))
            resolved = set(result.get('resolvedObjectionIds', []))
            remaining = {key: value for key, value in scoped_objections.items() if key not in resolved}
            unresolved_by_ref[ref] = remaining
            if result.get('feasibility', result.get('decision')) == 'feasible' and not remaining:
                viable.append(ref)
        # Preserve objections to discarded alternatives in the trace, without
        # letting them veto a different candidate that passed its own checks.
        # A global objection must be resolved for the selected candidate itself;
        # a receipt for a rejected alternative cannot clear it for every plan.
        self.result.unresolved_findings = list(deepcopy({
            key: value for remaining in unresolved_by_ref.values() for key, value in remaining.items()
        }).values())
        if viable:
            self.result.decision = 'feasible'
        elif self.result.unresolved_findings:
            self.stop('unresolved_objection')
        else:
            # Exhausting generated alternatives is not an exhaustive proof of
            # physical infeasibility. The system checker must prove the scope.
            global_proofs = [guard for guard in self.result.guards
                             if guard.get('infeasibilityScope') == 'intent' and guard.get('feasibility') == 'infeasible']
            self.result.decision = 'infeasible' if global_proofs else 'unknown'
        for guard in self.result.guards:
            for code in guard.get('reasonCodes', []):
                if code not in self.result.reason_codes:
                    self.result.reason_codes.append(code)
        if not self.candidates:
            self.stop('no_supported_candidate')
