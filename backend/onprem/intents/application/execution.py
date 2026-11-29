"""Typed resource commands. Native installation and service effect are separate facts."""
from backend.onprem.core.time_codec import clamp_max_age
from backend.onprem.domain.intents.action_contracts import EffectTransitionBridge, _effect_bridges, _bridge_trace_scope
from backend.onprem.domain.intents.action_contracts import ACTIONS, Capability, ActionRequest, ActionReceipt, ResourceProvider
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.runtime.scenarios.engine import current_deadline, remaining_timeout

from copy import deepcopy
from dataclasses import dataclass
import math
import time
from typing import Mapping














class ResourceActuator:
    """Command adapter; the operation journal is persisted by the runtime before apply."""
    def __init__(self, action: 'str', provider: 'ResourceProvider | None', *, clock=time.time):
        self.action, self.provider, self.clock = action, provider, clock

    def capabilities(self):
        if self.provider is None:
            return (Capability(self.action, "not_configured", "Native provider is not configured"),)
        try:
            snapshot = tuple(self.provider.capabilities())
        except Exception:
            snapshot = None
        return self._capabilities_from_snapshot(snapshot)

    def _capabilities_from_snapshot(self, snapshot):
        """Project a single provider read; unavailable proof stays fail closed."""
        try:
            if snapshot is None:
                raise ActuationBlocked('Native capability snapshot unavailable')
            values = tuple(c for c in snapshot if c.action == self.action)
            return values or (Capability(self.action, "not_configured", "No commissioned capability"),)
        except Exception:
            return (Capability(self.action, "not_configured", "Native capability proof is unavailable"),)

    def _provider(self, request):
        if request.action != self.action:
            raise ActuationBlocked("Resource action does not match actuator")
        if not any(c.status == "configured" for c in self.capabilities()):
            raise ActuationBlocked("Native capability is not configured")
        return self.provider

    def preflight(self, request: 'ActionRequest'):
        remaining_timeout(30)
        provider = self._provider(request)
        before = provider.inspect(request)
        if str(before.get("version")) != request.expected_version:
            raise ActuationBlocked("Resource version changed; replan required")
        return {"before": deepcopy(before), "checks": provider.preflight(request, before)}

    def apply(self, request: 'ActionRequest', *, before_resize_dispatch=None, qos_writer=None, dispatch_guard=None):
        if dispatch_guard is not None and (request.action not in {'scale_nf', 'deploy_gnb'} or not callable(dispatch_guard)):
            raise ActuationBlocked('Dispatch guard requires a scale or gNB deployment action')
        if qos_writer is not None and (request.action != 'update_qos' or not callable(qos_writer)):
            raise ActuationBlocked('Session writer requires an exact QoS action')
        if before_resize_dispatch is not None and (request.action != 'resize_nf' or not callable(before_resize_dispatch)):
            raise ActuationBlocked('Resize dispatch boundary does not match action')
        checked = self.preflight(request)
        receipt = ActionReceipt(request, "applying", checked["before"],
                                evidence={"preflight": checked["checks"]}, started_at=self.clock())
        try:
            remaining_timeout(30)
            if qos_writer is not None:
                mutation = self.provider.mutate(request, receipt.before, writer=qos_writer)
            elif dispatch_guard is not None:
                mutation = self.provider.mutate(request, receipt.before, guard=dispatch_guard)
            elif before_resize_dispatch is None:
                mutation = self.provider.mutate(request, receipt.before)
            else:
                # The commissioned resize uses the exact preflight just
                # performed above. The provider still re-inspects before CAS.
                mutate = getattr(self.provider, '_mutate_preflighted', self.provider.mutate)
                mutation = mutate(request, receipt.before, before_dispatch=before_resize_dispatch)
            receipt.evidence["mutation"] = deepcopy(mutation)
            return self.readback(receipt)
        except Exception as error:
            # Unknown native outcomes must survive as a recoverable operation, not a retryable success.
            receipt.state = "recovery_required"
            receipt.evidence["failure"] = "Native action or readback did not complete"
            extra = getattr(error, 'receipt_evidence', None)
            if isinstance(extra, dict):
                # Typed leftovers (e.g. an orphaned gNB that needs manual removal) stay visible in the receipt.
                receipt.evidence.update(deepcopy(extra))
            return receipt

    def readback(self, receipt: 'ActionReceipt'):
        remaining_timeout(30)
        provider = self._provider(receipt.request)
        actual = provider.observe(receipt.request, receipt.evidence.get("mutation", {}))
        receipt.installed = deepcopy(actual)
        preserved = getattr(provider, "identity_preserved", lambda before, after: True)(receipt.before, actual)
        receipt.state = ("installation_confirmed" if preserved and provider.confirmed(receipt.request, actual)
                         else "recovery_required")
        if receipt.state == "installation_confirmed" and receipt.installation_confirmed_at is None:
            receipt.installation_confirmed_at = self.clock()
        return receipt

    def verify(self, receipt: 'ActionReceipt', effect: 'Mapping'):
        self.readback(receipt)
        request = receipt.request
        stamp = effect.get("observed_at")
        window_started = effect.get("window_started_at")
        installed = receipt.installation_confirmed_at
        expected_keys = request.session_keys
        flow_window_verified = True
        if request.action == 'start_service_flows':
            # This action performs an entire bounded measurement window. Its
            # completion is later than the evidence it produces. Preserve the
            # dispatch cutoff and independently join the native window receipt.
            installed = receipt.started_at
            verifier = getattr(self.provider, 'verify_effect_window', None)
            flow_window_verified = callable(verifier) and verifier(receipt, effect) is True
            # Protected-service windows may begin before this measurement
            # dispatch. The hook fences each owned native flow individually.
            if flow_window_verified and type(window_started) in (int, float):
                window_started = max(window_started, receipt.started_at)
        if request.action == "reestablish_sessions" or request.action == "assign_sessions" and request.parameters.get("mode") == "new_sessions":
            resolver = getattr(self.provider, "resolve_effect_session_keys", None)
            expected_keys = resolver(receipt) if callable(resolver) else None
        valid = (receipt.state == "installation_confirmed"
                 and flow_window_verified
                 and effect.get("operation_id") == request.operation_id
                 and effect.get("owner_id") == request.owner_id
                 and expected_keys is not None
                 and (bool(expected_keys) or request.action not in {"assign_sessions", "reestablish_sessions"})
                 and set(effect.get("session_keys", ())) == set(expected_keys)
                 and bool(effect.get("source")) and bool(effect.get("observation_id"))
                 and type(stamp) in (int, float) and math.isfinite(stamp)
                 and type(window_started) in (int, float) and math.isfinite(window_started)
                 and type(installed) in (int, float) and math.isfinite(installed)
                 and receipt.started_at <= installed <= window_started < stamp <= self.clock()
                 and 0 <= self.clock() - stamp <= 60
                 and effect.get("met") is True and effect.get("protected_services_met") is True)
        receipt.evidence["effect"] = deepcopy(dict(effect))
        if valid:
            receipt.state, receipt.verified_at = "effect_verified", self.clock()
        return receipt

    def prepare_drain(self, receipt: 'ActionReceipt'):
        """Close future admission before owned UE drain, without deleting live NFs."""
        provider = self._provider(receipt.request)
        prepare = getattr(provider, 'prepare_drain', None)
        if callable(prepare):
            result = prepare(receipt.request, receipt.before, receipt.installed)
            if not isinstance(result, dict) or result.get('admissions_closed') is not True:
                raise ActuationBlocked('Native admission quiescence is not confirmed')
            receipt.evidence['drain_preparation'] = deepcopy(result)
            return result
        if receipt.request.action in {'add_upf','assign_sessions','place_nf','drain_and_remove'}:
            raise ActuationBlocked('Native admission quiescence is unavailable')
        return {'admissions_closed': True, 'source': 'resource-without-session-admission'}

    def compensate(self, receipt: 'ActionReceipt'):
        remaining_timeout(30)
        if receipt.request.action != self.action:
            raise ActuationBlocked('Resource recovery action differs from actuator')
        recovery = getattr(self.provider, 'recovery_authorized', None)
        provider = (self.provider if callable(recovery) and recovery(receipt.request) is True
                    else self._provider(receipt.request))
        receipt.evidence.setdefault("compensation_started_at", self.clock())
        try:
            restored = provider.restore(receipt.request, receipt.before, receipt.installed)
            receipt.evidence["restoration"] = deepcopy(restored)
            receipt.state = ("compensated" if restored.get("restored") is True else
                             "compensating" if restored.get("pending") is True else "recovery_required")
        except Exception:
            receipt.state = "recovery_required"
            receipt.evidence["restoration"] = {"restored": False,
                "reason": "Native ownership or restoration could not be verified"}
        return receipt

    def compensation_readback(self, receipt: 'ActionReceipt'):
        """Read an already dispatched compensation; never dispatch native writes here."""
        remaining_timeout(30)
        if receipt.request.action != self.action:
            raise ActuationBlocked('Resource recovery action differs from actuator')
        recovery = getattr(self.provider, 'recovery_authorized', None)
        provider = (self.provider if callable(recovery) and recovery(receipt.request) is True
                    else self._provider(receipt.request))
        read = getattr(provider, "restoration_state", None)
        if not callable(read):
            receipt.state = "recovery_required"
            return receipt
        try:
            restored = read(receipt.request, receipt.before, receipt.installed)
            receipt.evidence["restoration"] = deepcopy(restored)
            receipt.state = ("compensated" if restored.get("restored") is True else
                             "compensating" if restored.get("pending") is True else "recovery_required")
        except Exception:
            # Native observations can be temporarily unavailable within the cleanup deadline.
            receipt.state = "compensating"
            receipt.evidence["restoration"] = {"restored": False, "pending": True,
                                               "reason": "Native compensation readback unavailable"}
        return receipt

    def release(self, receipt: 'ActionReceipt'):
        self.compensate(receipt)
        if receipt.state == "compensated":
            receipt.state = "released"
        return receipt


class ActuatorRegistry:
    def __init__(self, adapters=()):
        self._adapters = {a.action: a for a in adapters}

    def get(self, action):
        value = getattr(action, "value", action)
        if value not in self._adapters:
            raise ActuationBlocked("Unknown resource actuator")
        return self._adapters[value]

    def capabilities(self):
        # Request-local only. Several actions share one native provider; repeat
        # reads would rescan the same nodes/Pods and could mix observation times.
        # No snapshot survives this call or enters a command's fresh preflight.
        snapshots, result = {}, []
        for adapter in self._adapters.values():
            if type(adapter) is not ResourceActuator or adapter.provider is None:
                result.extend(adapter.capabilities())
                continue
            key = id(adapter.provider)
            if key not in snapshots:
                try:
                    snapshots[key] = tuple(adapter.provider.capabilities())
                except Exception:
                    snapshots[key] = None
            result.extend(adapter._capabilities_from_snapshot(snapshots[key]))
        return tuple(result)

    def preflight(self, request):
        return self.get(request.action).preflight(request)

    def apply(self, request, *, before_resize_dispatch=None, qos_writer=None, dispatch_guard=None):
        if dispatch_guard is not None:
            return self.get(request.action).apply(request, dispatch_guard=dispatch_guard)
        if qos_writer is not None:
            return self.get(request.action).apply(request, qos_writer=qos_writer)
        if before_resize_dispatch is None:
            return self.get(request.action).apply(request)
        return self.get(request.action).apply(request,before_resize_dispatch=before_resize_dispatch)

    def readback(self, receipt):
        return self.get(receipt.request.action).readback(receipt)

    def verify(self, receipt, effect):
        return self.get(receipt.request.action).verify(receipt, effect)

    def compensate(self, receipt):
        return self.get(receipt.request.action).compensate(receipt)

    def prepare_drain(self, receipt):
        return self.get(receipt.request.action).prepare_drain(receipt)

    def compensation_readback(self, receipt):
        return self.get(receipt.request.action).compensation_readback(receipt)

    def release(self, receipt):
        return self.get(receipt.request.action).release(receipt)


def build_registry(providers=None, *, clock=time.time):
    providers = providers or {}
    names = {"update_qos": "qos", "resize_nf": "kubernetes", "place_nf": "upf",
             "add_upf": "upf", "assign_sessions": "upf", "drain_and_remove": "upf",
             "provision_node": "nodes", "place_application": "applications", "remove_application": "applications", "drain_application": "applications",
             "bind_application_endpoint": "application_endpoints", "drain_application_endpoint": "application_endpoints",
             "reestablish_sessions": "session_routes", "start_service_flows": "service_flows", "stop_service_flows": "service_flows",
             "scale_nf": "kubernetes_scale", "reattach_ue": "ue_reattach", "deploy_gnb": "gnb_deployment"}
    return ActuatorRegistry(ResourceActuator(action, providers.get(names[action]), clock=clock)
                            for action in ACTIONS)


"""Native IO budgets shared across awaited threads without abandoning writes."""
import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
import inspect



async def invoke(function, *args, **kwargs):
    """Run a synchronous port off-loop and await either kind of async result."""
    if inspect.iscoroutinefunction(function):
        return await function(*args, **kwargs)
    value = await asyncio.to_thread(function, *args, **kwargs)
    return await value if inspect.isawaitable(value) else value














"""Internal endpoint changes of scenario-owned persistent flows.

An intent may authorize a route change; it never acquires the scenario's traffic
lifetime. The journal retains uncertain writes until explicit native recovery.
"""
from dataclasses import replace
import json

from backend.onprem.domain.intents.contracts import spaced_json_digest as digest, compact_json_digest as approval_digest
from backend.onprem.domain.intents.attachment_contracts import validate_binding
from backend.onprem.domain.evidence.sessions import session_rows


_scope = ContextVar('scenario_flow_transition_authority', default=None)




def _bridge_flow_match(trace, jobs, native):
    flows={(f['identity']['session_key'],f['identity']['direction']):f for f in trace['streams']}
    if len(flows)!=2 or len(trace['streams'])!=2:
        return False
    proofs={p['direction']:p for p in native['directions']}
    for job in jobs:
        flow=flows[(job['binding']['sessionKey'],job['direction'])]
        proof=proofs[job['direction']]
        route=proof['route']
        if (route.get('upf_epoch')!=job['binding']['upfEpoch']
                or str(route.get('pfcp_seid'))!=str(job['binding']['pfcpSeid'])
                or not route.get('pdr_ids') or not route.get('far_ids')
                or route.get('address',route.get('endpoint'))!=job['endpoint']):
            return False
        identity=flow['identity']
        fence={k:job['roundFence'].get(k) for k in ('roundId','generation','populationRevision')}
        expected=dict(job_id=proof['job_id'],ue_pod_uid=job['binding']['podUid'],server_pod_uid=job['receiver_uid'],
            session_key=job['binding']['sessionKey'],direction=job['direction'],offered_bps=int(job['offered_mbps']*1_000_000),
            generation=job['binding'].get('generation'),binding=job['binding'],round_fence=fence,route=job.get('serviceRoute'))
        if any(digest(identity.get(k))!=digest(v) for k,v in expected.items()):
            return False
        if digest(flow['native_processes'])!=digest(proof['processes']):
            return False
        for role in ('client','server'):
            native_row=proof['sender' if role==('client' if job['direction']=='ul' else 'server') else 'receiver']
            for row in flow['streams'][role]:
                if row['cookie']!=proof['cookie'] or any(digest(row.get(k))!=digest(native_row.get(k))
                        for k in ('accounting_timestamp','clock_mapping','source_epoch_lower','source_epoch_upper')):
                    return False
    return True




@dataclass(frozen=True)
class TransitionAuthority:
    binding: dict
    browser_owner: str
    intent_id: str
    operation_id: str


@dataclass(frozen=True)
class ScenarioTransitionToken:
    """An in-process journal grant; public JSON cannot construct this type."""
    journal: object
    transition_id: str
    phase: str
    scope: str

    def descriptor(self):
        return dict(transition_id=self.transition_id, phase=self.phase, scope=self.scope)

    def validate(self, job):
        if (not isinstance(self.transition_id, str) or not 1 <= len(self.transition_id) <= 512
                or self.phase not in {'starting_new','starting_baseline'} or len(self.scope) != 64):
            raise ActuationBlocked('Invalid scenario transition launch grant')
        record = self.journal.read(self.transition_id)
        field = 'new_jobs' if self.phase == 'starting_new' else 'restoration_jobs'
        if (not record or record['phase'] != self.phase or record['scope'] != self.scope
                or record.get('launching_direction') != job['direction']):
            raise ActuationBlocked('Scenario transition launch grant is stale or forged')
        candidates = [v for v in record[field] if v['direction'] == job['direction']]
        compare = {k: v for k, v in job.items() if k != 'scenarioTransition'}
        if len(candidates) != 1 or digest(candidates[0]) != digest(compare):
            raise ActuationBlocked('Scenario transition launch grant changed exact job scope')
        return self.descriptor()




class ScenarioTransitionAdapter:
    def __init__(self, registry, resources_getter, loop_getter, *, commissioned=False):
        self.registry, self.resources_getter, self.loop_getter = registry, resources_getter, loop_getter
        self.commissioned = commissioned
        from backend.onprem.storage.intents.applications import TransitionJournal
        self.journal = TransitionJournal(registry.journal.connect)

    def runtime(self):
        from backend.onprem.runtime.scenarios.transition import ScenarioFlowRuntime
        resources = self.resources_getter()
        if resources is None:
            raise ActuationBlocked('Scenario native resources unavailable')
        runtime = getattr(resources, 'scenario_flow_transitions', None)
        if runtime is None:
            runtime = ScenarioFlowRuntime(resources, self.registry, self.journal)
            resources.scenario_flow_transitions = runtime
        return runtime

    def configured(self):
        if self.commissioned is not True:
            return False
        try:
            return self.runtime().configured()
        except (ActuationBlocked, AttributeError):
            return False

    def available(self):
        if not self.configured():
            return False
        return self.runtime().available()

    def authorized(self, request):
        value = _scope.get()
        return value is not None and (value.intent_id, value.operation_id) == (request.owner_id, request.operation_id)

    @contextmanager
    def scope(self, binding, browser_owner, intent_id, operation_id):
        binding = validate_binding(binding)
        if any(not isinstance(v, str) or not v for v in (browser_owner, intent_id, operation_id)):
            raise ActuationBlocked('Exact internal transition authority required')
        token = _scope.set(TransitionAuthority(binding, browser_owner, intent_id, operation_id))
        try:
            yield
        finally:
            _scope.reset(token)

    def snapshot(self, request, binding):
        snapshot = self.registry.current_snapshot_reader()
        if (any(snapshot.get(k) != binding[k] for k in ('roundId', 'generation', 'requestId'))
                or snapshot.get('stage') in {'completed', 'cleaning'}
                or type(snapshot.get('populationRevision')) is not int):
            raise ActuationBlocked('Scenario transition anchor changed')
        rows = [r for r in session_rows(snapshot) if r.get('sessionKey') in request.session_keys]
        if len(request.session_keys) != 1 or len(rows) != 1:
            raise ActuationBlocked('Scenario transition requires one exact existing native session')
        return snapshot, rows[0]

    def materialize(self, request, binding, browser_owner):
        if not self.available() or request.action != 'bind_application_endpoint':
            raise ActuationBlocked('Scenario endpoint transition is not commissioned')
        validate_binding(binding)
        snapshot, row = self.snapshot(request, binding)
        endpoint = self.registry.endpoint(request.parameters['application_instance_id'])
        path = self.registry.session(request.session_keys[0], endpoint['address'])
        if (endpoint.get('owner_id') != request.owner_id or path['upf_target_id'] != request.parameters['upf_target_id']
                or path['upf_epoch'] != row.get('upfEpoch') or not endpoint.get('direction_ports')
                or not path.get('pdr_ids') or not path.get('far_ids')):
            raise ActuationBlocked('Scenario transition native endpoint or session path differs')
        values = dict(round_id=binding['roundId'], generation=binding['generation'],
            service_type=row.get('service_type'), demand_group_id=row.get('demandGroupId'), upf_epoch=path['upf_epoch'],
            expected_app_version=self.registry.inspect_application(request.parameters['application_instance_id'])['version'])
        if any(v is None or v == '' for v in values.values()):
            raise ActuationBlocked('Scenario transition native classification unavailable')
        closing, _ = self.snapshot(request, binding)
        if closing.get('populationRevision') != snapshot.get('populationRevision'):
            raise ActuationBlocked('Scenario transition population changed')
        return replace(request, parameters={**request.parameters, **values})

    def _run(self, coroutine):
        import asyncio
        loop = self.loop_getter()
        if loop is None or not loop.is_running():
            coroutine.close()
            raise ActuationBlocked('Scenario transition native event loop unavailable')
        # All native IO/lock waits are bounded by the original deadline. Do not
        # abandon an uncertain mutation by timing out only this waiting thread.
        return asyncio.run_coroutine_threadsafe(coroutine, loop).result()

    def apply(self, request, before):
        authority = _scope.get()
        if (authority is None or authority.intent_id != request.owner_id
                or authority.operation_id != request.operation_id or not self.available()):
            raise ActuationBlocked('Trusted attached scenario transition authority required')
        if not current_deadline():
            raise ActuationBlocked('Original native transition deadline required')
        remaining_timeout(60)
        return self._run(self.runtime().apply(request, before, authority))

    def readback(self, request):
        record = self.journal.read(self.journal.key(request))
        if not record:
            return None
        return self._run(self.runtime().readback(request, record))

    def restore(self, request, before):
        if not current_deadline():
            raise ActuationBlocked('Bounded native scenario recovery deadline required')
        record = self.journal.read(self.journal.key(request))
        if record and record['phase'] == 'restored' and digest(record['request']) == digest(request.to_dict()):
            return self.restoration_state(request)
        if not record or not self.runtime().recovery_authorized(request, record):
            raise ActuationBlocked('Exact native scenario transition recovery grant unavailable')
        return self._run(self.runtime().restore(request, before))

    def restoration_state(self, request):
        record = self.journal.read(self.journal.key(request))
        if not record or digest(record['request']) != digest(request.to_dict()):
            return dict(restored=False, recovery_required=True)
        if record['phase'] != 'restored':
            return dict(restored=False, pending=True, recovery_required=True)
        return self._run(self.runtime().restoration_state(record))

    def recovery_authorized(self, request):
        record = self.journal.read(self.journal.key(request))
        return bool(record and self.runtime().recovery_authorized(request, record))

    def effect_bridge(self, request, receipt, *, repository, browser_owner, receipt_action_id,
                      baseline_trace, after_trace, closing_snapshot):
        """Rebuild private cross-job authority from stored validation and native IO.

        A caller supplies no approval. Every invocation independently reloads
        the actual repository operation/intent/receipt and the transition row.
        Missing evidence yields unknown comparison, never extra traffic.
        """
        from backend.onprem.domain.evidence.observations import ObservationSnapshot
        from backend.onprem.domain.intents.action_contracts import SERVER_PARAMETERS
        from backend.onprem.domain.evidence.intent_observations import validate_trace
        try:
            if (type(request) is not ActionRequest or type(receipt) is not ActionReceipt
                    or type(closing_snapshot) is not ObservationSnapshot
                    or request.action!='bind_application_endpoint' or len(request.session_keys)!=1
                    or digest(receipt.request.to_dict())!=digest(request.to_dict())
                    or receipt.state not in {'installation_confirmed','effect_verified'}
                    or not current_deadline()):
                return None
            record=self.journal.read(self.journal.key(request))
            if (not record or record['phase']!='applied' or digest(record['request'])!=digest(request.to_dict())
                    or record['authority']['browser_owner']!=browser_owner):
                return None
            operation=repository.operation(request.operation_id,browser_owner)
            current=repository.get(request.owner_id,browser_owner)
            plan=operation['plan']; approval=operation['validated_execution']
            actions=[a for a in plan['actions'] if a['action_id']==receipt_action_id]
            stored=[r for r in operation['receipts'] if r.get('action_id')==receipt_action_id]
            if (len(actions)!=1 or len(stored)!=1
                    or digest({k:v for k,v in stored[0].items() if k!='action_id'})!=digest(receipt.to_dict())):
                return None
            expected=dict(schema='cityverse.validated-execution/v1',validator='capacity-policy/v1',
                operation_id=request.operation_id,intent_id=request.owner_id,intent_revision=plan['intent_revision'],
                plan_id=plan['plan_id'],plan_sha256=approval_digest(plan),observation_id=plan['observation_id'],
                expires_at=plan['expires_at'],actions_sha256={a['action_id']:approval_digest(a) for a in plan['actions']},
                contract_binding=operation.get('scenario_binding'),generation=record['authority']['binding']['generation'])
            now=time.time()
            if (approval!=expected or current['revision']!=plan['intent_revision']
                    or operation['revision']!=plan['intent_revision'] or operation['intent_id']!=request.owner_id
                    or plan['intent_id']!=request.owner_id or not current['valid_from']<=now<current['valid_until']
                    or now>=plan['expires_at']
                    or digest(operation.get('scenario_binding'))!=digest(record['authority']['binding'])
                    or not 0<=now-closing_snapshot.observed_at<=clamp_max_age(closing_snapshot.maximum_age_seconds)):
                return None
            action=actions[0]
            if (action['kind']!=request.action or action['target_id']!=request.target_id
                    or action['expected_version']!=request.expected_version
                    or tuple(action['session_keys'])!=request.session_keys
                    or any(k in SERVER_PARAMETERS[request.action] for k in action['parameters'])
                    or {k:v for k,v in request.parameters.items() if k not in SERVER_PARAMETERS[request.action]}!=action['parameters']):
                return None
            if not set(request.session_keys)<=set(s.key.token for s in closing_snapshot.sessions):
                return None
            old,new=record['old_jobs'],record['new_jobs']
            if len(old)!=2 or len(new)!=2:
                return None
            for before in old:
                after=next(j for j in new if j['direction']==before['direction'])
                if any(digest(before.get(k))!=digest(after.get(k)) for k in ('binding','roundFence','offered_mbps','duration')):
                    return None
            old_native=record['before_native']; new_native=record['receipt']
            if (not old_native['path_verified'] or not new_native['path_verified']
                    or not old_native['installation_verified'] or not new_native['installation_verified']):
                return None
            # Both phases must have independently valid accounting clocks and
            # whole >=30s windows. They never share or invent an origin clock.
            validate_trace(baseline_trace,cutoff=baseline_trace['phase_started_at'],
                deadline=min(baseline_trace['phase_deadline'],baseline_trace['phase_closed_at'],receipt.started_at))
            validate_trace(after_trace,cutoff=max(after_trace['phase_started_at'],receipt.installation_confirmed_at),
                deadline=min(after_trace['phase_deadline'],after_trace['phase_closed_at'],current['valid_until'],plan['expires_at']))
            payload=dict(old_jobs=old,new_jobs=new)
            if (not _bridge_trace_scope(baseline_trace,after_trace,payload)
                    or not _bridge_flow_match(baseline_trace,old,old_native)
                    or not _bridge_flow_match(after_trace,new,new_native)):
                return None
            if not self.runtime().recovery_authorized(request,record):
                return None
            live=self._run(self.runtime().readback(request,record))
            if (not live.get('installation_verified') or not live.get('path_verified')
                    or not _bridge_flow_match(after_trace,new,live)
                    or digest(self.journal.read(record['transition_id']))!=digest(record)
                    or digest(repository.operation(request.operation_id,browser_owner))!=digest(operation)
                    or repository.get(request.owner_id,browser_owner)['revision']!=current['revision']
                    or not self.runtime().recovery_authorized(request,record)):
                return None
            gap=after_trace['common_coverage_start']-baseline_trace['common_coverage_end']
            if gap<0:
                return None
            bridge=EffectTransitionBridge(record['transition_id'],request.session_keys,digest(request.to_dict()),
                approval['plan_sha256'],plan['intent_revision'],digest(baseline_trace),digest(after_trace),gap,
                json.dumps(payload,sort_keys=True,allow_nan=False))
            _effect_bridges.add(bridge)
            return bridge
        except Exception:
            # This is comparison eligibility, never an execution grant. Native
            # read errors/expiry preserve unknown and do not authorize a retry.
            return None
