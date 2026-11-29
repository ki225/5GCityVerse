"""Reattach a managed UE and restore its commissioned workload."""
import logging
from typing import Any, Mapping, Protocol

from backend.onprem.domain.intents.action_contracts import Capability
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents import managed_actions as catalog
from backend.onprem.domain.scenarios.iteration import _need
from backend.onprem.orchestration.managed_rounds.common import action_request, explicit_codes, host_gate

PORT_NAME = 'reattach_ue_via_gnb'


class ReattachUeViaGnb(Protocol):
    """Move one registered UE to another gNB; blocks until attached or timeout.

    Returns a mapping with at least:
      supi: str, serving_gnb_id: str (after the call),
      state: 'attached' | 'pending' | 'failed', evidence_ref: str.
    Must refuse (raise) if the UE is owned by another operation or the
    expected current gNB differs (CAS on expected_serving_gnb_id when given).
    """
    def __call__(self, *, supi: str, target_gnb_id: str, owner_id: str, operation_id: str,
                 expected_serving_gnb_id: 'str | None', timeout_seconds: float) -> Mapping[str, Any]: ...


def resolve_reattach_port(context):
    """The port installed on the context, or None.

    The module-level runtime function is deliberately not a fallback: without
    commissioned ports it only raises ReattachNotConfigured, so it must not make
    the capability look configured.
    """
    port = getattr(context, PORT_NAME, None)
    return port if callable(port) else None


class _ContextEvidenceReader:
    """Registration evidence reader resolved lazily from the context's RAN source."""

    def __init__(self, context, driver, registration_profile):
        self.context, self.driver, self.registration_profile = context, driver, registration_profile

    def observe(self, name, supi, *, deadline):
        from backend.onprem.runtime.ue.registration_evidence import RegistrationEvidenceReader
        source = self.context.city_ran_source
        resolve = getattr(source, '_resolve', None)
        if resolve is None:
            config = getattr(source, 'config', None)
            if config is None or getattr(self.driver, 'gnb_topology', None) is None:
                return source.observe(name, supi, deadline=deadline)
        else:
            config, _ = resolve(deadline)
        reader = RegistrationEvidenceReader(self.driver, config, registration_profile=self.registration_profile)
        return reader.observe(name, supi, deadline=deadline)


def install_context_reattach_port(context):
    """Build commissioned reattach ports from the native driver; True when installed.

    Needs the resident kubeadm driver with its final mutation guard and a
    commissioned city; otherwise nothing is installed and reattach_ue stays
    not_configured.
    """
    from backend.onprem.runtime.ue.kubernetes import KubeadmDriver
    from backend.onprem.runtime.ue.reattach_operation import install_reattach_ports, make_reattach_port
    from backend.onprem.runtime.ue.reattach_kubeadm import KubeadmReattachPorts
    controller = getattr(context, 'ue_controller', None)
    driver = getattr(controller, 'driver', None)
    commission = getattr(context, 'bootstrap_commission', None)
    missing = [name for name, present in (
        ('native kubeadm driver', isinstance(driver, KubeadmDriver)),
        ('bootstrap commission', commission is not None),
        ('final mutation guard', getattr(driver, '_final_mutation_guard', None) is not None),
        ('city RAN source', getattr(context, 'city_ran_source', None) is not None)) if not present]
    if missing:
        logging.getLogger(__name__).warning(
            'reattach_ue stays not_configured: missing %s', ', '.join(missing))
        return False
    ports = KubeadmReattachPorts(driver, _ContextEvidenceReader(context, driver, commission.registration),
                                 commission)
    ports.context = context
    ports.source_gnb_ids = dict(getattr(context.city_ran_source, 'source_targets', {}))
    install_reattach_ports(ports)
    setattr(context, PORT_NAME, make_reattach_port(ports))
    return True


class UeReattachProvider:
    """ResourceProvider adapter; never restarts or re-registers a UE by itself."""

    def __init__(self, port_resolver):
        self.port_resolver = port_resolver

    def _port(self):
        port = self.port_resolver()
        if not callable(port):
            raise ActuationBlocked(catalog.REATTACH_NOT_CONFIGURED)
        return port

    def capabilities(self):
        configured = callable(self.port_resolver())
        return (Capability('reattach_ue', 'configured' if configured else 'not_configured',
                           'Requires the UE runtime reattach_ue_via_gnb port'),)

    def inspect(self, request):
        self._port()
        # CAS is delegated to the port through expected_serving_gnb_id.
        return {'version': request.expected_version, 'supi': request.parameters.get('supi'),
                'cas': 'delegated-to-port'}

    def preflight(self, request, before):
        self._port()
        params = request.parameters
        if (set(params) - {'supi', 'target_gnb_id', 'expected_serving_gnb_id'}
                or not all(isinstance(params.get(k), str) and params[k] for k in ('supi', 'target_gnb_id'))
                or request.target_id not in (params['supi'], params['supi'] + '@' + params['target_gnb_id'])):
            raise ActuationBlocked('reattach_ue requires exact commissioned UE and destination')
        return {'supi': params['supi'], 'target_gnb_id': params['target_gnb_id']}

    def mutate(self, request, before, *, guard=None):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        port = self._port()
        self.preflight(request, before)
        if guard is not None:
            guard()
        result = port(supi=request.parameters['supi'], target_gnb_id=request.parameters['target_gnb_id'],
                      owner_id=request.owner_id, operation_id=request.operation_id,
                      expected_serving_gnb_id=request.parameters.get('expected_serving_gnb_id'),
                      timeout_seconds=remaining_timeout(60))
        return dict(result)

    def observe(self, request, mutation):
        return dict(mutation)

    def confirmed(self, request, observed):
        return (observed.get('state') == 'attached' and observed.get('supi') == request.parameters['supi']
                and observed.get('serving_gnb_id') == request.parameters['target_gnb_id'])

    def restore(self, request, before, installed):
        raise ActuationBlocked('reattach_ue rollback is not commissioned')


def prepare_reattach(runner, run_id, owner, intent, formal_id, action):
    runner._current_managed_intent(intent)
    provider = runner.service.registry.get('reattach_ue').provider
    port = provider.port_resolver() if provider is not None else None
    _need(callable(port), catalog.REATTACH_NOT_CONFIGURED)
    if getattr(port, 'replaces_workload_pod', False) and intent.managed_run:
        require_handoff(runner, intent)
        check_workload_scope(runner, run_id, owner, action.parameters["supi"])
    request = action_request(intent, formal_id, action)
    with explicit_codes():
        before = provider.inspect(request)
        provider.preflight(request, before)
    return request, before, None


def apply_reattach(runner, run_id, owner, intent, request, before, admit):
    runner._current_managed_intent(intent)
    port = resolve_reattach_port(getattr(runner, "context", None))
    if getattr(port, "replaces_workload_pod", False) and intent.managed_run:
        return run_workload_handoff(runner, run_id, owner, intent, request, target_gnb_id=request.parameters["target_gnb_id"])
    with host_gate(runner):
        return runner.service.registry.apply(request)

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
import asyncio
import json
import time

from backend.onprem.domain.intents.action_contracts import ActionReceipt
from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.managed_handoff import (
    observation_path,
    observation_session_key,
    observation_target,
)
from backend.onprem.runtime.scenarios.workload_handoff import restart_workload, stop_workload


def require_handoff(runner, intent):
    context = getattr(runner, 'context', None)
    resources = getattr(getattr(context, 'round_coordinator', None), 'resources', None)
    policy = getattr(intent, 'continuity_policy', None)
    _need(resources and callable(resolve_reattach_port(context)) and intent.managed_run and policy
          and policy.allow_session_rebuild and policy.maximum_interruption_seconds > 0
          and hasattr(runner.authority, 'complete_managed_handoff'), 'scenario.ai_reattach_requires_workload_rebinding')
    return resources


def check_workload_scope(runner, run_id, principal, supi, *, session_key=None):
    _, producer = runner.authority.iteration_context(run_id, principal)
    identities = [b.ue_id for b in runner.context.bootstrap_commission.bindings if b.supi == supi]
    rows = [r for r in producer['startupReceipt']['demands'] if r.get('ueId') in identities]
    _need(len(identities) == len(rows) == 1, 'scenario.ai_reattach_requires_one_active_demand')
    row = rows[0]
    key = observation_session_key(row)
    target = observation_target(row) or {}
    reports = row.get('workloadReports', ())
    _need(key and row.get('state') == 'traffic-active' and len(reports) == 1
          and row.get('trafficRunIds') == [reports[0].get('nativeJobId')] and reports[0].get('nativeJobId')
          and reports[0].get('binding', {}).get('sessionKey') == key and len(target.get('podIdentity', ())) >= 2
          and target.get('supi') == supi and json.loads(key)[1] == supi
          and (session_key is None or session_key == key) and (observation_path(row) or {}).get('gnbInstanceId'),
          'scenario.ai_handoff_opening_identity_unverified')


async def _run_workload_handoff(runner, run_id, principal, intent, request, *, target_gnb_id=None, target_upf_id=None, expected_target=None):
    resources = require_handoff(runner, intent)
    authority, context = runner.authority, runner.context
    scope = (run_id, principal, request.operation_id)
    _, producer = authority.iteration_context(run_id, principal)
    supi = request.parameters.get('supi') or json.loads(request.session_keys[0])[1]
    ue, = [b for b in context.bootstrap_commission.bindings if b.supi == supi]
    rows = [r for r in producer['startupReceipt']['demands'] if r['ueId'] == ue.ue_id]
    _need(len(rows) == 1, 'scenario.ai_reattach_requires_one_active_demand')
    try:
        record = authority.read_managed_handoff(*scope)
    except RoundConflict as exc:
        if str(exc) != 'scenario.managed_handoff_phase_changed':
            raise
        record = authority.begin_managed_handoff(*scope, old_rows=rows)
    old, = record['oldRows']
    target = observation_target(old)
    old_key = observation_session_key(old)
    old_job, = old['trafficRunIds']
    origin = observation_path(old)['gnbInstanceId']
    _need(request.parameters.get('expected_serving_gnb_id', origin) == origin
          and (not target_upf_id or request.session_keys == (old_key,)), 'scenario.ai_handoff_origin_changed')
    handoff = dict(scenarioRunId=run_id, requestId=record['requestId'], generation=record['generation'],
                   ueId=ue.ue_id, demandId=old['demandId'], supi=supi, oldSessionKey=old_key,
                   oldPodUid=target['podIdentity'][1], oldNativeJobId=old_job)

    def guard():
        runner._current_managed_intent(intent)
        context.city_deployment_authority(ownership=False)
        authority.read_managed_handoff(*scope, expected_stage=record['stage'])

    def save(key, evidence):
        return authority.record_managed_handoff_evidence(*scope, key=key, evidence=evidence)['evidence'][key]

    def advance(stage, proof):
        return authority.advance_managed_handoff(*scope, expected_stage=record['stage'], stage=stage, evidence=proof)

    admission = None
    if target_upf_id and record['stage'] != 'completed':
        from .replacement_admission import ReplacementAdmissionPort
        admission = ReplacementAdmissionPort.from_service(runner.service, writer_fence=lambda: host_gate(runner),
                                                          dispatch_guard=guard)
        ticket = record.get('evidence', {}).get('ticket')
        if not ticket:
            now = time.time()
            ticket = save('ticket', await asyncio.to_thread(admission.prepare, old_key=old_key, target_id=target_upf_id,
                owner_id=request.owner_id, operation_id=request.operation_id, demand_id=old['demandId'], valid_from=now,
                valid_until=now + intent.continuity_policy.maximum_interruption_seconds,
                **({'expected_target':expected_target,'expected_version':str(expected_target['version'])}
                   if expected_target else {})))
    if record['stage'] == 'prepared':
        guard()
        if 'stopStarted' not in record.get('evidence', {}):
            save('stopStarted', {'at':time.time()})
        record = advance('traffic-stopped', await stop_workload(resources, producer, old, request.operation_id, guard))
    if record['stage'] == 'traffic-stopped':
        def install():
            guard()
            if not authority.read_managed_handoff(*scope).get('evidence', {}).get('installation'):
                save('installation', admission.install(ticket))
        native = dict(await asyncio.to_thread(resolve_reattach_port(context), supi=supi, target_gnb_id=target_gnb_id or origin,
            owner_id=request.owner_id, operation_id=request.operation_id, expected_serving_gnb_id=origin,
            timeout_seconds=intent.continuity_policy.maximum_interruption_seconds, handoff=handoff, guard=guard,
            before_activate=install if admission else None))
        _need(native.get('state') == 'attached' and native.get('session_state') == 'active'
              and native.get('supi') == supi and native.get('serving_gnb_id') == (target_gnb_id or origin)
              and native.get('previous_pod_uid') == handoff['oldPodUid'] and native.get('pod_uid') != handoff['oldPodUid']
              and native.get('session_key') != old_key and native.get('evidence_ref'), 'scenario.ai_handoff_attachment_unverified')
        if admission:
            handle = authority.read_managed_handoff(*scope)['evidence']['installation']
            proof = await asyncio.to_thread(admission.confirm, ticket, handle, native['session_key'])
            native.update(targetUpfId=target_upf_id, newSessionKey=proof['new_key'], nativeUpfId=proof['native_upf_id'],
                          nonce=proof['nonce'], smfBootEpoch=proof['smf_boot_epoch'], podUid=proof['pod_uid'],
                          evidenceRef=proof['evidenceRef'])
        record = advance('attached', native)
    if record['stage'] == 'attached':
        native = record['events']['attached']
        if admission and not record.get('evidence', {}).get('admissionClosed'):
            closed = await asyncio.to_thread(admission.close, ticket, record['evidence']['installation'])
            _need(closed.get('status') == 'cancelled', 'scenario.ai_handoff_admission_close_unverified')
            save('admissionClosed', closed)
        from backend.onprem.runtime.ue.latency_model import load_latency_model
        from backend.onprem.runtime.ue.latency_reconcile import reconcile_topology
        from dataclasses import replace
        commission = context.bootstrap_commission
        if load_latency_model(commission.compiled)[1]:
            def reconcile():
                with host_gate(runner):
                    guard()
                    snapshot = reconcile_topology(context.ue_controller.driver, commission)
                    _need(snapshot and snapshot.get('enabled'), 'scenario.ai_handoff_latency_unavailable')
                    path, = [u for u in snapshot['ues'] if u['ueId'] == ue.ue_id]
                    pods = snapshot['pods']
                    _need(not path.get('reason') and path['servingGnbId'] == native['serving_gnb_id']
                          and path['pod'] == native['pod_name'] and pods[path['pod']]['podUid'] == native['pod_uid']
                          and pods[path['pod']]['applied'] and path['segments'] and all(
                              pods[s['pod']]['applied'] and pods[s['pod']]['observed'][s['interface']]['present']
                              for s in path['segments']), 'scenario.ai_handoff_latency_unverified')
                    if target_upf_id:
                        from .upf import _verify_upf_latency
                        _verify_upf_latency(snapshot, ActionReceipt(replace(request,session_keys=(native['session_key'],)),
                            'pending', installed={'pod_uid':native['podUid']}), commission)
            await asyncio.to_thread(reconcile)
        row = await restart_workload(resources, context, producer, old, native, record,
                lambda row: authority.checkpoint_managed_handoff(*scope, row=row), guard)
        link = {k:handoff[k] for k in ('scenarioRunId','requestId','generation','ueId','demandId','supi','oldSessionKey','oldNativeJobId')}
        link.update(operationId=request.operation_id, newSessionKey=native['session_key'], newNativeJobId=row['trafficRunIds'][0],
                    evidenceRef=native.get('evidenceRef', native['evidence_ref']))
        record = authority.complete_managed_handoff(*scope, new_rows=[row], bindings=[link])
    installed = dict(record['events']['attached'], handoffBindings=record['bindings'])
    first_receiver = record['newRows'][0]['workloadReports'][0]['receiverInterval']
    stop_at = record['evidence']['stopStarted']['at']
    interruption = first_receiver['source_end'] - stop_at
    _need(interruption >= 0, 'scenario.ai_handoff_receiver_clock_changed')
    installed.update(interruptionUpperBoundSeconds=interruption,
                     withinInterruptionBudget=interruption <= intent.continuity_policy.maximum_interruption_seconds)
    return ActionReceipt(request, 'installation_confirmed', installed=installed, started_at=stop_at,
                         installation_confirmed_at=record['completedAt'])


async def run_workload_handoff(runner, run_id, principal, intent, request, **targets):
    try:
        return await _run_workload_handoff(runner, run_id, principal, intent, request, **targets)
    except Exception as error:
        from backend.onprem.core.errors import EvidenceUnavailable
        if isinstance(error, (EvidenceConflict, EvidenceIntegrityFault, RoundConflict)):
            raise
        raise EvidenceUnavailable('Managed workload handoff requires readback: ' + str(error)) from error
