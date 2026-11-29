"""Replace a resident Pod and preserve its charged claim through a managed demand handoff."""
from backend.onprem.core.errors import EvidenceError
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import math
import time
from typing import Callable

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.domain.intents.allocations import AllocationConflict
from backend.onprem.domain.intents.contracts import SessionKey
from backend.onprem.core.native_dispatch import KubeadmMutationKind as Kind, not_sent_proof
from backend.onprem.domain.scenarios.managed_handoff import (
    observation_path,
    observation_session_key,
    observation_target,
)

_scope = ContextVar('managed_resident_handoff_write', default=None)
_fields = ('scenarioRunId', 'requestId', 'generation', 'ueId', 'demandId', 'supi',
           'oldSessionKey', 'oldPodUid', 'oldNativeJobId')


def require(condition, reason, error_type=EvidenceConflict):
    if not condition:
        raise error_type(reason)


def wire(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def session(evidence, scope, supi):
    snapshot = evidence.native_snapshot
    require(isinstance(evidence.session_contexts, tuple) and len(evidence.session_contexts) == 1
            and snapshot['registrationState'] == 'registered'
            and snapshot['sessionState'] == 'active', 'One registered and active PDU session required', EvidenceUnavailable)
    row, = evidence.session_contexts
    require(row['Supi'] == supi and row['UpCnxState'] == 'ACTIVATED' and snapshot['ueIp']
            and row['PDUAddress'] == snapshot['ueIp']
            and (row['Dnn'], int(row['Sst']), row['Sd']) == (snapshot['dnn'], snapshot['sst'], snapshot['sd']),
            'Native UE and SMF session evidence differ', EvidenceUnavailable)
    return SessionKey(scope, supi, int(row['PDUSessionID']), row['SmContextRef']).token


@contextmanager
def dispatch_scope(context, driver, kind, check):
    token = _scope.set(_Permit(context, driver, kind, check))
    try:
        yield
    finally:
        _scope.reset(token)


@dataclass
class _Permit:
    context: object
    driver: object
    kind: Kind
    check: Callable
    verified: object = None


def managed_dispatch(driver, mutation):
    scope = _scope.get()
    if scope and scope.driver is driver and scope.kind is mutation.kind:
        require(scope.verified is mutation, 'Managed native dispatch lacks final authority', EvidenceIntegrityFault)
        scope.verified = None
        return True
    return False


def verify_dispatch(context, mutation):
    scope = _scope.get()
    if scope and scope.context is context and scope.kind is mutation.kind:
        require(context.ue_controller.driver is scope.driver and scope.verified is None, 'Managed native driver changed')
        scope.check(mutation)
        scope.verified = mutation
        return True
    return False


def rebuild(ports, *, handoff, guard, before_activate, supi, target_gnb_id, owner_id, operation_id,
            expected_serving_gnb_id, timeout_seconds):
    require(type(handoff) is dict and callable(guard) and all(handoff.get(k) for k in _fields)
            and handoff['supi'] == supi and owner_id and operation_id and expected_serving_gnb_id
            and math.isfinite(timeout_seconds) and timeout_seconds > 0, 'Exact managed handoff scope required')
    context, driver, commission = ports.context, ports.driver, ports.commission
    repo, base = context.city_allocation_repository, context.city_deployment_executor
    cutoff = ports.monotonic() + timeout_seconds
    identity = {key: handoff[key] for key in _fields}
    identity.update(operationId=operation_id, ownerId=owner_id, targetGnbId=target_gnb_id, commissionDigest=commission.digest,
                    originGnbId=expected_serving_gnb_id)
    old_uid, ue = identity['oldPodUid'], identity['ueId']
    key = SessionKey(*json.loads(identity['oldSessionKey']))
    require(key.token == identity['oldSessionKey'] and key.supi == supi and any(
        (b.ue_id, b.supi) == (ue, supi) for b in commission.bindings), 'Handoff original session differs')

    def current():
        ports._remaining(cutoff)
        result = guard()
        require(result is not False, 'Managed handoff authority changed')

    def authority():
        context.city_deployment_authority(ownership=False)
        require(not context.application_shutting_down and not context.maintenance_blocked()
                and context.runtime_policy_clear() and context.bootstrap_active_scenario() == identity['scenarioRunId'],
                'Managed handoff requires the current scenario owner')
        ledger = context.round_ledger.authority
        control = ledger.read()
        record = ledger.read_managed_handoff(identity['scenarioRunId'], control['principalId'],
                                             operation_id, expected_stage='traffic-stopped')
        decision = control['controlReceipt']['rounds'][-1]
        request = decision['operations'][operation_id]['dispatch']['request']
        old, = record['oldRows']
        require(all(record[k] == identity[k] for k in ('scenarioRunId','requestId','generation','supi','operationId'))
                and request['owner_id'] == owner_id and request['operation_id'] == operation_id
                and (old['ueId'], old['demandId'], observation_session_key(old), observation_target(old)['podIdentity'][1],
                     old['trafficRunIds']) == (ue, identity['demandId'], key.token, old_uid, [identity['oldNativeJobId']])
                and observation_path(old)['gnbInstanceId'] == expected_serving_gnb_id,
                'Durable managed UE handoff demand or owner differs')
        if request['action'] == 'reattach_ue':
            require(request['parameters']['target_gnb_id'] == target_gnb_id and before_activate is None,
                    'Durable managed gNB destination differs')
        else:
            require(request['action'] == 'assign_sessions' and request['parameters'].get('mode') == 'reestablish'
                    and request['session_keys'] == [key.token] and target_gnb_id == expected_serving_gnb_id
                    and callable(before_activate), 'Durable managed UPF admission differs')

    def host_gate():
        return context.city_deployment_host_gate.enter(mutation=True, commission_digest=commission.digest,
                                                     context=commission.context, namespace=commission.namespace)

    def pause():
        time.sleep(min(.2, ports._remaining(cutoff)))

    def deadline_at():
        return datetime.now(timezone.utc) + timedelta(seconds=ports._remaining(cutoff))

    def readback():
        return base.readback(claim_id, deadline_at=deadline_at())

    current()
    authority()
    context.resident_population.check_bootstrap(commission.binding, require_bound=True)
    commands = context.resident_population.bootstrap_record()['commands']
    parent = commands.get('ue:' + ue)
    with context.city_deployment_execution_scope(deadline_at()):
        operation = (commission.execution_digest if parent is None else commission.digest) + ':ue:' + ue
        claim_id = 'bootstrap-ue-' + sha256(operation.encode()).hexdigest()[:40]
        row = repo.deployment_claim(claim_id)
        require(row is not None, 'Resident deployment claim unavailable', EvidenceUnavailable)
        commission.inspect_execution_claim(row)
    require(row and row['owner_kind'] == 'bootstrap' and row['operation_id'] == operation
            and row['site_id'] is None and row['owner_ref'] + ':ue:' + ue == operation,
            'Resident claim ownership differs')
    if parent is None:
        batch = row['payload']['registration_batch_id']
        receipt = repo.registration_batch_operation(batch, ue)
        origin = row['payload'].get('replacement_origin', {}).get('payload', row['payload'])
        require(receipt['status'] == 'registered' and receipt['claim'] == row
                and receipt['receipt_pod_uid'] == origin['pod_uid'], 'Original batch receipt differs')
        parent = dict(operationId=operation, registrationBatchId=batch, registeredPodUid=receipt['receipt_pod_uid'],
                      attempt=1, nativeRequestSha256=row['payload']['request']['request_digest'].removeprefix('sha256:'))
    require(parent['operationId'] == operation and parent['nativeRequestSha256']
            == row['payload']['request']['request_digest'].removeprefix('sha256:'), 'Original resident receipt differs')
    original = row['payload']['request']['manifest']
    meta = original['metadata']
    name = meta['name']
    require(row['target_key'] == '/'.join((driver.context,driver.namespace,'Pod',name))
            and meta['namespace'] == driver.namespace and meta['labels']['cityverse.io/deployment-claim'] == claim_id
            and sha256(wire(original).encode()).hexdigest() == parent['nativeRequestSha256'],
            'Immutable charged resident manifest differs', EvidenceIntegrityFault)
    target = ports.gnb(target_gnb_id)
    require(target and target.ready and target.pod_uid, 'Commissioned target gNB unavailable', EvidenceUnavailable)
    identity.update(endpoint=target.endpoint, targetGnbUid=target.pod_uid)

    def observe():
        return ports.reader.observe(name, supi, deadline=cutoff)

    def serving(evidence):
        return ports.source_gnb_ids.get(evidence.serving_gnb_id, evidence.serving_gnb_id)

    def advance(phase, **kwargs):
        nonlocal row
        current()
        row = repo.checkpoint_resident_replacement(claim_id, row['revision'], phase=phase, old_uid=old_uid, **kwargs)

    rep = row['payload'].get('resident_replacement') or {}
    pin = rep.get('managed_handoff') or {}
    if pin.get('operationId') == operation_id:
        require(all(pin.get(k) == v for k, v in identity.items()), 'Persisted resident handoff scope differs')
    else:
        require(row['status'] == 'committed' and row['payload']['pod_uid'] == old_uid
                and readback().pod_uid == old_uid, 'Original resident incarnation differs')
        old = observe()
        require(old.pod_identity[1] == old_uid and serving(old) == expected_serving_gnb_id
                and session(old, key.network_scope, supi) == key.token, 'Original live UE session differs')
        pin = dict(identity, **{k: old.native_snapshot[k] for k in ('dnn', 'sst', 'sd')})
        advance('delete-ready', parent=parent, evidence_ref=old.evidence_ref,
                maximum_attempts=commission.policy.max_attempts_per_target, managed_handoff=pin)

    def fence():
        current()
        authority()
        context.resident_population.check_bootstrap(commission.binding, require_bound=True)
        with context.city_deployment_execution_scope(deadline_at()):
            commission.inspect_execution_claim(row)
        require(repo.deployment_claim(claim_id) == row and ports.gnb(target_gnb_id) == target,
                'Managed resident claim or gNB incarnation changed', EvidenceUnavailable)

    def send(kind, args, obj, phase):
        payload = wire(obj)
        mutation = driver._prepare_mutation(kind, dict(bootstrapCommissionDigest=commission.digest,
            operationId=operation_id, residentReplacement=claim_id, oldUid=old_uid,
            replacementAttempt=row['payload']['resident_replacement']['attempt'], handoff=pin, phase=phase),
            ['kubectl', '--context', driver.context, '--namespace', driver.namespace,
                                      *args], input_text=payload)

        def check(actual):
            fence()
            require(actual == mutation and row['payload']['resident_replacement']['phase'] == phase,
                    'Prepared managed resident write differs')

        with host_gate(), dispatch_scope(context, driver, kind, check):
            fence()
            advance(phase)
            try:
                result = driver._dispatch_prepared(mutation, input=payload, text=True, capture_output=True,
                                                  check=False, timeout=ports._remaining(cutoff))
            except EvidenceError as error:
                exc = not_sent_proof(error)
                if exc is None:
                    raise
                repo.checkpoint_resident_replacement(claim_id, row['revision'], phase=phase.replace('-unknown','-ready'),
                                                     old_uid=old_uid, not_sent=exc)
                raise
            driver._kubectl_result(result)

    def phase():
        return row['payload']['resident_replacement']['phase']

    def named():
        listing = driver.read_pods()
        require(isinstance(listing.get('items'), list) and not listing.get('metadata', {}).get('continue'),
                'Complete resident Pod census required', EvidenceUnavailable)
        matches = [p for p in listing['items'] if p.get('metadata', {}).get('name') == name]
        require(len(matches) <= 1, 'Ambiguous resident Pod', EvidenceIntegrityFault)
        for p in listing['items']:
            meta = p.get('metadata', {})
            annotations = meta.get('annotations') or {}
            if (annotations.get('cityverse.io/ue-lifecycle-owner') == 'resident-population'
                    and supi in json.loads(annotations.get('cityverse.io/supis','[]'))):
                require(meta.get('name') == name, 'Another resident Pod owns the handoff SUPI')
        if matches:
            meta = matches[0]['metadata']
            require(not meta.get('ownerReferences') and meta.get('namespace') == driver.namespace
                    and meta.get('labels', {}).get('cityverse.io/deployment-claim') == claim_id,
                    'Resident Pod deployment claim changed')
        return matches[0] if matches else None

    if phase() == 'delete-ready':
        pod = named()
        old = observe()
        require(pod and pod['metadata']['uid'] == old_uid and old.pod_identity[1] == old_uid
                and serving(old) == expected_serving_gnb_id and session(old, key.network_scope, supi) == key.token,
                'Original Pod or active session changed before deletion')
        body = dict(apiVersion='v1', kind='DeleteOptions', propagationPolicy='Background',
                    preconditions=dict(uid=old_uid, resourceVersion=pod['metadata']['resourceVersion']))
        send(Kind.POD_DELETE, ['delete', '--raw', '/api/v1/namespaces/'+driver.namespace+'/pods/'+name,
                              '-f', '-'], body, 'delete-unknown')
    if phase() == 'delete-unknown':
        while (pod := named()) is not None:
            require(pod['metadata']['uid'] == old_uid, 'Foreign Pod at reserved resident name')
            pause()
        advance('create-ready', evidence_ref='sha256:'+sha256(wire([operation_id, name, old_uid, 'absent']).encode()).hexdigest())
    if phase() == 'create-ready':
        require(named() is None, 'Resident name occupied before managed creation')
        manifest = repo.effective_deployment_manifest(claim_id)
        send(Kind.POD_CREATE, ['create', '-f', '-', '-o', 'json'], manifest, 'create-unknown')
    if phase() == 'create-unknown':
        while True:
            try:
                receipt = readback()
                break
            except AllocationConflict:
                pause()
        advance('committed', readback=receipt)

    new_uid = row['payload']['pod_uid']
    require(phase() == 'committed' and new_uid != old_uid, 'Replacement resident incarnation unavailable', EvidenceUnavailable)
    control = driver.registration_control
    from backend.onprem.runtime.ue.latency_reconcile import live_scenario_positions
    from backend.onprem.runtime.ue.latency_model import load_latency_model
    _, segmented = load_latency_model(commission.compiled)
    driver.bind_latency(commission, position_reader=lambda: live_scenario_positions(context))
    activated_here = False
    service, = (s for s in control.profile.services(supi) if asdict(s) == {k: pin[k] for k in ('dnn','sst','sd')})
    while True:
        current()
        try:
            evidence = observe()
        except EvidenceUnavailable:
            pause()
            continue
        snap = evidence.native_snapshot
        require(evidence.pod_identity[1] == new_uid and serving(evidence) == target_gnb_id,
                'Replacement UE or serving gNB differs')
        reserved = row['payload']['resident_replacement'].get('activation_reserved')
        if snap['sessionState'] == 'active':
            fresh = session(evidence, key.network_scope, supi)
            require(reserved and snap['operationId'] == operation_id
                    and SessionKey(*json.loads(fresh)).established_epoch != key.established_epoch and
                    all(snap[k] == pin[k] for k in ('dnn','sst','sd')), 'New managed session identity unavailable', EvidenceUnavailable)
            if not activated_here:
                with host_gate():
                    fence()
                    control._reconcile_latency(name, supi)
            delay = driver.activation_latency_results.get(supi, {})
            if segmented and before_activate is not None:
                require(delay.get('applied') and delay.get('servingGnbId') == target_gnb_id,
                        'Replacement UE segmented latency readback incomplete', EvidenceUnavailable)
            current()
            return dict(state='attached', supi=supi, owner_id=owner_id, operation_id=operation_id,
                        previous_gnb_id=expected_serving_gnb_id, serving_gnb_id=target_gnb_id,
                        previous_pod_uid=old_uid, pod_uid=new_uid, pod_name=name, session_state='active',
                        session_key=fresh, ue_ip=snap['ueIp'], evidence_ref=evidence.evidence_ref, latency=delay)
        if reserved or snap['registrationState'] != 'registered' or snap['sessionState'] != 'absent':
            pause()
            continue
        require(evidence.session_contexts == () and not snap['operationId'], 'Old PDU release is unconfirmed', EvidenceUnavailable)
        if before_activate is not None:
            before_activate()
        fence()
        city = {k: pin[k] for k in ('scenarioRunId','demandId','generation','ueId')}

        def check_activation(actual):
            fence()
            target_identity = json.loads(actual.target_json)
            request = json.loads(actual.input_text)
            require(actual.request_id == operation_id and actual.argv == tuple(control.command(name, 'activate'))
                    and target_identity == dict(podIdentity=list(evidence.pod_identity), supi=supi,
                        incarnation=snap['incarnation'], operationId=operation_id, expectedRevision=snap['revision'],
                        registrationProfileSha256=control.profile.digest, cityScenario=city,
                        generation=pin['generation'], bootstrapCommissionDigest=commission.digest)
                    and request == dict(supi=supi, incarnation=snap['incarnation'], operationId=operation_id,
                        expectedRevision=snap['revision'], expectedPduSessionId=snap['nextPduSessionId'],
                        timeoutMilliseconds=control.profile.activation_timeout_ms, **asdict(service)),
                    'Managed resident activation differs from proven UE and original service')

        with host_gate(), dispatch_scope(context, driver, Kind.UE_SESSION_ACTIVATE, check_activation):
            fence()
            confirmed = observe()
            require(confirmed.pod_identity == evidence.pod_identity and confirmed.native_snapshot == snap
                    and serving(confirmed) == target_gnb_id and confirmed.session_contexts == (),
                    'Replacement UE changed before PDU activation')
            row = repo.mark_resident_handoff_activation(claim_id, row['revision'], operation_id, new_uid)
            try:
                control.activate(name, supi, incarnation=snap['incarnation'], operation_id=operation_id,
                    expected_revision=snap['revision'], service=service, city_scope=city,
                    expected_pdu_session_id=snap['nextPduSessionId'], commission_digest=commission.digest)
            except EvidenceError as error:
                exc = not_sent_proof(error)
                if exc is None:
                    raise
                repo.mark_resident_handoff_activation(claim_id, row['revision'], operation_id, new_uid, not_sent=exc)
                raise
            activated_here = True
