"""One operator-owned initial UL rate for a calibrated, active, single-demand scenario."""

from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh
import argparse
import asyncio
import hashlib
import json
import math
import os
import re
import socket
import stat
import struct
import tempfile
import time
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX
from backend.onprem.domain.evidence.measurements import _ambr_qer
from backend.onprem.domain.intents.action_contracts import ActionReceipt, ActionRequest
from backend.onprem.domain.intents.policy import EffectivePolicyResolver, QoSPolicyClaim
from backend.onprem.domain.intents.scope import Member
from backend.onprem.orchestration.managed_rounds.managed_qos import apply_with_guard


def check(condition, message):
    if not condition:
        raise ValueError(message)


def private_path(path):
    info = path.lstat()
    check(
        path.resolve() == path and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
        f'An operator-owned private path is required: {path}',
    )


def remove_abandoned_socket(path):
    if not path.exists():
        return
    private_path(path)
    info = path.lstat()
    check(stat.S_ISSOCK(info.st_mode), 'Occupied campaign socket path')
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        probe.settimeout(1)
        try:
            probe.connect(str(path))
        except ConnectionRefusedError:
            check(path.lstat().st_ino == info.st_ino, 'Operator socket changed')
            path.unlink()
        else:
            raise ValueError('The operator server is still active')


def persist(path, record):
    with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent, delete=False) as stream:
        json.dump(record, stream, sort_keys=True, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(stream.name, path)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def current_run(runner, scope):
    current, raw = runner.authority.iteration_context(scope['roundId'], scope['owner'])
    control = current.get('controlReceipt') or {}
    check(
        current.get('state') in ('baseline_measuring', 'optimizing')
        and raw.get('cleanupStatus') == 'not-started'
        and not raw.get('applicationHandoff')
        and not any(control.get(k) for k in ('rounds', 'nativeIntentBinding', 'abort', 'handoff')),
        'Initial rate requires an active workload before the first AI decision',
    )
    check(
        raw['requestId'].startswith(CITY_START_REQUEST_PREFIX)
        and raw['roundId'] == scope['roundId']
        and raw['generation'] == scope['generation']
        and raw['requestId'] == scope['requestId']
        and raw['cityScenarioDefinitionDigest'] == scope['definition'],
        'Scenario generation or definition changed',
    )
    return raw


def describe(runner, args, closed_windows=None, *, restored=None):
    observer = runner.service.observer
    _, raw = runner.authority.iteration_context(args.round_id, args.owner)
    scope = dict(
        roundId=args.round_id,
        owner=args.owner,
        generation=raw['generation'],
        requestId=raw['requestId'],
        definition=raw['cityScenarioDefinitionDigest'],
        ueId=args.ue_id,
        target=args.target_id,
        commission=runner.context.bootstrap_commission.digest,
    )
    current_run(runner, scope)
    _, rows = (observer.city_workload_rows(raw) if closed_windows is None else
               observer._city_workload_rows(raw, closed_windows=closed_windows))
    check(len(rows) == 1, 'One stable workload demand is required')
    demand, _, report, key, route = rows[0]
    check(
        demand.ue_id == args.ue_id
        and report['direction'] == 'ul'
        and report['binding']['upf'] == args.target_id,
        'UE or workload differs from the selected UL UDP demand',
    )
    scope.update(sessionKey=key.token, pathRevision=route['path_revision'], demandId=demand.demand_id)
    session = observer.city_session_binding(*rows[0])
    capacity = runner.context.intent_path_capacity_reader
    scopes = capacity.nf_load_reader.calibration_holdout(args.target_id)
    evidence = capacity.current_capacities((session,),nf_observations=scopes).get(key.token) or {}
    check(
        evidence.get('verified') is True
        and evidence.get('source') == 'commissioned-path-capacity'
        and evidence.get('session_key') == key.token
        and evidence.get('path_revision') == scope['pathRevision']
        and evidence.get('calibration_evidence_sha256')
        and evidence['ul_capacity_bps'] > args.ul_kbps * 1000,
        'Current path calibration for this exact PDU must exceed its requested initial UL rate',
    )
    provider = runner.service.registry.get('update_qos').provider
    policy = provider.current_policy((key.token,))
    old = policy['sessions'][key.token]
    actual = _ambr_qer(old['qers'])['mbrKbps']
    if restored is None:
        check(not old['owner_id'] and not old['operation_id'], 'Expected pristine QER on the selected UPF')
    else:
        from .qer_rollover import verify_restored_native
        verify_restored_native(provider, restored, key.token, policy)
    check(
        actual == old['authorizedRatesKbps']
        and 0 < args.ul_kbps < actual['ul'],
        'Expected pristine QER on the selected UPF',
    )
    validator = runner.service.planner.validator
    budgets = set(validator.budgets) & set(runner.service.authority.resource_budget_ids)
    check(
        validator.authority == runner.service.authority and len(budgets) == 1,
        'An unambiguous commissioned resource budget is required',
    )
    (scope['budgetId'],) = budgets
    target = validator.targets.get(('update_qos', args.target_id))
    check(
        target is not None
        and 'update_qos' in validator.budgets[scope['budgetId']].allowed_actions
        and 'update_qos' in runner.policy['allowedActions'],
        'Target is not commissioned for QoS',
    )
    rates = {'ul': args.ul_kbps, 'dl': actual['dl']}
    maxima = {}
    for direction, rate in rates.items():
        low, high = target.numeric_bounds['rates_kbps.' + direction]
        check(low <= rate <= high, 'Requested rate is outside commissioned bounds')
        maxima[direction] = min(high, old['authorizedRatesKbps'][direction]) * 1000
    campaign_id = 'operator-qer:' + hashlib.sha256(json.dumps(scope, sort_keys=True).encode()).hexdigest()
    claim = QoSPolicyClaim(
        campaign_id,
        1,
        Member(key.token),
        0,
        maxima['ul'],
        0,
        maxima['dl'],
        rates['ul'] * 1000,
        rates['dl'] * 1000,
        'commission:' + scope['commission'],
    )
    (effective,) = EffectivePolicyResolver().reconcile((claim,))
    req = ActionRequest(
        'update_qos',
        args.target_id,
        effective.owner_id,
        campaign_id + ':initialize',
        policy['session_versions'][key.token],
        {'rates_kbps': rates},
        (key.token,),
    )
    before = runner.service.registry.preflight(req)['before']
    return dict(
        schemaVersion='cityverse.operator-initial-qer/v1',
        state='planned',
        scope=scope,
        original=before,
        smfBoot=old['smf_boot_epoch'],
        networkScope=old['networkScope'],
        claim=claim.to_dict(),
        request=req.to_dict(),
        calibrationDigest=evidence['calibration_evidence_sha256'],
        calibrationValidUntil=evidence['calibration_valid_until'],
        measuredUlCapacityBps=evidence['ul_capacity_bps'],
    )


def run_campaign(runner, path, args, closed_windows=None):
    old = json.loads(path.read_bytes()) if path.exists() else None
    if old:
        private_path(path)
    new_install = args.command == 'install' and old is None
    if args.command in ('plan', 'install') and old is None:
        old = describe(runner, args, closed_windows)
        persist(path, old)
    check(old is not None, 'Run plan for this scenario first')
    scope = old['scope']
    check(
        scope['commission'] == runner.context.bootstrap_commission.digest
        and scope['owner'] == args.owner
        and scope['roundId'] == args.round_id
        and scope['target'] == args.target_id
        and scope['ueId'] == args.ue_id,
        'Campaign identity differs',
    )
    req = ActionRequest.from_dict(old['request'])
    check(req.parameters['rates_kbps']['ul'] == args.ul_kbps, 'Campaign rate changed')
    check(old['state'] not in ('transferred','rollover-dispatching','rollover-planned')
          or args.command=='status', 'Use the explicit successor campaign command')
    check(old['state']!='remeasuring' or args.command=='status',
          'Reconcile the in-progress full-rate remeasurement first')
    if args.command in ('plan', 'status') or old['state'] == 'retired':
        return old
    claim = QoSPolicyClaim.from_dict(old['claim'])
    repo = runner.service.repository
    key = scope['sessionKey']
    scopes = ['session:' + key, 'resource:' + scope['target']]
    if args.command == 'retire':
        return retire(runner, path, old, req, claim, scopes)
    if args.command == 'restore':
        return restore(runner, path, old, req, claim, scopes)
    check(old['state'] not in ('restoring', 'restored-awaiting-teardown'), 'The campaign is closing')
    if old['state'] == 'installed':
        repo.release_leases(req.operation_id)
        return old
    # The just-persisted plan was built in this same authorized install
    # call. A plan recovered from disk needs an independent current check.
    calibration_until = old.get('calibrationValidUntil')
    if old['state'] == 'planned' and not new_install:
        fresh = describe(runner, args, closed_windows)
        calibration_until = fresh['calibrationValidUntil']
        check(
            all(fresh[k] == old[k] for k in ('scope', 'claim', 'calibrationDigest'))
            and ActionRequest.from_dict(fresh['request']) == req,
            'Current session, calibration or policy changed after planning',
        )
    repo.acquire(req.operation_id, scopes, intent_id=claim.intent_id, shared_scopes=scopes)
    rows, effective_state = repo.qos_state((key,))
    if rows or effective_state:
        check(
            any(r['claim'] == old['claim'] for r in rows)
            and key in effective_state
            and effective_state[key]['receipt']['request']['operation_id'] == req.operation_id,
            'Another policy owns the session',
        )
    else:
        if old['state'] == 'planned':

            def dispatch_guard():
                repo.assert_fleet_open(claim.intent_id, req.operation_id)
                current_run(runner, scope)
                check(type(calibration_until) in (int,float) and time.time() < calibration_until,
                      'Current PDU calibration expired before QER dispatch')

            try:
                dispatch_guard()
                old['state'] = 'dispatching'
                persist(path, old)
            except Exception:
                repo.release_leases(req.operation_id)
                raise
            receipt = apply_with_guard(runner, req, old['original'], dispatch_guard)
        else:
            receipt = ActionReceipt(req, 'recovery_required', old['original'])
            receipt = runner.service.registry.readback(receipt)
        check(
            receipt.state == 'installation_confirmed',
            'Native installation is unresolved; retain this campaign for recovery',
        )
        (effective,) = EffectivePolicyResolver().reconcile((claim,))
        native = receipt.to_dict()
        repo.commit_qos(
            claim.intent_id,
            req.operation_id,
            [dict(target_id=req.target_id, claim=claim.to_dict())],
            {key: dict(target_id=req.target_id, baseline=native, receipt=native, value=effective.to_dict())},
            scopes,
        )
    old['state'] = 'installed'
    persist(path, old)
    repo.release_leases(req.operation_id)
    return old


def closed_scenario(snapshot, scope):
    check(
        snapshot.get('roundId') == scope['roundId']
        and snapshot.get('stage') == 'completed'
        and snapshot.get('cleanupStatus') == 'verified'
        and snapshot.get('releaseProof')
        and snapshot.get('requestId') == scope['requestId']
        and snapshot.get('generation') == scope['generation']
        and snapshot.get('cityScenarioDefinitionDigest') == scope['definition'],
        'The original scenario has not recorded verified cleanup',
    )


def restore(runner, path, record, orig, claim, scopes):
    repo = runner.service.repository
    scope = record['scope']
    (key,) = orig.session_keys
    operation = orig.operation_id + ':restore-original'
    if record['state'] == 'restored-awaiting-teardown':
        repo.release_leases(operation)
        return record
    check(record['state'] in ('installed', 'restoring'), 'Reconcile installation before restoring')

    def guard():
        closed_scenario(runner.context.round_ledger.queries.control_snapshot(), scope)
        repo.assert_fleet_open(claim.intent_id, operation)

    guard()
    rows, previous = repo.qos_state((key,))
    check(
        len(rows) == 1 and rows[0]['claim']['intent_id'] == claim.intent_id,
        'Other owners share this PDU; retire the campaign claim instead',
    )
    if record['state'] == 'installed':
        provider = runner.service.registry.get('update_qos').provider
        policy = provider.current_policy((key,))
        current = policy['sessions'][key]
        prior = record['original']['sessions'][key]
        check(
            current['owner_id'] == orig.owner_id
            and current['operation_id'] == orig.operation_id
            and all(current[field] == prior[field] for field in provider.identity_fields)
            and current['smf_boot_epoch'] == record['smfBoot']
            and _ambr_qer(current['qers'])['mbrKbps'] == orig.parameters['rates_kbps'],
            'Native session or effective policy changed',
        )
        original_rates = _ambr_qer(prior['qers'])['mbrKbps']
        restored_claim = replace(
            claim,
            revision=claim.revision + 1,
            desired_ul_bps=original_rates['ul'] * 1000,
            desired_dl_bps=original_rates['dl'] * 1000,
        )
        (effective,) = EffectivePolicyResolver().reconcile((restored_claim,))
        check(effective.rates_kbps == original_rates, 'Original rate is outside the commissioned policy')
        req = replace(
            orig,
            operation_id=operation,
            expected_version=policy['session_versions'][key],
            parameters={'rates_kbps': original_rates},
        )
        before = runner.service.registry.preflight(req)['before']
        repo.acquire(operation, scopes, intent_id=claim.intent_id, shared_scopes=scopes)
        try:
            check(repo.qos_state((key,)) == (rows, previous), 'Session claims changed during restoration')
            guard()
            record.update(
                state='restoring',
                restoration=dict(request=req.to_dict(), before=before, claim=restored_claim.to_dict()),
            )
            persist(path, record)
        except Exception:
            repo.release_leases(operation)
            raise
        result = apply_with_guard(runner, req, before, guard)
    else:
        repo.acquire(operation, scopes, intent_id=claim.intent_id, shared_scopes=scopes)
        pending = record['restoration']
        req = ActionRequest.from_dict(pending['request'])
        restored_claim = QoSPolicyClaim.from_dict(pending['claim'])
        (effective,) = EffectivePolicyResolver().reconcile((restored_claim,))
        result = runner.service.registry.readback(ActionReceipt(req, 'recovery_required', pending['before']))
    check(result.state == 'installation_confirmed', 'Original rate installation remains unresolved')
    guard()
    repo.commit_qos(
        claim.intent_id,
        operation,
        [dict(target_id=req.target_id, claim=restored_claim.to_dict())],
        {
            key: dict(
                target_id=req.target_id,
                baseline=previous[key]['baseline'],
                receipt=result.to_dict(),
                value=effective.to_dict(),
            )
        },
        scopes,
    )
    record['restoration']['receipt'] = result.to_dict()
    record['state'] = 'restored-awaiting-teardown'
    persist(path, record)
    repo.release_leases(operation)
    return record


def retire(runner, path, record, req, claim, scopes):
    repo = runner.service.repository
    (key,) = req.session_keys
    check(
        record['state'] in ('planned', 'installed', 'retiring', 'dispatching', 'restored-awaiting-teardown'),
        'Unexpected campaign state',
    )
    if record['state'] == 'planned':
        record['state'] = 'retired'
        persist(path, record)
        repo.release_leases(req.operation_id)
        return record
    rows, previous = repo.qos_state((key,))
    others = [r for r in rows if r['claim']['intent_id'] != claim.intent_id]
    updates = {}
    provider = runner.service.registry.get('update_qos').provider
    if others:
        (effective,) = EffectivePolicyResolver().reconcile(
            tuple(QoSPolicyClaim.from_dict(r['claim']) for r in others)
        )
        latest = provider.current_policy((key,))['sessions'][key]
        check(
            latest['owner_id'] == effective.owner_id
            and _ambr_qer(latest['qers'])['mbrKbps'] == effective.rates_kbps
            and latest['operation_id'] == previous[key]['receipt']['request']['operation_id'],
            'Remaining claims require their own native reconciliation',
        )
        updates[key] = {**previous[key], 'value': effective.to_dict()}
    elif record['state'] != 'planned':

        def census():
            native = provider.api.active_inventory()
            check(
                native['source'] == 'native-smf-active-sessions'
                and native['complete'] is True
                and native['network_scope'] == record['networkScope']
                and native['smf_boot_epoch'] == record['smfBoot']
                and type(native['census_revision']) is int
                and math.isfinite(native['observed_at'])
                and age_fresh(time.time() - native['observed_at'], NO_SKEW_WINDOW)
                and isinstance(native['sessions'], list),
                'Fresh native census of the original SMF required',
            )
            check(
                all(
                    isinstance(r['session_key'], str) and r['session_key'] != key for r in native['sessions']
                ),
                'End this scenario and release its exact PDU before retiring the last claim',
            )
            return native['census_revision']

        check(census() == census(), 'Session census changed during retirement')
        scope = record['scope']
        closed = runner.context.round_ledger.queries.observation_snapshot(scope['roundId'], hydrate=False)
        closed_scenario(closed, scope)
        updates[key] = None
    # Validation above can fail while the application is still running; only
    # reserve after the operator is eligible to retire, then check for races.
    repo.acquire(req.operation_id, scopes, intent_id=claim.intent_id, shared_scopes=scopes)
    check(repo.qos_state((key,)) == (rows, previous), 'Claims changed during campaign retirement')
    record['state'] = 'retiring'
    persist(path, record)
    repo.commit_qos(claim.intent_id, req.operation_id, [], updates, scopes)
    repo.release_leases(req.operation_id)
    record['state'] = 'retired'
    persist(path, record)
    return record


def parameters(body):
    keys = {'command', 'round_id', 'owner', 'ue_id', 'target_id', 'ul_kbps'}
    if isinstance(body,dict) and body.get('command')=='rollover':
        preceding=body.get('from_round_id')
        check(type(preceding) is str and 0<len(preceding)<=256 and preceding!=body.get('round_id'),
              'A distinct original closed round is required')
        keys.add('from_round_id')
    if isinstance(body,dict) and 'prior_calibration_sha256' in body:
        token=body['prior_calibration_sha256']
        check(body.get('command')=='remeasure' and isinstance(token,str)
              and re.fullmatch('[0-9a-f]{64}',token),'Exact previous calibration SHA-256 required')
        keys.add('prior_calibration_sha256')
    check(
        type(body) is dict
        and ((set(body) == keys and body['command'] != 'remeasure') or
             (set(body) == keys | {'valid_for_seconds'} and body['command'] in ('calibrate','remeasure')
             and type(body['valid_for_seconds']) is int and 1 <= body['valid_for_seconds'] <= 3600))
        and body['command'] in ('calibrate', 'plan', 'apply', 'install', 'rollover', 'remeasure', 'restore', 'retire', 'status')
        and type(body['ul_kbps']) is int
        and 1 <= body['ul_kbps'] <= 500000
        and all(
            type(body[k]) is str and 0 < len(body[k]) <= 256
            for k in ('round_id', 'owner', 'ue_id', 'target_id')
        ),
        'Malformed campaign command',
    )
    return SimpleNamespace(**body)


def archive_removed_city(state, kube, owner):
    """Preserve claim history only after the owning city and its native processes are gone."""
    from backend.onprem.runtime.resources.city_inventory import LocalRuntimeAbsenceSource
    from backend.onprem.storage.core.host_admission import HostAdmissionGate

    directory = state / 'journals' / 'qer-campaign'
    if not directory.exists():
        return
    private_path(directory)
    records = []
    for path in directory.iterdir():
        if re.fullmatch(r'[0-9a-f]{64}\.json', path.name):
            private_path(path)
            record = json.loads(path.read_bytes())
            check(
                record.get('schemaVersion') == 'cityverse.operator-initial-qer/v1'
                and record['scope']['commission'] == owner['commission']
                and hashlib.sha256(record['scope']['roundId'].encode()).hexdigest() == path.stem,
                'Foreign operator campaign journal',
            )
            if record['state'] != 'archived-native-resources-removed':
                records.append((path, record))
    if not records:
        return
    remove_abandoned_socket(directory / 'operator.sock')
    namespace = json.loads((state / 'namespace.json').read_bytes())
    env = json.loads((state / 'environment.json').read_bytes())
    sources = json.loads(Path(env['CITYVERSE_DEPLOYMENT_SOURCES_FILE']).read_bytes())
    gate = HostAdmissionGate(env['CITYVERSE_HOST_ADMISSION_POLICY_FILE'])
    runtime = LocalRuntimeAbsenceSource(sources['runtimeAbsence']['path'], host_gate=gate)
    policy = runtime._policy()
    check(
        policy['commissionDigest'] == owner['commission']
        and policy['namespace'] == owner['namespace']
        and policy['clusterUid'] == namespace['clusterUid']
        and policy['namespaceUid'] == namespace['uid']
        and policy['nodeUid'] == owner['nodeUid'],
        'Original city/host identities required',
    )

    def check_host():
        check(
            kube.get('Namespace', 'kube-system')['metadata']['uid'] == policy['clusterUid']
            and kube.get('Node', policy['nodeName'])['metadata']['uid'] == policy['nodeUid']
            and kube.get('Namespace', owner['namespace']) is None,
            'Original namespace removal is unproven',
        )
        check(
            Path('/proc/sys/kernel/random/boot_id').read_text().strip() == policy['hostBootId'],
            'Host boot incarnation changed before native campaign cleanup evidence',
        )

    check_host()
    until = datetime.now(timezone.utc) + timedelta(seconds=120)
    observations = []
    while datetime.now(timezone.utc) < until and len(observations) < 2:
        cut = runtime._runtime_cut(policy, until)
        sandboxes = {key: row for key, row in cut['sandboxes'] if row[0] == owner['namespace']}
        if any(row[3] != 'SANDBOX_NOTREADY' for row in sandboxes.values()) or any(
            parent in sandboxes and phase != 'CONTAINER_EXITED' for _, parent, phase in cut['containers']
        ):
            observations.clear()
            time.sleep(1)
            continue
        observations.append(
            dict(
                observedAt=datetime.now(timezone.utc).isoformat(),
                activeContainers=0,
                readySandboxes=0,
                terminalSandboxes=len(sandboxes),
                runtime=cut['version'],
            )
        )
    check(len(observations) == 2, 'Timed out waiting for native city processes to stop')
    check_host()
    proof = dict(
        clusterUid=policy['clusterUid'],
        namespace=owner['namespace'],
        deletedNamespaceUid=namespace['uid'],
        nodeUid=policy['nodeUid'],
        hostBootId=policy['hostBootId'],
        criObservations=observations,
    )
    for path, record in records:
        record.update(
            priorState=record['state'], state='archived-native-resources-removed', decommissionEvidence=proof
        )
        persist(path, record)
    print(f'Archived {len(records)} operator QER campaign(s) after verifying city data-plane removal')


@asynccontextmanager
async def local_operator(context):
    state = os.environ.get('CITYVERSE_ONPREM_ROUND_STATE_FILE')
    directory = Path(state).parent / 'qer-campaign' if state else None
    if not directory or not directory.is_dir():
        yield
        return
    private_path(directory)
    private_path(directory.parent)
    check(context.bootstrap_commission is not None, 'Commissioned state required')
    runner = context.intent_service.scenario_iteration_runner
    lock = asyncio.Lock()
    active = set()

    async def handle(reader, writer):
        task = asyncio.current_task()
        active.add(task)
        try:
            peer = writer.get_extra_info('socket')
            _, uid, _ = struct.unpack('3i', peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            check(uid == os.geteuid(), 'Operator UID differs from the commissioned backend owner')
            body = json.loads(await asyncio.wait_for(reader.readline(), 5))
            args = parameters(body)
            path = directory / (hashlib.sha256(args.round_id.encode()).hexdigest() + '.json')
            async with lock:
                if args.command == 'calibrate':
                    from backend.onprem.operations.calibration.managed_path import (
                        capture_managed_path_calibration,
                    )

                    _, raw = runner.authority.iteration_context(args.round_id, args.owner)
                    demands = raw['startupReceipt']['demands']
                    check(
                        len(demands) == 1 and demands[0]['ueId'] == args.ue_id and not path.exists(),
                        'Calibration requires the selected active UE before campaign planning',
                    )
                    result = await capture_managed_path_calibration(
                        context,
                        round_id=args.round_id,
                        owner=args.owner,
                        target_id=args.target_id,
                        output_private_directory=directory,
                        valid_for_seconds=getattr(args, 'valid_for_seconds', 900),
                    )
                else:
                    closed_windows = None
                    # Replaying an already published plan returns that exact
                    # receipt. Only initial planning and an actual first write
                    # need the expensive current workload cohort for describe().
                    saved_state = json.loads(path.read_bytes()).get('state') if path.exists() else None
                    if (args.command in ('plan','install','rollover') and saved_state is None
                            or args.command=='rollover' and saved_state=='rollover-planned'
                            or args.command in ('apply','install') and saved_state == 'planned'):
                        closed_windows = await runner.service.observer.refresh_managed_startup_workload(
                            args.round_id,
                            args.owner,
                            deadline=time.time() + runner.policy['observationTimeoutSeconds'],
                        )
                    if args.command in ('remeasure','rollover'):
                        from .qer_remeasurement import remeasure
                        from .qer_rollover import rollover
                        tasks = runner.service.tasks
                        check(args.round_id not in tasks, 'A scenario operation is already running')
                        tasks[args.round_id] = task
                        try:
                            async with context.application_admission_lock:
                                if args.command=='remeasure':
                                    record = await remeasure(runner,path,args)
                                else:
                                    record = await asyncio.to_thread(rollover,runner,path,args,closed_windows)
                        finally:
                            if tasks.get(args.round_id) is task:
                                del tasks[args.round_id]
                    elif args.command in ('apply','install', 'restore', 'retire'):
                        async with context.application_admission_lock:
                            record = await asyncio.to_thread(run_campaign, runner, path, args, closed_windows)
                    else:
                        record = await asyncio.to_thread(run_campaign, runner, path, args, closed_windows)
                    result = dict(
                        state=record['state'],
                        scope=record['scope'],
                        calibrationDigest=record['calibrationDigest'],
                        measuredUlCapacityBps=record['measuredUlCapacityBps'],
                        originalUlKbps=_ambr_qer(
                            record['original']['sessions'][record['scope']['sessionKey']]['qers']
                        )['mbrKbps']['ul'],
                        requestedUlKbps=args.ul_kbps,
                    )
            response = dict(ok=True, result=result)
        except Exception as error:
            response = dict(ok=False, error=type(error).__name__, reason=str(error)[:500])
        try:
            writer.write(json.dumps(response, allow_nan=False).encode() + b'\n')
            await writer.drain()
        finally:
            writer.close()
            active.discard(task)

    endpoint = directory / 'operator.sock'
    remove_abandoned_socket(endpoint)
    server = await asyncio.start_unix_server(handle, path=endpoint, limit=4096)
    endpoint.chmod(0o600)
    try:
        yield
    finally:
        server.close()
        await server.wait_closed()
        if active:
            await asyncio.gather(*tuple(active), return_exceptions=True)
        endpoint.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('calibrate', 'plan', 'apply', 'install', 'rollover', 'remeasure', 'restore', 'retire', 'status'))
    parser.add_argument('--from-round-id',default=argparse.SUPPRESS,
                        help='For rollover only: the closed and restored predecessor on this exact retained PDU')
    parser.add_argument('--state-dir', type=Path, required=True)
    for option in ('round-id', 'owner', 'ue-id', 'target-id'):
        parser.add_argument('--' + option, required=True)
    parser.add_argument('--ul-kbps', type=int, required=True)
    parser.add_argument('--valid-for-seconds', type=int, default=argparse.SUPPRESS,
                        help='Validity of a newly captured calibration in seconds (1–3600, default 900)')
    parser.add_argument('--prior-calibration-sha256',default=argparse.SUPPRESS,
                        help='Explicitly remeasure a previously renewed and expired campaign calibration')
    fields = vars(parser.parse_args())
    directory = fields.pop('state_dir').resolve(strict=True) / 'journals' / 'qer-campaign'
    private_path(directory)
    path = directory / 'operator.sock'
    parameters(fields)
    if fields['command'] == 'status' and not path.exists():
        journal = directory / (hashlib.sha256(fields['round_id'].encode()).hexdigest() + '.json')
        private_path(journal)
        record = json.loads(journal.read_bytes())
        scope = record['scope']
        check(
            record['state'] == 'archived-native-resources-removed'
            and scope['roundId'] == fields['round_id']
            and scope['owner'] == fields['owner']
            and scope['ueId'] == fields['ue_id']
            and scope['target'] == fields['target_id']
            and record['request']['parameters']['rates_kbps']['ul'] == fields['ul_kbps'],
            'No matching closed campaign archive',
        )
        print(
            json.dumps(
                dict(
                    ok=True,
                    result=dict(
                        state=record['state'],
                        priorState=record['priorState'],
                        scope=scope,
                        decommissionEvidence=record['decommissionEvidence'],
                    ),
                )
            )
        )
        return 0
    private_path(path)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        # Remeasurement includes both the capped producer closure and a new
        # full-rate calibration, each with its own bounded observation.
        connection.settimeout(1800 if fields['command']=='remeasure' else 900)
        connection.connect(str(path))
        _, uid, _ = struct.unpack('3i', connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        check(uid == os.geteuid(), 'Unexpected campaign server')
        connection.sendall(json.dumps(fields).encode() + b'\n')
        with connection.makefile('rb') as stream:
            reply = json.loads(stream.readline(65536))
    print(json.dumps(reply, ensure_ascii=False))
    return 0 if reply['ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
