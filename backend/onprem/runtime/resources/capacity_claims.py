"""Derive capacity claims from commissioned resource evidence."""
from datetime import datetime, timezone
import math


def _resident_capacity_verified(rows, *, commission, classifications, pods, exact=False):
    """Same-frame registered population, not a durable readiness flag.

    city_facts already checked source Evidence, full Pod incarnation/config and
    host placement before adding these classifications. Rejoin durable SUPIs to
    the commissioned binding; never use a historical PDU status as freshness.
    """
    from backend.onprem.domain.city.evidence import Evidence
    if commission is None or not isinstance(rows, list) or not rows:
        return False
    bindings = {b.ue_id: b for b in commission.bindings}
    seen = set()
    for row in rows:
        device = row.get('device', {})
        identifier = device.get('device_id')
        binding = bindings.get(identifier)
        if identifier in seen or binding is None or row.get('supi') != binding.supi:
            return False
        seen.add(identifier)
        matches = [(uid, c) for uid, c in classifications.items()
                   if c.get('category') == 'ue' and c.get('owner_id') == 'resident:' + identifier]
        if len(matches) != 1:
            return False
        uid, classification = matches[0]
        proof = classification.get('source_evidence')
        pod = pods.get(uid)
        if (pod is None or not pod.get('native_epoch') or type(proof) is not Evidence
                or proof.source != 'native-population' or proof.scope != 'ue:' + identifier
                or proof.completeness != 'complete' or proof.freshness(datetime.now(timezone.utc)) != 'fresh'
                or not classification.get('operation_id', '').startswith('population:')):
            return False
        birth = row.get('nativeBirth')
        if birth and birth.get('podUid') != uid:
            return False
    return not exact or seen == set(bindings)


def _unplanned_service_intent(op, definition, journals, linked):
    """An untouched submission is not a native reservation or dispatch receipt.

    This narrow case uses the complete fenced writer census. A status label
    alone is insufficient: any metadata, revision drift or child ownership
    leaves the existing pending-authority reconciliation path in force.
    """
    from backend.onprem.domain.intents.contracts import ServiceIntent, compact_json_digest, spaced_json_digest
    if (definition is None or op['id'] in linked or op.get('kind') != 'reconcile'
            or op.get('status') != 'queued' or op.get('stage') != 'queued'
            or op.get('value') != {} or definition.get('state') != 'active'
            or not isinstance(op.get('owner'), str) or not op['owner']
            or definition.get('owner') != op['owner']
            or definition.get('id') != op.get('intent_id')
            or definition.get('revision') != op.get('revision')
            or not isinstance(op.get('key'), str) or not op['key']
            or type(op.get('created')) not in (int, float)
            or not math.isfinite(op['created']) or op['created'] != op.get('updated')):
        return False
    try:
        intent = ServiceIntent.from_dict(definition['value'])
        if ((intent.intent_id, intent.revision) != (op['intent_id'], op['revision'])
                or op.get('fingerprint') not in {
                    compact_json_digest(intent.to_dict()), spaced_json_digest(intent.to_dict())}):
            return False
    except (ValueError, TypeError, KeyError):
        return False
    for table, rows in journals['intent-journal']['tables'].items():
        if table in {'intents', 'operations'}:
            continue
        if any(row.get('operation_id') == op['id'] or row.get('intent_id') == op['intent_id']
               for row in rows):
            return False
    city = journals['city-allocations']
    if any(row.get('operation_id') == op['id'] for table in ('deployment_claims', 'resize_claims')
           for row in city.get(table, ())):
        return False
    return True


def _readonly_infrastructure_adoption(op, definition, journals, linked):
    """An exact unwritten baseline-read anchor is not an NF/app reservation.

    This classifies accounting only; even an expired read anchor grants no
    activation, renewal or execution. Native/child evidence defeats the case.
    """
    from backend.onprem.domain.intents.infrastructure import InfrastructureIntentDefinition, digest
    from backend.onprem.core.time_codec import instant
    try:
        value = op['value']
        if (definition is None or op['id'] in linked or op.get('kind') != 'reconcile'
                or (op.get('status'), op.get('stage')) != ('queued', 'infrastructure_pending')
                or not isinstance(value, dict)
                or set(value) != {'deadline_at', 'definition_digest', 'activation_mode', 'native_dispatched'}
                or value['activation_mode'] != 'adoption' or value['native_dispatched'] is not False
                or definition.get('state') != 'pending' or definition.get('membership') != {}
                or op.get('key') != op['id'] or not op['id'].startswith('infra-activate-')):
            return False
        intent = InfrastructureIntentDefinition.from_dict(definition['value'])
        if ((intent.intent_id, intent.principal_id, intent.revision) !=
                (op['intent_id'], op['owner'], op['revision'])
                or (definition['id'], definition['owner'], definition['revision']) !=
                (intent.intent_id, intent.principal_id, intent.revision)
                or op.get('fingerprint') != digest(intent)
                or value['definition_digest'] != op['fingerprint']):
            return False
        instant(value['deadline_at'])  # Type/format only: accounting never renews a deadline.
        for table, rows in journals['intent-journal']['tables'].items():
            if table in {'intents', 'operations'}:
                continue
            if any(row.get('operation_id') == op['id'] or row.get('intent_id') == op['intent_id']
                   for row in rows):
                return False
        for rows in journals['city-allocations'].values():
            if isinstance(rows, list) and any(isinstance(row, dict) and (
                    row.get('operation_id') == op['id'] or row.get('intent_id') == op['intent_id']
                    or row.get('infrastructure_intent_id') == op['intent_id']) for row in rows):
                return False
        return True
    except (KeyError, TypeError, ValueError, AttributeError):
        return False


def _managed_action_namespace(op):
    """Round namespace (iteration.round_namespace) of a managed op's validated plan.

    The runner records the decision round index with the plan's approval; keys are
    exact (formal or formal:rN), never matched by prefix.
    """
    from backend.onprem.domain.scenarios.iteration import round_namespace
    index = (op['value'].get('validated_execution') or {}).get('decisionRoundIndex')
    if type(index) is not int or not 1 <= index <= 5:
        raise ValueError('managed_plan_round_unrecorded')
    return round_namespace(op['id'], index)


def _validated_scenario_resize(op, definition, claims):
    """Identify durable independent approval, not native send permission."""
    from dataclasses import asdict
    from backend.onprem.domain.intents.resource_plan import ResourcePlan
    from backend.onprem.domain.intents.action_contracts import ActionRequest
    from backend.onprem.domain.intents.contracts import ServiceIntent, compact_json_digest
    try:
        value=op['value']
        plan=ResourcePlan.from_dict(value['plan'])
        intent=ServiceIntent.from_dict(definition['value'])
        approval=value['validated_execution']
        from backend.onprem.domain.scenarios.iteration import action_key
        managed=intent.validity_mode=='scenario-managed'
        namespace=_managed_action_namespace(op) if managed else op['id']
        expected={action_key(namespace,a.action_id):ActionRequest(a.kind,a.target_id,intent.intent_id,
            action_key(namespace,a.action_id) if managed else op['id'],
            a.expected_version,a.parameters,a.session_keys).to_dict() for a in plan.actions}
        return (definition['owner']==op['owner']
            and plan.intent_id==intent.intent_id==op['intent_id']
            and plan.intent_revision==intent.revision==op['revision']
            and bool(plan.actions) and all(a.kind=='resize_nf' for a in plan.actions)
            and len({a.action_id for a in plan.actions})==len(plan.actions)
            and approval.get('schema')=='cityverse.validated-execution/v1'
            and approval.get('validator')=='capacity-policy/v1'
            and approval.get('operation_id')==op['id']
            and approval.get('intent_id')==intent.intent_id
            and approval.get('intent_revision')==intent.revision
            and approval.get('plan_id')==plan.plan_id
            and approval.get('observation_id')==plan.observation_id
            and approval.get('expires_at')==plan.expires_at
            and approval.get('plan_sha256')==compact_json_digest(plan.to_dict())
            and approval.get('actions_sha256')=={
                a.action_id:compact_json_digest(asdict(a)) for a in plan.actions}
            and all(c['id'] in expected
                and c['operation_id']==expected[c['id']]['operation_id']
                and compact_json_digest(
                c['payload']['authority']['request']['actionRequest'])==compact_json_digest(expected[c['id']])
                for c in claims))
    except (KeyError,TypeError,ValueError,AttributeError):
        return False


def _resize_receipts_mapped(value, claims):
    """A native proof cannot be erased by the planning-stage label."""
    from backend.onprem.domain.intents.contracts import compact_json_digest
    proofs=value.get('receipts',[])
    if not isinstance(proofs,list):return False
    for proof in proofs:
        if not isinstance(proof,dict):return False
        request=proof.get('request',{})
        if request.get('action')!='resize_nf':return False
        matches=[c for c in claims if c['status'] in {'dispatch_unknown','committed'}
            and compact_json_digest(c.get('payload',{}).get('authority',{}).get('request',{}).get('actionRequest'))
                ==compact_json_digest(request)]
        if len(matches)!=1:return False
    return True


def _manual_resize_accounted(op, definition, journals, pods, *, commission):
    """Join one typed manual experiment across both existing durable ledgers.

    Classification proves complete accounting, never execution permission or
    preservation. Uncertain/expired sends retain their ordinary resize hold.
    """
    from backend.onprem.domain.intents.allocation_ports import ManualResizeAccounting
    from backend.onprem.domain.intents.allocations import AllocationScope
    from backend.onprem.domain.intents.action_contracts import ActionReceipt
    from backend.onprem.domain.intents.infrastructure import digest as content_digest
    from backend.onprem.domain.intents.contracts import spaced_json_digest
    try:
        measurement = op['value']['manual_resize']
        envelope = ManualResizeAccounting.from_wire(measurement['accounting']).to_wire()
        request = envelope['request']
        authority = envelope['authority']
        scope = AllocationScope.from_record(envelope['cityScope'])
        binding = envelope['binding']
        if (op['kind'] != 'manual_resize_measurement' or definition is None
                or (op['id'], op['owner'], op['intent_id'], op['revision']) !=
                   (envelope['operationId'], envelope['principalId'], envelope['intentId'], envelope['intentRevision'])
                or (definition['id'], definition['owner'], definition['revision']) !=
                   (op['intent_id'], op['owner'], op['revision'])
                or op['fingerprint'] != envelope['requestDigest']
                or op['key'] != 'manual-resize:'+request['measurement_id']
                or op['value'].get('scenario_binding') != binding or measurement['request'] != request
                or measurement['policy_digest'] != authority['policyDigest']
                or commission is None or envelope['commissionDigest'] != commission.digest
                or envelope['configRevision'] != commission.city.config_revision
                or any(op['value'].get(key) for key in ('receipts','pending_action','pending_native_write',
                    'pending_session_preparation','pending_release','recovery_required'))):
            return False
        cut = journals['intent-journal']['roundDispatch']
        if (cut['complete'] is not True or cut['source'] != 'round-native-dispatch'
                or cut['schemaVersion'] != 'cityverse.capacity-journal-census/v1'
                or not cut['sourcePath'] or len(cut['sourceIdentity']) != 2
                or cut['revision'] != content_digest({k:v for k,v in cut.items() if k != 'revision'})):
            return False
        claim_id = op['id']+':manual-resize'
        city = journals['city-allocations']
        claims = [r for r in city['resize_claims'] if r['operation_id'] == op['id'] or r['id'] == claim_id]
        dispatches = [r for r in cut['tables']['city_native_dispatch']
            if r['command_id'] == claim_id or r['command_id'].startswith(op['id']+':')]
        intent_source = journals['intent-journal']
        raw_resize = intent_source['tables'].get('city_resize_claims')
        mapped_mirror = False
        if raw_resize is not None:
            selected = [r for r in raw_resize if r.get('operation_id') == op['id'] or r.get('id') == claim_id]
            if selected or claims:
                # These two enrolled sources normally share one physical DB.
                # Its complete intent projection contains the very same city
                # claim, not a second writer. Prove provenance and every field
                # before treating that row as the already-accounted authority.
                if (not intent_source.get('sourcePath') or not intent_source.get('sourceIdentity')
                        or intent_source['sourcePath'] != city.get('sourcePath')
                        or intent_source['sourceIdentity'] != city.get('sourceIdentity')):
                    return False
                normalized = []
                for row in selected:
                    if type(row.get('payload_json')) is not dict or 'payload' in row:
                        return False
                    normalized.append({**{k:v for k,v in row.items() if k != 'payload_json'},
                        'payload':row['payload_json']})
                if (sorted(spaced_json_digest(r) for r in normalized)
                        != sorted(spaced_json_digest(r) for r in claims)):
                    return False
                mapped_mirror = True
        # Other child evidence cannot be erased by an operation's queued label.
        for table, rows in journals['intent-journal']['tables'].items():
            if table in {'intents','operations','leases'}:
                continue
            if table == 'city_resize_claims' and mapped_mirror:
                continue
            if any(r.get('operation_id') == op['id'] for r in rows):
                return False
        if any(r.get('operation_id') == op['id'] for r in city.get('deployment_claims', ())):
            return False
        phase = (op['status'], op['stage'])
        if not claims:
            pod = pods.get(authority['podUid'])
            return (not dispatches and not measurement.get('claim_id') and not measurement.get('receipt')
                and phase in {('queued','queued'), ('failed','manual_resize_not_dispatched')}
                and pod is not None and pod['name'] == authority['target']
                and pod['resource_version'] == authority['resourceVersion']
                and pod['native_epoch'] == authority['nativeEpoch']
                and pod['spec_leaves'] == authority['beforeLeaves']
                and pod['configuration_digest'] == authority['configurationDigest'])
        if len(claims) != 1 or len(dispatches) > 1:
            return False
        claim = claims[0]
        if ((claim['id'],claim['operation_id'],claim['principal_id'],claim['allocation_id'],claim['round_id'],claim['pod_uid']) !=
                (claim_id,op['id'],op['owner'],scope.allocation_id,binding['roundId'],authority['podUid'])
                or claim['payload']['authority'] != dict(request=authority,
                    allocation_revision=request['expected_allocation_revision'])
                or measurement.get('claim_id',claim_id) != claim_id
                or measurement.get('round_dispatch_id',claim_id) != claim_id
                or phase not in {('queued','queued'),('running','manual_resize_admitted'),
                    ('recovery_required','manual_resize_unknown'),('completed','manual_resize_installed')}):
            return False
        if dispatches:
            sent = dispatches[0]
            expected = dict(round_id=binding['roundId'],allocation_id=scope.allocation_id,demand_id=scope.demand_id,
                generation=binding['generation'],command_id=claim_id,kind='nf_resize_measurement',
                expected_sequence=envelope['roundSequence'])
            if sent['round_id'] != binding['roundId'] or sent['value'] != expected:
                return False
            if sent['status'] == 'terminal':
                proof = ActionReceipt.from_dict(claim['payload']['nativeReceipt'])
                return (claim['status'] == 'committed' and proof.state in {'installation_confirmed','effect_verified'}
                    and spaced_json_digest(proof.request.to_dict()) == spaced_json_digest(authority['actionRequest'])
                    and sent['terminal_readback_ref'] == spaced_json_digest(proof.to_dict()))
            if sent['status'] != 'in_flight' or sent['terminal_readback_ref'] is not None:
                return False
            # Includes both cross-DB crash windows: held + round send, or city
            # commit + round still in-flight. Neither grants another send.
            return claim['status'] in {'held','dispatch_unknown','committed'} and phase != ('completed','manual_resize_installed')
        return claim['status'] == 'held' and phase != ('completed','manual_resize_installed')
    except (KeyError, TypeError, ValueError, AttributeError):
        return False

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.domain.capacity.pod_requests import pod_spec_requests
import re
from backend.onprem.domain.city.startup import deployed_gnb_cells


def _additional_capacity_claims(journals, pods, node, namespace_pods=(), *, commission=None, classifications=None,
                                bootstrap_parent_bindings=None, maintenance_cut=None):
    """Reconcile physical app/NF writers; unsupported pending stays unknown.

    Never release a failed, expired or uncertain write from its status alone.
    Logical PDU/route claims are not a second CPU reservation. Their unresolved
    native preparation is still a blocking authority, including lazy journals.
    """
    intents = journals['intent-journal']['tables']
    operations = {r['id']: r for r in intents['operations']}
    definitions = {r['id']: r for r in intents['intents']}
    # Reverse joins matter too: deleting an operation must not erase a durable
    # send/hold, including terminal history in the separate round ledger.
    manual = {key for key, op in operations.items() if op.get('kind') == 'manual_resize_measurement'}
    for row in journals['city-allocations'].get('resize_claims', ()):
        if row['id'].endswith(':manual-resize') or row['operation_id'] in manual:
            if row['operation_id'] not in manual or row['id'] != row['operation_id']+':manual-resize':
                raise ValueError('manual_resize_claim_orphan')
    for row in journals['intent-journal'].get('roundDispatch', {}).get('tables', {}).get('city_native_dispatch', ()):
        command = row['command_id']
        if row['value'].get('kind') == 'nf_resize_measurement' or command.endswith(':manual-resize'):
            if not command.endswith(':manual-resize') or command[:-len(':manual-resize')] not in manual:
                raise ValueError('manual_resize_dispatch_orphan')
    claims, linked = [], set()
    for source, table in (('application-journal', 'applications'), ('upf-journal', 'targets')):
        journal = journals[source]
        tables = journal['tables']
        records = {r['id']: r['value'] for r in tables[table]}
        catalog = journal.get('accountingCatalog', {})
        commands = {r['id']: r for r in tables.get('application_commands', [])}
        scenario_apps = {r['id']: r['value'] for r in tables.get('scenario_applications', [])}
        if source == 'application-journal':
            for child in journals['city-allocations'].get('deployment_claims', []):
                payload = child.get('payload')
                # Bootstrap logical-parent checks may receive summary rows;
                # their physical claims are validated by deployment accounting.
                # Allocation-owned application claims still require full payloads.
                if payload is None and child.get('owner_kind') == 'bootstrap':
                    continue
                if type(payload) is not dict:
                    raise ValueError('deployment_claim_payload_missing')
                identity = payload.get('application_identity', {})
                if type(identity) is not dict:
                    raise ValueError('scenario_application_identity_invalid')
                target = identity.get('target')
                if target and target not in scenario_apps:
                    raise ValueError('scenario_application_parent_missing')
        for key, row in commands.items():
            command = row['value']
            # 'abandoned' is terminal: the deploy never settled and busy was released.
            if command['phase'] not in {'deployed', 'removed', 'restored', 'drained', 'compensation_claimed', 'abandoned'}:
                if records.get(command['target_id'], {}).get('busy') != key:
                    raise ValueError('orphan_application_command')
        for row in tables.get('commands', []):
            if row['state'] != 'complete' and not any(r.get('busy') == row['id'] for r in records.values()):
                raise ValueError('orphan_upf_command')
        queued = {}
        for row in tables.get('deploy_queue', []):
            if row['request'].get('target') != row['target']:
                raise ValueError('upf_pending_target_mismatch')
            if row['state'] in {'complete', 'rejected', 'restored'}:
                continue
            if row['state'] != 'queued' or row['target'] in queued:
                raise ValueError('upf_pending_requires_reconciliation')
            queued[row['target']] = row['request']
        for target in sorted(set(records) | set(queued)):
            record = records.get(target)
            request = queued.get(target)
            if record is None and request is None:
                raise ValueError('pending_target_missing')
            if request and record and (record.get('busy') or record.get('resources')):
                raise ValueError('duplicate_target_pending_claim')
            record = record or {}
            resources = record.get('resources', [])
            native = [r for r in resources if r['kind'] == 'Pod']
            if len(native) > 1:
                raise ValueError('multiple_pods_for_single_target')
            command = commands.get(record.get('busy'), {}).get('value')
            if source == 'application-journal' and record.get('busy') and command is None:
                raise ValueError('application_pending_command_missing')
            scenario = scenario_apps.get(target)
            if scenario is not None and scenario['state'] in {'removed', 'unmet'}:
                from backend.onprem.domain.intents.contracts import compact_json_digest
                ids = {'app-' + compact_json_digest([target, kind])[:48] for kind in ('Pod', 'Service')}
                if (resources or record.get('busy')
                        or any(c['id'] in ids for c in journals['city-allocations'].get('deployment_claims', []))
                        or any(p['name'] == target for p in namespace_pods)):
                    raise ValueError('scenario_application_terminal_absence_unproven')
                continue
            if command and scenario is None:
                if command['target_id'] != target or command['authority']['owner_id'] != record['owner_id'] or command['authority']['operation_id'] != record['operation_id']:
                    raise ValueError('application_pending_owner_mismatch')
                if command['action'] != 'deploy' or command['phase'] not in {'prepared', 'dispatching_pod', 'created_pod', 'dispatching_service', 'created_service'}:
                    raise ValueError('application_pending_requires_reconciliation')
                request = dict(command['parameters'], authority=command['authority'])
            if not native and not request and not record.get('busy') and scenario is None:
                if resources or record.get('owner_id') and not record.get('restoration_complete'):
                    raise ValueError('owned_resource_absence_unreconciled')
                continue
            if source == 'upf-journal' and record.get('busy'):
                # A pending command without the enqueue request cannot prove its
                # resource/placement intent; do not infer it from a target name.
                raise ValueError('upf_pending_requires_reconciliation')
            authority = request['authority'] if request else record
            if (scenario is not None and scenario['state'] == 'unknown' and not resources
                    and not record.get('busy') and record.get('owner_id') is None and record.get('operation_id') is None):
                restored = [r['value'] for r in commands.values()
                    if r['value']['target_id'] == target and r['value']['action'] == 'deploy'
                    and r['value']['phase'] == 'restored' and not r['value']['resources']
                    and r['value']['before'].get('exists') is False
                    and r['value']['authority']['operation_id'] == scenario['request']['operationId']]
                if len(restored) == 1:
                    command = restored[0]
                    authority = command['authority']
            owner, operation = authority['owner_id'], authority['operation_id']
            if not isinstance(owner, str) or not owner or not isinstance(operation, str) or not operation:
                raise ValueError('pending_owner_missing')
            if scenario is not None:
                # This is the parent application command. Its native child is
                # charged once by city_deployment_claims below, never here too.
                from backend.onprem.domain.intents.contracts import compact_json_digest
                identity = scenario['request']
                deployment_operation = identity['operationId']
                deploys = [c for c in commands.values() if c['value']['target_id'] == target
                    and c['value']['action'] == 'deploy'
                    and c['value']['authority']['operation_id'] == deployment_operation]
                expected_parameters = dict(template_id=scenario['slot']['template_id'], node_id=identity['nodeId'],
                    allocation_id=identity['allocationId'], site_id=identity['siteId'], node_hostname=identity['nodeHostname'])
                if (len(deploys) != 1 or deploys[0]['value']['parameters'] != expected_parameters
                        or deploys[0]['value']['authority']['owner_id'] != owner
                        or deploys[0]['fingerprint'] != compact_json_digest(dict(
                            authority=deploys[0]['value']['authority'], parameters=expected_parameters))):
                    raise ValueError('scenario_application_command_mismatch')
                if (scenario['instanceId'] != target or scenario['scenarioRunId'] != owner
                        or identity['scenarioRunId'] != owner
                        or identity['demandId'] != scenario['demandId']
                        or target != 'app-' + compact_json_digest([owner, scenario['demandId']])[:40]
                        or catalog.get('targetSites', {}).get(target) != identity['siteId']
                        or catalog.get('targetPods', {}).get(target) != scenario['slot']['pod_name']):
                    raise ValueError('scenario_application_owner_mismatch')
                children = {c['id']: c for c in journals['city-allocations'].get('deployment_claims', [])}
                if len(children) != len(journals['city-allocations'].get('deployment_claims', [])):
                    raise ValueError('scenario_application_duplicate_child')
                pod_claim = None
                for kind in ('Pod', 'Service'):
                    child = children.get('app-' + compact_json_digest([target, kind])[:48])
                    if child is None:
                        continue
                    app_identity = child['payload'].get('application_identity', {})
                    from backend.onprem.runtime.resources.application_readback import application_manifest
                    parts = child['target_key'].split('/')
                    template = catalog['templates'][scenario['slot']['template_id']]
                    manifest = application_manifest(scenario['slot'], template, target=target,
                        owner_id=owner, operation_id=deployment_operation, node_id=identity['nodeId'],
                        namespace=parts[-3], kind=kind, node_hostname=identity['nodeHostname'])
                    manifest['metadata']['labels'].update({'cityverse.io/deployment-claim': child['id'],
                                                           'cityverse.io/deployment-owner': 'allocation'})
                    if (child['owner_kind'] != 'allocation' or child['owner_ref'] != identity['allocationId']
                            or child['operation_id'] != deployment_operation or child['site_id'] != identity['siteId']
                            or child['target_key'].split('/')[-2:] != [kind, target]
                            or app_identity.get('target') != target
                            or app_identity.get('owner') != compact_json_digest(owner)[:32]
                            or app_identity.get('operation') != compact_json_digest(deployment_operation)[:32]
                            or child['payload']['request_digest'] != 'sha256:' + compact_json_digest(manifest)):
                        raise ValueError('scenario_application_child_mismatch')
                    if kind == 'Pod':
                        pod_claim = child
                if native:
                    if (pod_claim is None or pod_claim['payload'].get('pod_uid') != native[0]['uid']
                            or pod_claim['status'] not in {'committed', 'dispatch_unknown'}):
                        raise ValueError('scenario_application_native_claim_missing')
                elif pod_claim is None:
                    if (not command or command['action'] != 'deploy'
                            or command['phase'] not in {'prepared', 'dispatching_pod', 'recovery_required', 'restored'}
                            or command.get('resources') or resources
                            or 'app-' + compact_json_digest([target, 'Service'])[:48] in children
                            or command['authority']['operation_id'] != deployment_operation
                            or command['parameters'].get('allocation_id') != identity['allocationId']
                            or any(p['name'] == target for p in namespace_pods)):
                        raise ValueError('scenario_application_dispatch_claim_missing')
                # No admitted child means no capacity hold or native send. The
                # writer still checks both native names before resuming this command.
                linked.add(operation)
                continue
            if native:
                uid = native[0]['uid']
                pod = pods.get(uid)
                if pod is None or pod['node_name'] != node['name']:
                    raise ValueError('journal_pod_incarnation_or_placement_missing')
                if native[0].get('operation_id') != operation or native[0].get('owner_id', owner) != owner:
                    raise ValueError('journal_pod_owner_mismatch')
                claims.append(dict(source=source, target=target, owner=owner, operation=operation, uid=uid))
            else:
                if request['node_id'] != node['name']:
                    raise ValueError('pending_placement_unaccounted')
                template = catalog.get('templates', {}).get(request['template_id'])
                if not isinstance(template, dict) or not isinstance(template.get('pod'), dict):
                    raise ValueError('pending_template_not_configured')
                pod_name = catalog.get('targetPods', {}).get(target)
                if not isinstance(pod_name, str) or not pod_name:
                    raise ValueError('pending_target_pod_not_configured')
                if any(p['name'] == pod_name for p in namespace_pods):
                    raise ValueError('pending_native_promotion_unresolved')
                spec = template['pod']['spec']
                amount = pod_spec_requests(spec)
                op = operations.get(operation)
                definition = definitions.get(op['intent_id']) if op else None
                if op is None or definition is None or definition['owner'] != op['owner'] or owner != op['intent_id']:
                    raise ValueError('pending_intent_authority_missing')
                if definition['value'].get('provenance') == 'commissioned-baseline/v2':
                    if any(k in definition['value'] for k in ('valid_from', 'valid_until', 'validFrom', 'validUntil')):
                        raise ValueError('pending_intent_validity_invalid')
                    if not op['value'].get('deadline_at'):
                        raise ValueError('pending_operation_deadline_missing')
                    expiry = iso_datetime(op['value']['deadline_at'], normalize_z=False)
                else:
                    validity = definition['value']['valid_until']
                    if type(validity) not in (int, float) or not math.isfinite(validity):
                        raise ValueError('pending_intent_validity_invalid')
                    expiry = datetime.fromtimestamp(validity, timezone.utc)
                    if op['value'].get('deadline_at'):
                        expiry = min(expiry, iso_datetime(op['value']['deadline_at'], normalize_z=False))
                if expiry <= datetime.now(timezone.utc):
                    raise ValueError('pending_expiry_requires_reconciliation')
                site = catalog.get('targetSites', {}).get(target)
                if source == 'upf-journal' and not site:
                    raise ValueError('pending_site_not_configured')
                claims.append(dict(source=source, target=target, owner=owner, operation=operation,
                    uid=None, amount=amount, expiry=expiry, site=site,
                    category='nf' if source == 'upf-journal' else 'application'))
            linked.add(operation)
    # An upstream journal is not another charge. But any unmatched in-flight
    # provisioning or unresolved native write invalidates the whole census.
    for op in operations.values():
        value = op['value']
        if op.get('kind') == 'manual_resize_measurement':
            if not _manual_resize_accounted(op, definitions.get(op['intent_id']), journals, pods, commission=commission):
                raise ValueError('manual_resize_authority_unmapped')
            continue
        # Native write evidence dominates every planning/no-resource exemption.
        # A signed planning envelope does not prove that later receipts are empty.
        for proof in value.get('receipts', []):
            request = proof.get('request', {})
            if (request.get('action') in {'provision_node', 'place_nf', 'place_application'}
                    and proof.get('state') not in {'compensated', 'released'}
                    and not any(c['operation'] == request.get('operation_id') and c['target'] == request.get('target_id') for c in claims)):
                raise ValueError('unmapped_intent_native_receipt')
        if _unplanned_service_intent(op, definitions.get(op['intent_id']), journals, linked):
            continue
        if _readonly_infrastructure_adoption(op, definitions.get(op['intent_id']), journals, linked):
            continue
        scenario = value.get('scenario_iteration')
        definition = definitions.get(op['intent_id'])
        from backend.onprem.domain.intents.contracts import compact_json_digest
        phase = (op.get('status'), op.get('stage'))
        resize_operations = {op['id']}
        if definition is not None and definition['value'].get('validity_mode') == 'scenario-managed':
            # Managed writes use an exact per-action ID. Never match by prefix:
            # another round/action must not borrow this operation's approval.
            # Round N>1 keys carry the round namespace recorded with the validated plan.
            from backend.onprem.domain.scenarios.iteration import action_key
            actions = [a for a in value.get('plan', {}).get('actions', ())
                       if isinstance(a, dict) and isinstance(a.get('action_id'), str)]
            if actions:
                namespace = _managed_action_namespace(op)
                resize_operations.update(action_key(namespace, a['action_id']) for a in actions)
        resize = [r for r in journals['city-allocations'].get('resize_claims', ())
                  if r['operation_id'] in resize_operations]
        metadata = {k: value[k] for k in ('scenario_iteration', 'control_options',
            'expected_traffic_request_id', 'traffic_admission_state') if k in value}
        if (isinstance(scenario,dict) and set(scenario) == {'scenarioRunId','decisionRoundId','index','policyDigest'}
                and all(isinstance(scenario[k],str) and scenario[k] for k in ('scenarioRunId','decisionRoundId'))
                and type(scenario['index']) is int and 1 <= scenario['index'] <= 5
                and isinstance(scenario['policyDigest'],str) and re.fullmatch('[0-9a-f]{64}',scenario['policyDigest'])
                and definition is not None and definition['owner'] == op['owner']
                and definition['revision'] == op['revision'] and definition['value'].get('intent_id') == op['intent_id']
                and op.get('kind') == 'reconcile' and op.get('key') == scenario['decisionRoundId']
                and (phase in {('queued','queued'),('running','planning'),
                               ('completed','explicit_no_op'),('completed','completed')}
                     or phase==('running','validating') and _validated_scenario_resize(op,definition,resize))
                and len(metadata) == 4 and metadata['traffic_admission_state'] == 'accepted'
                and op.get('fingerprint') == compact_json_digest(metadata)):
            if (all(r['round_id'] == scenario['scenarioRunId'] and r['principal_id'] == op['owner'] for r in resize)
                    and _resize_receipts_mapped(value,resize)
                    and not any(value.get(k) for k in ('pending_action','pending_native_write',
                        'pending_session_preparation','pending_release','recovery_required'))
                    and all(a.get('kind') == 'resize_nf' for a in value.get('plan',{}).get('actions',()))):
                # The bounded runner writes its send CAS only in city_resize_claims;
                # planning is read-only and does not create another CPU charge.
                continue
        if op['status'] in {'queued', 'running', 'recovery_required', 'degraded'} or any(value.get(k) for k in
                ('pending_action', 'pending_native_write', 'pending_session_preparation', 'pending_release', 'recovery_required')):
            action = value.get('pending_action')
            if (op['id'] not in linked or not isinstance(action, dict)
                    or action.get('action') not in {'place_application', 'place_nf'}
                    or not any(c['operation'] == op['id'] and c['target'] == action.get('target_id') for c in claims)):
                raise ValueError('unmapped_intent_pending_authority')
    for name in ('population_native_state', 'population_current_admissions'):
        if intents.get(name):
            raise ValueError('population_native_accounting_unresolved')
    if maintenance_cut is not None:
        from backend.onprem.domain.intents.bootstrap_continuation import BootstrapMaintenanceCut
        if type(maintenance_cut) is not BootstrapMaintenanceCut:
            raise ValueError('bootstrap_maintenance_cut_type_invalid')
        maintenance_cut.validate(commission, journals)
    residents = journals['resident-population']['tables']
    for row in residents['city_population_seed']:
        for target, command in row['bootstrap_commands'].items():
            if command.get('state') == 'not-sent':
                continue
            binding = row.get('bootstrap_binding')
            if command.get('state') == 'prepared':
                ue = next((b for b in getattr(commission, 'bindings', ()) if target == 'ue:' + b.ue_id), None)
                if target.startswith('ue:'):
                    native_digest = command.get('nativeRequestSha256')
                    children = [c for c in journals['city-allocations'].get('deployment_claims', [])
                        if c['owner_kind'] == 'bootstrap' and c['owner_ref'] == getattr(commission, 'digest', None)
                        and c['operation_id'] == command.get('operationId')
                        and c['status'] in {'held', 'dispatch_unknown', 'committed'}]
                    if (ue is None or not isinstance(binding, dict) or binding.get('digest') != commission.digest
                            or command.get('operationId') != commission.digest + ':' + target
                            or not isinstance(native_digest, str) or not re.fullmatch(r'[0-9a-f]{64}', native_digest)
                            or len(children) > 1 or any(c['payload'].get('request_digest') != 'sha256:' + native_digest for c in children)):
                        raise ValueError('bootstrap_prepared_ue_binding_unavailable')
                    # Prepared parent has not sent a Pod. Its zero-or-one exact
                    # physical child is accounted by the deployment ledger.
                    continue
                expected_targets = ({'core:' + component['name'] for component in
                    commission.compiled['compiledCity']['coreComponents']} |
                    {'ran:' + cell['id'] for cell in deployed_gnb_cells(commission.compiled)}) if commission is not None else set()
                expected = (bootstrap_parent_bindings or {}).get(target)
                execution_digest = getattr(commission, 'execution_digest', getattr(commission, 'digest', None))
                binding_matches = isinstance(binding, dict) and binding.get('digest') == getattr(commission, 'digest', None)
                if getattr(commission, 'execution_reader', None) is not None:
                    proof = commission.execution
                    # Runtime consumes only an already activated transition.
                    # Pre-CAS maintenance is not a runtime capacity bypass.
                    document = proof.approval.document()
                    binding_matches = binding == document['currentBinding']
                    if maintenance_cut is not None:
                        binding_matches = binding == document['previousBinding']
                    if target in document['expectedCommands'] and command != document['expectedCommands'][target]:
                        raise ValueError('bootstrap_parent_continuation_receipt_differs')
                    bridge = document['parentPlans'].get(target)
                    if bridge is None or proof.parent_pin(target, bridge['current']) != expected:
                        raise ValueError('bootstrap_parent_continuation_bridge_differs')
                    for child in journals['city-allocations'].get('deployment_claims', []):
                        if child['operation_id'] == command.get('operationId'):
                            proof.inspect_claim(child)
                pin_fields = {'deploymentPlanSha256', 'renderedManifestSha256'}
                if (target not in expected_targets or not isinstance(binding, dict)
                        or not binding_matches
                        or command.get('operationId') != execution_digest + ':' + target
                        or type(expected) is not dict or set(expected) != pin_fields
                        or any(type(expected[k]) is not str or not re.fullmatch(r'[0-9a-f]{64}', expected[k])
                               or command.get(k) != expected[k] for k in pin_fields)):
                    raise ValueError('bootstrap_prepared_parent_binding_unavailable')
                # A prepared orchestration parent is not a native-send claim.
                # Every 0..N exact child object has its own physical reservation
                # and send CAS in city_deployment_claims, accounted below.
                continue
            deployment = [c for c in journals['city-allocations'].get('deployment_claims', [])
                if c['owner_kind'] == 'bootstrap' and c['owner_ref'] == getattr(commission, 'digest', None)
                and c['operation_id'] == command.get('operationId')
                and c['status'] in {'held', 'dispatch_unknown', 'committed'}]
            native_digest = command.get('nativeRequestSha256')
            if native_digest is not None and (not isinstance(native_digest, str)
                    or not re.fullmatch(r'[0-9a-f]{64}', native_digest)
                    or any(c['payload'].get('request_digest') != 'sha256:' + native_digest for c in deployment)):
                raise ValueError('bootstrap_dispatch_native_request_mismatch')
            if (commission is not None and isinstance(binding, dict)
                    and binding.get('digest') == commission.digest
                    and command.get('state') == 'dispatch-unknown'
                    and command.get('operationId') == commission.digest + ':' + target
                    and len(deployment) == 1):
                # Physical reservation is sufficient for capacity accounting;
                # registration readiness remains a separate protocol proof.
                continue
            ue = next((b for b in getattr(commission, 'bindings', ()) if target == 'ue:' + b.ue_id), None)
            if (commission is None or not isinstance(binding, dict) or binding.get('digest') != getattr(commission, 'digest', None)
                    or ue is None or command.get('state') != 'dispatch-unknown'
                    or command.get('operationId') != commission.digest + ':' + target
                    or not _resident_capacity_verified([dict(supi=ue.supi, device=dict(device_id=ue.ue_id))],
                        commission=commission, classifications=classifications or {}, pods=pods)):
                raise ValueError('bootstrap_dispatch_accounting_unresolved')
    runtime = journals['runtime-generations']['tables']
    for name in ('ue_held_reservation', 'ue_exceptional_recoveries', 'ue_owned_drain_current', 'ue_owned_normal_stop'):
        if runtime.get(name):
            raise ValueError('runtime_pending_accounting_unresolved')
    for row in runtime.get('city_resident_native', []):
        record = row['record']
        if row['phase'] == 'released' and record.get('phase') == 'released' and record.get('releasedAt'):
            continue  # release() persists only after native release proofs.
        if (row['phase'] != 'installed' or record.get('phase') != 'installed'
                or record.get('owner') != row['owner'] or record.get('generation') != row['generation']
                or set(record.get('reuseModes', {}).values()) - {'reuse'}
                or not _resident_capacity_verified(record['records'], commission=commission,
                    classifications=classifications or {}, pods=pods)):
            raise ValueError('runtime_resident_accounting_unresolved')
    for row in runtime.get('ue_population_current', []):
        record = row['value']
        if record.get('delta') or not _resident_capacity_verified(record.get('births'), commission=commission,
                classifications=classifications or {}, pods=pods, exact=True):
            raise ValueError('runtime_population_accounting_unresolved')
    if runtime['generations']:
        current = max(runtime['generations'], key=lambda r: r['id'])
        empty = not current['allocation'] and not any(current['desired'].values()) and current['status'].get('status') == 'stopped'
        if not empty and not _resident_capacity_verified(current['allocation'], commission=commission,
                classifications=classifications or {}, pods=pods, exact=True):
            raise ValueError('runtime_generation_accounting_unresolved')
    return claims
