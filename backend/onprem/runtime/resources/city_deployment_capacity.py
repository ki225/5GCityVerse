"""Account for native capacity during city deployment."""
from __future__ import annotations
from backend.onprem.core.time_codec import iso_datetime
import json
import math
import time
from copy import deepcopy
from datetime import datetime, timezone

from backend.onprem.domain.capacity.pod_requests import pod_requests
from backend.onprem.domain.evidence.native_census import RuntimeAbsenceReceipt
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.domain.intents.pod_spec import matches_pod_spec_leaves
from backend.onprem.runtime.resources.bootstrap_window import BootstrapNativeWindow
from backend.onprem.runtime.resources.native_city_census import (
    _static_stateful_pod_leaves,
    _validate_resident_pod,
)
from backend.onprem.runtime.resources.native_city_census import (
    NativeCensusFenceUnavailable,
    _only_watch_fence_unavailable,
    log_incomplete_native_census,
)


def _deployment_population(commission, population_reader, population_bindings, deadline_at, receiver_supi):
    if population_reader is None:
        if receiver_supi is not None:
            raise ValueError('deployment_population_scope_changed')
        return None
    roster = tuple(population_bindings)
    if (population_reader.config.context != commission.context
            or population_reader.config.namespace != commission.namespace
            or {s for _, s in roster} != {b.supi for b in commission.bindings}
            or len({pod for pod, _ in roster}) != len(roster)
            or len(roster) != len(commission.bindings)):
        raise ValueError('deployment_population_scope_changed')
    required = set(roster)
    options = {}
    if receiver_supi is not None:
        required = {(pod, supi) for pod, supi in roster if supi == receiver_supi}
        if len(required) != 1:
            raise ValueError('deployment_population_scope_changed')
        if len(roster) > 1 and population_reader.config.membership_census:
            options['focused_supi'] = receiver_supi
    remaining = (deadline_at - datetime.now(timezone.utc)).total_seconds()
    population = population_reader.observe_population(roster, deadline=time.monotonic() + max(0, remaining), **options)
    complete = population.complete
    evidence = population.evidence
    if receiver_supi is not None and len(roster) > 1 and not options:
        # Static sources return the full closed frame. Narrow only per-UE
        # failures; a source-wide failure must still block admission.
        failures = population.failures
        complete = (complete or bool(failures)) and all(supi != receiver_supi for supi, _ in failures)
        evidence = [row for row in evidence if row.proof.supi == receiver_supi]
    if (not complete or set(population.bindings) != set(roster)
            or len(population.bindings) != len(roster)
            or {(r.pod_identity[0], r.proof.supi) for r in evidence} != required
            or len(evidence) != len(required)):
        if receiver_supi is not None:
            pod, _ = next(iter(required))
            raise ValueError(f'deployment_population_incomplete: {pod}')
        raise ValueError('deployment_population_incomplete')
    return population


def deployment_capacity(inventory, *, commission, journal_sources, repository,
                        manifest_binding, accounting_policy, admission_profile,
                        deadline_at, bootstrap_parent_bindings=None,
                        population_reader=None, population_bindings=(), maintenance_cut=None,
                        observation_cut=None, bootstrap_current_basis=None,
                        native_receipt_callback=None, receiver_supi=None):
    """Real full-host/six-journal capture for admission, not readiness.

    This read grants no writer exclusion. The caller must hold the installed
    host mutation fence until its durable admission and dispatch complete.
    New deployment claims are charged by the repository transaction; only
    their unmaterialized part is removed from this read-side occupied value.
    """
    from datetime import timedelta
    from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
    from backend.onprem.runtime.resources.bootstrap_window import fenced_capacity_journals
    from backend.onprem.domain.capacity.pod_requests import resize_expected_leaves, resize_deployment_base
    from backend.onprem.domain.intents.allocation_ports import DeploymentCapacityReceipt
    from backend.onprem.domain.city.evidence import Evidence
    from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
    BootstrapNativeWindow.check_capacity_cut(commission, inventory, observation_cut, deadline_at=deadline_at)
    if bootstrap_current_basis is not None:
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        basis, run_identity = bootstrap_current_basis
        if type(basis) is not BootstrapCurrentBasis:
            raise ValueError('typed_current_bootstrap_capacity_required')
        basis.assert_write_current(operation_id=basis.operation_id, commission=commission,
            run_identity=run_identity)
    if (set(journal_sources) != CAPACITY_JOURNAL_SOURCES
            or any(not callable(getattr(s, 'capacity_census', None)) for s in journal_sources.values())):
        raise ValueError('deployment_complete_writer_sources_required')
    if observation_cut is None:
        opening = {name: source.capacity_census(deadline_at=deadline_at)
                   for name, source in journal_sources.items()}
    else:
        # Explicitly supplied by this one read-only bootstrap observation,
        # never installed as the writer/admission reader or retained cache.
        physical, captured_journals = observation_cut
        if (type(physical) is not RuntimeAbsenceReceipt or physical.commission_digest != commission.digest
                or type(physical.observed_at) not in (int, float) or not math.isfinite(physical.observed_at)
                or physical.observed_at > datetime.now(timezone.utc).timestamp()
                or set(captured_journals) != CAPACITY_JOURNAL_SOURCES
                or tuple(sorted((name,value['revision']) for name,value in captured_journals.items()))
                    != physical.journal_revisions):
            raise ValueError('deployment_observation_cut_changed')
        opening = deepcopy(captured_journals)
    private_claims = {}
    effective_manifests = {}
    for claim in opening['city-allocations'].get('deployment_claims', ()):
        private = repository.deployment_claim(claim['id'])
        if private is None or (private['revision'], private['status']) != (claim['revision'], claim['status']):
            raise ValueError('deployment_claim_changed_during_capture')
        private_claims[claim['id']] = private
        effective_manifests[claim['id']] = repository.effective_deployment_manifest(claim['id'])
    population = _deployment_population(commission, population_reader, population_bindings, deadline_at, receiver_supi)
    receipt = (inventory.collect_census(deadline_at=deadline_at, include_owners=True) if observation_cut is None
               else inventory._validated_preceding(json.loads(physical.native_json), deadline_at=deadline_at,
                    include_owners=True, include_configmaps=False, commission=commission))
    closing = {name: source.capacity_census(deadline_at=deadline_at)
               for name, source in journal_sources.items()}
    journals = {name: dict(opening=opening[name], closing=closing[name]) for name in opening}
    fenced_capacity_journals(journals, receipt)
    if (receipt.get('complete') is not True or receipt.get('ownersComplete') is not True
            or inventory.policy is None or len(inventory.policy.backing) != 1):
        log_incomplete_native_census(receipt,stage='deployment_capacity',
            policy_configured=inventory.policy is not None,
            backing_count=len(inventory.policy.backing) if inventory.policy is not None else None)
        if (inventory.policy is not None and len(inventory.policy.backing) == 1
                and _only_watch_fence_unavailable(receipt)):
            raise NativeCensusFenceUnavailable('deployment_complete_native_census_required')
        raise ValueError('deployment_complete_native_census_required')
    if (commission.context, commission.namespace) != (inventory.driver.context, inventory.namespace):
        raise ValueError('deployment_commission_scope_changed')
    contract = commission.compiled['compiledCity']
    mapping = manifest_binding
    if (type(mapping) is not dict or mapping.get('schemaVersion') != 'cityverse.rendered-observation-mapping/v1'
            or mapping.get('mappingDigest') != digest({k: v for k, v in mapping.items() if k != 'mappingDigest'})
            or any(mapping.get(k) != contract[k] for k in ('configRevision', 'configDigest'))
            or mapping.get('namespace') != inventory.namespace
            or mapping.get('runtimeProfileDigest') != contract['runtimeProfile']['digest']):
        raise ValueError('deployment_rendered_mapping_changed')
    backing = inventory.policy.backing[0]
    if (accounting_policy.get('backingId'), accounting_policy.get('backingUid')) != (
            backing['backing_id'], backing['backing_uid']):
        raise ValueError('deployment_backing_authority_changed')
    nodes = [n for n in receipt['nodes'] if n['uid'] == backing['backing_uid']]
    if len(nodes) != 1:
        raise ValueError('deployment_backing_node_unavailable')
    node = nodes[0]
    controllers = {c['uid']: c for rows in receipt['controllers'].values() for c in rows}
    if len(controllers) != sum(len(rows) for rows in receipt['controllers'].values()):
        raise ValueError('deployment_duplicate_controller_identity')
    def controller_for(pod, seen=()):
        owners = [o for o in pod['owner_references'] if o.get('controller') is True]
        if not owners:
            return None
        if len(owners) != 1:
            raise ValueError('deployment_ambiguous_controller_chain')
        owner = owners[0]
        if owner['uid'] in seen or len(seen) >= 4:
            raise ValueError('deployment_cyclic_controller_chain')
        actual = controllers.get(owner['uid'])
        if actual is None or (actual['kind'], actual['name'], actual['namespace']) != (
                owner['kind'], owner['name'], inventory.namespace):
            raise ValueError('deployment_controller_chain_missing')
        if actual['kind'] == 'ReplicaSet':
            return controller_for(actual, (*seen, owner['uid']))
        return actual
    # Controllers can create Pods after this read without another API
    # writer. Every desired namespace workload needs an accounted envelope,
    # even when the current complete Pod census contains no matching Pod.
    by_root = {}
    for pod in receipt['pods']:
        root = controller_for(pod)
        if root is not None:
            by_root.setdefault(root['uid'], []).append(pod)
    for controller in controllers.values():
        root = controller_for(controller) if controller['kind'] == 'ReplicaSet' else controller
        if root is None or root['kind'] not in {'Deployment', 'StatefulSet'}:
            raise ValueError('deployment_unaccounted_controller')
        if controller['kind'] == 'ReplicaSet':
            historical_match = False
            identifier = root['role_labels'].get('cityverse.io/deployment-claim')
            original = private_claims.get(identifier)
            if (identifier and original is not None and original['status'] == 'committed'
                    and original['payload'].get('pod_uid') == root['uid']
                    and controller['replicas'] == 0 and not any(any(
                        o.get('controller') is True and o.get('uid') == controller['uid']
                        for o in p['owner_references']) for p in receipt['pods'])):
                historical_match = any(matches_pod_spec_leaves(
                    spec_leaf_digests(old['spec']['template']['spec']), controller['template_leaves'])
                    for old in repository.deployment_revision_predecessors(identifier))
            if ((controller['template_leaves'] != root['template_leaves'] and not historical_match)
                    or controller['replicas'] > root['replicas']):
                raise ValueError('deployment_controller_rollout_unaccounted')
            if not root['role_labels'].get('cityverse.io/deployment-claim'):
                children = [p for p in receipt['pods'] if any(
                    o.get('controller') is True and o['uid'] == controller['uid']
                    for o in p['owner_references'])]
                if len(children) < controller['replicas']:
                    raise ValueError('deployment_controller_pending_resources_unaccounted')
            continue
        claim_id = root['role_labels'].get('cityverse.io/deployment-claim')
        if claim_id:
            claim = private_claims.get(claim_id)
            if claim is None or claim['status'] not in {'dispatch_unknown', 'committed'}:
                raise ValueError('deployment_controller_claim_unaccounted')
            request = claim['payload']['request']
            expected = effective_manifests[claim_id]
            expected_uid = claim['payload'].get('pod_uid')
            if (root['kind'] != expected['kind'] or root['name'] != expected['metadata']['name']
                    or expected_uid is not None and root['uid'] != expected_uid
                    or root['replicas'] != expected['spec']['replicas']
                    or not matches_pod_spec_leaves(
                        spec_leaf_digests(expected['spec']['template']['spec']), root['template_leaves'])
                    or request['node_uid'] != node['uid'] or request['node_name'] != node['name']
                    or root['role_labels'].get('cityverse.io/deployment-owner') != claim['owner_kind']
                    or claim['owner_kind'] == 'bootstrap' and claim['owner_ref'] != getattr(commission, 'execution_digest', commission.digest)):
                raise ValueError('deployment_controller_claim_binding_changed')
            if claim['owner_kind'] == 'bootstrap' and getattr(commission, 'execution_reader', None) is not None:
                commission.inspect_execution_claim(claim)
        else:
            matches = [e for e in mapping['workloads'] if
                (e['workloadKind'], e['workloadName']) == (root['kind'], root['name'])]
            if (len(matches) != 1 or root['replicas'] != matches[0]['count']
                    or len(by_root.get(root['uid'], ())) < root['replicas']
                    or not matches_pod_spec_leaves(matches[0]['templateLeaves'], root['template_leaves'])):
                raise ValueError('deployment_controller_pending_resources_unaccounted')
    at = iso_datetime(receipt['openedAt'], normalize_z=False)
    # Capacity evidence shares the commissioned observation window and
    # the caller's original deadline, including for resident UE proof.
    until = min(at + timedelta(milliseconds=commission.observation_operation_timeout_ms), deadline_at)
    classifications = {}
    resident_pods = {}
    if population is not None:
        for row in population.evidence:
            if receiver_supi is not None and row.proof.supi != receiver_supi:
                continue
            name, uid, container_id, restarts, image_id, started_at = row.pod_identity
            pod = next((p for p in receipt['pods'] if p['uid'] == uid), None)
            states = [c for c in pod['container_statuses'] if c['name'] == 'ue'] if pod else []
            if (uid in resident_pods or pod is None or pod['name'] != name or len(states) != 1
                    or (states[0]['container_id'], states[0]['restart_count'], states[0]['image_id'],
                        states[0]['state'].get('running', {}).get('startedAt'))
                    != (container_id, restarts, image_id, started_at) or not pod['native_epoch']):
                raise ValueError('deployment_resident_native_identity_changed')
            binding = next(b for b in commission.bindings if b.supi == row.proof.supi)
            _validate_resident_pod(commission, pod)
            # Receiver readiness cannot supply ownership for a missing
            # deployment claim in the full-host resource census.
            if receiver_supi is None:
                resident_pods[uid] = (binding, row)
    for pod in receipt['pods']:
        category = 'platform'
        if pod['node_name'] != node['name']:
            raise ValueError('deployment_city_pod_placement_unknown')
        owner = controller_for(pod)
        claim_id = pod['role_labels'].get('cityverse.io/deployment-claim')
        if claim_id:
            claim = private_claims.get(claim_id)
            if claim is None or claim['status'] not in {'dispatch_unknown', 'committed'}:
                raise ValueError('deployment_native_promotion_requires_readback')
            request = claim['payload']['request']
            expected = effective_manifests[claim_id]
            expected_uid = claim['payload'].get('pod_uid')
            root = pod if expected['kind'] == 'Pod' else owner
            spec = expected['spec'] if expected['kind'] == 'Pod' else expected['spec']['template']['spec']
            if expected['kind'] == 'StatefulSet':
                from backend.onprem.domain.intents.pod_spec import stateful_pod_expected_spec
                spec = stateful_pod_expected_spec(expected, pod['name'], pod['spec_leaves'])
                if spec is None:
                    raise ValueError('deployment_stateful_claim_volume_binding_changed')
            leaves = spec_leaf_digests(spec)
            if (root is None or (expected_uid is not None and root['uid'] != expected_uid)
                    or root['name'] != expected['metadata']['name']
                    or (expected['kind'] != 'Pod' and root['kind'] != expected['kind'])
                    or request['node_uid'] != node['uid'] or request['node_name'] != node['name']
                    or pod['role_labels'].get('cityverse.io/deployment-owner') != claim['owner_kind']
                    or root['role_labels'].get('cityverse.io/deployment-claim') != claim_id
                    or not matches_pod_spec_leaves(resize_expected_leaves(leaves,pod,
                        closing['city-allocations'].get('resize_claims',())), pod['spec_leaves'], admitted=True,
                        admission_actual=pod.get('admission_spec_leaves'))):
                raise ValueError('deployment_native_claim_binding_changed')
            expected_owner = (commission.digest if claim['operation_id'].startswith(commission.digest+':ue:')
                              else getattr(commission, 'execution_digest', commission.digest))
            if claim['owner_kind'] == 'bootstrap' and claim['owner_ref'] != expected_owner:
                raise ValueError('deployment_foreign_bootstrap_claim')
            if claim['owner_kind'] == 'bootstrap' and getattr(commission, 'execution_reader', None) is not None:
                commission.inspect_execution_claim(claim)
            if (claim['owner_kind'] == 'bootstrap' and expected['kind'] == 'Pod' and claim['site_id'] is None
                    and claim['operation_id'].startswith(expected_owner + ':ue:')
                    and any(claim['operation_id'] == expected_owner + ':ue:' + b.ue_id for b in commission.bindings)):
                category = 'ue'
            site, operation, owner_id = claim['site_id'], claim['operation_id'], 'deployment:' + claim_id
        else:
            if pod['uid'] in resident_pods:
                binding, proof = resident_pods[pod['uid']]
                if owner is not None:
                    raise ValueError('deployment_resident_controller_changed')
                evidence = Evidence('native-population',
                    datetime.fromtimestamp(population.observed_at, timezone.utc),
                    until,
                    population.revision, 'ue:' + binding.ue_id, 'complete', (proof.evidence_ref,))
                classifications[pod['uid']] = dict(category='ue', site_id=None, instance_id=None,
                    nf_type=None, owner_id='resident:' + binding.ue_id,
                    operation_id='population:' + population.revision, source_evidence=evidence)
                continue
            candidates = [entry for entry in mapping['workloads'] if owner is not None
                and (entry['workloadKind'], entry['workloadName']) == (owner['kind'], owner['name'])]
            if len(candidates) != 1:
                raise ValueError('deployment_unclassified_city_pod')
            entry = candidates[0]
            targets = [t for t in inventory.policy.targets if t['manifest_entry_id'] == entry['workloadName']]
            if len(targets) != 1 or 'binding_mode' in targets[0]:
                raise ValueError('deployment_dynamic_parent_claim_missing')
            target = targets[0]
            proofs = [b for b in receipt['targetBindings'] if b['resource_id'] == target['resource_id']]
            from backend.onprem.domain.capacity.pod_requests import resize_configuration_matches
            if (target['native_uid'] != pod['uid'] or len(proofs) != 1
                    or proofs[0]['existence'] != 'present' or proofs[0]['identity_matches'] is not True
                    or proofs[0]['image_matches'] is not True
                    or proofs[0]['configuration_matches'] is not True
                    and not resize_configuration_matches(pod,target['configuration_digest'],
                        closing['city-allocations'].get('resize_claims',()))
                    or proofs[0]['node_uid'] != node['uid'] or proofs[0]['backing_id'] != backing['backing_id']):
                raise ValueError('deployment_static_native_identity_changed')
            comparison_leaves = (_static_stateful_pod_leaves(entry, pod, inventory.namespace, controller=owner)
                                 if entry['workloadKind'] == 'StatefulSet' else entry['templateLeaves'])
            if (owner['replicas'] != entry['count']
                    or not matches_pod_spec_leaves(resize_expected_leaves(comparison_leaves,pod,
                        closing['city-allocations'].get('resize_claims',())), pod['spec_leaves'], admitted=True,
                        admission_actual=pod.get('admission_spec_leaves'))
                    or any(pod['role_labels'].get(k) != v or owner['role_labels'].get(k) != v
                           for k, v in entry['roleLabels'].items())):
                raise ValueError('deployment_baseline_render_binding_changed')
            site, operation, owner_id = entry['siteId'], 'baseline:' + mapping['mappingDigest'], 'baseline:' + owner['uid']
            category = 'ran' if entry['kind'] == 'ran' else 'platform'
        classifications[pod['uid']] = dict(category=category, site_id=site, instance_id=None,
            nf_type=None, owner_id=owner_id, operation_id=operation)
        if claim_id:
            classifications[pod['uid']]['deployment_claim_id'] = claim_id
    revision = digest(dict(native=receipt['evidenceRef'], journals={k: v['revision'] for k, v in closing.items()}))
    def evidence(scope):
        return Evidence('native-deployment-capacity/v1', at, until, revision, scope, 'complete',
                        (receipt['evidenceRef'], mapping['mappingDigest']))
    projection = native_city_capacity(commission, receipt, revision, classifications=classifications,
        policy=accounting_policy, ledger=journals['city-allocations'], evidence=evidence,
        admission_profile=admission_profile, journal_receipts=journals,
        bootstrap_parent_bindings=bootstrap_parent_bindings, maintenance_cut=maintenance_cut,
        bootstrap_private_claims=private_claims if callable(getattr(commission,'inspect_execution_claim',None)) else None)
    if projection['issues'] or projection['host'] is None or projection['resource_census'] is None:
        import logging
        logging.getLogger(__name__).warning('Deployment capacity issues: %s', projection['issues'])
        raise ValueError('deployment_resource_accounting_incomplete')
    host, census = projection['host'], projection['resource_census']
    accounts = [a for a in census.accounts if not (a.state == 'pending'
                and (a.subject_ref or '').startswith('deployment-claim:'))]
    sites = {f.id: [0, 0] for f in commission.city.definition.facilities if f.kind != 'gnb'}
    for account in accounts:
        if account.state not in {'pending', 'allocated'}:
            raise ValueError('deployment_resource_account_unknown')
        if account.site_ref is not None:
            if account.site_ref not in sites:
                raise ValueError('deployment_resource_site_unknown')
            sites[account.site_ref][0] += account.resources.cpu_millicores
            sites[account.site_ref][1] += account.resources.memory_bytes
    native = tuple((p['uid'], classifications.get(p['uid'], {}).get('site_id'),
                    pod_requests(p).cpu_millicores, pod_requests(p).memory_bytes)
                   for p in receipt['hostPods'][backing['backing_id']])
    reservations = tuple(sorted((r['id'], r['revision']) for r in closing['city-allocations']['reservations']
                                if r['backing_id'] == backing['backing_id']))
    if any(repository.deployment_claim(identifier) != private
            or repository.effective_deployment_manifest(identifier) != effective_manifests[identifier]
            for identifier,private in private_claims.items()):
        raise ValueError('deployment_private_or_effective_manifest_changed')
    if datetime.now(timezone.utc) >= deadline_at:
        raise ValueError('deployment_capacity_operation_deadline_expired')
    if bootstrap_current_basis is None and observation_cut is None and datetime.now(timezone.utc) >= min(
            until, host.evidence.valid_until, census.evidence.valid_until):
        raise ValueError('deployment_capacity_capture_expired')
    # The closing native read is fenced against both the opening list and
    # the writer journals. Timestamp the confirmed capacity at that read.
    confirmed_at = iso_datetime(receipt['closedAt'], normalize_z=False)
    capacity = DeploymentCapacityReceipt(backing['backing_id'], backing['backing_uid'], node['name'], node['uid'],
        host.allocatable.cpu_millicores - host.system_reserve.cpu_millicores,
        host.allocatable.memory_bytes - host.system_reserve.memory_bytes,
        sum(a.resources.cpu_millicores for a in accounts), sum(a.resources.memory_bytes for a in accounts),
        tuple((site, *amount) for site, amount in sorted(sites.items())), native,
        tuple(sorted((name, value['revision']) for name, value in closing.items())), confirmed_at,
        min(until, host.evidence.valid_until, census.evidence.valid_until), revision,
        accounted_reservations=reservations,
        materialized_claims=tuple((classifications[uid]['deployment_claim_id'], uid,
            *(resize_deployment_base(next(p for p in receipt['pods'] if p['uid']==uid),
                closing['city-allocations'].get('resize_claims',())) or (cpu,memory)))
            for uid, _, cpu, memory in native
            if classifications.get(uid, {}).get('deployment_claim_id')),
        accounted_resizes=tuple(sorted((r['id'],r['revision'])
            for r in closing['city-allocations'].get('resize_claims',()))))
    BootstrapNativeWindow.check_capacity_cut(commission, inventory, observation_cut, deadline_at=deadline_at)
    if native_receipt_callback is not None:
        native_receipt_callback(deepcopy(receipt))
    return capacity

from backend.onprem.domain.capacity.pod_requests import resource_quantity
import re
from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
from backend.onprem.runtime.resources.capacity_claims import _additional_capacity_claims
from backend.onprem.runtime.resources.bootstrap_window import fenced_capacity_journals
from backend.onprem.domain.capacity.pod_requests import resize_deployment_base, resize_pending_accounts


def native_city_capacity(commission, receipt, snapshot_revision, *, classifications, policy, ledger, evidence,
                         admission_profile=None, journal_receipts=None, bootstrap_parent_bindings=None,
                         maintenance_cut=None, bootstrap_private_claims=None):
    """Join native requests with whole fenced reservations; never assume no pending."""
    from backend.onprem.domain.city.definitions import Resources
    from backend.onprem.domain.city.observations import HostObservation
    from backend.onprem.domain.city.candidate_facts import ResourceAccount, ResourceCensus
    from backend.onprem.domain.city.profiles import ProfileRecord, profile_record, ProfileCatalog
    from backend.onprem.domain.city.evidence import Evidence
    from backend.onprem.domain.intents.infrastructure import digest
    result = dict(host=None, resource_census=None, issues=[])
    try:
        city = commission.city
        host = city.definition.deployment.host_ref
        required = {"schemaVersion", "configRevision", "hostRef", "backingId", "backingUid", "failureDomain",
            "admissionProfileRef", "admissionProfileDigest", "resourceBasis", "overcommit", "requiredJournalSources",
            "admissionProfile"}
        if (not isinstance(policy, dict) or set(policy) != required
                or policy["schemaVersion"] != "cityverse.native-accounting/v2"
                or policy["configRevision"] != city.config_revision or policy["hostRef"] != host
                or not policy["failureDomain"] or policy["resourceBasis"] != "requests"
                or policy["overcommit"] != "forbidden"
                or (policy["requiredJournalSources"] != ["city-allocations"] if journal_receipts is None
                    else set(policy["requiredJournalSources"]) != CAPACITY_JOURNAL_SOURCES)):
            raise ValueError("accounting_policy_not_configured")
        if not policy["admissionProfileRef"] or not re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", policy["admissionProfileDigest"]):
            raise ValueError("accounting_profile_pin_missing")
        if admission_profile is None:
            admission_profile = next((p for p in commission.city.profiles if p.ref == policy["admissionProfileRef"]), None)
        supplied = policy["admissionProfile"]
        if not isinstance(supplied, dict) or set(supplied) != {"ref", "version", "kind", "data"}:
            raise ValueError("accounting_profile_record_invalid")
        parsed = profile_record(supplied["ref"], supplied["version"], supplied["kind"], supplied["data"])
        if (type(admission_profile) is not ProfileRecord or admission_profile.kind != "admission"
                or parsed != admission_profile or parsed.ref != policy["admissionProfileRef"]
                or parsed.digest != policy["admissionProfileDigest"]):
            raise ValueError("accounting_profile_authority_mismatch")
        typed = ProfileCatalog((parsed,)).resolve(parsed.ref, "admission")[1]
        if typed.resource_basis != "requests" or typed.overcommit != "forbidden":
            raise ValueError("accounting_profile_mode_unsupported")
        from backend.onprem.core.config_files import memory_bytes
        envelope = commission.compiled["city"]["hostEnvelope"]
        reserve = envelope.get("systemReserve")
        if (not isinstance(reserve, dict) or any(type(reserve.get(k)) is not int or reserve[k] < 0
                for k in ("cpuMillicores",)) or memory_bytes(reserve) < 0):
            raise ValueError("system_reserve_not_configured")
        nodes = [n for n in receipt["nodes"] if n["uid"] == policy["backingUid"]]
        pods = receipt["hostPods"].get(policy["backingId"])
        if not receipt["hostComplete"] or len(nodes) != 1 or pods is None:
            raise ValueError("complete_host_census_unavailable")
        node = nodes[0]
        if any(p["node_name"] != node["name"] for p in pods):
            raise ValueError("host_accounting_identity_conflict")
        if (not isinstance(ledger, dict) or set(ledger) != {"opening", "closing"}
                or ledger["opening"].get("complete") is not True or ledger["closing"].get("complete") is not True
                or ledger["opening"].get("revision") != ledger["closing"].get("revision")):
            raise ValueError("complete_pending_ledger_unavailable")
        journal = ledger["closing"]
        additional = None
        if journal_receipts is not None:
            additional = fenced_capacity_journals(journal_receipts, receipt)
            if additional['city-allocations']['revision'] != journal['revision']:
                raise ValueError('city_ledger_bundle_mismatch')
        if (journal.get("source") != "city-allocations"
                or ledger["opening"].get("revision") != digest({k: v for k, v in ledger["opening"].items() if k not in {"revision", "observedAt"}})
                or journal.get("revision") != digest({k: v for k, v in journal.items() if k not in {"revision", "observedAt"}})
                or iso_datetime(ledger["opening"]["observedAt"], normalize_z=False) > iso_datetime(receipt["openedAt"], normalize_z=False)
                or iso_datetime(journal["observedAt"], normalize_z=False) < iso_datetime(receipt["closedAt"], normalize_z=False)):
            raise ValueError("pending_ledger_not_bracketing_native_capture")
        base_evidence = evidence
        external_proofs = [c["source_evidence"] for c in classifications.values() if "source_evidence" in c]
        def evidence(scope):
            base = base_evidence(scope)
            return Evidence(base.source, base.observed_at,
                min([base.valid_until]
                    + [proof.valid_until for proof in external_proofs]), base.revision,
                base.scope, base.completeness,
                tuple(dict.fromkeys(base.evidence_refs + (journal["revision"], digest(policy), parsed.digest)
                    + tuple(ref for proof in external_proofs for ref in proof.evidence_refs)
                    + tuple(j['revision'] for j in (additional or {}).values()))))
        for grant in journal["grants"]:
            if ((grant["backing_id"] == policy["backingId"]) != (grant["backing_uid"] == policy["backingUid"])):
                raise ValueError("grant_backing_identity_conflict")
        resources = {r["id"]: r for r in journal["resources"]}
        pod_by_uid = {p["uid"]: p for p in pods}
        extra_claims = _additional_capacity_claims(additional, pod_by_uid, node, receipt['pods'],
            commission=commission, classifications=classifications,
            bootstrap_parent_bindings=bootstrap_parent_bindings, maintenance_cut=maintenance_cut) if additional else []
        extra_by_uid, extra_pending, targets_seen = {}, [], set()
        for claim in extra_claims:
            key = (claim['source'], claim['target'])
            if key in targets_seen:
                raise ValueError('duplicate_pending_target')
            targets_seen.add(key)
            if claim['uid']:
                native_owner = classifications.get(claim['uid'], {})
                expected_category = 'application' if claim['source'] == 'application-journal' else 'nf'
                if (native_owner.get('owner_id') != claim['owner'] or native_owner.get('operation_id') != claim['operation']
                        or native_owner.get('category') != expected_category
                        or expected_category == 'nf' and native_owner.get('nf_type') != 'UPF'):
                    raise ValueError('cross_writer_native_owner_unverified')
                if claim['uid'] in extra_by_uid:
                    raise ValueError('cross_writer_duplicate_pod_claim')
                extra_by_uid[claim['uid']] = claim
            else:
                extra_pending.append(claim)
        if len(pod_by_uid) != len(pods):
            raise ValueError("duplicate_chargeable_pod")
        if not set(classifications) <= set(pod_by_uid):
            raise ValueError("classified_pod_outside_backing")
        reserved_resources = {r["resource_id"] for r in journal["reservations"]}
        for resource in resources.values():
            uid = resource["payload"].get("pod_uid") or resource["payload"].get("native_uid")
            if (resource["id"] not in reserved_resources and uid not in pod_by_uid
                    and resource["payload"].get("phase") not in {"released", "inactive", "reservations_released"}):
                raise ValueError("unaccounted_pending_resource")
        reservations_by_pod, pending_rows = {}, []
        for row in journal["reservations"]:
            body = row["payload"]
            if row["backing_id"] != policy["backingId"] and body["backing_uid"] != policy["backingUid"]:
                continue
            if row["backing_id"] != policy["backingId"] or body["backing_uid"] != policy["backingUid"]:
                raise ValueError("pending_backing_identity_conflict")
            resource = resources.get(row["resource_id"])
            if resource is None or resource["allocation_id"] != row["allocation_id"]:
                raise ValueError("pending_owner_missing")
            uid = resource["payload"].get("pod_uid") or resource["payload"].get("native_uid")
            if uid in pod_by_uid:
                if uid in reservations_by_pod or row["status"] != "committed":
                    raise ValueError("pod_reservation_promotion_unresolved")
                actual = pod_requests(pod_by_uid[uid])
                if (actual.cpu_millicores, actual.memory_bytes) != (row["cpu_millicores"], row["memory_mib"] * 1024**2):
                    raise ValueError("pod_reservation_amount_mismatch")
                reservations_by_pod[uid] = row
                other = extra_by_uid.get(uid)
                if other and other['operation'] != body['operation_id']:
                    raise ValueError('cross_writer_pod_owner_conflict')
            else:
                if uid or row["status"] != "held" or not body.get("expires_at"):
                    raise ValueError("pending_outcome_or_expiry_unknown")
                pending_rows.append((row, resource))
        accounts, allocated, pending = [], Resources(0, 0), Resources(0, 0)
        for claim in extra_pending:
            if claim['site'] is not None and claim['site'] not in {
                    f.id for f in city.definition.facilities if f.kind != 'gnb'}:
                raise ValueError('pending_site_outside_city')
            if any(r['payload']['operation_id'] == claim['operation'] for r in journal['reservations']):
                raise ValueError('cross_writer_pending_promotion_unresolved')
            category = claim['category']
            subject = claim['source'] + ':' + claim['target']
            accounts.append(ResourceAccount(claim['owner'], claim['operation'], host, claim['site'], category,
                'pending', claim['amount'], None, 'UPF' if category == 'nf' else None, claim['expiry'],
                evidence('resource:' + claim['owner']), subject_ref=subject))
            pending = pending.plus(claim['amount'])
        for uid, pod in pod_by_uid.items():
            classification = classifications.get(uid)
            if classification is None and pod["namespace"] == receipt["scope"]["namespace"]:
                raise ValueError("unclassified_city_pod_capacity")
            if pod["phase"] in {"Succeeded", "Failed"}:
                # A failed bootstrap resident is still an owned, fully charged
                # object. This is not a terminal release policy: keep its whole
                # original envelope until replacement is independently read
                # back. Other terminal workloads remain unqualified.
                identifier = (classification or {}).get('deployment_claim_id')
                private = (bootstrap_private_claims or {}).get(identifier)
                declared = next((c for c in journal.get('deployment_claims',()) if c['id']==identifier),None)
                if (pod['phase'] != 'Failed' or (classification or {}).get('category') != 'ue'
                        or type(private) is not dict or declared is None
                        or private.get('status') not in {'dispatch_unknown','committed'}
                        or private.get('owner_kind') != 'bootstrap'
                        or private.get('owner_ref') not in (commission.digest, getattr(commission, 'execution_digest', commission.digest))
                        or private.get('site_id') is not None
                        or private.get('payload',{}).get('pod_uid') != uid
                        or any(private.get(k) != declared.get(k) for k in ('id','revision','status','owner_kind',
                            'owner_ref','operation_id','target_key','site_id','backing_id','backing_uid',
                            'cpu_millicores','memory_bytes'))
                        or private['payload']['request']['request_digest'] != declared['payload'].get('request_digest')
                        or private['payload']['request']['node_uid'] != node['uid']
                        or private['payload']['request']['node_name'] != node['name']
                        or private['target_key'] != '/'.join((commission.context,commission.namespace,'Pod',pod['name']))
                        or (pod_requests(pod).cpu_millicores,pod_requests(pod).memory_bytes)
                            != (private['cpu_millicores'],private['memory_bytes'])):
                    raise ValueError("terminal_pod_accounting_unconfigured")
                commission.inspect_execution_claim(private)
            amount = pod_requests(pod)
            row = reservations_by_pod.get(uid)
            owner = row["id"] if row else (classification or {}).get("owner_id", "observed-pod:" + uid)
            # An unmanaged Pod has no city write operation. Its observed UID
            # identifies this allocation across independent censuses. Each
            # census still has its own evidence ref on the account.
            operation = row["payload"]["operation_id"] if row else (classification or {}).get("operation_id", "native-pod:" + uid)
            category = classification["category"] if classification else "system"
            account = ResourceAccount(owner, operation, host, classification["site_id"] if classification else None,
                category, "allocated", amount, classification["instance_id"] if classification and category in {"nf", "ran", "application"} else None,
                classification["nf_type"] if classification and category == "nf" else None, None,
                evidence("resource:" + owner), subject_ref="pod:" + uid)
            accounts.append(account)
            allocated = allocated.plus(amount)
        for row, resource in pending_rows:
            expiry = iso_datetime(row["payload"]["expires_at"], normalize_z=False)
            if expiry.tzinfo is None or expiry <= datetime.now(timezone.utc):
                raise ValueError("pending_expiry_requires_reconciliation")
            category = {"upf": "nf", "gnb": "ran", "application": "application", "ue": "ue"}.get(resource["kind"])
            nf_type = resource["payload"].get("nf_type")
            if category is None or (category == "nf" and (not nf_type or not row["site_id"])):
                raise ValueError("pending_resource_classification_unknown")
            amount = Resources(row["cpu_millicores"], row["memory_mib"] * 1024**2)
            accounts.append(ResourceAccount(row["id"], row["payload"]["operation_id"], host, row["site_id"],
                category, "pending", amount, None, nf_type, expiry, evidence("resource:" + row["id"]),
                subject_ref="reservation:" + row["id"]))
            pending = pending.plus(amount)
        for claim in journal.get('deployment_claims', []):
            if (claim['backing_id'] == policy['backingId']) != (claim['backing_uid'] == policy['backingUid']):
                raise ValueError('deployment_claim_backing_conflict')
            if claim['backing_id'] != policy['backingId']:
                continue
            body = claim['payload']
            verified_bootstrap = False
            if claim['owner_kind'] == 'bootstrap' and bootstrap_private_claims is not None:
                private = bootstrap_private_claims.get(claim['id'])
                identity_fields = ('id','revision','status','owner_kind','owner_ref','operation_id',
                                   'target_key','site_id','backing_id','backing_uid','cpu_millicores','memory_bytes')
                if (type(private) is not dict or any(private.get(key) != claim.get(key) for key in identity_fields)
                        or private['payload']['request']['request_digest'] != body.get('request_digest')):
                    raise ValueError('bootstrap_accounting_private_claim_differs')
                commission.inspect_execution_claim(private)
                verified_bootstrap = True
            materialized = Resources(0, 0)
            seen = set()
            current = []
            for uid, classification in classifications.items():
                if classification.get('deployment_claim_id') == claim['id']:
                    actual = pod_requests(pod_by_uid[uid])
                    current.append((uid, actual.cpu_millicores, actual.memory_bytes))
            for uid, cpu, memory in current or body.get('native_pods') or []:
                if uid in seen:
                    raise ValueError('deployment_claim_duplicate_pod')
                seen.add(uid)
                if uid not in pod_by_uid:
                    continue
                actual = pod_requests(pod_by_uid[uid])
                if (claim['status'] not in {'committed', 'dispatch_unknown'}
                        or (actual.cpu_millicores, actual.memory_bytes) != (cpu, memory)
                        or classifications.get(uid, {}).get('site_id') != claim['site_id']):
                    raise ValueError('deployment_claim_native_accounting_changed')
                # An in-place resize changes the running child, not the
                # original controller's create envelope. Its delta is owned
                # separately and the original child is materialized once.
                base = resize_deployment_base(pod_by_uid[uid], journal.get('resize_claims', ()))
                materialized = materialized.plus(Resources(*base) if base else actual)
            if (materialized.cpu_millicores > claim['cpu_millicores']
                    or materialized.memory_bytes > claim['memory_bytes']):
                raise ValueError('deployment_claim_native_envelope_exceeded')
            amount = Resources(max(0, claim['cpu_millicores']-materialized.cpu_millicores),
                               max(0, claim['memory_bytes']-materialized.memory_bytes))
            if not amount.cpu_millicores and not amount.memory_bytes:
                continue
            expiry = None
            if claim['status'] != 'committed' and verified_bootstrap:
                # A verified durable hold never disappears with elapsed time.
                # This read-side accounting grants no dispatch/commit right.
                pass
            elif claim['status'] != 'committed' and body.get('bootstrap_basis') is not None:
                current = body['bootstrap_basis']
                if (claim['owner_kind'] != 'bootstrap' or type(current) is not dict
                        or current.get('schemaVersion') != 'cityverse.bootstrap-current-basis/v1'
                        or current.get('operationId') != claim['operation_id']
                        or current.get('configRevision') != city.config_revision):
                    raise ValueError('deployment_current_basis_accounting_changed')
                # No persisted send permission: charge the durable hold in full.
                # Only a live operation-local basis can later dispatch/commit it.
            elif claim['status'] != 'committed':
                expiry = iso_datetime(body['expires_at'], normalize_z=False)
                if expiry <= datetime.now(timezone.utc):
                    if claim['status'] != 'held':
                        raise ValueError('deployment_claim_requires_reconciliation')
                    # A durable never-dispatched hold remains charged. Its
                    # expired send permission can be explicitly re-admitted;
                    # expiry is not an automatic native deletion/release.
                    expiry = None
            claim_evidence=evidence('resource:'+claim['id'])
            if verified_bootstrap:
                claim_evidence=Evidence('native-verified-bootstrap-hold/v1',claim_evidence.observed_at,
                    claim_evidence.valid_until,claim_evidence.revision,claim_evidence.scope,
                    claim_evidence.completeness,claim_evidence.evidence_refs)
            accounts.append(ResourceAccount(claim['id'], claim['operation_id'], host, claim['site_id'],
                'platform', 'pending', amount, None, None, expiry, claim_evidence,
                subject_ref='deployment-claim:'+claim['id']))
            pending = pending.plus(amount)
        unresolved_dispatch_ids = {r['command_id'] for r in (additional or {}).get(
            'intent-journal', {}).get('roundDispatch', {}).get('tables', {}).get('city_native_dispatch', ())
            if r['status'] == 'in_flight' and r['value'].get('kind') == 'nf_resize_measurement'}
        for row, amount in resize_pending_accounts(journal.get('resize_claims', ()), pod_by_uid,
                unresolved_dispatch_ids=unresolved_dispatch_ids):
            if row['backing_id'] != policy['backingId'] or row['backing_uid'] != policy['backingUid']:
                raise ValueError('resize_backing_identity_changed')
            account = Resources(*amount)
            # Each durable hold is one account; a principal can own multiple
            # independent holds. Preserve its original admission expiry: an
            # elapsed or unknown hold remains charged, never renewed/released.
            expiry = iso_datetime(row['payload']['expires_at'], normalize_z=False)
            state = ('pending' if row['status'] == 'held' and row['id'] not in unresolved_dispatch_ids else 'unknown')
            accounts.append(ResourceAccount(row['id'],row['operation_id'],host,row['site_id'],
                'nf',state,account,None,None,expiry,evidence('resource:'+row['id']),
                subject_ref='resize-claim:'+row['id']))
            pending = pending.plus(account)
        allocatable = Resources(min(resource_quantity(node["allocatable"]["cpu"], cpu=True), envelope["cpuMillicores"]),
            min(resource_quantity(node["allocatable"]["memory"]), memory_bytes(envelope)))
        result["host"] = HostObservation(host, policy["failureDomain"], allocatable, allocated, pending,
            Resources(reserve["cpuMillicores"], memory_bytes(reserve)), policy["admissionProfileRef"], evidence("host:" + host))
        result["resource_census"] = ResourceCensus(tuple(accounts), evidence("resources:" + host), city.config_revision,
            policy["admissionProfileRef"], policy["admissionProfileDigest"])
    except (ValueError, TypeError, KeyError, AttributeError) as error:
        code = str(error)
        result["issues"].append(code if re.fullmatch(r"[a-z_]{1,80}", code) else "native_capacity_unavailable")
    return result
